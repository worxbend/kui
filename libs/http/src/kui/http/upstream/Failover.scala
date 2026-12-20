package kui.http.upstream

import scala.concurrent.duration.FiniteDuration

import cats.data.NonEmptyList
import cats.effect.kernel.{Clock, Ref, Temporal}
import cats.syntax.all.*
import sttp.model.Uri

import kui.config.SafeUrl
import kui.observability.UpstreamInstrumentation

/** Rotating between several addresses for the same upstream.
  *
  * A schema registry or a Connect cluster is often several machines behind one logical name, and an operator
  * lists them all. When one refuses a connection, KUI should try the next rather than reporting the upstream
  * as down — but it should also stop hammering the one that just failed.
  *
  * Hence the grace period: a URL that failed to *connect* is set aside for a few seconds, and the next call
  * starts from the next one. Only a connection-level failure counts. A URL that answered 500 is reachable and
  * is answering; trying the next one would just ask the same question of a machine that will give the same
  * answer, and would hide from the operator that the cluster is unwell rather than unreachable.
  */
trait Failover[F[_]] {

  /** The addresses to try, in order, skipping those inside their grace period.
    *
    * When every URL is inside its grace period the full list is returned anyway: refusing to try at all would
    * turn a transient wobble into a hard outage that only time could clear.
    */
  def candidates: F[NonEmptyList[SafeUrl]]

  /** Records that this URL could not be connected to, setting it aside for the grace period. */
  def markFailed(url: SafeUrl): F[Unit]

  /** Records that this URL answered, clearing any grace period on it. */
  def markHealthy(url: SafeUrl): F[Unit]

  /** The URLs currently set aside. */
  def failed: F[Set[SafeUrl]]
}

object Failover {

  private val EmptyFailed: Set[SafeUrl] = Set.empty

  def make[F[_]: Temporal](urls: NonEmptyList[SafeUrl], grace: FiniteDuration): F[Failover[F]] =
    Ref.of[F, Map[SafeUrl, FiniteDuration]](Map.empty).map { state =>
      val allUrls: F[NonEmptyList[SafeUrl]] = Temporal[F].pure(urls)
      val noFailed: F[Set[SafeUrl]] = Temporal[F].pure(EmptyFailed)

      def activeFailed(setAside: Map[SafeUrl, FiniteDuration]): F[Set[SafeUrl]] =
        Clock[F].monotonic.flatMap { now =>
          val active = setAside.filter((_, until) => until > now)
          if active.size < setAside.size then
            state.update(_.filter((_, until) => until > now)).as(active.keySet)
          else Temporal[F].pure(active.keySet)
        }

      new Failover[F] {

        def candidates: F[NonEmptyList[SafeUrl]] =
          state.get.flatMap { setAside =>
            if setAside.isEmpty then allUrls
            else
              activeFailed(setAside).map { stillFailed =>
                if stillFailed.isEmpty then urls
                else NonEmptyList.fromList(urls.filterNot(stillFailed.contains)).getOrElse(urls)
              }
          }

        def markFailed(url: SafeUrl): F[Unit] =
          Clock[F].monotonic
            .flatMap(now => state.update(_.updated(url, now + grace)))

        def markHealthy(url: SafeUrl): F[Unit] =
          state.get.flatMap { current =>
            if !current.contains(url) then Temporal[F].unit
            else state.update(_ - url)
          }

        def failed: F[Set[SafeUrl]] =
          state.get.flatMap { setAside =>
            if setAside.isEmpty then noFailed
            else activeFailed(setAside)
          }
      }
    }

  /** Points a request at one of the upstream's base addresses.
    *
    * The caller — usually a Tapir client interpreter — builds a request against *some* base URL and knows
    * nothing about failover. This replaces the scheme and authority with the chosen one and prefixes the base
    * URL's own path, so a base of `https://host/api` and a request path of `/subjects` becomes
    * `https://host/api/subjects`.
    *
    * Operates on `Uri.Segment` values rather than `uri.path` strings so pre-encoded path segments (such as
    * `%2F`) are not double-encoded and trailing empty segments are preserved.
    */
  def rebase(uri: Uri, base: SafeUrl): Uri =
    Uri.parse(base.value) match {
      case Left(_) => uri
      case Right(baseUri) =>
        val prefix = nonEmptyPathSegments(baseUri)
        val reqSegments = uri.pathSegments.segments
        val finalSegments =
          if prefix.isEmpty then reqSegments
          else if reqSegments.isEmpty then prefix
          else prefix ++ reqSegments
        uri
          .scheme(baseUri.scheme.getOrElse("http"))
          .host(baseUri.host.getOrElse(""))
          .port(baseUri.port)
          .withPathSegments(finalSegments)
    }

  private[upstream] def nonEmptyPathSegments(uri: Uri): scala.collection.Seq[Uri.Segment] = {
    val segments = uri.pathSegments.segments
    if segments.exists(_.v.isEmpty) then segments.filter(_.v.nonEmpty) else segments
  }

  private[upstream] def hasSegmentPrefix(
      segments: scala.collection.Seq[Uri.Segment],
      prefix: scala.collection.Seq[Uri.Segment]
  ): Boolean =
    segments.lengthCompare(prefix) >= 0 &&
      segments.zip(prefix).forall { case (segment, expected) => segment.encoded == expected.encoded }

  private[upstream] val DefaultMaxCauseDepth: Int = UpstreamInstrumentation.MaxCauseDepth

  /** Walks `error` and up to `maxDepth` nested causes with a cycle guard, returning `true` on the first
    * match.
    */
  private[upstream] def hasCause(
      error: Throwable,
      maxDepth: Int = DefaultMaxCauseDepth
  )(predicate: Throwable => Boolean): Boolean =
    UpstreamInstrumentation.hasCause(error, maxDepth)(predicate)

  /** Whether `error`, or anything in its bounded cause chain, represents a transport or deadline timeout. */
  private[upstream] def isTimeoutCause(error: Throwable): Boolean =
    UpstreamInstrumentation.isTimeoutCause(error)

  /** These failures occur during address resolution or connection establishment, before HTTP transmission. A
    * generic SocketException is deliberately excluded: it can be a reset after a committed mutation.
    */
  def isBeforeTransmission(error: Throwable): Boolean =
    hasCause(error) {
      case _: java.net.ConnectException | _: java.net.UnknownHostException |
          _: java.net.NoRouteToHostException | _: java.nio.channels.UnresolvedAddressException =>
        true
      case _ => false
    }

  /** Connectivity failures mark a destination unhealthy; only replay-safe calls may repeat after a reset. */
  def isConnectionFailure(error: Throwable): Boolean =
    hasCause(error) {
      case _: java.net.ConnectException | _: java.net.UnknownHostException |
          _: java.net.NoRouteToHostException | _: java.net.SocketException |
          _: java.nio.channels.UnresolvedAddressException =>
        true
      case _ => false
    }
}
