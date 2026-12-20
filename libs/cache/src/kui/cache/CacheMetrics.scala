package kui.cache

import scala.util.control.NonFatal

import cats.effect.Async
import cats.syntax.all.*
import cats.{Applicative, ApplicativeError}
import org.typelevel.otel4s.metrics.{Counter, Meter}
import org.typelevel.otel4s.{Attribute, Attributes}

import kui.kernel.ClusterId
import kui.observability.MetricNames

/** ADR-016's metric requirement, as an interface.
  *
  * It is an interface so that the cell records without knowing anything about OpenTelemetry, and so that a
  * test can assert "a stale read was counted" with a counting fake instead of an SDK and an in-memory
  * exporter.
  */
trait CacheMetrics[F[_]] {

  /** A read that returned a value. */
  def hit(cache: String, cluster: ClusterId): F[Unit]

  /** A read that had nothing to return. */
  def miss(cache: String, cluster: ClusterId): F[Unit]

  /** A read that returned a value known to be out of date.
    *
    * A stale read is also a hit: it did serve data. Whether the data was old is a separate question an
    * operator asks separately, so it gets a separate counter rather than a third value of the hit/miss split.
    */
  def staleRead(cache: String, cluster: ClusterId): F[Unit]

  def refreshFailed(cache: String, cluster: ClusterId): F[Unit]
}

object CacheMetrics {

  /** The `outcome` attribute values that distinguish the two counters sharing `kui.cache.hits`. */
  private val StaleOutcome: String = "stale"
  private val FreshOutcome: String = "fresh"
  private val FailedOutcome: String = "refresh_failed"

  /** Pre-bound, best-effort metric hooks for a single `(cache, cluster)` instance.
    *
    * Keeps the public `CacheMetrics[F]` interface unchanged while allowing `Otel` caches to pre-allocate
    * immutable `Attributes` once at construction time instead of building a fresh `List` on every cache hit.
    */
  private[cache] trait Bound[F[_]] {
    def hit: F[Unit]
    def miss: F[Unit]
    def staleRead: F[Unit]
    def refreshFailed: F[Unit]
  }

  def noop[F[_]: Applicative]: CacheMetrics[F] = new Noop[F]

  /** Wraps `underlying` so telemetry failures never fail reads, poison `getOrLoad` waiters, or terminate
    * background refresh loops.
    */
  def bestEffort[F[_]](
      underlying: CacheMetrics[F]
  )(using ApplicativeError[F, Throwable]): CacheMetrics[F] =
    underlying match {
      case _: Noop[F] => underlying
      case _: BestEffort[F] => underlying
      case other => new BestEffort[F](other)
    }

  private[cache] def bind[F[_]](
      metrics: CacheMetrics[F],
      name: String,
      cluster: ClusterId
  )(using ApplicativeError[F, Throwable]): Bound[F] =
    metrics match {
      case otel: Otel[F] => otel.bindBestEffort(name, cluster)
      case wrapped: BestEffort[F] =>
        wrapped.underlying match {
          case otel: Otel[F] => otel.bindBestEffort(name, cluster)
          case _: Noop[F] => new BoundNoop[F]
          case _ =>
            new Bound[F] {
              def hit: F[Unit] = wrapped.hit(name, cluster)
              def miss: F[Unit] = wrapped.miss(name, cluster)
              def staleRead: F[Unit] = wrapped.staleRead(name, cluster)
              def refreshFailed: F[Unit] = wrapped.refreshFailed(name, cluster)
            }
        }
      case _: Noop[F] => new BoundNoop[F]
      case other =>
        new Bound[F] {
          def hit: F[Unit] = other.hit(name, cluster).attempt.void
          def miss: F[Unit] = other.miss(name, cluster).attempt.void
          def staleRead: F[Unit] = other.staleRead(name, cluster).attempt.void
          def refreshFailed: F[Unit] = other.refreshFailed(name, cluster).attempt.void
        }
    }

  def otel4s[F[_]: Async](meter: Meter[F]): F[CacheMetrics[F]] =
    for {
      hits <- meter
        .counter[Long](MetricNames.CacheHits)
        .withDescription("Reads of a cached value that returned something")
        .create
      misses <- meter
        .counter[Long](MetricNames.CacheMisses)
        .withDescription("Reads of a cached value that had nothing to return")
        .create
    } yield new Otel[F](hits, misses)

  final private class Noop[F[_]: Applicative] extends CacheMetrics[F] {
    def hit(cache: String, cluster: ClusterId): F[Unit] = Applicative[F].unit
    def miss(cache: String, cluster: ClusterId): F[Unit] = Applicative[F].unit
    def staleRead(cache: String, cluster: ClusterId): F[Unit] = Applicative[F].unit
    def refreshFailed(cache: String, cluster: ClusterId): F[Unit] = Applicative[F].unit
  }

  final private class BoundNoop[F[_]: Applicative] extends Bound[F] {
    val hit: F[Unit] = Applicative[F].unit
    val miss: F[Unit] = Applicative[F].unit
    val staleRead: F[Unit] = Applicative[F].unit
    val refreshFailed: F[Unit] = Applicative[F].unit
  }

  final private class BestEffort[F[_]](
      val underlying: CacheMetrics[F]
  )(using F: ApplicativeError[F, Throwable])
      extends CacheMetrics[F] {
    private def safe(effect: => F[Unit]): F[Unit] =
      Either.catchNonFatal(effect).fold(_ => F.unit, _.attempt.void)

    def hit(cache: String, cluster: ClusterId): F[Unit] =
      safe(underlying.hit(cache, cluster))

    def miss(cache: String, cluster: ClusterId): F[Unit] =
      safe(underlying.miss(cache, cluster))

    def staleRead(cache: String, cluster: ClusterId): F[Unit] =
      safe(underlying.staleRead(cache, cluster))

    def refreshFailed(cache: String, cluster: ClusterId): F[Unit] =
      safe(underlying.refreshFailed(cache, cluster))
  }

  final private class Otel[F[_]: Async](hits: Counter[F, Long], misses: Counter[F, Long])
      extends CacheMetrics[F] {

    def hit(cache: String, cluster: ClusterId): F[Unit] =
      hits.inc(attributes(cache, cluster, FreshOutcome))

    def miss(cache: String, cluster: ClusterId): F[Unit] =
      misses.inc(attributes(cache, cluster, FreshOutcome))

    def staleRead(cache: String, cluster: ClusterId): F[Unit] =
      hits.inc(attributes(cache, cluster, StaleOutcome))

    def refreshFailed(cache: String, cluster: ClusterId): F[Unit] =
      misses.inc(attributes(cache, cluster, FailedOutcome))

    private[CacheMetrics] def bindBestEffort(
        cache: String,
        cluster: ClusterId
    ): Bound[F] = {
      val hitAttrs = attributes(cache, cluster, FreshOutcome)
      val missAttrs = attributes(cache, cluster, FreshOutcome)
      val staleAttrs = attributes(cache, cluster, StaleOutcome)
      val failedAttrs = attributes(cache, cluster, FailedOutcome)

      new Bound[F] {
        val hit: F[Unit] = Async[F].defer(hits.inc(hitAttrs)).recover { case NonFatal(_) => () }
        val miss: F[Unit] = Async[F].defer(misses.inc(missAttrs)).recover { case NonFatal(_) => () }
        val staleRead: F[Unit] = Async[F].defer(hits.inc(staleAttrs)).recover { case NonFatal(_) => () }
        val refreshFailed: F[Unit] =
          Async[F].defer(misses.inc(failedAttrs)).recover { case NonFatal(_) => () }
      }
    }

    private def attributes(
        cache: String,
        cluster: ClusterId,
        outcome: String
    ): Attributes = Attributes(
      Attribute(MetricNames.Attr.Cache, cache),
      Attribute(MetricNames.Attr.Cluster, cluster.value),
      Attribute(MetricNames.Attr.Outcome, outcome)
    )
  }
}
