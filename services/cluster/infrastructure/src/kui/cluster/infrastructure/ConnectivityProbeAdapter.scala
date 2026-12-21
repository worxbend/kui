package kui.cluster.infrastructure

import java.net.InetAddress
import java.util.Locale

import scala.concurrent.duration.*
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Resource}
import cats.effect.std.Semaphore
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.{ClusterProfile, Connectivity, ConnectivityProbe}
import kui.config.UrlPolicy
import kui.kafka.admin as adm
import kui.kernel.cluster.{BootstrapServers, ClusterConnection}
import kui.kernel.error.{ErrorCode, KuiError}

/** "Can KUI talk to this cluster, and if not, what kind of no?"
  *
  * One `describeCluster` under a short bound of its own. Short is the whole point: the dashboard asks this
  * about every configured cluster, and the milestone's exit criterion is that a dead cluster does not make
  * the healthy ones slow. The admin client's own `default.api.timeout.ms` is a minute and bounds a *useful*
  * request; a probe that took a minute to say "down" would make the dashboard exactly as slow as the dead
  * cluster.
  *
  * `describeCluster` rather than a TCP connect (which proves nothing about SASL or TLS), rather than
  * `listTopics` (which needs authorization a probe should not require), and rather than a produce (which
  * writes). It exercises the whole connection path — DNS, TCP, the TLS handshake, the SASL handshake, a
  * metadata request — which is the entire set of things a misconfiguration breaks.
  */
final class ConnectivityProbeAdapter[F[_]] private (
    admin: Resource[F, adm.ClusterAdmin[F]],
    logger: StructuredLogger[F],
    bulkhead: Option[Semaphore[F]],
    urlPolicy: UrlPolicy,
    resolve: String => F[Array[InetAddress]]
)(using Async[F])
    extends ConnectivityProbe[F] {

  /** Binary- and source-compatible 2-arg constructor, defaulting to unconstrained concurrency and
    * [[UrlPolicy.Dev]] so existing callers and unit tests keep working unchanged. Production composition
    * roots should use [[ConnectivityProbeAdapter.resource]].
    */
  def this(
      admin: Resource[F, adm.ClusterAdmin[F]],
      logger: StructuredLogger[F]
  )(using Async[F]) =
    this(admin, logger, None, UrlPolicy.Dev, host => Async[F].interruptible(InetAddress.getAllByName(host)))

  private def safeLog(effect: => F[Unit]): F[Unit] =
    Async[F].defer(effect).recover { case NonFatal(_) => () }

  def probe(profile: ClusterProfile): F[Connectivity] = {
    val bound = ConnectivityProbeAdapter.timeoutFor(profile)

    val runProbe: F[Connectivity] =
      if !ConnectivityProbeAdapter.passesSyntacticPolicy(profile, urlPolicy) then policyRefused(profile)
      else
        withBulkhead {
          checkResolvedPolicy(profile).flatMap {
            case UrlBootstrapPolicy.PolicyVerdict.Refused =>
              policyRefused(profile)

            case UrlBootstrapPolicy.PolicyVerdict.Unresolvable =>
              safeLog(
                logger.info(Map("cluster.id" -> profile.id.value))(
                  "connectivity probe could not resolve bootstrap host"
                )
              ).as(Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))

            case UrlBootstrapPolicy.PolicyVerdict.Allowed(resolved) =>
              val connection = ConnectivityProbeAdapter.clampedConnection(profile, bound, resolved)
              admin.use(client => Async[F].defer(client.describeCluster(connection))).flatMap {
                case Right(_) => Async[F].pure(Connectivity.Reachable)
                case Left(error) => refused(profile, bound, error)
              }
          }
        }

    runProbe
      .timeoutTo(bound, refused(profile, bound, ConnectivityProbeAdapter.timedOut(bound)))
      .attempt
      .flatMap {
        case Right(verdict) => Async[F].pure(verdict)
        // An exception this far out is a defect in `libs/kafka`, not an answer about the cluster; it is
        // still not allowed to take a dashboard row down, so it is recorded and reported as unreachable.
        case Left(failure) =>
          safeLog(
            logger.warn(
              s"the connectivity probe for cluster ${profile.id.value} raised " +
                failure.getClass.getName
            )
          ).as(Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))
      }
  }

  private def policyRefused(profile: ClusterProfile): F[Connectivity] =
    safeLog(
      logger.warn(Map("cluster.id" -> profile.id.value))(
        "connectivity probe refused by URL policy"
      )
    ).as(Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))

  private def withBulkhead[A](effect: F[A]): F[A] =
    bulkhead.fold(effect)(_.permit.use(_ => effect))

  private def checkResolvedPolicy(profile: ClusterProfile): F[UrlBootstrapPolicy.PolicyVerdict] =
    UrlBootstrapPolicy.checkResolved(profile.bootstrap, urlPolicy, resolve)

  private def refused(
      profile: ClusterProfile,
      bound: FiniteDuration,
      error: KuiError
  ): F[Connectivity] =
    safeLog(
      logger.info(s"cluster ${profile.id.value} is not reachable: ${error.code.wire}")
    ).as(ConnectivityProbeAdapter.verdictOf(error, bound))
}

object ConnectivityProbeAdapter {

  /** Default concurrency cap on simultaneous admin-client connection probes, preventing unbounded Kafka I/O
    * thread creation when multiple probes target blackhole addresses.
    */
  val DefaultMaxConcurrentProbes: Int = 8

  /** Builds a bulkhead- and URL-policy-enforced probe adapter for production wiring. */
  def resource[F[_]: Async](
      admin: Resource[F, adm.ClusterAdmin[F]],
      logger: StructuredLogger[F],
      maxConcurrentProbes: Int = DefaultMaxConcurrentProbes,
      urlPolicy: UrlPolicy = UrlPolicy.Strict
  ): Resource[F, ConnectivityProbeAdapter[F]] =
    resourceWithResolver[F](admin, logger, maxConcurrentProbes, urlPolicy, InetAddress.getAllByName)

  private[infrastructure] def resourceWithResolver[F[_]: Async](
      admin: Resource[F, adm.ClusterAdmin[F]],
      logger: StructuredLogger[F],
      maxConcurrentProbes: Int,
      urlPolicy: UrlPolicy,
      resolve: String => Array[InetAddress]
  ): Resource[F, ConnectivityProbeAdapter[F]] =
    resourceWithEffectResolver[F](
      admin,
      logger,
      maxConcurrentProbes,
      urlPolicy,
      host => Async[F].interruptible(resolve(host))
    )

  private[infrastructure] def resourceWithEffectResolver[F[_]: Async](
      admin: Resource[F, adm.ClusterAdmin[F]],
      logger: StructuredLogger[F],
      maxConcurrentProbes: Int,
      urlPolicy: UrlPolicy,
      resolve: String => F[Array[InetAddress]]
  ): Resource[F, ConnectivityProbeAdapter[F]] = {
    require(maxConcurrentProbes > 0, "maxConcurrentProbes must be positive")
    Resource.eval(Semaphore[F](maxConcurrentProbes.toLong)).map { semaphore =>
      new ConnectivityProbeAdapter[F](admin, logger, Some(semaphore), urlPolicy, resolve)
    }
  }

  private[infrastructure] def passesSyntacticPolicy(
      profile: ClusterProfile,
      urlPolicy: UrlPolicy
  ): Boolean =
    UrlBootstrapPolicy.passesSyntacticPolicy(profile.bootstrap, urlPolicy)

  /** Clamps admin timeouts to the probe deadline and, when DNS resolution ran under a restrictive
    * [[UrlPolicy]] and TLS hostname verification is disabled (`Plaintext`, `SaslPlaintext`, or TLS with
    * `verifyHostname = false`), rewrites each bootstrap host to its validated numeric IP literal so Kafka's
    * `AdminClient` never performs a second DNS lookup (closing the DNS-rebinding TOCTOU window).
    *
    * Residual limitation: when TLS hostname verification is enabled (`verifyHostname = true`), the original
    * hostname must be kept so TLS SNI and X.509 SAN/CN verification succeed; Kafka's `AdminClient` does not
    * expose a custom DNS resolver hook that pins the socket address while preserving SNI.
    */
  private[infrastructure] def clampedConnection(
      profile: ClusterProfile,
      bound: FiniteDuration,
      resolved: Map[String, InetAddress] = Map.empty
  ): ClusterConnection = {
    val connection = ClusterProfileConnection.of(profile)
    val clampedAdmin = connection.admin.copy(
      requestTimeout = connection.admin.requestTimeout.min(bound),
      apiTimeout = connection.admin.apiTimeout.min(bound)
    )
    val bootstrap =
      if resolved.isEmpty || connection.security.tlsConfig.exists(_.verifyHostname) then
        connection.bootstrapServers
      else pinBootstrapServers(connection.bootstrapServers, resolved)
    connection.copy(bootstrapServers = bootstrap, admin = clampedAdmin)
  }

  private def pinBootstrapServers(
      bootstrap: BootstrapServers,
      resolved: Map[String, InetAddress]
  ): BootstrapServers = {
    val rewritten = bootstrap.hosts.map { entry =>
      val separator = entry.lastIndexOf(':')
      if separator <= 0 then entry
      else {
        val port = entry.substring(separator + 1)
        val hostKey = hostOf(entry).toLowerCase(Locale.ROOT)
        resolved.get(hostKey) match {
          case Some(address) => s"${UrlBootstrapPolicy.formatPinnedHost(address)}:$port"
          case None => entry
        }
      }
    }
    BootstrapServers.fromList(rewritten.distinct).getOrElse(bootstrap)
  }

  private[infrastructure] def rawHostOf(entry: String): String =
    UrlBootstrapPolicy.rawHostOf(entry)

  private[infrastructure] def hostOf(entry: String): String =
    UrlBootstrapPolicy.hostOf(entry)

  /** The probe's own bound, and the reason it is not the admin client's.
    *
    * `AdminTuning` has no probe-specific field yet; CFGOP-002 owns that configuration key and this module
    * must not add one. Until it exists the bound is the smaller of the cluster's own request timeout and five
    * seconds, so that a cluster deliberately configured to answer quickly is not slowed down to five seconds
    * and a cluster configured with a long timeout does not lend it to the probe.
    */
  val DefaultProbeTimeout: FiniteDuration = 5.seconds

  def timeoutFor(profile: ClusterProfile): FiniteDuration =
    profile.admin.requestTimeout.min(DefaultProbeTimeout)

  // The fixed sentences. `detail` is display text: a raw Kafka message can carry the bootstrap string and,
  // on some SASL paths, the principal, so nothing derived from an exception is ever interpolated here. The
  // only substitution in the whole set is the probe's own bound, which is KUI's number and not the
  // cluster's.
  val CouldNotConnect: String = "KUI could not open a connection to this cluster"
  val CredentialsRejected: String = "the cluster rejected KUI's credentials"
  val NotAuthorized: String = "the cluster accepted KUI but refused the request"

  def timedOutDetail(bound: FiniteDuration): String =
    s"the cluster did not answer within ${bound.toSeconds} seconds"

  /** The classification, derived from the `KuiError` the admin port already produced.
    *
    * The Kafka exception hierarchy is examined in exactly one place in KUI — `KafkaErrorMapper` — and this is
    * not it. Keeping the judgement here on the error *code* is what stops a second, drifting copy of that
    * table from existing.
    */
  def verdictOf(error: KuiError, bound: FiniteDuration): Connectivity = error.code match {
    case ErrorCode.UpstreamAuth => Connectivity.AuthenticationFailed(CredentialsRejected)
    case ErrorCode.Timeout => Connectivity.Unreachable(timedOutDetail(bound))
    // A cluster that answered and refused the request is reachable. Reporting it as unreachable would send
    // an operator to the network when the answer is an ACL, and would grey out a row that is working.
    case ErrorCode.Forbidden => Connectivity.AuthenticationFailed(NotAuthorized)
    case _ => Connectivity.Unreachable(CouldNotConnect)
  }

  private def timedOut(bound: FiniteDuration): KuiError =
    kui.kernel.error.InfrastructureError.Timeout("describeCluster", bound.toMillis)
}
