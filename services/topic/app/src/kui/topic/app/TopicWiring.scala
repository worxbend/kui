package kui.topic.app

import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Clock, Resource}
import cats.syntax.all.*
import cats.{Functor, Monad, Parallel}
import fs2.io.file.Files
import org.typelevel.log4cats.StructuredLogger
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cache.CacheMetrics
import kui.config.ClusterConfig
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.{ClusterId, Secret}
import kui.observability.Telemetry
import kui.observability.audit.LoggingAuditSink
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.topic.api.{TopicApi, TopicErrors}
import kui.topic.application.{
  MutationGuard,
  TopicAdminUseCase,
  TopicCapabilityUseCase,
  TopicConfigUseCase,
  TopicDetailUseCase,
  TopicPlanToken
}
import kui.topic.domain.{ClockPort, ClusterProfiles, ClusterRef}
import kui.topic.infrastructure.{
  ConfiguredClusterProfiles,
  KafkaTopicAdmin,
  KafkaTopicWriter,
  LiveTopicSnapshots
}

/** Everything the topic service needs in order to be served, with no listener started.
  *
  * The same shape as `ClusterWiring` and for the same reason (ADR-010): stopping one step short of a running
  * server is what lets the all-in-one deployment take these routes, add every other service's, and start one
  * listener over the lot.
  */
final case class TopicServer[F[_]](
    routes: List[ServerEndpoint[Any, F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The topic service's composition root.
  *
  * ==What it contacts, and when==
  *
  * It opens no Kafka connection while it is being built. `AdminClientPool` creates a client on first use, and
  * the first use is the first background scrape, which starts inside the returned `Resource` and runs on its
  * own fiber. So a broker that is down delays nothing and fails nothing here: the service starts, the topics
  * screen renders, and the cluster's snapshot reports itself `Unavailable` with the reason. That is the whole
  * design position of the product, and it would be lost if this method waited for a scrape.
  */
object TopicWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = "kui.topic"

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`. In the all-in-one deployment this is the same list the
    *   cluster service was given, read once from the same file — see [[ConfiguredClusterProfiles]] for why
    *   this shape does not go through the HTTP profile client.
    * @param rbac
    *   the deployment's roles. This service re-runs the same decision the gateway already took, from the
    *   principal the gateway signed, because the gateway is a door and not a wall: anything that can reach
    *   this port could otherwise call it with no permissions at all.
    * @param scrapeInterval
    *   how often each cluster's topic list is refreshed in the background. There is no TTL: a snapshot older
    *   than this is shown and marked stale, never withheld.
    * @param internalPrefix
    *   `kui.topics.internalPrefix`, passed to the adapter, which is the only place that also holds Kafka's
    *   own `isInternal` flag. A topic is internal when either says so.
    */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      rbac: RbacPolicy,
      scrapeInterval: FiniteDuration,
      internalPrefix: String,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration] = None
  ): Resource[F, TopicServer[F]] =
    makeWithLiveReadOnly[F](
      clusters,
      rbac,
      scrapeInterval,
      internalPrefix,
      cursorKey,
      telemetry,
      principals,
      logger,
      readOnlyOf = Async[F].pure[ClusterId => Option[Boolean]](StaticOnly),
      scrapeTimeout = scrapeTimeout
    )

  /** [[make]], with each cluster's `readOnly` read from a live source on every decision.
    *
    * ==Why this exists==
    *
    * The cluster registry can override a static profile's `readOnly` at run time, and in the all-in-one
    * deployment the consumer, metrics and alerts services follow that feed. This one used to freeze the flag
    * at start-up, in two places — the `MutationGuard`'s profile port and this service's own `RbacGuard` — so
    * a cluster an operator had just marked read-only still accepted topic create, alter, increase-partitions
    * and delete while the consumer service next to it was already refusing offset resets.
    *
    * Both now read one source: the domain's `ClusterProfiles` port, decorated so that a cluster's `readOnly`
    * is `readOnlyOf`'s answer when it has one and the static `kui.clusters[]` entry's when it does not. The
    * guard's flags are derived from that same decorated port, so the two checks cannot disagree about a
    * cluster.
    *
    * ==What it does not change==
    *
    * Only `readOnly`. Which clusters this service scrapes, and how it connects to them, are still the static
    * list's: a connection override or a cluster that exists only in the store is not followed here.
    *
    * @param readOnlyOf
    *   the live answer, read once per decision. `None` for a cluster means "no opinion", which keeps the
    *   static flag, so a live source that has not loaded yet changes nothing. [[make]] passes a lookup that
    *   never has an opinion.
    */
  def makeWithLiveReadOnly[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      rbac: RbacPolicy,
      scrapeInterval: FiniteDuration,
      internalPrefix: String,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      readOnlyOf: F[ClusterId => Option[Boolean]],
      scrapeTimeout: Option[FiniteDuration] = None
  ): Resource[F, TopicServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      interceptors <- Resource.eval(TopicApi.interceptors[F](telemetry, rejections, logger))
      configured <- Resource.eval(ConfiguredClusterProfiles.of[F](clusters))
      // The port every use case and both guards read. Connection material and the scrape list stay on the
      // configured instance, because only `readOnly` follows the live source.
      profiles = liveReadOnlyProfiles[F](configured, readOnlyOf)
      adminMetrics <- Resource.eval(AdminMetrics.otel[F](telemetry))
      pool <- AdminClientPool.resource[F](adminMetrics, Some(logger))
      admin = new KafkaTopicAdmin[F](pool, configured.connectionFor, internalPrefix, logger)
      writer = new KafkaTopicWriter[F](pool, configured.connectionFor, logger)
      cacheMetrics <- Resource.eval(CacheMetrics.otel4s[F](meter))
      snapshots <- LiveTopicSnapshots.resourceWithTimeoutHook[F](
        configured.ids,
        admin,
        scrapeInterval,
        cacheMetrics,
        logger,
        scrapeTimeout,
        onScrapeTimeout = cluster => pool.invalidate(cluster).attempt.void
      )
      detail = TopicDetailUseCase.make[F](admin, snapshots)
      config = TopicConfigUseCase.make[F](admin)

      // The plan-signing key (ADR-045), which is ADR-026's streaming cursor key: one secret, one
      // rotation procedure, and this service's use kept apart from the consumer service's by the
      // operation name inside the payload.
      //
      // Configured, because a plan token that only the replica that minted it can verify is a
      // confirmation dialog that fails at the last step behind a load balancer, and a key regenerated
      // on restart is a plan an operator has to compose twice. It falls back to a fresh random rather
      // than refusing to start: one process with no replicas — the quickstart, a laptop — needs no
      // shared secret, and demanding one there would be a worse first five minutes for nothing gained.
      key <- Resource.eval(signingKey[F](cursorKey, logger))
      tokens = TopicPlanToken.make[F](key)
      audit = LoggingAuditSink.make[F](logger)
      // Who did it is not wired here. It is a parameter of every `guard` call, threaded from the
      // principal the gateway signed and the route verified (ADR-020), so an audit record names the
      // person who made the request rather than a constant this file chose.
      guard = MutationGuard.make[F](profiles, snapshots, audit, logger, TopicErrors.toKui)
      topicAdmin = TopicAdminUseCase
        .make[F](admin, writer, profiles, guard, tokens, logger, TopicErrors.toKui)
      capabilities = TopicCapabilityUseCase.make[F](profiles, snapshots)
      // Readiness is deliberately empty. "Can this service answer" is true as soon as it is wired: it
      // serves snapshots, and a snapshot that has not been taken yet is a state the screen renders
      // rather than an outage. A readiness check that waited for the first scrape would take the topic
      // service out of rotation whenever a broker was slow to answer, which is exactly the coupling the
      // snapshot exists to break.
      readiness = List.empty[ReadinessCheck[F]]

      // The permission check this service runs for itself, over the same declaration on the same
      // endpoints the gateway read. Read-only comes from the very port the `MutationGuard` reads, so a
      // read-only cluster is refused here whether or not the request came through the gateway, and the
      // moment the live source says so rather than after a restart.
      permissions = RbacGuard.live[F](rbac, flagsOf[F](profiles), logger)
    } yield TopicServer(
      routes = TopicApi
        .routes[F](
          snapshots,
          detail,
          config,
          topicAdmin,
          capabilities,
          readiness,
          principals,
          rejections,
          logger,
          permissions
        ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = TopicApi.capabilityDocument[F](capabilities, logger)
    )

  /** The lookup [[make]] passes: no live opinion about any cluster, so every flag is the static one. */
  private val StaticOnly: ClusterId => Option[Boolean] = _ => None

  /** The topic domain's profile port, with each cluster's `readOnly` overlaid from `readOnlyOf`.
    *
    * `readOnlyOf` is read once per call and only overrides a cluster the underlying port already knows: it
    * never adds a cluster, never removes one and never changes a name, so the set of clusters a screen shows
    * and the order they are shown in stay the static list's. A `None` answer keeps the static flag.
    *
    * `private[app]` so that `TopicWiringSuite` can drive the `MutationGuard` over it without a broker.
    */
  private[app] def liveReadOnlyProfiles[F[_]: Monad](
      underlying: ClusterProfiles[F],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): ClusterProfiles[F] =
    new ClusterProfiles[F] {
      private def overlay(lookup: ClusterId => Option[Boolean])(ref: ClusterRef): ClusterRef =
        lookup(ref.id).fold(ref)(readOnly => ref.copy(readOnly = readOnly))

      def all: F[List[ClusterRef]] =
        underlying.all.flatMap(refs => readOnlyOf.map(lookup => refs.map(overlay(lookup))))

      def get(id: ClusterId): F[Option[ClusterRef]] =
        underlying.get(id).flatMap(ref => readOnlyOf.map(lookup => ref.map(overlay(lookup))))

      def onChange(handler: Set[ClusterId] => F[Unit]): F[F[Unit]] = underlying.onChange(handler)
    }

  /** The service guard's flags, from the same port the `MutationGuard` reads.
    *
    * A cluster the port does not hold is writable here, exactly as it was when this read the static list: the
    * use case answers `KUI-CLUSTER-NOT-FOUND` for it, and refusing it here would turn that 404 into a 403.
    */
  private[app] def flagsOf[F[_]: Functor](profiles: ClusterProfiles[F]): F[ClusterId => ClusterFlags] =
    profiles.all.map(refs =>
      (cluster: ClusterId) => ClusterFlags(refs.find(_.id == cluster).exists(_.readOnly))
    )

  /** The key plan tokens are signed with: the configured one, or a fresh one for this process.
    *
    * The fallback is logged loudly rather than being silent, because its consequence is invisible until a
    * second replica exists: a plan minted by one process is refused by the other, and the operator sees a
    * confirmation that will not confirm.
    *
    * `private[app]` so that `TopicWiringSuite` can assert both branches and the line each writes. Reaching
    * them through `make` would need a broker; this module had no test source at all until then.
    */
  private[app] def signingKey[F[_]: Async](
      configured: Option[Secret[String]],
      logger: StructuredLogger[F]
  ): F[Secret[Array[Byte]]] =
    configured match {
      case Some(secret) =>
        Async[F]
          .pure(Secret(secret.value.getBytes(StandardCharsets.UTF_8)))
          .flatTap(_ => logger.info("plan tokens are signed with the configured kui.streaming.cursorKey"))
      case None =>
        Async[F]
          .blocking(Secret(randomKey()))
          .flatTap(_ =>
            logger.info(
              "no kui.streaming.cursorKey is configured; plan tokens are signed with a key generated for " +
                "this process. A restart invalidates an open confirmation, and a second replica rejects " +
                "this one's tokens. Configure the key before running more than one."
            )
          )
    }

  /** 256 bits from the platform's CSPRNG. */
  private def randomKey(): Array[Byte] = {
    val bytes = new Array[Byte](32)
    new SecureRandom().nextBytes(bytes)
    bytes
  }

  /** The domain's clock port, over the effect's own clock. */
  def clock[F[_]: Clock]: ClockPort[F] = new ClockPort[F] {
    def now: F[Instant] = Clock[F].realTimeInstant
  }
}
