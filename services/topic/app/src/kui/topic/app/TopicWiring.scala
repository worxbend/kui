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
import sttp.model.Uri
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cache.CacheMetrics
import kui.cluster.client.{
  ClusterProfiles as ClientClusterProfiles,
  ClusterProfilesConfig,
  HttpClusterProfiles
}
import kui.config.{ClusterConfig, HttpTlsConfig, KuiConfig, StreamingConfig, TopicsConfig, UrlPolicy}
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.upstream.HttpTls
import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.{ClusterId, Secret, ServiceId, UserName}
import kui.observability.Telemetry
import kui.observability.audit.LoggingAuditSink
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.topic.api.{TopicApi, TopicListDefaults}
import kui.topic.application.{
  MutationGuard,
  TopicAdminUseCase,
  TopicCapabilityUseCase,
  TopicConfigUseCase,
  TopicDetailUseCase,
  TopicPlanToken,
  TopicSnapshots
}
import kui.topic.domain.{ClockPort, ClusterProfiles, ClusterRef, TopicAdmin, TopicWriter}
import kui.topic.infrastructure.{
  ClusterProfileAdapter,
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
  * screen renders, and the cluster's snapshot reports itself `Unavailable` with the reason.
  */
object TopicWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = "kui.topic"

  /** Builds [[TopicListDefaults]] from the `kui.topics.*` configuration section. */
  def listDefaultsOf(topics: TopicsConfig): TopicListDefaults =
    TopicListDefaults(
      defaultSearchMode = topics.defaultSearchMode,
      defaultPageSize = topics.defaultPageSize,
      maxPageSize = topics.maxPageSize
    )

  /** Standalone production entry point: resolves `KUI_ALLOW_PRIVATE_UPSTREAMS` lazily inside `F` and
    * delegates to the explicit-[[UrlPolicy]] overload.
    */
  def standalone[F[_]: {Async, Parallel, Files}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, TopicServer[F]] =
    Resource
      .eval(Async[F].delay(UrlPolicy.fromEnv(sys.env)))
      .flatMap(policy => standalone[F](config, telemetry, principals, logger, policy))

  /** Standalone composition root: when `kui.clusterProfiles.url` (or `kui.gateway.services.cluster.url`) is
    * configured, acquires [[HttpClusterProfiles]] over [[HttpTls]] and delegates to [[fromProfiles]] so
    * runtime cluster additions, removals, connection updates, and `readOnly` toggles propagate live;
    * otherwise logs a startup notice and falls back to static [[make]].
    */
  def standalone[F[_]: {Async, Parallel, Files}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy
  ): Resource[F, TopicServer[F]] = {
    val configured = config.clusterProfiles
    val targetUrl =
      configured.map(_.url).orElse(config.gateway.services.get(ServiceId.unsafe("cluster")).map(_.url))
    val listDefaults = listDefaultsOf(config.topics)

    targetUrl match {
      case Some(target) =>
        val settings = configured.fold(ClusterProfilesConfig.default)(value =>
          ClusterProfilesConfig(
            value.pollInterval,
            value.requestTimeout,
            value.reconnectBackoff,
            value.maxReconnectBackoff
          )
        )
        for {
          uri <- Resource.eval(
            Async[F].fromEither(
              Uri
                .parse(target.value)
                .leftMap(problem => new IllegalArgumentException(s"invalid cluster profiles URL: $problem"))
            )
          )
          _ <- Resource.eval(
            logger.info("topic: using live cluster profiles from the cluster service")
          )
          backend <- HttpTls.resource[F](HttpTlsConfig.Default, policy)
          profiles <- HttpClusterProfiles.resource[F](
            uri,
            backend,
            principals,
            UserName.unsafe(TopicApi.ServiceName),
            settings,
            telemetry,
            logger
          )
          server <- fromProfiles[F](
            profiles,
            config.rbac,
            config.topics.refreshInterval,
            config.topics.internalPrefix,
            config.streaming.cursorKey,
            telemetry,
            principals,
            logger,
            scrapeTimeout = Some(config.topics.scrapeTimeout),
            listDefaults = listDefaults
          )
        } yield server

      case None =>
        Resource.eval(
          logger.info(
            "topic: neither kui.clusterProfiles.url nor kui.gateway.services.cluster.url is configured; " +
              "falling back to static kui.clusters[]"
          )
        ) *>
          make[F](
            config.clusters,
            config.rbac,
            config.topics.refreshInterval,
            config.topics.internalPrefix,
            config.streaming.cursorKey,
            telemetry,
            principals,
            logger,
            Some(config.topics.scrapeTimeout),
            listDefaults
          )
    }
  }

  /** Dynamic composition root backed by `services/cluster/client`'s live `ClusterProfiles` (ADR-046).
    *
    * Observes runtime cluster additions, removals, connection updates, and `readOnly` toggles across
    * snapshots, pooled Kafka admin clients, mutation guards, capabilities, and RBAC checks.
    */
  def fromProfiles[F[_]: {Async, Parallel, Files}](
      profiles: ClientClusterProfiles[F],
      rbac: RbacPolicy,
      scrapeInterval: FiniteDuration,
      internalPrefix: String,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration] = None,
      listDefaults: TopicListDefaults = TopicListDefaults.Default
  ): Resource[F, TopicServer[F]] = {
    val domainProfiles = ClusterProfileAdapter.adapt[F](profiles)
    val connectionLookup = ClusterProfileAdapter.connectionLookup[F](profiles)

    wire[F](
      profiles = domainProfiles,
      flags = liveProfileFlags[F](profiles),
      adminOf = pool => KafkaTopicAdmin.fromLookup[F](pool, connectionLookup, internalPrefix, logger),
      writerOf = pool => KafkaTopicWriter.fromLookup[F](pool, connectionLookup, logger),
      snapshotsOf = (pool, admin, cacheMetrics) =>
        LiveTopicSnapshots.resourceFromProfiles[F](
          profiles,
          admin,
          scrapeInterval,
          cacheMetrics,
          logger,
          scrapeTimeout = scrapeTimeout,
          onScrapeTimeout = pool.invalidate,
          onConnectionEvict = pool.evict
        ),
      rbac = rbac,
      cursorKey = cursorKey,
      telemetry = telemetry,
      principals = principals,
      logger = logger,
      listDefaults = listDefaults
    )
  }

  /** Builds everything except the listener from a static startup cluster list. */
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

  /** [[make]] with explicit server-side topic list defaults (`kui.topics.*`). */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      rbac: RbacPolicy,
      scrapeInterval: FiniteDuration,
      internalPrefix: String,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration],
      listDefaults: TopicListDefaults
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
      Async[F].pure[ClusterId => Option[Boolean]](StaticOnly),
      scrapeTimeout,
      listDefaults
    )

  /** [[make]], with each cluster's `readOnly` read from a live source on every decision. */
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
    makeWithLiveReadOnly[F](
      clusters,
      rbac,
      scrapeInterval,
      internalPrefix,
      cursorKey,
      telemetry,
      principals,
      logger,
      readOnlyOf,
      scrapeTimeout,
      TopicListDefaults.Default
    )

  /** [[makeWithLiveReadOnly]] with explicit server-side topic list defaults (`kui.topics.*`). */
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
      scrapeTimeout: Option[FiniteDuration],
      listDefaults: TopicListDefaults
  ): Resource[F, TopicServer[F]] =
    Resource.eval(ConfiguredClusterProfiles.of[F](clusters)).flatMap { configured =>
      val profiles = liveReadOnlyProfiles[F](configured, readOnlyOf)
      val staticReadOnly = clusters.reverseIterator.map(cluster => cluster.id -> cluster.readOnly).toMap
      wire[F](
        profiles = profiles,
        flags = staticOverlayFlags[F](staticReadOnly, readOnlyOf),
        adminOf = pool => new KafkaTopicAdmin[F](pool, configured.connectionFor, internalPrefix, logger),
        writerOf = pool => new KafkaTopicWriter[F](pool, configured.connectionFor, logger),
        snapshotsOf = (pool, admin, cacheMetrics) =>
          LiveTopicSnapshots.resourceWithTimeoutHook[F](
            configured.ids,
            admin,
            scrapeInterval,
            cacheMetrics,
            logger,
            scrapeTimeout,
            onScrapeTimeout = pool.invalidate
          ),
        rbac = rbac,
        cursorKey = cursorKey,
        telemetry = telemetry,
        principals = principals,
        logger = logger,
        listDefaults = listDefaults
      )
    }

  private def wire[F[_]: {Async, Parallel, Files}](
      profiles: ClusterProfiles[F],
      flags: F[ClusterId => ClusterFlags],
      adminOf: AdminClientPool[F] => TopicAdmin[F],
      writerOf: AdminClientPool[F] => TopicWriter[F],
      snapshotsOf: (AdminClientPool[F], TopicAdmin[F], CacheMetrics[F]) => Resource[F, TopicSnapshots[F]],
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      listDefaults: TopicListDefaults
  ): Resource[F, TopicServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      interceptors <- Resource.eval(TopicApi.interceptors[F](telemetry, rejections, logger))
      adminMetrics <- Resource.eval(AdminMetrics.otel[F](telemetry))
      pool <- AdminClientPool.resource[F](adminMetrics, Some(logger))
      admin = adminOf(pool)
      writer = writerOf(pool)
      cacheMetrics <- Resource.eval(CacheMetrics.otel4s[F](meter))
      snapshots <- snapshotsOf(pool, admin, cacheMetrics)
      detail = TopicDetailUseCase.make[F](admin, snapshots)
      config = TopicConfigUseCase.make[F](admin)
      key <- Resource.eval(signingKey[F](cursorKey, logger))
      tokens <- Resource.eval(TopicPlanToken.checked[F](key))
      audit = LoggingAuditSink.make[F](logger)
      guard = MutationGuard.make[F](profiles, snapshots, audit, logger)
      topicAdmin = TopicAdminUseCase.make[F](admin, writer, profiles, guard, tokens, logger)
      capabilities = TopicCapabilityUseCase.make[F](profiles, snapshots)
      readiness = List.empty[ReadinessCheck[F]]
      permissions = RbacGuard.live[F](rbac, flags, logger)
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
          permissions,
          listDefaults
        ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = TopicApi.capabilityDocument[F](capabilities, logger)
    )

  /** The lookup [[make]] passes: no live opinion about any cluster, so every flag is the static one. */
  private val StaticOnly: ClusterId => Option[Boolean] = _ => None

  /** The topic domain's profile port, with each cluster's `readOnly` overlaid from `readOnlyOf`. */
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

  /** The service guard's flags, from the same port the `MutationGuard` reads. */
  private[app] def flagsOf[F[_]: Functor](profiles: ClusterProfiles[F]): F[ClusterId => ClusterFlags] =
    profiles.all.map(refs =>
      (cluster: ClusterId) => ClusterFlags(refs.find(_.id == cluster).exists(_.readOnly))
    )

  /** O(1) cluster-flag lookup directly over live `ClientClusterProfiles` without building or sorting a list
    * per request.
    */
  private[app] def liveProfileFlags[F[_]: Functor](
      profiles: ClientClusterProfiles[F]
  ): F[ClusterId => ClusterFlags] =
    profiles.all.map(current => (cluster: ClusterId) => ClusterFlags(current.get(cluster).exists(_.readOnly)))

  /** O(1) cluster-flag lookup combining precomputed static `readOnly` flags with a live overlay; clusters not
    * present in `staticReadOnly` remain writable so the use case answers `KUI-CLUSTER-NOT-FOUND`.
    */
  private[app] def staticOverlayFlags[F[_]: Functor](
      staticReadOnly: Map[ClusterId, Boolean],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): F[ClusterId => ClusterFlags] =
    readOnlyOf.map { lookup => (cluster: ClusterId) =>
      staticReadOnly.get(cluster) match {
        case None => ClusterFlags.Writable
        case Some(staticFlag) => ClusterFlags(lookup(cluster).getOrElse(staticFlag))
      }
    }

  /** The key plan tokens are signed with: the configured one, or a fresh one for this process. */
  private[app] def signingKey[F[_]: Async](
      configured: Option[Secret[String]],
      logger: StructuredLogger[F]
  ): F[Secret[Array[Byte]]] =
    configured match {
      case Some(secret) =>
        val bytes = secret.value.getBytes(StandardCharsets.UTF_8)
        if bytes.length < StreamingConfig.MinCursorKeyBytes then
          Async[F].raiseError(
            new IllegalArgumentException(
              s"kui.streaming.cursorKey must be at least ${StreamingConfig.MinCursorKeyBytes} bytes"
            )
          )
        else
          Async[F]
            .pure(Secret(bytes))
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
