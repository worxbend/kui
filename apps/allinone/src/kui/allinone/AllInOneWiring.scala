package kui.allinone

import java.time.Instant

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import cats.{FlatMap, Functor, Monad, Parallel}
import fs2.io.file.Files
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.alerts.api.AlertsApi
import kui.alerts.app.AlertsWiring
import kui.cluster.api.ClusterApi
import kui.cluster.app.{ClusterServiceConfig, ClusterWiring}
import kui.cluster.client.ClusterProfiles
import kui.config.{
  AlertsConfig,
  AuthConfig,
  ClusterConfig,
  ConsumersConfig,
  KuiConfig,
  LiveClusterState,
  MetricsConfig,
  StoreConfig,
  StreamingConfig,
  TopicsConfig,
  UrlPolicy
}
import kui.connect.api.ConnectApi
import kui.connect.app.ConnectWiring
import kui.consumer.api.ConsumerApi
import kui.consumer.app.ConsumerWiring
import kui.gateway.api.InfoRoutes
import kui.gateway.app.{GatewayServer, GatewayWiring}
import kui.gateway.application.client.{ServiceClient, ServiceClients}
import kui.identity.api.IdentityApi
import kui.identity.app.IdentityWiring
import kui.kernel.{ClusterId, ServiceId}
import kui.ksql.api.KsqlApi
import kui.ksql.app.KsqlWiring
import kui.message.api.MessageApi
import kui.message.app.MessageWiring
import kui.metrics.api.MetricsApi
import kui.metrics.app.MetricsWiring
import kui.observability.Telemetry
import kui.schema.api.SchemaApi
import kui.schema.app.SchemaWiring
import kui.security.PrincipalCodec
import kui.security.masking.MaskingRule
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.topic.api.TopicApi
import kui.topic.app.TopicWiring

/** The all-in-one deployment's composition root (ADR-005, ADR-010).
  *
  * One process, one `IO` runtime, one otel4s provider, one Netty listener, and every KUI service inside it.
  * It is the shape a laptop and a small installation run, and it exists so that "what works locally works in
  * production" is a fact about the code rather than a hope: the gateway's own composition root is reused
  * whole, and the only thing that differs is where a service call lands.
  *
  * ==The wiring order, because it is easy to get wrong==
  *
  * {{{
  * telemetry ──▶ logger ──▶ config ──▶ PrincipalCodec.unsigned
  *                                          │
  *                                          ├──▶ ClusterWiring.make ──▶ InProcessServiceClient ──┐
  *                                          │                                                    │
  *                                          └────────────────────────────────────────────────────┤
  *                                                                                               ▼
  *                                                                                       ServiceClients
  *                                                                                               │
  *                                                                                               ▼
  *                                                             GatewayWiring.over (registry, poller,
  *                                                             circuit feed, proxy routes, documentation)
  *                                                                                               │
  *                                                                                               ▼
  *                                                                                     one Netty listener
  * }}}
  *
  * Two orderings in there are load bearing. The codec is built before any service, because both the caller
  * and the callee must hold the *same* one — a service handed a second instance would be verifying tokens
  * against claims it agreed with only by coincidence. And every service is wired before the gateway, because
  * the gateway's readiness poller starts polling as soon as it is constructed, and it can only poll something
  * that already exists.
  *
  * ==What this file does not do==
  *
  * It starts no listener, exactly like the two composition roots it composes. `AllInOne` binds the port. That
  * is what lets a suite start the whole product, ask it questions and stop it again in milliseconds, without
  * a socket and without a port to collide over — which is why `AllInOneWiringSuite` can afford to do it three
  * times in a row.
  */
object AllInOneWiring {

  /** The exact sentence ADR-005 requires when a configuration carries signing keys this shape will not use.
    *
    * It names the key so it can be searched for, and it says what to do about it, because the operator most
    * likely to see it is one who pointed the all-in-one image at the Compose configuration file — where those
    * keys are genuinely needed by the *other* deployment shape and genuinely useless here.
    */
  val IgnoredPrincipalKeys: String =
    "kui.gateway.principalKeys is ignored in all-in-one mode (in-process principal). Nothing is " +
      "signed because nothing leaves this process; the keys matter only when the gateway and the " +
      "services run as separate containers. Remove them, or run the distributed deployment."

  /** The same, for upstream addresses. A separate sentence rather than one combined warning, because the two
    * keys are set for different reasons and an operator may well have exactly one of them.
    */
  val IgnoredServiceUrls: String =
    "kui.gateway.services is ignored in all-in-one mode. Every service runs inside this process and is " +
      "called in memory, so no address is dialled and no container has to be reachable. Remove the " +
      "section, or run the distributed deployment."

  /** The same, for the remote cluster-profile client endpoint. */
  val IgnoredClusterProfiles: String =
    "kui.clusterProfiles is ignored in all-in-one mode. Every service reads cluster profiles in memory " +
      "from the in-process cluster service, so no remote profile endpoint is dialled. Remove the section, " +
      "or run the distributed deployment."

  /** Builds the whole product, with no listener started.
    *
    * @param config
    *   the one loaded configuration, narrowed to what this shape reads
    * @param telemetry
    *   the single otel4s provider. One provider and not one per service, so a browser request produces one
    *   trace containing the gateway's span and the service's span in the same tree — the shape a developer
    *   will also see in production, learned here without Docker.
    * @param logger
    *   the process logger. `service.name` stays distinct per service on the log lines the services themselves
    *   write, so filtering by service works identically in both deployment shapes.
    */
  def resource[F[_]: {Async, Parallel, Files}](
      config: AllInOneConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, GatewayServer[F]] =
    resource[F](config, telemetry, logger, urlPolicy = None)

  /** [[resource]] accepting an explicit outbound [[UrlPolicy]] instead of reading global `sys.env`.
    *
    * Wires live `readOnly` cluster flags from the in-process `ClusterProfiles` subscription into both
    * `GatewayWiring.over` and every static-list service (`topic`, `message`, `schema`, `connect`, `ksql`),
    * while threading the resolved `UrlPolicy` to every outbound-calling service including `ClusterWiring`
    * (connectivity probe) and `MessageWiring` (Schema Registry client).
    */
  def resource[F[_]: {Async, Parallel, Files}](
      config: AllInOneConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      urlPolicy: Option[UrlPolicy]
  ): Resource[F, GatewayServer[F]] =
    for {
      _ <- Resource.eval(warnAboutIgnoredKeys[F](logger, config))
      _ <- Resource.eval(warnAboutRiskyMaskingPatterns[F](logger, config))
      principals <- Resource.eval(inProcessPrincipals[F](logger))
      policy <- resolveUrlPolicy[F](urlPolicy)
      // The cluster service's own configuration, taken from the same loaded file this process read.
      // Until this line existed the all-in-one handed the service `ClusterServiceConfig.Default`, so
      // `kui.clusters[]` and `kui.store.*` were silently dropped: the quickstart's configuration named a
      // broker, the startup log said "resolved 0 configured cluster(s)", and the dashboard was empty.
      wired <- wireServicesWithProfiles[F](
        config.clusterView(policy),
        config,
        policy,
        telemetry,
        principals,
        logger
      )
      gateway <- GatewayWiring.over[F](
        config.gatewayView,
        telemetry,
        logger,
        Resource.pure[F, ServiceClients[F]](wired.clients),
        clusterFlagsFor = Some(liveClusterFlags[F](config.clusters, wired.profiles))
      )
    } yield gateway

  /** The one codec every in-process service and the gateway share, announced as it is acquired.
    *
    * Unsigned, because in this shape a token never leaves the JVM: the "network" between the gateway and a
    * service is a function call. It is still announced, through the process's own structured logger rather
    * than a bare write to standard error as the codec is built — so the line is in the configured format,
    * reaches the configured sink, and is written when the process actually starts rather than whenever the
    * wiring happens to be described.
    */
  private[allinone] def inProcessPrincipals[F[_]: Async](logger: StructuredLogger[F]): F[PrincipalCodec[F]] =
    logger.warn(PrincipalCodec.InProcessWarning).as(PrincipalCodec.unsigned[F])

  /** The services this build contains, in the order `ServiceClients` keeps them — by id, alphabetically.
    *
    * Sorted rather than in the order the wiring adds them, because `ServiceClients.of` sorts, and
    * `AllInOneWiringSuite` asserts this list *equals* what the wiring produced. A list in a different order
    * would make that assertion fail for a reason that has nothing to do with a missing service, which is the
    * thing it exists to catch.
    *
    * It is written out rather than derived from the wiring because the startup log has to name them before
    * anything has been constructed, and because it is the list a reader checks against `ROADMAP.md` to see
    * which milestone's services are actually in this binary. [[services]] must agree with it, and
    * `AllInOneWiringSuite` asserts that it does rather than leaving the two to drift.
    */
  val Services: List[ServiceId] =
    List(
      AlertsApi.Id,
      ClusterApi.Id,
      ConnectApi.Id,
      ConsumerApi.Id,
      IdentityApi.Id,
      KsqlApi.Id,
      MessageApi.Id,
      MetricsApi.Id,
      SchemaApi.Id,
      TopicApi.Id
    )

  /** Every KUI service, wired in this process and reachable in memory.
    *
    * Resolves the outbound [[UrlPolicy]] once inside `F` (when not explicitly supplied) and threads it
    * consistently to every service that performs outbound HTTP requests. Dynamic profile consumers (consumer,
    * metrics, alerts) attach to the shared in-process `ClusterProfiles` subscription from the cluster
    * service, and the topic service reads each cluster's `readOnly` from the same subscription.
    */
  def services[F[_]: {Async, Parallel, Files}](
      config: AllInOneConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      urlPolicy: Option[UrlPolicy] = None
  ): Resource[F, ServiceClients[F]] =
    resolveUrlPolicy[F](urlPolicy)
      .flatMap(policy =>
        wireServicesWithProfiles[F](config.clusterView(policy), config, policy, telemetry, principals, logger)
      )
      .map(_.clients)

  /** Compatibility overload preserving the positional parameter list for existing callers and tests.
    *
    * Preserves `cluster.urlPolicy` across `ClusterWiring` and every other outbound-calling service instead of
    * overwriting it from `sys.env`.
    */
  def services[F[_]: {Async, Parallel, Files}](
      cluster: ClusterServiceConfig,
      clusters: List[ClusterConfig],
      topics: TopicsConfig,
      consumers: ConsumersConfig,
      streaming: StreamingConfig,
      auth: AuthConfig,
      rbac: RbacPolicy,
      store: StoreConfig,
      metrics: MetricsConfig,
      alerts: AlertsConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, ServiceClients[F]] =
    wireServicesWithProfiles[F](
      cluster,
      AllInOneConfig.Default.copy(
        server = cluster.server,
        telemetry = cluster.telemetry,
        clusters = clusters,
        store = store,
        topics = topics,
        consumers = consumers,
        streaming = streaming,
        auth = auth,
        rbac = rbac,
        metrics = metrics,
        alerts = alerts
      ),
      cluster.urlPolicy,
      telemetry,
      principals,
      logger
    ).map(_.clients)

  private def resolveUrlPolicy[F[_]: Async](urlPolicy: Option[UrlPolicy]): Resource[F, UrlPolicy] =
    urlPolicy.fold(Resource.eval(Async[F].delay(UrlPolicy.fromEnv(sys.env))))(Resource.pure)

  final private case class WiredServices[F[_]](
      clients: ServiceClients[F],
      profiles: ClusterProfiles[F]
  )

  final private case class ServiceWiringContext[F[_]: Async](
      config: AllInOneConfig,
      policy: UrlPolicy,
      profiles: ClusterProfiles[F],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ) {
    val liveClusterStateLookup: F[ClusterId => LiveClusterState] = liveClusterState[F](profiles)

    val collectorConfig: KuiConfig = config.toKuiConfig

    def inProcess(
        service: ServiceId,
        routes: List[ServerEndpoint[Fs2Streams[F], F]],
        interceptors: List[Interceptor[F]]
    ): ServiceClient[F] =
      InProcessServiceClient.make[F](service, routes, interceptors, principals, telemetry)
  }

  private[allinone] def composeConcurrently[F[_]: Async, A](
      resources: List[Resource[F, A]]
  ): Resource[F, List[A]] =
    resources match {
      case Nil => Resource.pure(Nil)
      case single :: Nil => single.map(List(_))
      case many =>
        val half = many.size / 2
        val left = many.take(half)
        val right = many.drop(half)
        Resource
          .both(composeConcurrently(left), composeConcurrently(right))
          .map { case (l, r) => l ++ r }
    }

  private[allinone] def assembleWithProfiles[F[_]: Async, C, P](
      acquireCluster: Resource[F, C],
      clusterClientOf: C => ServiceClient[F],
      acquireProfiles: C => Resource[F, P],
      siblingResources: P => List[Resource[F, ServiceClient[F]]]
  ): Resource[F, (ServiceClients[F], P)] =
    for {
      cluster <- acquireCluster
      profiles <- acquireProfiles(cluster)
      siblings <- composeConcurrently(siblingResources(profiles))
      clusterClient = clusterClientOf(cluster)
    } yield (ServiceClients.of[F](clusterClient :: siblings), profiles)

  private def wireServicesWithProfiles[F[_]: {Async, Parallel, Files}](
      cluster: ClusterServiceConfig,
      config: AllInOneConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, WiredServices[F]] =
    assembleWithProfiles(
      acquireCluster = ClusterWiring.make[F](cluster, telemetry, principals, logger),
      clusterClientOf = clusterService =>
        InProcessServiceClient.make[F](
          ClusterApi.Id,
          clusterService.routes,
          clusterService.interceptors,
          principals,
          telemetry
        ),
      acquireProfiles =
        clusterService => InProcessClusterProfiles.resource(clusterService, telemetry, principals, logger),
      siblingResources = collectorProfiles => {
        val ctx = ServiceWiringContext(config, policy, collectorProfiles, telemetry, principals, logger)
        staticReadOnlyServiceResources[F](ctx) ++
          profileBackedServiceResources[F](ctx) :+
          identityServiceResource[F](ctx)
      }
    ).map { case (clients, profiles) => WiredServices(clients, profiles) }

  private def identityServiceResource[F[_]: {Async, Parallel}](
      ctx: ServiceWiringContext[F]
  ): Resource[F, ServiceClient[F]] =
    IdentityWiring
      .make[F](
        ctx.config.auth,
        ctx.config.rbac,
        ctx.config.store,
        ctx.policy,
        ctx.telemetry,
        ctx.principals,
        ctx.logger
      )
      .map(identityService =>
        ctx.inProcess(IdentityApi.Id, identityService.routes, identityService.interceptors)
      )

  /** Independent `Resource`s for the static-list services (`message`, `schema`, `connect`, `ksql`) whose
    * read-only refusals and runtime cluster deletions follow the cluster service's live profiles.
    */
  private def staticReadOnlyServiceResources[F[_]: {Async, Parallel, Files}](
      ctx: ServiceWiringContext[F]
  ): List[Resource[F, ServiceClient[F]]] =
    List(
      MessageWiring
        .makeWithLiveClusterState[F](
          ctx.config.clusters,
          ctx.policy,
          ctx.config.rbac,
          ctx.config.streaming.cursorKey,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          clusterStateOf = ctx.liveClusterStateLookup
        )
        .map(messageService =>
          ctx.inProcess(MessageApi.Id, messageService.routes, messageService.interceptors)
        ),
      SchemaWiring
        .makeWithLiveClusterState[F](
          ctx.config.clusters,
          ctx.policy,
          ctx.config.rbac,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          clusterStateOf = ctx.liveClusterStateLookup
        )
        .map(schemaService => ctx.inProcess(SchemaApi.Id, schemaService.routes, schemaService.interceptors)),
      ConnectWiring
        .makeWithLiveClusterState[F](
          ctx.config.clusters,
          ctx.policy,
          ctx.config.rbac,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          clusterStateOf = ctx.liveClusterStateLookup
        )
        .map(connectService =>
          ctx.inProcess(ConnectApi.Id, connectService.routes, connectService.interceptors)
        ),
      KsqlWiring
        .makeWithLiveClusterState[F](
          ctx.config.clusters,
          ctx.policy,
          ctx.config.rbac,
          ctx.config.streaming.cursorKey,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          clusterStateOf = ctx.liveClusterStateLookup
        )
        .map(ksqlService => ctx.inProcess(KsqlApi.Id, ksqlService.routes, ksqlService.interceptors))
    )

  /** Independent `Resource`s for services (`topic`, `consumer`, `metrics`, `alerts`) that subscribe directly
    * to the cluster service's live resolved profiles so dynamic cluster additions, updates, removals, and
    * read-only toggles arrive without restart.
    */
  private def profileBackedServiceResources[F[_]: {Async, Parallel, Files}](
      ctx: ServiceWiringContext[F]
  ): List[Resource[F, ServiceClient[F]]] =
    List(
      TopicWiring
        .fromProfiles[F](
          ctx.profiles,
          ctx.config.rbac,
          ctx.config.topics.refreshInterval,
          ctx.config.topics.internalPrefix,
          ctx.config.streaming.cursorKey,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          scrapeTimeout = Some(ctx.config.topics.scrapeTimeout),
          listDefaults = TopicWiring.listDefaultsOf(ctx.config.topics)
        )
        .map(topicService => ctx.inProcess(TopicApi.Id, topicService.routes, topicService.interceptors)),
      ConsumerWiring
        .fromProfiles[F](
          ctx.profiles,
          ctx.config.rbac,
          ctx.config.consumers.refreshInterval,
          ctx.config.streaming.cursorKey,
          ctx.telemetry,
          ctx.principals,
          ctx.logger
        )
        .map(consumerService =>
          ctx.inProcess(ConsumerApi.Id, consumerService.routes, consumerService.interceptors)
        ),
      MetricsWiring
        .fromProfiles[F](
          ctx.profiles,
          ctx.collectorConfig,
          ctx.telemetry,
          ctx.principals,
          ctx.logger,
          ctx.policy
        )
        .map(metricsService =>
          ctx.inProcess(MetricsApi.Id, metricsService.routes, metricsService.interceptors)
        ),
      AlertsWiring
        .fromProfiles[F](
          ctx.profiles,
          ctx.collectorConfig,
          ctx.telemetry,
          ctx.principals,
          ctx.logger
        )
        .map(alertsService => ctx.inProcess(AlertsApi.Id, alertsService.routes, alertsService.interceptors))
    )

  /** Each cluster's `readOnly` as the cluster service currently resolves it, preserved for source/binary
    * compatibility. New callers should prefer [[liveClusterState]], which distinguishes unloaded feeds from
    * runtime cluster deletions.
    */
  private[allinone] def liveReadOnly[F[_]: Functor](
      profiles: ClusterProfiles[F]
  ): F[ClusterId => Option[Boolean]] =
    profiles.all.map(current => (cluster: ClusterId) => current.get(cluster).map(_.readOnly))

  /** Health-aware live cluster overlay for static-list services (`message`, `schema`, `connect`, `ksql`),
    * distinguishing [[LiveClusterState.Unloaded]] (before the first authoritative fetch succeeds) from
    * [[LiveClusterState.Present]] and [[LiveClusterState.Removed]] (after an authoritative fetch succeeds and
    * the cluster is absent).
    */
  private[allinone] def liveClusterState[F[_]: FlatMap](
      profiles: ClusterProfiles[F]
  ): F[ClusterId => LiveClusterState] =
    profiles.health.flatMap { health =>
      profiles.all.map { current => (cluster: ClusterId) =>
        current.get(cluster) match {
          case Some(profile) => LiveClusterState.Present(profile.readOnly)
          case None =>
            if health.lastSuccessAt.isDefined then LiveClusterState.Removed
            else LiveClusterState.Unloaded
        }
      }
    }

  /** Live gateway edge `ClusterFlags` derived from `profiles`, falling back to startup `clusters` only before
    * the first authoritative snapshot succeeds. Once `profiles.health.lastSuccessAt` is defined, a cluster
    * absent from `profiles` (unknown or deleted at runtime) resolves to [[ClusterFlags.Writable]] so the
    * gateway does not mask a downstream 404 `KUI-CLUSTER-NOT-FOUND` with a stale startup 403 `KUI-FORBIDDEN`.
    */
  private[allinone] def liveClusterFlags[F[_]: Monad](
      startupClusters: List[ClusterConfig],
      profiles: ClusterProfiles[F]
  ): ClusterId => F[ClusterFlags] = {
    val fallback = startupClusters.map(cluster => cluster.id -> ClusterFlags(cluster.readOnly)).toMap
    cluster =>
      profiles.get(cluster).flatMap {
        case Some(profile) => ClusterFlags(profile.readOnly).pure[F]
        case None =>
          profiles.health.flatMap { health =>
            if health.lastSuccessAt.isDefined then
              profiles
                .get(cluster)
                .map(_.fold(ClusterFlags.Writable)(profile => ClusterFlags(profile.readOnly)))
            else fallback.getOrElse(cluster, ClusterFlags.Writable).pure[F]
          }
      }
  }

  /** The numbers the alert rules in this process will actually compare against.
    *
    * IT EXISTS BECAUSE THE SEAM ABOVE IT COULD NOT FAIL. Until this line, replacing `config.alerts` with
    * `AlertsConfig.Default` in [[resource]]'s call to [[services]] left `./mill apps.allinone.test` entirely
    * green -- an operator's tuned thresholds silently swapped for the shipped ones, with nothing observable
    * anywhere. It is the same defect `kui.metrics` had and it fails more quietly: a dropped `kui.metrics`
    * makes a configured deployment answer `not_configured`, which somebody eventually argues with, while a
    * dropped `kui.alerts` changes no status at all. The feed answers `ok`, the rules run, and a cluster
    * deliberately tuned to tolerate a migration starts opening events again with nothing saying why.
    *
    * `MetricsWiring` writes the equivalent line inside the metrics service; this one is written here rather
    * than inside `AlertsWiring`, because the seam that needed gating is the argument [[resource]] passes to
    * [[services]] and this file is where that argument is chosen. It is produced from the `alerts` parameter
    * [[services]] actually received, so a caller that handed it the defaults cannot produce the tuned line —
    * which is exactly what makes the mutation visible.
    *
    * INFO and not WARN: nothing is wrong with either answer. `source` is what an operator reads -- it says
    * whether these five numbers came out of their YAML or out of the jar.
    */
  /** Delegates to [[AlertsWiring.logAlertThresholds]], retained as a public compatible helper while
    * `AlertsWiring.makeWithEvaluator` owns emitting the line once during startup for both standalone and
    * all-in-one deployments.
    */
  def logAlertThresholds[F[_]](
      logger: StructuredLogger[F],
      alerts: AlertsConfig
  ): F[Unit] =
    AlertsWiring.logAlertThresholds[F](logger, alerts)

  /** Says out loud which configured keys this deployment shape is not going to act on.
    *
    * `WARN` and not `DEBUG`, for the same reason the gateway warns about insecure cookies: it is the line
    * that explains why a setting an operator deliberately wrote had no effect, and they must see it without
    * having had to turn on verbose logging first in order to suspect it.
    */
  def warnAboutIgnoredKeys[F[_]: cats.Applicative](
      logger: StructuredLogger[F],
      config: AllInOneConfig
  ): F[Unit] =
    logger.warn(IgnoredPrincipalKeys).whenA(config.hasIgnoredPrincipalKeys) *>
      logger.warn(IgnoredServiceUrls).whenA(config.hasIgnoredServiceUrls) *>
      logger.warn(IgnoredClusterProfiles).whenA(config.hasIgnoredClusterProfiles)

  /** Emits startup diagnostic warnings for any ReDoS-prone masking regex configured on any cluster.
    *
    * RBAC pattern warnings are emitted by [[GatewayWiring.over]] so they are logged once in both distributed
    * and all-in-one deployments.
    */
  def warnAboutRiskyMaskingPatterns[F[_]: cats.Applicative](
      logger: StructuredLogger[F],
      config: AllInOneConfig
  ): F[Unit] =
    config.clusters
      .flatMap(cluster =>
        MaskingRule
          .patternWarnings(cluster.masking.rules)
          .map(warning => s"cluster '${cluster.id.value}' $warning")
      )
      .traverse_(logger.warn(_))

  /** The one INFO line this process writes as it starts.
    *
    * It reports the deployment shape as well as the build, because the first question anyone debugging a KUI
    * installation has to answer is which of the two shapes they are looking at, and the answer belongs on the
    * first line of the log rather than in whatever the reporter remembers about how they started it.
    */
  def startupLog[F[_]](
      logger: StructuredLogger[F],
      config: AllInOneConfig,
      at: Instant
  ): F[Unit] = {
    val services = Services.map(_.value)

    logger.info(
      Map(
        "service" -> AllInOne.ServiceName,
        "deployment" -> "all-in-one",
        "host" -> config.server.host.value,
        "port" -> config.server.port.value.toString,
        "basePath" -> config.server.basePath,
        "logFormat" -> config.telemetry.logFormat.wire,
        "services" -> services.sorted.mkString(","),
        "version" -> InfoRoutes.buildInfo.version,
        "gitCommit" -> InfoRoutes.buildInfo.gitCommitShort,
        "gitDirty" -> InfoRoutes.buildInfo.gitDirty.toString,
        "builtAt" -> InfoRoutes.buildInfo.builtAt.toString,
        "startedAt" -> at.toString
      )
    )(
      s"starting ${AllInOne.ServiceName} ${InfoRoutes.buildInfo.version} " +
        s"(${InfoRoutes.buildInfo.gitCommitShort}) with ${services.size} in-process service(s)"
    )
  }
}
