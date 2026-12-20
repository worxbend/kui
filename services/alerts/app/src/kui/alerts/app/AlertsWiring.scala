package kui.alerts.app

import cats.Parallel
import cats.effect.kernel.{Async, Resource, Sync}
import cats.syntax.all.*
import fs2.Stream
import fs2.io.file.Files
import org.typelevel.log4cats.{LoggerFactory, StructuredLogger}
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.alerts.api.{AlertsApi, AlertsCapabilities}
import kui.alerts.application.*
import kui.alerts.domain.{AlertLimits, ClusterFactsPort}
import kui.alerts.infrastructure.{
  ConfiguredProfileSource,
  DurableAlertStore,
  InMemoryAlertStore,
  KafkaClusterFacts,
  LoggingAcknowledgementSink
}
import kui.cache.CacheMetrics
import kui.cluster.client.{ClusterProfiles, RemoteClusterProfiles}
import kui.config.store.ConfigStoreResource
import kui.config.{AlertThresholds, AlertsConfig, ClusterConfig, KuiConfig, StoreConfig, UrlPolicy}
import kui.contracts.capability.ServiceCapabilities
import kui.http.ProcessLoggerFactory
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.Sse
import kui.kafka.admin.{KafkaClusterAdmin, KafkaGroupAdmin}
import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.{ClusterId, UserName}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the alerts service needs in order to be served, with no listener started.
  *
  * The same shape as every other service's (ADR-010): stopping one step short of a running server is what
  * lets the all-in-one deployment take these routes, add the rest, and start one listener over the lot.
  */
final case class AlertsServer[F[_]](
    routes: List[ServerEndpoint[Fs2Streams[F], F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The alerts service's composition root.
  *
  * ==What it contacts, and when==
  *
  * It opens no Kafka connection while it is being built. `AdminClientPool` creates a client on first use, and
  * the first use is the first evaluation pass, which starts inside the returned `Resource` and runs on its
  * own fibre. A broker that is down therefore delays nothing and fails nothing here: the service starts, the
  * feed answers, and every rule's row says that its facts could not be read.
  *
  * ==One fibre per configured cluster, and none if there are none==
  *
  * A deployment with no `kui.clusters[]` builds no pool and no fibre. There is nothing to evaluate, and a
  * loop that woke every minute to evaluate nothing would be an entry in every profile nobody could explain.
  *
  * ==Where the thresholds are mapped==
  *
  * `kui.alerts.thresholds` is a `kui.config.AlertThresholds`, and the rules take a
  * `kui.alerts.domain.AlertLimits` — the domain's own copy, because rule A1 forbids it `libs/config`. The
  * mapping is [[limitsOf]] and it is the one place the two spellings can disagree, which is why
  * `AlertsWiringSuite` pins them together field by field rather than trusting five assignments.
  */
object AlertsWiring {

  private val StandaloneIdentity: UserName = UserName.unsafe("kui-alerts")

  /** Standalone production entry point: the remote profile resource outlives its collectors. */
  def standalone[F[_]: {Async, Parallel, Files}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy = UrlPolicy.fromEnv(sys.env)
  ): Resource[F, AlertsServer[F]] =
    RemoteClusterProfiles
      .resource(config, "alerts", StandaloneIdentity, telemetry, principals, logger, policy)
      .flatMap(profiles => fromProfiles(profiles, config, telemetry, principals, logger))

  /** Both deployment shapes attach an authoritative, snapshot-on-subscription source here. */
  def fromProfiles[F[_]: {Async, Parallel, Files}](
      profiles: ClusterProfiles[F],
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, AlertsServer[F]] =
    Resource.eval(RemoteClusterProfiles.snapshot(profiles)).flatMap { current =>
      make(
        current,
        config.alerts,
        config.store,
        config.rbac,
        telemetry,
        principals,
        logger,
        clusterChanges = Some(RemoteClusterProfiles.changes(profiles))
      )
    }

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = AlertsService.Instrumentation

  /** Store client identity visible in broker connection lists and quotas. */
  val StoreClientId: String = "kui-alerts-store"

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`, read from the same file this process already loaded.
    *   They are the list of rows the capability report has to have an answer for, and one evaluation fibre
    *   each.
    * @param alerts
    *   the `kui.alerts` section: `retention` bounds the store, `evaluationInterval` is the cadence, and
    *   `thresholds` are the five numbers the rules compare against.
    * @param clusterChanges
    *   the shared profile source's resolved snapshots, emitting its current snapshot on subscription. Each
    *   change replaces only affected collectors and updates authorization and capability lookups.
    */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      alerts: AlertsConfig,
      storeConfig: StoreConfig,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterChanges: Option[Stream[F, List[ClusterConfig]]] = None
  ): Resource[F, AlertsServer[F]] =
    makeWithEvaluator[F](
      clusters,
      alerts,
      storeConfig,
      rbac,
      telemetry,
      principals,
      logger,
      clusterChanges
    )((cluster, store, adminMetrics) => evaluatorFor[F](cluster, alerts, store, adminMetrics, logger))

  /** The rebuild key for alert evaluators: metadata-only updates (`name`, `readOnly`) update profile views
    * and RBAC flags in place without tearing down `AdminClientPool` or `AlertEvaluationLoop`.
    */
  private[app] def evaluatorKey(cluster: ClusterConfig): (ClusterId, ClusterConnection) =
    (cluster.id, cluster.connection)

  private[app] def makeWithEvaluator[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      alerts: AlertsConfig,
      storeConfig: StoreConfig,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterChanges: Option[Stream[F, List[ClusterConfig]]] = None
  )(
      buildEvaluator: (ClusterConfig, AlertStore[F], AdminMetrics[F]) => Resource[F, Unit]
  ): Resource[F, AlertsServer[F]] = {
    given LoggerFactory[F] = ProcessLoggerFactory.of(logger)

    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      streamInstruments <- Resource.eval(Sse.instruments[F](telemetry, AlertsApi.StreamName))
      interceptors <- Resource.eval(AlertsApi.interceptors[F](telemetry, rejections, logger))

      cacheMetrics <- Resource.eval(CacheMetrics.otel4s[F](meter))
      adminMetrics <- Resource.eval(AdminMetrics.otel[F](telemetry))
      store <- alertStore[F](storeConfig, alerts, cacheMetrics, logger)
      _ <- Resource.eval(logAlertThresholds[F](logger, alerts))

      _ <- Resource.eval(
        logger
          .info(
            "no cluster is configured, so the alerts service evaluates nothing and every feed it serves " +
              "is empty; this is a deployment with no clusters rather than a cluster with no alerts"
          )
          .whenA(clusters.isEmpty)
      )

      collectors <- RemoteClusterProfiles.collectors[F, (ClusterId, ClusterConnection), Unit](
        clusters,
        evaluatorKey
      )(cluster => buildEvaluator(cluster, store, adminMetrics))
      _ <- collectors.watch(clusterChanges.getOrElse(Stream.empty), logger)
      profiles = ConfiguredProfileSource.liveIndexedBy[F, (ClusterConfig, Unit)](collectors.current)(_._1)

      audit = LoggingAcknowledgementSink.make[F](logger)
      // Who did it is not wired here. It is a parameter of every `guard` call, threaded from the
      // principal the gateway signed and the route verified (ADR-020), so an audit line names the person
      // who made the request rather than a constant this file chose.
      guard = MutationGuard.make[F](profiles, audit, logger)
      useCases = AlertUseCases.make[F](profiles, store, guard)
      capabilities = AlertsCapabilities.make[F](profiles)

      // Readiness is deliberately empty, for the reason the topic and metrics services give: "can this
      // service answer" is true as soon as it is wired. Every route answers a document whatever the state
      // of a broker, so there is nothing an upstream could make untrue. A check that waited for the first
      // pass would take the alerts service out of rotation whenever a broker was slow — which is exactly
      // when the feed is the screen somebody is looking at.
      readiness = List.empty[ReadinessCheck[F]]

      // The permission check this service runs for itself, over the same declaration on the same
      // endpoints the gateway read (ADR-021). Read-only comes from the current resolved profiles,
      // so an acknowledgement on a read-only cluster is refused here whether or not the gateway was asked.
      permissions = permissionsOverIndexed[F, Unit](rbac, collectors.current, logger)
    } yield AlertsServer(
      routes = AlertsApi.routes[F](
        useCases,
        readiness,
        capabilities,
        principals,
        rejections,
        streamInstruments,
        logger,
        permissions
      ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = AlertsApi.capabilityDocument[F](capabilities, logger)
    )
  }

  /** This service's own permission check (ADR-021), over the cluster profiles as they are at each decision.
    *
    * `RbacGuard.live` rather than a decorator written here. The decorator this replaced forwarded `authorize`
    * alone, and every other method of the trait has a lossy default: `SecuredRoutes` asks the segment-aware
    * methods, so the acknowledgement route — whose event id is a free-form path parameter — was decided on a
    * re-split of the decoded path, and an event id carrying `%2F` moved the cluster check onto the `alerts`
    * segment. `authorizeResources` fell through to the trait's allow-everything default.
    *
    * A cluster the current profiles do not name is read-only, so an acknowledgement aimed at one is refused
    * by this check before the use case is asked about it — the fail-closed answer the decorator gave too.
    *
    * @param currentClusters
    *   the live collectors' profiles, read once per decision so a cluster made read-only a minute ago is
    *   refused acknowledgements now rather than after a restart
    */
  private[app] def permissionsOver[F[_]: Sync](
      rbac: RbacPolicy,
      currentClusters: F[List[ClusterConfig]],
      logger: StructuredLogger[F]
  ): RbacGuard[F] =
    RbacGuard.live[F](
      rbac,
      currentClusters.map(current =>
        (cluster: ClusterId) => ClusterFlags(current.find(_.id == cluster).forall(_.readOnly))
      ),
      logger
    )

  /** O(1) map-backed variant of [[permissionsOver]] reading directly from `ClusterCollectors.current` so RBAC
    * decisions do not flatten or scan the cluster map per request.
    */
  private[app] def permissionsOverIndexed[F[_]: Sync, A](
      rbac: RbacPolicy,
      current: F[Map[ClusterId, (ClusterConfig, A)]],
      logger: StructuredLogger[F]
  ): RbacGuard[F] =
    RbacGuard.live[F](
      rbac,
      current.map(profiles =>
        (cluster: ClusterId) => ClusterFlags(profiles.get(cluster).forall(_._1.readOnly))
      ),
      logger
    )

  /** Durable when a Kafka metadata store exists; explicit in-memory compatibility otherwise.
    *
    * A file store is read-only and therefore cannot honour read markers or acknowledgements. Keeping the
    * existing in-memory behavior for that deployment shape is more honest than constructing a durable adapter
    * whose first click always fails. Startup says which mode was selected.
    */
  private def alertStore[F[_]: {Async, Parallel, Files, LoggerFactory}](
      storeConfig: StoreConfig,
      alerts: AlertsConfig,
      cacheMetrics: CacheMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, AlertStore[F]] =
    storeConfig.kafka match {
      case Some(_) =>
        ConfigStoreResource
          .resource[F](storeConfig, StoreClientId, logger)
          .evalTap(_ => logger.info("alerts: durable event history and read markers enabled"))
          .map(metadata => DurableAlertStore[F](metadata, alerts.retention, logger))
      case None =>
        Resource.eval(
          logger.warn(
            "alerts: no writable Kafka metadata store is configured; event history and read markers " +
              "will last only until this process restarts"
          )
        ) *> InMemoryAlertStore.resource[F](alerts.retention, cacheMetrics)
    }

  /** One evaluation fibre and its own admin pool for a single configured cluster.
    *
    * The pool, the two admin ports and the evaluation fibre live for the life of the returned `Resource`,
    * letting `ClusterCollectors` rebuild or release one cluster during live profile reconciliation without
    * affecting other clusters or letting an in-flight pass outlive shutdown. Shared `AdminMetrics`
    * instruments are allocated once in [[make]].
    */
  private def evaluatorFor[F[_]: {Async, Files}](
      cluster: ClusterConfig,
      alerts: AlertsConfig,
      store: AlertStore[F],
      adminMetrics: AdminMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    for {
      pool <- AdminClientPool.resource[F](adminMetrics, Some(logger))
      clusterAdmin = KafkaClusterAdmin[F](pool, Some(logger))
      groupAdmin = KafkaGroupAdmin[F](pool, Some(logger))
      limits = limitsOf(alerts.thresholds)
      facts: ClusterFactsPort[F] =
        new KafkaClusterFacts[F](cluster.id, cluster.connection, clusterAdmin, groupAdmin, pool, logger)
      _ <- AlertEvaluationLoop.resource[F](
        cluster.id,
        EvaluateAlerts.make[F](facts, store, limits),
        alerts.evaluationInterval,
        logger
      )
    } yield ()

  /** Logs the alert thresholds and provenance (`kui.alerts` vs shipped defaults) so both standalone
    * `kui-alerts` and all-in-one deployments report the exact limits the rules evaluate against.
    */
  def logAlertThresholds[F[_]](
      logger: StructuredLogger[F],
      alerts: AlertsConfig
  ): F[Unit] = {
    val tuned = alerts != AlertsConfig.Default
    val thresholds = alerts.thresholds

    logger.info(
      Map(
        "alerts.source" -> (if tuned then "kui.alerts" else "shipped defaults"),
        "alerts.retention" -> alerts.retention.toString,
        "alerts.evaluationInterval" -> alerts.evaluationInterval.toString,
        "alerts.offlinePartitions" -> thresholds.offlinePartitions.toString,
        "alerts.underReplicatedPartitions" -> thresholds.underReplicatedPartitions.toString,
        "alerts.rebalanceDuration" -> thresholds.rebalanceDuration.toString,
        "alerts.diskUsedWarningPercent" -> thresholds.diskUsedWarningPercent.toString,
        "alerts.diskUsedCriticalPercent" -> thresholds.diskUsedCriticalPercent.toString
      )
    )(
      if tuned then "alert thresholds taken from kui.alerts"
      else "no kui.alerts section; the alert rules use the shipped default thresholds"
    )
  }

  /** The operator's thresholds, as the rules see them.
    *
    * Field for field and nothing else: no widening, no clamping and no defaulting. Every bound is already
    * applied by `KuiConfigSource`'s loader, which refuses a file rather than accepting one it has to correct,
    * and a second opinion here would make a configuration the loader refuses behave as though it had been
    * accepted.
    */
  def limitsOf(thresholds: AlertThresholds): AlertLimits =
    AlertLimits(
      offlinePartitions = thresholds.offlinePartitions,
      underReplicatedPartitions = thresholds.underReplicatedPartitions,
      rebalanceDuration = thresholds.rebalanceDuration,
      diskUsedWarningPercent = thresholds.diskUsedWarningPercent,
      diskUsedCriticalPercent = thresholds.diskUsedCriticalPercent
    )
}
