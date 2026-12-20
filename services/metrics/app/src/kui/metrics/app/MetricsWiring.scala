package kui.metrics.app

import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Resource, Sync}
import cats.syntax.all.*
import cats.{Functor, Monad, Parallel}
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Meter
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cache.CacheMetrics
import kui.cluster.client.{ClusterProfiles, RemoteClusterProfiles}
import kui.config.{
  ClusterConfig,
  KuiConfig,
  MetricsConfig,
  MetricsSourceKind,
  MetricsSourceSettings,
  UrlPolicy
}
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.upstream.{HttpTls, UpstreamClient, UpstreamConfig, UpstreamCredentials}
import kui.kernel.{ClusterId, PositiveInt, UserName}
import kui.metrics.api.{MetricsApi, MetricsCapabilities}
import kui.metrics.application.{ClusterSources, MetricsUseCases, SourceAccess, SourceProfile}
import kui.metrics.domain.MetricsSourcePort
import kui.metrics.infrastructure.prometheus.{PrometheusQueryClient, PrometheusQueryMetrics}
import kui.metrics.infrastructure.{
  ConfiguredClusterSources,
  MetricsBuffer,
  PrometheusBrokerScrape,
  PrometheusQuerySources
}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the metrics service needs in order to be served, with no listener started.
  *
  * The same shape as every other service's (ADR-010): stopping one step short of a running server is what
  * lets the all-in-one deployment take these routes, add the rest, and start one listener over the lot.
  */
final case class MetricsServer[F[_]](
    routes: List[ServerEndpoint[Any, F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The metrics service's composition root.
  *
  * ==What it contacts, and when==
  *
  * Each cluster with an exposition source owns its own HTTP connection pool, retention window and scrape
  * fibre so live profile reconciliation can replace or release one cluster without disrupting others, while
  * sharing pre-allocated OTel metric instruments. Each Prometheus API source likewise owns an on-demand
  * TLS-configured transport and query client, with no scrape fibre or exposition buffer. Constructing either
  * transport dials nothing, so an unavailable remote source delays no start-up and fails no start-up.
  *
  * A deployment where no cluster names a source builds **no** pool, no breaker and no fibre — the same
  * argument the schema service makes for a cluster with no registry. An idle upstream publishes a permanently
  * zero series on every dashboard that charts it, and a metric nothing can make non-zero is one an operator
  * learns to ignore.
  *
  * ==Why it starts at all with nothing configured==
  *
  * A deployment where no cluster names a metrics source still wires this service, still serves its routes and
  * still reports every cluster as `not_configured`. "This deployment measures nothing" is an answer the
  * browser needs in order to keep the cards' written sentences; a service left out of the process altogether
  * would instead look like a service that is down, and the dashboard would show six red panels for a
  * deployment behaving exactly as configured.
  */
object MetricsWiring {

  private val StandaloneIdentity: UserName = UserName.unsafe("kui-metrics")

  /** Per-cluster owned metrics handles stored in [[kui.cluster.client.ClusterCollectors]]. */
  final private[app] case class ClusterSourceEntry[F[_]](
      port: Option[MetricsSourcePort[F]],
      queryClient: Option[PrometheusQueryClient[F]]
  )

  /** Standalone production entry point: the remote profile resource outlives its collectors. */
  def standalone[F[_]: {Async, Parallel}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy = UrlPolicy.fromEnv(sys.env)
  ): Resource[F, MetricsServer[F]] =
    RemoteClusterProfiles
      .resource(config, "metrics", StandaloneIdentity, telemetry, principals, logger, policy)
      .flatMap(profiles => fromProfiles(profiles, config, telemetry, principals, logger, policy))

  /** Both deployment shapes attach an authoritative, snapshot-on-subscription source here. */
  def fromProfiles[F[_]: {Async, Parallel}](
      profiles: ClusterProfiles[F],
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy = UrlPolicy.fromEnv(sys.env)
  ): Resource[F, MetricsServer[F]] =
    Resource.eval(RemoteClusterProfiles.snapshot(profiles)).flatMap { current =>
      makeWith(
        current,
        config.metrics,
        policy,
        telemetry,
        principals,
        logger,
        clusterChanges = Some(RemoteClusterProfiles.changes(profiles)),
        rbac = config.rbac
      )
    }

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = "kui.metrics"

  /** How many scrapes may be in flight to one exporter at once.
    *
    * One, and that is not a typo. There is exactly one caller — this cluster's scrape fibre — and it asks
    * once per `scrapeInterval`. A wider bulkhead would let a run of slow scrapes overlap into a pile against
    * a component KUI does not control, which is the failure `kui.topics.scrapeTimeout` exists to prevent one
    * service over.
    */
  val MaxConcurrentPerExporter: PositiveInt = PositiveInt.unsafe(1)

  /** Small queue capacity for a per-exporter finite pool where at most [[MaxConcurrentPerExporter]] scrape is
    * admitted at once.
    */
  val MaxQueuedPerExporter: Int = 2

  /** How many times a scrape is repeated when an address refuses a connection.
    *
    * Zero. A scrape is a poll: the next one is already scheduled, and a retry inside the interval buys one
    * sample at the cost of doubling the load on an exporter that is already struggling. The failover list is
    * still one address long for the same reason — `kui.metrics.sources.<id>.url` is a single address.
    */
  val MaxRetries: Int = 0

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`, read from the same file this process already loaded.
    *   They are the list of rows the capability report has to have an answer for, source or not.
    * @param metrics
    *   the `kui.metrics` section, all four keys of it: `sources` decides which clusters can be measured,
    *   `scrapeInterval` is both the cadence and the step the samples are bucketed under, and `retention` and
    *   `maxSamplesPerSeries` bound what each cluster's window keeps.
    * @param clusterChanges
    *   the shared profile source's resolved snapshots, emitting its current snapshot on subscription. Added
    *   profiles gain source lookups; changed or removed profiles release their collectors and clients.
    */
  def make[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterChanges: Option[Stream[F, List[ClusterConfig]]] = None
  ): Resource[F, MetricsServer[F]] =
    make[F](clusters, metrics, RbacPolicy.Disabled, telemetry, principals, logger, clusterChanges)

  def make[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, MetricsServer[F]] =
    make[F](clusters, metrics, rbac, telemetry, principals, logger, None)

  def make[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterChanges: Option[Stream[F, List[ClusterConfig]]]
  ): Resource[F, MetricsServer[F]] =
    // The address rule is read here rather than taken as a parameter of this method, so that the all-in-one
    // and the stand-alone process cannot apply two different ones. A JMX exporter at
    // `http://kafka-metrics:5556/metrics` inside a Compose
    // network is the ordinary arrangement, and `KUI_ALLOW_PRIVATE_UPSTREAMS` is what admits it.
    Resource
      .eval(Async[F].delay(UrlPolicy.fromEnv(sys.env)))
      .flatMap(policy =>
        makeWith[F](clusters, metrics, policy, telemetry, principals, logger, clusterChanges, rbac)
      )

  /** The same wiring with the address rule handed in.
    *
    * `make` is this with `UrlPolicy.fromEnv(sys.env)`, and the split exists so that both halves of the rule
    * can be exercised on one machine: a suite can build the wiring against a loopback exporter under
    * `UrlPolicy.Dev` and watch it measure, and build the same wiring under `UrlPolicy.Strict` and watch every
    * scrape be refused by name. Nothing outside this module calls it — `apps/allinone` and `Main` both call
    * `make`, so the seam they code against has not moved.
    */
  private[app] def makeWith[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterChanges: Option[Stream[F, List[ClusterConfig]]] = None,
      rbac: RbacPolicy = RbacPolicy.Disabled
  ): Resource[F, MetricsServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      interceptors <- Resource.eval(MetricsApi.interceptors[F](telemetry, rejections, logger))

      profiles = ConfiguredClusterSources.profilesOf(clusters, metrics)
      querySourceIds = ConfiguredClusterSources.queryable(clusters, metrics).map(_._1).toSet
      _ <- Resource.eval(startupLog[F](profiles, querySourceIds, logger))

      cacheMetrics <- Resource.eval(
        if metrics.sources.values.exists(_.kind == MetricsSourceKind.Prometheus) then
          CacheMetrics.otel4s[F](meter)
        else CacheMetrics.noop[F].pure[F]
      )
      queryMetrics <- Resource.eval(
        if metrics.sources.values.exists(_.kind == MetricsSourceKind.PrometheusApi) then
          PrometheusQueryMetrics.otel4s[F](meter)
        else PrometheusQueryMetrics.noop[F].pure[F]
      )

      live <- RemoteClusterProfiles.collectors[F, ClusterId, ClusterSourceEntry[F]](clusters, _.id) {
        cluster =>
          for {
            buffers <- collectorsWith[F](List(cluster), metrics, policy, telemetry, cacheMetrics, logger)
            queries <- queryClientsWith[F](List(cluster), metrics, policy, telemetry, queryMetrics, logger)
          } yield ClusterSourceEntry[F](
            port = buffers.get(cluster.id),
            queryClient = queries.get(cluster.id)
          )
      }
      _ <- live.watch(clusterChanges.getOrElse(Stream.empty), logger)
      sources = liveSources[F](live.current, metrics)
      // The stale threshold is the scrape cadence, from the same section: a point-in-time reading older
      // than the interval that should have replaced it is last-known-good and is drawn as such.
      useCases = MetricsUseCases.make[F](sources, metrics.scrapeInterval)
      capabilities = MetricsCapabilities.make[F](sources)

      // The permission check this service runs for itself, over the same declaration on the same
      // endpoints the gateway read (ADR-021). Read-only flags track the live resolved cluster profiles
      // and fail closed to read-only for unknown clusters, matching `AlertsWiring`.
      permissions = permissionsOver[F, ClusterSourceEntry[F]](rbac, live.current, logger)

      // Readiness is deliberately empty. "Can this service answer" is true as soon as it is wired: every
      // route answers a `Section` whatever the state of a source, so there is nothing an upstream could
      // make untrue. A check that waited for an exporter would take this service out of rotation because
      // an *optional* dependency was slow, which is the schema service's argument and holds here too.
      readiness = List.empty[ReadinessCheck[F]]
    } yield MetricsServer(
      routes =
        MetricsApi.routes[F](useCases, readiness, capabilities, principals, rejections, logger, permissions),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = MetricsApi.capabilityDocument[F](capabilities, logger)
    )

  /** Live cluster-source view over the owned collector map.
    *
    * Derives `SourceProfile` from the live `ClusterConfig` held beside each collector so metadata-only
    * updates (`name`, `readOnly`, connection changes) reflect immediately without tearing down or wiping the
    * cluster's in-memory `MetricsBuffer`. Overrides [[ClusterSources.resolve]] to read both profile and port
    * from one snapshot so a concurrent cluster removal cannot produce `NotMeasured` instead of
    * `404 KUI-CLUSTER-NOT-FOUND`.
    */
  private[app] def liveSources[F[_]: Functor](
      current: F[Map[ClusterId, (ClusterConfig, ClusterSourceEntry[F])]],
      metrics: MetricsConfig
  ): ClusterSources[F] & PrometheusQuerySources[F] =
    new ClusterSources[F] with PrometheusQuerySources[F] {
      def all: F[List[SourceProfile]] =
        current.map(entries => ConfiguredClusterSources.profilesOf(entries.values.toList.map(_._1), metrics))

      def profile(cluster: ClusterId): F[Option[SourceProfile]] =
        current.map(
          _.get(cluster).flatMap { case (cfg, _) =>
            ConfiguredClusterSources.profilesOf(List(cfg), metrics).headOption
          }
        )

      def source(cluster: ClusterId): F[Option[MetricsSourcePort[F]]] =
        current.map(_.get(cluster).flatMap(_._2.port))

      override def resolve(
          cluster: ClusterId
      )(using monad: Monad[F]): F[Option[(SourceProfile, Option[MetricsSourcePort[F]])]] =
        monad.map(current)(
          _.get(cluster).flatMap { case (cfg, entry) =>
            ConfiguredClusterSources
              .profilesOf(List(cfg), metrics)
              .headOption
              .map(found => (found, entry.port))
          }
        )

      private[metrics] def queryClient(cluster: ClusterId): F[Option[PrometheusQueryClient[F]]] =
        current.map(_.get(cluster).flatMap(_._2.queryClient))
    }

  /** This service's own permission check (ADR-021), over the cluster profiles as they are at each decision.
    *
    * `RbacGuard.live` rather than a decorator written here, because a decorator has to forward every method
    * of the trait to be correct and the trait's defaults are lossy: `SecuredRoutes` asks the segment-aware
    * methods, and a guard that forwarded only `authorize` would re-split the decoded, joined path, so a `%2F`
    * inside a path parameter would move which segment is read as the cluster. The hand-written decorator this
    * replaced forwarded three of the six.
    *
    * A cluster the current profiles do not name is read-only. The flag only ever refuses an altering action,
    * and refusing a write on a cluster this process cannot name is the one answer that cannot be wrong; the
    * use case still answers such a request `404` once a read has been let through.
    *
    * @param current
    *   the live collectors' snapshot, read once per decision so a cluster made read-only a minute ago is
    *   refused writes now rather than after a restart
    */
  private[app] def permissionsOver[F[_]: Sync, A](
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

  /** One collector per cluster that names a readable source, or nothing at all.
    *
    * The `Resource` returned owns everything the collectors need for this group: an HTTP transport, one
    * circuit breaker per exporter, one retention window per cluster and one scrape fibre per cluster. All of
    * it ends when the owning resource closes, which is why a scrape in flight at shutdown or during live
    * profile replacement is cancelled rather than left holding a socket.
    *
    * It hands back the buffers rather than the ports it widens them into, because the four numbers this
    * method decides — the bucket step, the retention, the sample ceiling and which clusters get a collector
    * at all — are only observable through `record`. A suite that could only see `MetricsSourcePort` would
    * have to wait for a real scrape to land before it could ask about any of them, and would then be
    * asserting a clock rather than a configuration.
    */
  private[app] def collectors[F[_]: Async](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      meter: Meter[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[ClusterId, MetricsBuffer[F]]] = {
    val readable = ConfiguredClusterSources.scrapable(clusters, metrics)

    if readable.isEmpty then Resource.pure[F, Map[ClusterId, MetricsBuffer[F]]](Map.empty)
    else
      Resource
        .eval(CacheMetrics.otel4s[F](meter))
        .flatMap(cacheMetrics =>
          collectorsWith[F](clusters, metrics, policy, telemetry, cacheMetrics, logger)
        )
  }

  private def collectorsWith[F[_]: Async](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      cacheMetrics: CacheMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[ClusterId, MetricsBuffer[F]]] = {
    val readable = ConfiguredClusterSources.scrapable(clusters, metrics)

    if readable.isEmpty then Resource.pure[F, Map[ClusterId, MetricsBuffer[F]]](Map.empty)
    else
      for {
        // One instant for every window, taken before any of them collects, so that two clusters
        // configured together report the same coverage rather than one of them looking a scrape younger.
        startedAt <- Resource.eval(Async[F].realTimeInstant)
        ports <- readable.traverse((cluster, settings) =>
          collectorFor[F](
            cluster,
            settings,
            metrics,
            startedAt,
            policy,
            telemetry,
            cacheMetrics,
            logger
          ).map(cluster -> _)
        )
      } yield ports.toMap
  }

  private def collectorFor[F[_]: Async](
      cluster: ClusterId,
      settings: MetricsSourceSettings,
      metrics: MetricsConfig,
      startedAt: Instant,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      cacheMetrics: CacheMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, MetricsBuffer[F]] =
    for {
      transport <- HttpTls.finiteResource[F](
        settings.tls,
        policy,
        maxConcurrent = MaxConcurrentPerExporter.value,
        maxQueued = MaxQueuedPerExporter
      )
      credentials <- UpstreamCredentials.resilientResource[F](
        config = settings.auth,
        upstreamName = s"${PrometheusBrokerScrape.UpstreamName}-token-${cluster.value}",
        telemetry = telemetry,
        serviceName = MetricsApi.Id,
        logger = logger,
        settings = UpstreamCredentials.Settings(requestTimeout = settings.callTimeout),
        policy = policy
      )
      upstream <- UpstreamClient.resource[F](
        upstreamConfig(cluster, settings, policy),
        transport,
        telemetry,
        MetricsApi.Id,
        logger
      )
      buffer <- Resource.eval(
        MetricsBuffer.create[F](
          cluster = cluster,
          // The bucket width the samples are filed under is the cadence they arrive at: two scrapes inside
          // one step are one reading, so a clock that drifts by a second does not produce two points a
          // second apart.
          step = metrics.scrapeInterval,
          // Passed through exactly as the operator wrote it, and not widened. `retention < scrapeInterval`
          // is refused at load by `KuiConfigSource.checkMetricsRules`, so the pair that would need widening
          // cannot reach this line; widening it here would make a configuration the loader refuses behave
          // as though it had been accepted.
          retention = metrics.retention,
          maxSamples = metrics.maxSamplesPerSeries,
          startedAt = startedAt,
          metrics = cacheMetrics
        )
      )
      scrape = new PrometheusBrokerScrape[F](
        upstream.backend,
        settings.url,
        settings.maxResponseBytes.toLong,
        credentials
      )
      _ <- BrokerScrapeLoop.resource[F](cluster, scrape, buffer, metrics.scrapeInterval, logger)
    } yield buffer

  /** One source-owned, on-demand query client for each explicit Prometheus API source.
    *
    * The empty branch precedes metric, TLS, credential and transport allocation. This keeps a deployment
    * without query sources free of an idle HTTP pool and of telemetry instruments nothing can exercise.
    */
  private[app] def queryClients[F[_]: Async](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      meter: Meter[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[ClusterId, PrometheusQueryClient[F]]] = {
    val configured = ConfiguredClusterSources.queryable(clusters, metrics)

    if configured.isEmpty then Resource.pure[F, Map[ClusterId, PrometheusQueryClient[F]]](Map.empty)
    else
      Resource
        .eval(PrometheusQueryMetrics.otel4s[F](meter))
        .flatMap(queryMetrics =>
          queryClientsWith[F](clusters, metrics, policy, telemetry, queryMetrics, logger)
        )
  }

  private def queryClientsWith[F[_]: Async](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      queryMetrics: PrometheusQueryMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[ClusterId, PrometheusQueryClient[F]]] =
    queryClientsFrom[F](clusters, metrics)((cluster, settings) =>
      queryClientFor[F](cluster, settings, policy, telemetry, queryMetrics, logger)
    )

  /** Resource traversal isolated from HTTP construction so selection and release are deterministic tests. */
  private[app] def queryClientsFrom[F[_]: Async](
      clusters: List[ClusterConfig],
      metrics: MetricsConfig
  )(
      build: (ClusterId, MetricsSourceSettings) => Resource[F, PrometheusQueryClient[F]]
  ): Resource[F, Map[ClusterId, PrometheusQueryClient[F]]] = {
    val configured = ConfiguredClusterSources.queryable(clusters, metrics)

    if configured.isEmpty then Resource.pure[F, Map[ClusterId, PrometheusQueryClient[F]]](Map.empty)
    else configured.traverse((cluster, settings) => build(cluster, settings).map(cluster -> _)).map(_.toMap)
  }

  private def queryClientFor[F[_]: Async](
      cluster: ClusterId,
      settings: MetricsSourceSettings,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      metrics: PrometheusQueryMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, PrometheusQueryClient[F]] = {
    val capacity = queryTransportCapacity(settings)
    for {
      transport <- HttpTls.finiteResource[F](
        settings.tls,
        policy,
        maxConcurrent = capacity._1,
        maxQueued = capacity._2
      )
      credentials <- UpstreamCredentials.resilientResource[F](
        config = settings.auth,
        upstreamName = queryTokenUpstreamName(cluster),
        telemetry = telemetry,
        serviceName = MetricsApi.Id,
        logger = logger,
        settings = UpstreamCredentials.Settings(requestTimeout = settings.callTimeout),
        policy = policy
      )
      upstream <- UpstreamClient.resource[F](
        queryUpstreamConfig(cluster, settings, policy),
        transport,
        telemetry,
        MetricsApi.Id,
        logger
      )
      client <- PrometheusQueryClient.resource[F](upstream, settings, credentials, cluster, metrics)
    } yield client
  }

  /** Finite pool sizing for one Prometheus query API source, aligned with its configured bulkhead so admitted
    * queries never queue behind an undersized default pool.
    */
  private[app] def queryTransportCapacity(settings: MetricsSourceSettings): (Int, Int) = {
    val maxConcurrent = queryMaxConcurrent(settings).value
    (maxConcurrent, math.max(2, maxConcurrent))
  }

  private def queryMaxConcurrent(settings: MetricsSourceSettings): PositiveInt =
    PositiveInt.from(settings.maxConcurrentQueries).getOrElse(PositiveInt.One)

  private[app] def queryTokenUpstreamName(cluster: ClusterId): String =
    s"${PrometheusQueryClient.UpstreamName}-query-token-${cluster.value}"

  /** The resilience an exporter is called behind. One address, one call at a time, no retry — see the two
    * constants above for why each of those is the number it is.
    */
  private[app] def upstreamConfig(
      cluster: ClusterId,
      settings: MetricsSourceSettings,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamConfig(
      name = s"${PrometheusBrokerScrape.UpstreamName}-${cluster.value}",
      urls = NonEmptyList.one(settings.url),
      // The whole-call budget the operator configured. It is bounded below the scrape interval by the
      // loader, so a scrape cannot outlive the interval and overlap the next one.
      callTimeout = settings.callTimeout,
      maxConcurrent = MaxConcurrentPerExporter,
      maxRetries = MaxRetries,
      urlPolicy = policy
    )

  /** Per-source resilience for query API calls: one base URL, configured bulkhead, and no retries. */
  private[app] def queryUpstreamConfig(
      cluster: ClusterId,
      settings: MetricsSourceSettings,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamConfig(
      name = s"prometheus-query-${cluster.value}",
      urls = NonEmptyList.one(settings.url),
      callTimeout = settings.callTimeout,
      maxConcurrent = queryMaxConcurrent(settings),
      maxRetries = MaxRetries,
      urlPolicy = policy
    )

  /** What this process will and will not measure, said out loud once at start-up.
    *
    * "Why is the throughput card showing a sentence?" is the first question this service will be asked, and
    * after the fact it is unanswerable unless the process said so when it started. Two lines, because two
    * situations need different actions from whoever is reading:
    *
    *   - no cluster configured a source — INFO, because nothing is wrong;
    *   - a cluster configured one this process will scrape — INFO, naming it, because "which clusters is this
    *     process measuring" is otherwise unanswerable after the fact;
    *   - a cluster configured one this build cannot read — WARN, because an operator has written
    *     configuration that is having no effect, and that is exactly the case ADR-005's "say which keys are
    *     ignored" rule exists for.
    */
  private def startupLog[F[_]: Async](
      profiles: List[SourceProfile],
      querySources: Set[ClusterId],
      logger: StructuredLogger[F]
  ): F[Unit] = {
    val measured = profiles.filter(_.isMeasurable).map(_.cluster.value)
    val queryable = profiles.filter(profile => querySources.contains(profile.cluster)).map(_.cluster.value)
    val unreadable = profiles.filter(profile =>
      profile.hasSource && !profile.isMeasurable && !querySources.contains(profile.cluster)
    )

    logger
      .info(
        "no cluster configures kui.metrics.sources, so every cluster reports metrics as not configured " +
          "and the dashboard's metrics cards keep their 'not measured' sentence"
      )
      .whenA(profiles.forall(!_.hasSource)) *>
      logger
        .info(Map("metrics.declaredSources" -> measured.mkString(",")))(
          s"${measured.size} cluster(s) name a Prometheus metrics source and will be scraped every " +
            "kui.metrics.scrapeInterval; their throughput cards draw a series rather than a sentence"
        )
        .whenA(measured.nonEmpty) *>
      logger
        .info(Map("metrics.querySources" -> queryable.mkString(",")))(
          s"${queryable.size} cluster(s) name a Prometheus API source and have an on-demand query provider; " +
            "their public metric sections remain not configured until a server-owned Kafka metrics catalog " +
            "maps those queries"
        )
        .whenA(queryable.nonEmpty) *>
      unreadable.traverse_(profile =>
        logger.warn(Map("metrics.unreadableSource" -> profile.cluster.value))(
          profile.unreadableReason.getOrElse(SourceAccess.unreadableSource(profile.cluster))
        )
      )
  }
}
