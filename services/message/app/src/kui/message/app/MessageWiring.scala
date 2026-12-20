package kui.message.app

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import cats.{Functor, Monad, Parallel}
import fs2.io.file.Files
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Meter
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cache.CacheMetrics
import kui.config.{ClusterConfig, HttpTlsConfig, LiveClusterState, UrlPolicy}
import kui.contracts.capability.ServiceCapabilities
import kui.filter.{CelFilterEngine, FilterLimits, FilterMetrics, MessageFilterPort}
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.Sse
import kui.http.upstream.HttpTls
import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, Secret}
import kui.message.api.{MessageApi, MessageRoutes}
import kui.message.application.cursor.CursorCodec
import kui.message.application.produce.{MutationGuard, ProduceUseCase, ResendUseCase}
import kui.message.application.purge.{PurgeToken, PurgeUseCase}
import kui.message.application.{BrowseUseCase, FilterUseCase, RecordMasking, TrackUseCase}
import kui.message.domain.ports.{BrowseCluster, ClusterProfileSource}
import kui.message.infrastructure.{
  BrowseTuning,
  CelFilterSource,
  ClusterSerdeSource,
  ConfiguredClusterProfiles,
  ConfiguredRecordMasking,
  KafkaBrowseConsumer,
  KafkaRecordDeleter,
  KafkaRecordProducer,
  KafkaRecordSource,
  MaskingMetrics
}
import kui.observability.Telemetry
import kui.observability.audit.LoggingAuditSink
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.serde.{
  ClusterSerdes,
  SerdeFactory,
  SerdeMetrics,
  SerdeProfile,
  SerdeRegistry,
  SerdeRegistryMetrics
}

/** Everything the message service needs in order to be served, with no listener started.
  *
  * The same shape as `ClusterWiring` and `TopicWiring`, for the same reason (ADR-010): stopping one step
  * short of a running server is what lets the all-in-one deployment take these routes, add every other
  * service's, and start one listener over the lot.
  */
final case class MessageServer[F[_]](
    routes: List[ServerEndpoint[Fs2Streams[F], F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The message service's composition root: the one place in this service that constructs anything concrete.
  *
  * ==What it contacts, and when==
  *
  * Nothing. No Kafka connection is opened while this is being built, and none is held afterwards either —
  * which is the difference between this service and the topic service, and it is worth understanding. The
  * topic service keeps a background scrape and a snapshot per cluster because a topic list is a thing you ask
  * about repeatedly. A browse is not: it opens a consumer, reads what was asked for, and closes it. So the
  * only long-lived things here are the serdes, and they are values.
  *
  * That is why a broker being down delays nothing at startup and fails nothing at startup. It shows up where
  * it should — on the stream that tried to read it, as a terminal `error` event naming the cluster.
  *
  * ==Why the `Resource` still matters==
  *
  * `ClusterSerdes` is a `Resource` because a Schema-Registry serde owns an HTTP client and two caches, and a
  * cluster that configures `schemaRegistry` now really does hold all three. Releasing this resource is what
  * closes the connection pool and drops the caches; a cluster with no registry configured still gets a
  * trivial one, so both shapes go down the same code path.
  */
object MessageWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = "kui.message"

  /** How many requests may wait for one of a registry's connections before the transport refuses.
    *
    * Matches `SchemaWiring.MaxQueuedPerRegistry`: `SchemaRegistryConfig.upstream`'s bulkhead admits at most
    * 16 concurrent calls, which equals [[TransportCapacity]]'s finite pool size, so requests rarely queue.
    */
  val MaxQueuedPerRegistry: Int = 4

  /** The capacity of the dedicated connection pool each cluster's configured schema registry receives.
    *
    * Matches `SchemaWiring.TransportCapacity`: the finite pool matches `SchemaRegistryConfig.upstream`'s
    * `maxConcurrent = 16`, so one stalled registry cannot exhaust shared connections or starve healthy
    * clusters into tripping their circuit breakers.
    */
  val TransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(
      finite = 16,
      streaming = 1,
      queuedPerPool = MaxQueuedPerRegistry
    )

  /** Per-cluster cap on concurrently open browse/track/resend Kafka consumers wired by [[make]]. */
  val MaxConcurrentBrowseConsumersPerCluster: Int =
    KafkaBrowseConsumer.DefaultMaxConcurrentPerCluster

  /** Per-cluster cap on concurrently open produce/resend Kafka producers wired by [[make]]. */
  val MaxConcurrentProducersPerCluster: Int =
    KafkaRecordProducer.DefaultMaxConcurrentPerCluster

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`. In the all-in-one deployment this is the same list
    *   every other service was given, read once from the same file — see
    *   [[kui.message.infrastructure.ConfiguredClusterProfiles]] for why this shape does not go through the
    *   HTTP profile client. The cursor signing key is generated here, once per process. That is the honest
    *   shape for the all-in-one deployment, which is one process: a cursor outlives a page but not a restart,
    *   and its one-hour lifetime makes that indistinguishable from expiry to anyone using it. The moment this
    *   service runs as several replicas the key becomes configuration (`kui.streaming.cursorKey`), because a
    *   cursor minted by one replica and rejected by its neighbour is the exact failure the signed cursor
    *   exists to remove — see `CursorCodec.hmacSha256`.
    */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      tuning: BrowseTuning = BrowseTuning.Default
  ): Resource[F, MessageServer[F]] =
    Resource
      .eval(Async[F].delay(UrlPolicy.fromEnv(sys.env)))
      .flatMap(policy =>
        makeWithLiveReadOnly[F](
          clusters,
          policy,
          rbac,
          cursorKey,
          telemetry,
          principals,
          logger,
          readOnlyOf = Async[F].pure[ClusterId => Option[Boolean]](StaticOnly),
          tuning = tuning
        )
      )

  /** [[make]] accepting an explicit [[UrlPolicy]] instead of reading global `sys.env`. */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, MessageServer[F]] =
    make[F](clusters, policy, rbac, cursorKey, telemetry, principals, logger, BrowseTuning.Default)

  /** [[make]] accepting an explicit [[UrlPolicy]] and [[BrowseTuning]]. */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      tuning: BrowseTuning
  ): Resource[F, MessageServer[F]] =
    makeWithLiveReadOnly[F](
      clusters,
      policy,
      rbac,
      cursorKey,
      telemetry,
      principals,
      logger,
      readOnlyOf = Async[F].pure[ClusterId => Option[Boolean]](StaticOnly),
      tuning = tuning
    )

  /** [[make]], with an explicit [[UrlPolicy]] and each cluster's `readOnly` read from a live source on every
    * decision (mirroring `TopicWiring.makeWithLiveReadOnly`).
    *
    * Both `MutationGuard` (via the decorated [[ClusterProfileSource]]) and this service's [[RbacGuard.live]]
    * consult `readOnlyOf` on every request so runtime `readOnly` toggles take effect immediately for produce,
    * resend, and purge without restarting the service.
    *
    * @param readOnlyOf
    *   the live answer, read once per decision. `None` for a cluster means "no opinion", keeping the static
    *   `kui.clusters[]` flag. Unknown clusters always fail closed to read-only at the RBAC guard.
    */
  def makeWithLiveReadOnly[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      readOnlyOf: F[ClusterId => Option[Boolean]],
      tuning: BrowseTuning = BrowseTuning.Default
  ): Resource[F, MessageServer[F]] =
    makeWithLiveClusterState[F](
      clusters,
      policy,
      rbac,
      cursorKey,
      telemetry,
      principals,
      logger,
      clusterStateOf =
        readOnlyOf.map(lookup => (cluster: ClusterId) => LiveClusterState.fromReadOnly(lookup(cluster))),
      tuning = tuning
    )

  /** [[make]], overlaid with a health-aware [[LiveClusterState]] lookup so runtime `readOnly` toggles and
    * runtime cluster deletions take effect without restarting the service.
    *
    * When a cluster transitions to [[LiveClusterState.Removed]], profile lookups hide it (returning 404
    * `KUI-CLUSTER-NOT-FOUND` for reads and mutations) and RBAC cluster flags clear to writable so stale
    * startup `readOnly=true` flags never mask 404s with 403s.
    */
  def makeWithLiveClusterState[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterStateOf: F[ClusterId => LiveClusterState],
      tuning: BrowseTuning = BrowseTuning.Default
  ): Resource[F, MessageServer[F]] =
    makeWithLiveClusterState[F](
      clusters = clusters,
      policy = policy,
      rbac = rbac,
      cursorKey = cursorKey,
      telemetry = telemetry,
      principals = principals,
      logger = logger,
      clusterStateOf = clusterStateOf,
      tuning = tuning,
      limits = MessageApi.RouteLimits.Default
    )

  /** [[makeWithLiveClusterState]] accepting explicit [[MessageApi.RouteLimits]] so route-level limits and
    * application use-case limits are owned in one place and cannot diverge.
    */
  def makeWithLiveClusterState[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterStateOf: F[ClusterId => LiveClusterState],
      tuning: BrowseTuning,
      limits: MessageApi.RouteLimits
  ): Resource[F, MessageServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      browseInstruments <- Resource.eval(Sse.instruments[F](telemetry, MessageRoutes.StreamName))
      interceptors <- Resource.eval(MessageApi.interceptors[F](telemetry, rejections, logger))
      configured = ConfiguredClusterProfiles.of[F](clusters)
      profiles = liveClusterProfiles[F](configured, clusterStateOf)
      liveClusterIds: F[List[ClusterId]] = clusterStateOf.map(lookup =>
        configured.ids.filterNot(id => lookup(id) == LiveClusterState.Removed)
      )
      cacheMetrics <- Resource.eval(CacheMetrics.otel4s[F](meter))
      registryMetrics <- Resource.eval(SerdeRegistryMetrics.otel4s[F](meter))
      serdes <- serdesFor[F](clusters, policy, telemetry, logger, cacheMetrics, registryMetrics)
      signingKey <- Resource.eval(cursorKeyFor[F](cursorKey, logger))
      // One CEL engine per cluster (MS-007). It is a `Resource` because it owns a bounded, TTL'd cache of
      // compiled programs, and it is built here rather than on the first filtered browse because CEL's
      // first compile in a JVM is slower than a filter's whole per-record deadline — warming it at startup
      // is what stops the first records of the first filtered browse timing out for no visible reason.
      filterEngines <- filterEnginesFor[F](clusters, meter, cacheMetrics)
      filterSource = new CelFilterSource[F](filterEngines)
      openConsumer <- Resource.eval(
        KafkaBrowseConsumer.boundedResource[F](
          configured.connectionFor,
          logger,
          MaxConcurrentBrowseConsumersPerCluster
        )
      )
      source = new KafkaRecordSource[F](openConsumer, tuning)
      serdeMetrics <- Resource.eval(SerdeMetrics.otel4s[F](meter))
      serdeSource = new ClusterSerdeSource[F](serdes, serdeMetrics)
      // DM-001, ADR-023. The masking engine's first production caller: rules come from this process's
      // own `kui.clusters[].masking[]`, and the mask is applied inside the read, at the decode, so that
      // every consumer of a decoded record — the record event, both filters, the DTO — sees the same
      // masked value. There is no second placement that satisfies "before any DTO leaves the service"
      // for all of them at once.
      masking <- Resource.eval(maskingFor[F](clusters, meter))
      _ <- Resource.eval(describeMasking[F](clusters, logger))
      browse = BrowseUseCase.makeWithDeadline[F](
        profiles,
        serdeSource,
        source,
        CursorCodec.hmacSha256[F](signingKey),
        filterSource,
        masking
      )
      filters = FilterUseCase.make[F](profiles, filterSource)
      // A track reads through the same record source a browse does, so the seek arithmetic and the
      // decoding have one implementation: what a track matches on is exactly what the browse screen would
      // have shown for the same record.
      track = TrackUseCase.makeAsync[F](profiles, serdeSource, source, masking, limits.browse)
      // ADR-047's three parts, wired once and shared by both writes. The guard is the only way this
      // service changes a cluster: it holds the read-only refusal and the audit record, and it is what
      // returns the result, so a use case cannot be added that writes without going through them.
      //
      // Who did it is not wired here. It is a parameter of every `guard` call, threaded from the
      // principal the gateway signed and the route verified (ADR-020), so an audit record names the
      // person who made the request rather than a constant this file chose.
      guard = MutationGuard.make[F](profiles, LoggingAuditSink.make[F](logger), logger)
      producers <- Resource.eval(
        KafkaRecordProducer.boundedResource[F](
          configured.connectionFor,
          logger,
          MaxConcurrentProducersPerCluster
        )
      )
      produce = ProduceUseCase.make[F](producers, serdeSource, guard)
      // A resend reads through the same record source a browse does, so the seek arithmetic has one
      // implementation, and it is bounded by the same budget a browse is — a copy of ten million
      // records is refused by a ceiling rather than attempted.
      resend = ResendUseCase.make[F](producers, source, guard, limits.browseBudget, limits.resend)
      // The purge (MS-008). It is the one operation in this service that takes data away, so it gets
      // its own port and its own admin client rather than borrowing the browse consumer's: emptying a
      // topic is a pair of admin calls — `listOffsets` for the plan, `deleteRecords` for the apply —
      // and neither belongs on a consumer that exists to read records.
      //
      // The plan is signed with the same `kui.streaming.cursorKey` the browse cursor uses (ADR-026):
      // one secret and one rotation procedure, with the two uses kept apart by the operation name
      // inside the payload.
      adminMetrics <- Resource.eval(AdminMetrics.otel[F](telemetry))
      adminPool <- AdminClientPool.resource[F](adminMetrics, Some(logger))
      deleter = new KafkaRecordDeleter[F](adminPool, configured.connectionFor, logger)
      purge = PurgeUseCase.make[F](
        deleter,
        profiles,
        guard,
        PurgeToken.make[F](signingKey),
        logger
      )
      // Readiness is deliberately empty, and for a stronger reason than the topic service's. "Can this
      // service answer" is true as soon as it is wired: it holds no snapshot, so there is nothing to be
      // waiting for. A readiness check that dialled a broker would take the message service out of
      // rotation whenever *one* cluster was slow, which would take browsing away from every other
      // cluster at the same time.
      readiness = List.empty[ReadinessCheck[F]]

      // The permission check this service runs for itself, over the same declaration on the same
      // endpoints the gateway read (ADR-021). Read-only follows `readOnlyOf` with fail-closed unknown
      // cluster semantics, so a produce, resend, or purge against a cluster toggled read-only is refused
      // immediately whether or not the gateway was asked.
      permissions = RbacGuard.live[F](
        rbac,
        liveClusterFlagsFromState[F](clusters, clusterStateOf),
        logger
      )
    } yield MessageServer(
      routes = MessageApi.routes[F](
        browse,
        filters,
        track,
        produce,
        resend,
        purge,
        liveClusterIds,
        readiness,
        principals,
        rejections,
        logger,
        browseInstruments,
        permissions,
        limits
      ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = MessageApi.capabilityDocument[F](liveClusterIds)
    )

  /** The lookup [[make]] passes: no live opinion about any cluster, so every flag is the static one. */
  private val StaticOnly: ClusterId => Option[Boolean] = _ => None

  /** The message domain's profile port, with each cluster's `readOnly` overlaid from `readOnlyOf`.
    *
    * `readOnlyOf` is read once per call and only overrides a cluster the underlying port already knows: it
    * never adds a cluster, never removes one, and never changes a name. A `None` answer keeps the static
    * flag.
    */
  private[app] def liveReadOnlyProfiles[F[_]: Monad](
      underlying: ClusterProfileSource[F],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): ClusterProfileSource[F] =
    liveClusterProfiles[F](
      underlying,
      readOnlyOf.map(lookup => (cluster: ClusterId) => LiveClusterState.fromReadOnly(lookup(cluster)))
    )

  private[app] def liveClusterProfiles[F[_]: Monad](
      underlying: ClusterProfileSource[F],
      clusterStateOf: F[ClusterId => LiveClusterState]
  ): ClusterProfileSource[F] =
    new ClusterProfileSource[F] {
      def cluster(id: ClusterId): F[Either[KuiError, BrowseCluster]] =
        underlying.cluster(id).flatMap {
          case left @ Left(_) => left.pure[F]
          case Right(profile) =>
            clusterStateOf.map { lookup =>
              lookup(profile.id) match {
                case LiveClusterState.Unloaded => profile.asRight[KuiError]
                case LiveClusterState.Present(readOnly) =>
                  profile.copy(readOnly = readOnly).asRight[KuiError]
                case LiveClusterState.Removed =>
                  ApplicationError
                    .NotFound("cluster", id.value, ErrorCode.ClusterNotFound)
                    .asLeft[BrowseCluster]
              }
            }
        }
    }

  /** The service guard's live cluster flags, preserving fail-closed unknown-cluster behavior.
    *
    * Known clusters use `readOnlyOf` when it has an opinion and fall back to [[clusterFlagsFor]] otherwise. A
    * cluster not present in `clusters` is always treated as read-only even if `readOnlyOf` reports otherwise.
    */
  private[app] def liveClusterFlags[F[_]: Functor](
      clusters: List[ClusterConfig],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): F[ClusterId => ClusterFlags] =
    RbacGuard.liveClusterFlags[F](clusters, readOnlyOf)

  private[app] def liveClusterFlagsFromState[F[_]: Functor](
      clusters: List[ClusterConfig],
      clusterStateOf: F[ClusterId => LiveClusterState]
  ): F[ClusterId => ClusterFlags] =
    RbacGuard.liveClusterFlagsFromState[F](clusters, clusterStateOf)

  /** The read-only flag this service's own permission check applies to a cluster.
    *
    * Fails closed: a cluster this process does not configure is treated as read-only, so an altering request
    * naming it is refused with `KUI-FORBIDDEN` rather than waved through as writable — the same rule the
    * ksql, alerts and metrics services apply. Reads are unaffected and still answer `KUI-CLUSTER-NOT-FOUND`.
    */
  private[app] def clusterFlagsFor(clusters: List[ClusterConfig]): ClusterId => ClusterFlags =
    cluster => ClusterFlags(clusters.find(_.id == cluster).forall(_.readOnly))

  /** The record mask this process browses and tracks through, over a metrics adapter that really records.
    *
    * ==Why this is a named function and not two lines inside [[make]]==
    *
    * It is the only place in the running product that decides which `MaskingMetrics` the mask is handed, and
    * that choice had no case at all. `MaskingMetrics.otel4s[F](meter)` → `MaskingMetrics.noop[F].pure[F]` is
    * one compiling, `-Werror`-clean line under which `kui.masking.applied` — declared in wave 1, given its
    * first writer in wave 10 — is never emitted in production again, with `services.message.__.test`
    * reporting 1442/1442 SUCCESS (W10-04/F2). `MaskingMetricsSuite` drives the real adapter directly and
    * `ConfiguredRecordMaskingSuite` drives a counting fake; neither can see which of the two RUNS, because
    * neither is reached from here.
    *
    * `private[app]` is the same widening `describeMasking` already carries and it is here for the same
    * reason: a rule nothing can reach is a rule nothing can gate. `MessageWiringSuite` takes this function,
    * hands it a meter backed by an in-memory SDK reader, masks a topic through the result and reads the point
    * back — an assertion about what the process holds rather than about either adapter on its own.
    *
    * The two metric families wired beside this one — `CacheMetrics` and `FilterMetrics` — have no such seam
    * yet and are still guarded by a source read in that suite, which says so plainly.
    */
  private[app] def maskingFor[F[_]: Async](
      clusters: List[ClusterConfig],
      meter: Meter[F]
  ): F[RecordMasking[F]] =
    MaskingMetrics.otel4s[F](meter).map(ConfiguredRecordMasking.of[F](clusters, _))

  /** One CEL filter engine per configured cluster.
    *
    * Per cluster and not per process, because the compiled-program cache is keyed on a cluster: a filter is
    * written against one cluster's records, and an operator reading cache statistics is asking about one
    * cluster at a time. A cluster with no engine is refused a filter with `KUI-UNSUPPORTED` rather than
    * quietly matching everything — see `CelFilterSource`, which is the only file in this service that names
    * CEL at all.
    */
  private def filterEnginesFor[F[_]: Async](
      clusters: List[ClusterConfig],
      meter: org.typelevel.otel4s.metrics.Meter[F],
      cacheMetrics: CacheMetrics[F]
  ): Resource[F, Map[ClusterId, MessageFilterPort[F]]] =
    Resource
      .eval(FilterMetrics.otel4s[F](meter))
      .flatMap(metrics =>
        clusters.traverse(cluster =>
          CelFilterEngine
            .resource[F](cluster.id, FilterLimits.default, metrics, cacheMetrics)
            .map(cluster.id -> _)
        )
      )
      .map(_.toMap)

  /** The configured key, or a fresh one, saying out loud which of the two happened.
    *
    * A cursor minted by one replica and rejected by its neighbour is the exact failure the signed cursor
    * exists to remove, and it looks to a user like a "load more" button that works one press in two. The one
    * deployment where a generated key is right is the one this log line lets an operator confirm they are in.
    */
  private[app] def cursorKeyFor[F[_]: Async](
      configured: Option[Secret[String]],
      logger: StructuredLogger[F]
  ): F[Secret[Array[Byte]]] =
    configured match {
      case Some(secret) =>
        val bytes = secret.value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
        if bytes.length < CursorKeyBytes then
          Async[F].raiseError(
            new IllegalArgumentException(s"kui.streaming.cursorKey must be at least $CursorKeyBytes bytes")
          )
        else
          Async[F]
            .pure(Secret(bytes))
            .flatTap(_ =>
              logger.info("browse cursors are signed with the configured kui.streaming.cursorKey")
            )
      case None =>
        newCursorKey[F].flatTap(_ =>
          logger.info(
            "no kui.streaming.cursorKey is configured; browse cursors are signed with a key generated " +
              "for this process. A second replica rejects this one's cursors. Configure the key before " +
              "running more than one."
          )
        )
    }

  /** A fresh signing key for this process's cursors.
    *
    * `SecureRandom` and not a fixed literal: a predictable key would let anyone mint a cursor naming any
    * cluster, and a cursor is trusted precisely because it was signed.
    *
    * `private[app]` so that `MessageWiringSuite` can take two keys and compare them. Reaching it through
    * `make` would need a Kafka client and a registry; this module had no test source at all until then.
    */
  private[app] def newCursorKey[F[_]: Async]: F[Secret[Array[Byte]]] =
    Async[F].blocking {
      val bytes = new Array[Byte](CursorKeyBytes)
      new java.security.SecureRandom().nextBytes(bytes)
      Secret(bytes)
    }

  /** 256 bits, which is the block size HMAC-SHA256 wants. */
  val CursorKeyBytes: Int = 32

  /** One `ClusterSerdes` per configured cluster: the built-ins, plus the Schema-Registry serde for every
    * cluster that configures a registry.
    *
    * ==What changed, and why it is worth a paragraph==
    *
    * This function used to pass `List.empty` factories and `SerdeProfile.unconfigured`, which meant every
    * cluster had the built-in serdes and nothing else. The consequence was visible to anyone with a real
    * cluster: an Avro payload has no valid UTF-8 reading and no JSON reading, so it fell all the way to the
    * fallback and rendered as bytes. `libs/serde-confluent` could decode it and nothing constructed the
    * factory; `SerdeResolution.Rules` could route to it and nothing ever built a non-empty `Rules`. Both
    * halves existed and neither was reachable, which is this project's characteristic defect and the reason
    * SD-001 and SD-003 are one task.
    *
    * ==The HTTP client==
    *
    * Each cluster with a configured `schemaRegistry` gets its own dedicated `HttpTls` connection pool sized
    * by [[TransportCapacity]] alongside its own `UpstreamClient` (bulkhead, circuit breaker, failover list),
    * matching `SchemaWiring`. A single stalled registry can only hold its own connections and cannot starve a
    * healthy cluster's registry into timing out and opening its circuit breaker. Clusters with no
    * `schemaRegistry` open no pool at all.
    *
    * A registry that cannot be reached does not fail this step. The factory probes it, and a failure becomes
    * a disabled `SchemaRegistry` row in the picker carrying the reason (ADR-032), while the rest of the
    * cluster's serdes work normally. The row is not permanent: `ClusterSerdes` probes again once per cooldown
    * while serdes are being asked for, and swaps the serde in once the registry answers.
    */
  private[app] def serdesFor[F[_]: Async](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F]
  ): Resource[F, Map[ClusterId, ClusterSerdes[F]]] =
    Resource
      .eval(telemetry.meter(Instrumentation).flatMap(SerdeRegistryMetrics.otel4s[F]))
      .flatMap(serdesFor[F](clusters, policy, telemetry, logger, metrics, _))

  private[app] def serdesFor[F[_]: Async](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F],
      registryMetrics: SerdeRegistryMetrics[F]
  ): Resource[F, Map[ClusterId, ClusterSerdes[F]]] = {
    val clustersById = clusters.iterator.map(cluster => cluster.id -> cluster).toMap
    val registry = SerdeRegistry.dynamic[F](
      factoriesFor = profile =>
        clustersById.get(profile.cluster) match {
          case Some(cluster) => factoriesFor[F](cluster, policy, telemetry, logger, metrics)
          case None => Resource.pure[F, List[SerdeFactory[F]]](Nil)
        },
      metrics = registryMetrics,
      log = Some(logger)
    )
    for {
      _ <- Resource.eval(clusters.traverse_(describe[F](_, logger)))
      built <- clusters.parTraverse { cluster =>
        val profile = SerdeProfile(
          cluster.id,
          ProfileVersion,
          ClusterSerdeFactories.rules(cluster),
          Map.empty[String, String]
        )
        registry.forCluster(profile).map(cluster.id -> _)
      }
    } yield built.toMap
  }

  /** One dedicated HTTP connection pool for this cluster's registry, or none at all when absent.
    *
    * A cluster with no `schemaRegistry` opens no client and registers no upstream instruments.
    */
  private def factoriesFor[F[_]: Async](
      cluster: ClusterConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F]
  ): Resource[F, List[SerdeFactory[F]]] =
    if cluster.schemaRegistry.isDefined then
      HttpTls
        .finiteResource[F](
          HttpTlsConfig.Default,
          policy,
          TransportCapacity.finite,
          TransportCapacity.queuedPerPool
        )
        .flatMap(backend =>
          ClusterSerdeFactories.resourceForCluster[F](cluster, backend, telemetry, logger, metrics, policy)
        )
    else Resource.pure[F, List[SerdeFactory[F]]](Nil)

  /** One INFO line per cluster that configures masking, saying how many rules are in force.
    *
    * "Was this deployment masking anything?" is unanswerable after the fact unless the process said so at
    * startup, and it is the first question asked when a field turns up in full where it should not have — or,
    * more often, when a field an operator can see on a screen turns up as asterisks and nobody remembers why.
    *
    * The **count** and never the rules. A masking rule names the fields and the topics an operator thought
    * were worth hiding, which is itself a map of where this cluster's secrets are; putting that roster into
    * `docker logs` would undo a share of what the rules are for. `MaskingConfig.toString` makes the same
    * choice for the same reason, and this line is what stops the two from disagreeing.
    *
    * `private[app]` rather than `private`, and the widening is the point of it. `MaskingConfigSuite` asserts
    * this discipline for `ClusterConfig.toString`; this is the second place that prints the same fact and it
    * is the one an operator actually reads, and it had no case at all — changing `.size` to the list printed
    * every masked field name and topic pattern into `docker logs` with `./scripts/run-tests.sh` green
    * (W9-06/F3). A rule nothing can reach is a rule nothing can gate, so the seam is landed here and
    * `MessageWiringSuite` drives it over a captured logger.
    */
  private[app] def describeMasking[F[_]: Async](
      clusters: List[ClusterConfig],
      logger: StructuredLogger[F]
  ): F[Unit] =
    clusters.filter(_.masking.nonEmpty).traverse_ { cluster =>
      logger.info(
        s"cluster '${cluster.id.value}' masks browsed and tracked records with " +
          s"${cluster.masking.rules.size} rule(s) (ADR-023, DM-001). Masking is never applied on produce " +
          "or resend"
      )
    }

  /** One INFO line per cluster that configures a registry.
    *
    * "Which registry is this cluster decoding against?" is the first question asked when a payload renders
    * unexpectedly, and after the fact it is unanswerable unless the process said so at startup. The address
    * is safe to log — it is the operator's own text and `SchemaRegistrySettings` prints no credential — and
    * the mechanism is named without its secret.
    */
  private[app] def describe[F[_]: Async](
      cluster: ClusterConfig,
      logger: StructuredLogger[F]
  ): F[Unit] =
    cluster.schemaRegistry.traverse_ { settings =>
      val addresses = ClusterSerdeFactories.addresses(settings).toList.map(_.value).mkString(", ")
      logger.info(
        s"cluster '${cluster.id.value}' decodes registry payloads against $addresses " +
          s"(${settings.auth.describe})"
      ) *>
        Async[F].whenA(!ClusterSerdeFactories.canAuthenticate(settings.auth))(
          logger.warn(
            s"cluster '${cluster.id.value}' configures a schema registry auth mechanism that cannot be " +
              "honoured; registry calls from this process will be made anonymously"
          )
        )
    }

  /** The profile version the serde registry keys its caches on.
    *
    * One, and constant, because a statically configured cluster's serde profile changes when the process is
    * restarted with a different file — and a restart replaces the cache along with everything else. It starts
    * mattering when profiles can be edited at run time (M5).
    */
  val ProfileVersion: Long = 1L
}
