package kui.consumer.app

import java.nio.charset.StandardCharsets
import java.security.SecureRandom

import scala.concurrent.duration.*

import cats.Parallel
import cats.effect.kernel.{Async, Ref, Resource}
import cats.effect.std.Queue
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import fs2.io.file.Files
import org.typelevel.log4cats.StructuredLogger
import sttp.model.Uri
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cache.CacheMetrics
import kui.cluster.client.{ClusterProfiles, ClusterProfilesConfig, HttpClusterProfiles}
import kui.config.{ClusterConfig, ConsumersConfig, HttpTlsConfig, KuiConfig, UrlPolicy}
import kui.consumer.api.{ConsumerApi, ConsumerCapabilities}
import kui.consumer.application.*
import kui.consumer.domain.{ConsumerGroup, GroupAdminPort, GroupListingPage, OffsetWindow, ResetScope}
import kui.consumer.infrastructure.{ClusterProfileSourceAdapter, ConfiguredProfileSource, KafkaGroupAdminPort}
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.upstream.HttpTls
import kui.kafka.admin.{GroupAdmin, KafkaGroupAdmin, OffsetLookup}
import kui.kafka.{AdminClientPool, AdminMetrics}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId, Offset, Secret, ServiceId, TopicPartition, UserName}
import kui.observability.Telemetry
import kui.observability.audit.LoggingAuditSink
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the consumer service needs in order to be served, with no listener started.
  *
  * The same shape as `ClusterWiring` and `TopicWiring`, and for the same reason (ADR-010): stopping one step
  * short of a running server is what lets the all-in-one deployment take these routes, add every other
  * service's, and start one listener over the lot.
  */
final case class ConsumerServer[F[_]](
    routes: List[ServerEndpoint[Any, F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The consumer service's composition root.
  *
  * ==What it contacts, and when==
  *
  * It opens no Kafka connection while it is being built. `AdminClientPool` creates a client on first use, and
  * the first use is the first background pass, which starts inside the returned `Resource` and runs on its
  * own fiber. A broker that is down therefore delays nothing and fails nothing here: the service starts, the
  * Consumers screen renders, and the cluster's row says why it is empty.
  */
object ConsumerWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = "kui.consumer"

  /** How often each cluster's consumer groups are described in the background, when nothing says otherwise.
    *
    * The value and the reasoning now live in `kui.config.ConsumersConfig`, which is where an operator can
    * turn it; this alias exists so that a caller with no configuration in hand — a test, a tool — still gets
    * the product's answer rather than inventing one.
    */
  val DefaultRefreshInterval: FiniteDuration = ConsumersConfig.DefaultRefreshInterval

  /** How many groups' last-known assignments are kept per process, and for how long.
    *
    * A group's members are a few hundred bytes; two thousand of them are about a megabyte. A cluster with
    * more groups than that is one where an operator opening a detail page during a rebalance is rarer than
    * the memory is expensive.
    */
  val AssignmentCacheSize: Long = 2000L
  val AssignmentCacheTtl: FiniteDuration = 30.minutes

  /** Standalone production entry point: resolves `KUI_ALLOW_PRIVATE_UPSTREAMS` lazily inside `F` and
    * delegates to the explicit-[[UrlPolicy]] overload.
    */
  def standalone[F[_]: {Async, Parallel, Files}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, ConsumerServer[F]] =
    Resource
      .eval(Async[F].delay(UrlPolicy.fromEnv(sys.env)))
      .flatMap(policy => standalone[F](config, telemetry, principals, logger, policy))

  /** Standalone composition root: when `kui.clusterProfiles.url` (or `kui.gateway.services.cluster.url`) is
    * configured, acquires [[HttpClusterProfiles]] over [[HttpTls]] and delegates to [[fromProfiles]] so
    * runtime cluster additions, removals, credential rotations, and `readOnly` toggles propagate live;
    * otherwise logs a startup notice and falls back to static [[make]].
    */
  def standalone[F[_]: {Async, Parallel, Files}](
      config: KuiConfig,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      policy: UrlPolicy
  ): Resource[F, ConsumerServer[F]] = {
    val configured = config.clusterProfiles
    val targetUrl =
      configured.map(_.url).orElse(config.gateway.services.get(ServiceId.unsafe("cluster")).map(_.url))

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
            logger.info("consumer: using live cluster profiles from the cluster service")
          )
          backend <- HttpTls.resource[F](HttpTlsConfig.Default, policy)
          profiles <- HttpClusterProfiles.resource[F](
            uri,
            backend,
            principals,
            UserName.unsafe(ConsumerApi.ServiceName),
            settings,
            telemetry,
            logger
          )
          server <- fromProfiles[F](
            profiles,
            config.rbac,
            config.consumers.refreshInterval,
            config.streaming.cursorKey,
            telemetry,
            principals,
            logger
          )
        } yield server

      case None =>
        Resource.eval(
          logger.info(
            "consumer: neither kui.clusterProfiles.url nor kui.gateway.services.cluster.url is configured; " +
              "falling back to static kui.clusters[]"
          )
        ) *>
          make[F](
            config.clusters,
            config.rbac,
            config.consumers.refreshInterval,
            config.streaming.cursorKey,
            telemetry,
            principals,
            logger
          )
    }
  }

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`. In the all-in-one deployment this is the same list the
    *   cluster service was given, read once from the same file — see [[ConfiguredProfileSource]] for why this
    *   shape does not go through the HTTP profile client.
    * @param refreshInterval
    *   how often each cluster's group snapshot is refreshed in the background, from
    *   `kui.consumers.refreshInterval`.
    * @param cursorKey
    *   the shared key plan tokens are signed with, from `kui.streaming.cursorKey`. `None` means this
    *   deployment configured none, and a fresh one is generated for this process.
    */
  def make[F[_]: {Async, Parallel, Files}](
      clusters: List[ClusterConfig],
      rbac: RbacPolicy,
      refreshInterval: FiniteDuration,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, ConsumerServer[F]] = {
    val profiles = new ConfiguredProfileSource[F](clusters)
    wire[F](
      profiles = profiles,
      portsBuilder = (groupAdmin, offsets) => portsFor[F](profiles, groupAdmin, offsets, logger),
      permissions = RbacGuard.fromPolicy[F](
        rbac,
        cluster => ClusterFlags(clusters.find(_.id == cluster).exists(_.readOnly)),
        logger
      ),
      refreshInterval = refreshInterval,
      cursorKey = cursorKey,
      telemetry = telemetry,
      principals = principals,
      logger = logger,
      afterSnapshots = (_, _) => Resource.unit
    )
  }

  /** Dynamic composition root backed by `services/cluster/client`'s live `ClusterProfiles` (ADR-046).
    *
    * Observes runtime cluster additions, removals, connection updates, and `readOnly` toggles across
    * snapshots, Kafka admin port resolution, mutation guards, and RBAC checks.
    */
  def fromProfiles[F[_]: {Async, Parallel, Files}](
      profiles: ClusterProfiles[F],
      rbac: RbacPolicy,
      refreshInterval: FiniteDuration,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, ConsumerServer[F]] =
    ClusterProfileSourceAdapter.resource[F](profiles).flatMap { profileSource =>
      wire[F](
        profiles = profileSource,
        portsBuilder = (groupAdmin, offsets) => dynamicPortsFor[F](profiles, groupAdmin, offsets, logger),
        permissions = liveRbacGuard[F](rbac, profiles, logger),
        refreshInterval = refreshInterval,
        cursorKey = cursorKey,
        telemetry = telemetry,
        principals = principals,
        logger = logger,
        afterSnapshots = (pool, snapshots) => watchProfileConnections[F](profiles, pool, snapshots, logger)
      )
    }

  private def wire[F[_]: {Async, Parallel, Files}](
      profiles: ClusterProfileSource[F],
      portsBuilder: (GroupAdmin[F], OffsetLookup[F]) => ClusterId => GroupAdminPort[F],
      permissions: RbacGuard[F],
      refreshInterval: FiniteDuration,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      afterSnapshots: (AdminClientPool[F], GroupSnapshots[F]) => Resource[F, Unit]
  ): Resource[F, ConsumerServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      interceptors <- Resource.eval(ConsumerApi.interceptors[F](telemetry, rejections, logger))

      adminMetrics <- Resource.eval(AdminMetrics.otel[F](telemetry))
      pool <- AdminClientPool.resource[F](adminMetrics, Some(logger))
      groupAdmin = KafkaGroupAdmin[F](pool, Some(logger))
      offsets = OffsetLookup.make[F](pool, Some(logger))
      ports = portsBuilder(groupAdmin, offsets)

      cacheMetrics <- Resource.eval(CacheMetrics.otel4s[F](meter))
      snapshots <- GroupSnapshots.resource[F](profiles, ports, refreshInterval, cacheMetrics, logger)
      _ <- afterSnapshots(pool, snapshots)
      lastSeen <- LastSeenAssignments
        .resource[F](AssignmentCacheScope, AssignmentCacheSize, AssignmentCacheTtl, cacheMetrics)

      // The plan-signing key (ADR-045), which is ADR-026's streaming cursor key: one secret, one
      // rotation procedure, and the two uses kept apart by the payload's own version prefix.
      //
      // Configured, because a plan token that only the replica that minted it can verify is a wizard
      // that fails at the last step behind a load balancer, and a key regenerated on restart is a
      // wizard an operator has to compose twice. It falls back to a fresh random rather than refusing
      // to start: one process with no replicas — the quickstart, a laptop — needs no shared secret,
      // and demanding one there would be a worse first five minutes for nothing gained.
      key <- Resource.eval(signingKey[F](cursorKey, logger))
      tokens = PlanToken.make[F](key)

      audit = LoggingAuditSink.make[F](logger)
      // Who did it is not wired here. It is a parameter of every `guard` call, threaded from the
      // principal the gateway signed and the route verified (ADR-020), so an audit record names the
      // person who made the request rather than a constant this file chose.
      guard = MutationGuard.make[F](profiles, audit, snapshots, logger)

      list = GroupListUseCase.make[F](snapshots)
      detail = GroupDetailUseCase.make[F](snapshots, ports, lastSeen, logger)
      // No degraded hint in M4: this service has no source of one yet, and inventing a slower interval
      // from the snapshot's own state would be a policy nothing asked for. The browser then falls back
      // to the refresh interval, which is what the use case answers with.
      lag = LagPollUseCase.make[F](snapshots, refreshInterval, Async[F].pure(None))
      forTopic = GroupsForTopicUseCase.make[F](snapshots)
      reset = OffsetResetUseCase.make[F](ports, guard, profiles, tokens, logger)
      deleteGroup = DeleteGroupUseCase.make[F](ports, guard, logger)
      deleteOffsets = DeleteOffsetsUseCase.make[F](ports, guard, logger)
      capabilities = ConsumerCapabilities.make[F](profiles, snapshots)

      // Readiness is deliberately empty, for the reason the topic service gives: "can this service
      // answer" is true as soon as it is wired. A check that waited for the first pass would take the
      // consumer service out of rotation whenever a coordinator was slow, which is exactly the coupling
      // the snapshot exists to break.
      readiness = List.empty[ReadinessCheck[F]]
    } yield ConsumerServer(
      routes = ConsumerApi.routes[F](
        list,
        detail,
        lag,
        forTopic,
        snapshots,
        reset,
        deleteGroup,
        deleteOffsets,
        readiness,
        capabilities,
        principals,
        rejections,
        logger,
        permissions
      ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = ConsumerApi.capabilityDocument[F](capabilities, logger)
    )

  /** Watches `ClusterProfiles` for cluster removals and connection changes so stale Kafka `Admin` clients and
    * materialized keystores are evicted from `pool` promptly, and group snapshots are invalidated when a
    * cluster's connection changes (excluding metadata-only `name`/`readOnly` updates).
    *
    * Acquired after `pool` and `snapshots` so LIFO release stops this watcher before either dependency
    * closes.
    */
  private[app] def watchProfileConnections[F[_]: Async](
      profiles: ClusterProfiles[F],
      pool: AdminClientPool[F],
      snapshots: GroupSnapshots[F],
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    for {
      known <- Resource.eval(Ref.of[F, Map[ClusterId, ClusterConnection]](Map.empty))
      wake <- Resource.eval(Queue.bounded[F, Unit](1))
      // Register before reading the initial snapshot so changes arriving during startup still wake the loop.
      _ <- Resource.make(profiles.onChange(_ => wake.tryOffer(()).void))(identity)
      _ <- Resource.eval(
        Async[F]
          .defer(profiles.all)
          .flatMap(initial => known.set(initial.view.mapValues(_.connection).toMap))
          .handleErrorWith(err =>
            safeLog(
              logger.warn(err)("failed to read initial cluster connections for consumer admin-client watcher")
            )
          )
      )
      _ <- Stream
        .fromQueueUnterminated(wake)
        .evalMap(_ => reconcileConnections(profiles, known, pool, snapshots, logger))
        .handleErrorWith(err =>
          Stream.eval(
            safeLog(
              logger.warn(err)(
                "consumer admin-client connection watcher stream failed; stopping dynamic reconciliation"
              )
            )
          )
        )
        .compile
        .drain
        .background
    } yield ()

  private def safeLog[F[_]: Async](write: => F[Unit]): F[Unit] =
    Async[F].defer(write).handleError(_ => ())

  private def reconcileConnections[F[_]: Async](
      profiles: ClusterProfiles[F],
      known: Ref[F, Map[ClusterId, ClusterConnection]],
      pool: AdminClientPool[F],
      snapshots: GroupSnapshots[F],
      logger: StructuredLogger[F]
  ): F[Unit] =
    Async[F]
      .defer(profiles.all)
      .flatMap { current =>
        val next = current.view.mapValues(_.connection).toMap
        known.getAndSet(next).flatMap { previous =>
          val removed = previous.keySet.diff(next.keySet).toList.sortBy(_.value)
          val changed = next.toList
            .collect { case (id, connection) if previous.get(id).exists(_ != connection) => id }
            .sortBy(_.value)

          removed.traverse_(id => evictQuietly(pool, id, "cluster removed", logger)) >>
            changed.traverse_ { id =>
              evictQuietly(pool, id, "cluster connection updated", logger) >>
                invalidateQuietly(snapshots, id, "cluster connection updated", logger)
            }
        }
      }
      .handleErrorWith(err =>
        safeLog(logger.warn(err)("failed to reconcile cluster connections for consumer admin-client pool"))
      )

  private def evictQuietly[F[_]: Async](
      pool: AdminClientPool[F],
      id: ClusterId,
      reason: String,
      logger: StructuredLogger[F]
  ): F[Unit] =
    Async[F]
      .defer(pool.evict(id))
      .handleErrorWith(err =>
        safeLog(
          logger.warn(Map("cluster.id" -> id.value), err)(
            s"failed to evict consumer admin client for ${id.value} ($reason)"
          )
        )
      )

  private def invalidateQuietly[F[_]: Async](
      snapshots: GroupSnapshots[F],
      id: ClusterId,
      reason: String,
      logger: StructuredLogger[F]
  ): F[Unit] =
    Async[F]
      .defer(snapshots.invalidate(id, reason))
      .handleErrorWith(err =>
        safeLog(
          logger.warn(Map("cluster.id" -> id.value), err)(
            s"failed to invalidate consumer-group snapshot for ${id.value} ($reason)"
          )
        )
      )

  /** The cluster label the assignment cache's metrics carry.
    *
    * The cache is keyed by `(cluster, group)` and holds every cluster's assignments, so there is no single
    * real cluster to name. `CacheMetrics` wants one, and a made-up slug that says what it is beats picking an
    * arbitrary configured cluster and mislabelling every other cluster's hits as belonging to it.
    */
  private val AssignmentCacheScope: ClusterId = ClusterId.unsafe("all-clusters")

  /** One `GroupAdminPort` per cluster, over the shared admin pool.
    *
    * A function rather than a map so that a cluster the profile source does not know about still produces a
    * port — one that refuses every call with `KUI-CLUSTER-NOT-FOUND`. The alternative, a `Map.apply`, throws,
    * and the one caller that reaches this with an unchecked id is the offset reset: a
    * `NoSuchElementException` there would become a 500 where the honest answer is a 404.
    */
  private def portsFor[F[_]: Async](
      profiles: ConfiguredProfileSource[F],
      admin: GroupAdmin[F],
      offsets: OffsetLookup[F],
      logger: StructuredLogger[F]
  ): ClusterId => GroupAdminPort[F] =
    cluster =>
      profiles.connectionFor(cluster) match {
        case Some(connection) => KafkaGroupAdminPort.make[F](admin, offsets, connection, logger)
        case None => notConfigured[F](cluster)
      }

  /** Dynamic `GroupAdminPort` resolving the live `ClusterConnection` from `ClusterProfiles` on each call. */
  private def dynamicPortsFor[F[_]: Async](
      profiles: ClusterProfiles[F],
      admin: GroupAdmin[F],
      offsets: OffsetLookup[F],
      logger: StructuredLogger[F]
  ): ClusterId => GroupAdminPort[F] =
    cluster =>
      new GroupAdminPort[F] {
        private def withPort[A](run: GroupAdminPort[F] => F[Either[KuiError, A]]): F[Either[KuiError, A]] =
          ClusterProfileSourceAdapter.connectionOf[F](profiles, cluster).flatMap {
            case Left(error) => error.asLeft[A].pure[F]
            case Right(connection) => run(KafkaGroupAdminPort.make[F](admin, offsets, connection, logger))
          }

        def list(states: Set[GroupState]): F[Either[KuiError, GroupListingPage]] =
          withPort(_.list(states))
        def describe(ids: List[GroupId]): F[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
          withPort(_.describe(ids))
        def exists(id: GroupId): F[Either[KuiError, Boolean]] =
          withPort(_.exists(id))
        def offsetWindow(
            group: GroupId,
            scope: ResetScope,
            at: Option[java.time.Instant]
        ): F[Either[KuiError, OffsetWindow]] =
          withPort(_.offsetWindow(group, scope, at))
        def applyOffsets(
            group: GroupId,
            targetOffsets: Map[TopicPartition, Offset]
        ): F[Either[KuiError, Unit]] =
          withPort(_.applyOffsets(group, targetOffsets))
        def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]): F[Either[KuiError, Unit]] =
          withPort(_.deleteOffsets(group, partitions))
        def deleteGroup(id: GroupId): F[Either[KuiError, Unit]] =
          withPort(_.deleteGroup(id))
      }

  /** This service's permission check, over the read-only flags of the live `ClusterProfiles` snapshot.
    *
    * `RbacGuard.live` and not a hand-written decorator. The decorator this replaced forwarded `authorize`,
    * `authorizeWithBody` and `authorizeResources` and nothing else, so the methods `SecuredRoutes` actually
    * calls fell through to the trait's lossy defaults: `authorizeSegments` re-split the decoded path, and
    * `DELETE .../clusters/prod/consumer-groups/dev%2Fx%2Fy` was decided for cluster `dev` and group `y`;
    * `visibilityFilter` answered `_ => true`, so the list, the lag poll and a topic's Consumers tab showed
    * every group to everyone in the all-in-one deployment. `live` overrides every method and reads the flags
    * once per decision.
    *
    * A cluster the snapshot does not hold is writable here, on purpose: the use case is what answers
    * `KUI-CLUSTER-NOT-FOUND` for it, and refusing it here would turn that 404 into a 403.
    */
  private[app] def liveRbacGuard[F[_]: Async](
      rbac: RbacPolicy,
      profiles: ClusterProfiles[F],
      logger: StructuredLogger[F]
  ): RbacGuard[F] =
    RbacGuard.live[F](
      rbac,
      profiles.all.map(current =>
        (cluster: ClusterId) => ClusterFlags(current.get(cluster).exists(_.readOnly))
      ),
      logger
    )

  /** The port for a cluster KUI has never been told about. Every method is the same 404. */
  private def notConfigured[F[_]: Async](cluster: ClusterId): GroupAdminPort[F] = {
    val error: KuiError =
      ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)

    def refuse[A]: F[Either[KuiError, A]] = error.asLeft[A].pure[F]

    new GroupAdminPort[F] {
      def list(states: Set[GroupState]): F[Either[KuiError, GroupListingPage]] = refuse
      def describe(ids: List[GroupId]): F[Either[KuiError, Map[GroupId, ConsumerGroup]]] = refuse
      def exists(id: GroupId): F[Either[KuiError, Boolean]] = refuse
      def offsetWindow(
          group: GroupId,
          scope: ResetScope,
          at: Option[java.time.Instant]
      ): F[Either[KuiError, OffsetWindow]] = refuse
      def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]): F[Either[KuiError, Unit]] =
        refuse
      def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]): F[Either[KuiError, Unit]] = refuse
      def deleteGroup(id: GroupId): F[Either[KuiError, Unit]] = refuse
    }
  }

  /** The configured key, or a fresh one, saying out loud which of the two happened.
    *
    * The log line is not noise. "Your reset wizard stopped working after a deploy" and "your reset wizard
    * stops working every time it lands on the other replica" are both this line's absence, and an operator
    * reading a startup log is the only person positioned to notice before a user does.
    *
    * `private[app]` so that `ConsumerWiringSuite` can assert the generated key's size and freshness without a
    * broker.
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
                "this process. A restart invalidates an open reset wizard, and a second replica rejects " +
                "this one's tokens. Configure the key before running more than one."
            )
          )
    }

  /** 256 bits from the platform's CSPRNG.
    *
    * `new SecureRandom()` and not `SecureRandom.getInstanceStrong`: on Linux the strong instance is
    * `NativePRNGBlocking`, which reads `/dev/random` and can stall a freshly booted container for as long as
    * the kernel takes to gather entropy. The default instance is a CSPRNG seeded from the same source, and is
    * what `TopicWiring` already uses for the same key. The call still runs on the blocking pool, so a slow
    * seed never holds a compute thread.
    */
  private def randomKey(): Array[Byte] = {
    val bytes = new Array[Byte](32)
    new SecureRandom().nextBytes(bytes)
    bytes
  }
}
