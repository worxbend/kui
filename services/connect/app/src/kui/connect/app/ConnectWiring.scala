package kui.connect.app

import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import cats.{Functor, Monad, Parallel}
import org.typelevel.log4cats.StructuredLogger
import sttp.client4.Backend
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.config.{
  ClusterConfig,
  ConnectClusterSettings,
  HttpTlsConfig,
  SafeUrl,
  UpstreamAuthConfig,
  UrlPolicy
}
import kui.connect.api.{ConnectApi, ConnectCapabilities}
import kui.connect.application.*
import kui.connect.domain.ConnectWorkerPort
import kui.connect.infrastructure.*
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.upstream.{HttpTls, UpstreamClient, UpstreamConfig}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, ConnectName, PositiveInt}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the connect service needs in order to be served, with no listener started.
  *
  * The same shape as every other service's (ADR-010): stopping one step short of a running server is what
  * lets the all-in-one deployment take these routes, add the rest, and start one listener over the lot.
  */
final case class ConnectServer[F[_]](
    routes: List[ServerEndpoint[Any, F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The connect service's composition root.
  *
  * ==What it contacts, and when==
  *
  * Nothing. Building this opens no connection to any worker: an `UpstreamClient` is a circuit breaker, a
  * bulkhead and a failover list around a connection pool, and the pool dials on first use. A Connect cluster
  * that is down therefore delays no start-up and fails no start-up — the service starts, the capability
  * report says that cluster is degraded, and the screen says why.
  *
  * ==What it builds per Connect cluster, and what it does not==
  *
  * A cluster with no `connect` block gets **no client at all**: no HTTP pool, no circuit breaker, no upstream
  * metric series. `SchemaWiring`'s argument, which is not a micro-optimisation — an idle upstream publishes a
  * permanently zero series on every dashboard that charts it, and a metric nothing can ever make non-zero is
  * one an operator learns to ignore. The cluster still appears in the capability report, as `not_configured`,
  * which is the fact the browser needs in order to hide the row rather than break on it.
  *
  * Each configured Connect cluster gets its **own** upstream client, named after the cluster and the Connect
  * cluster, over its **own** connection pool. One shared breaker would mean one broken Connect cluster
  * pausing KUI's calls to the healthy ones, which is precisely the coupling the breaker exists to prevent —
  * and one shared pool is the same coupling one layer down. The process-wide pool this replaced had ten
  * connections for every Connect worker and OAuth issuer together, so two stalled workers could hold all ten
  * and starve healthy workers until their breakers opened. And this service is the first where two of them
  * routinely belong to *one* Kafka cluster, so the name carries both.
  */
object ConnectWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = ConnectService.Instrumentation

  /** How many requests may be in flight to one Connect cluster at once.
    *
    * Eight, and smaller than the schema service's sixteen on purpose. A Connect worker serves its REST API
    * from the same JVM that runs the connector tasks, and its herder serialises anything that touches the
    * configuration; a burst of KUI requests is felt by the data plane, not just by an API. Eight is more than
    * a screen can generate — one list request per poll, plus whatever an operator clicks — and few enough
    * that KUI cannot be the reason a connector falls behind.
    */
  val MaxConcurrentPerWorker: PositiveInt = PositiveInt.unsafe(8)

  /** How many times a call is repeated when an address refuses a connection.
    *
    * Only the reads are ever repeated, and not because of this number: `RetryPolicy.IdempotentMethods` is
    * `GET`, `HEAD` and `OPTIONS`, so the `PUT` behind a pause and the `POST` behind a restart are never
    * retried whatever this says. That is the right split — a repeated restart is a second delivery gap — and
    * it is the reason a failover list is safe to give a service that has three mutations in it.
    */
  val MaxRetries: Int = 2

  /** How many requests may wait for one of a worker's connections before the transport refuses.
    *
    * Small, because almost nothing waits: the bulkhead admits no more calls than the pool has connections
    * (see [[TransportCapacity]]), and OAuth token refreshes use their own dedicated pool
    * ([[TokenTransportCapacity]]).
    */
  val MaxQueuedPerWorker: Int = 4

  /** The capacity of the connection pool each configured Connect worker gets.
    *
    * The finite pool is exactly [[MaxConcurrentPerWorker]], so the bulkhead and the pool agree about how many
    * calls one Connect cluster may have in flight. The streaming pool is a single connection because nothing
    * this service sends a worker is read as a stream; `HttpTls` requires it to exist, not to be used.
    */
  val TransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(
      finite = MaxConcurrentPerWorker.value,
      streaming = 1,
      queuedPerPool = MaxQueuedPerWorker
    )

  /** Dedicated small connection pool for an OAuth token issuer so stalled worker requests never starve token
    * refreshes and slow token refreshes never consume worker slots.
    */
  val TokenTransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(
      finite = 2,
      streaming = 1,
      queuedPerPool = 2
    )

  /** Builds everything except the listener.
    *
    * @param clusters
    *   the configured clusters, from `kui.clusters[]`, read from the same file this process already loaded.
    *   Unlike the consumer and topic services this one needs no credentials from the cluster service: a
    *   Connect cluster's addresses and credentials are its own configuration block.
    * @param policy
    *   the address restriction applied to every worker URL. It is a parameter rather than `UrlPolicy.Strict`,
    *   because a Connect cluster is very often the one upstream that legitimately lives on a private network
    *   — `http://kafka-connect:8083` inside a Compose network is the ordinary arrangement — and the
    *   operator's `KUI_ALLOW_PRIVATE_UPSTREAMS` is what decides it.
    */
  def make[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F]
  ): Resource[F, ConnectServer[F]] =
    makeWithLiveReadOnly[F](
      clusters,
      policy,
      rbac,
      telemetry,
      principals,
      logger,
      readOnlyOf = Async[F].pure[ClusterId => Option[Boolean]](StaticOnly)
    )

  /** [[make]], with each cluster's `readOnly` read from a live source on every decision (mirroring
    * `TopicWiring.makeWithLiveReadOnly`).
    *
    * Both `MutationGuard` (via the decorated [[ClusterConnectSource]]) and this service's [[RbacGuard.live]]
    * consult `readOnlyOf` on every request so runtime `readOnly` toggles take effect immediately without
    * restarting the service. Unknown clusters preserve existing writable-at-guard semantics so the use case
    * continues to answer `KUI-CLUSTER-NOT-FOUND`.
    */
  def makeWithLiveReadOnly[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): Resource[F, ConnectServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      interceptors <- Resource.eval(ConnectApi.interceptors[F](telemetry, rejections, logger))

      // One connection pool per configured Connect worker, and none at all when no cluster configures Connect.
      workers <- workersFor[F](clusters, policy, telemetry, logger)
      _ <- Resource.eval(startupLog[F](clusters, logger))

      configured = new ConfiguredConnectSource[F](clusters, workers)
      sources = liveReadOnlySource[F](configured, readOnlyOf)

      audit = LoggingConnectorOperationSink.make[F](logger)
      // Who did it is not wired here. It is a parameter of every `guard` call, threaded from the principal
      // the gateway signed and the route verified (ADR-020), so an audit line names the person who made
      // the request rather than a constant this file chose.
      guard = MutationGuard.make[F](sources, audit, logger)
      useCases = ConnectUseCases.make[F](sources, guard)
      capabilities = ConnectCapabilities.make[F](sources, logger)

      // Readiness is deliberately empty, for the schema service's reason: "can this service answer" is true
      // as soon as it is wired. A check that waited for a worker would take the connect service out of
      // rotation whenever an *optional* dependency was slow — turning a component KUI treats as hostile
      // into a reason for KUI itself to be restarted.
      readiness = List.empty[ReadinessCheck[F]]

      // The permission check this service runs for itself, over the same declaration on the same endpoints
      // the gateway read (ADR-021). Read-only follows `readOnlyOf` with fallback to this process's own
      // `kui.clusters[]`, so a pause on a read-only cluster is refused here whether or not the gateway was
      // asked.
      permissions = RbacGuard.live[F](
        rbac,
        liveClusterFlags[F](clusters, readOnlyOf),
        logger
      )
    } yield ConnectServer(
      routes = ConnectApi.routes[F](
        useCases,
        readiness,
        capabilities,
        principals,
        rejections,
        logger,
        permissions
      ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = ConnectApi.capabilityDocument[F](capabilities, logger)
    )

  private val StaticOnly: ClusterId => Option[Boolean] = _ => None

  /** The connect application's cluster source, with each cluster's `readOnly` overlaid from `readOnlyOf`. */
  private[app] def liveReadOnlySource[F[_]: Monad](
      underlying: ClusterConnectSource[F],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): ClusterConnectSource[F] =
    new ClusterConnectSource[F] {
      private def overlay(lookup: ClusterId => Option[Boolean])(
          view: ConnectProfileView
      ): ConnectProfileView =
        lookup(view.cluster).fold(view)(readOnly => view.copy(readOnly = readOnly))

      def profileOf(cluster: ClusterId): F[Either[KuiError, ConnectProfileView]] =
        underlying.profileOf(cluster).flatMap {
          case left @ Left(_) => left.pure[F]
          case Right(view) => readOnlyOf.map(lookup => Right(overlay(lookup)(view)))
        }

      def all: F[List[ConnectProfileView]] =
        underlying.all.flatMap(views => readOnlyOf.map(lookup => views.map(overlay(lookup))))

      def worker(cluster: ClusterId, connect: ConnectName): F[Option[ConnectWorkerPort[F]]] =
        underlying.worker(cluster, connect)
    }

  /** Live RBAC cluster flags, preserving existing unknown-cluster semantics (writable at guard so the use
    * case answers `KUI-CLUSTER-NOT-FOUND`).
    */
  private[app] def liveClusterFlags[F[_]: Functor](
      clusters: List[ClusterConfig],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): F[ClusterId => ClusterFlags] = {
    val staticById = clusters.map(cluster => cluster.id -> cluster.readOnly).toMap
    readOnlyOf.map { lookup => (cluster: ClusterId) =>
      staticById.get(cluster) match {
        case None => ClusterFlags.Writable
        case Some(staticReadOnly) => ClusterFlags(lookup(cluster).getOrElse(staticReadOnly))
      }
    }
  }

  /** One client per configured Connect cluster, each with its own pool, breaker, bulkhead and failover list.
    *
    * A cluster with no `connect` block contributes nothing, so a deployment that configures no Connect
    * cluster opens no pool at all.
    */
  private def workersFor[F[_]: Async](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[(ClusterId, ConnectName), ConnectWorkerPort[F]]] =
    clusters
      .flatMap(cluster => cluster.connect.map(cluster.id -> _))
      .traverse((cluster, settings) =>
        workerFor[F](cluster, settings, policy, telemetry, logger).map((cluster, settings.name) -> _)
      )
      .map(_.toMap)

  private def workerFor[F[_]: Async](
      cluster: ClusterId,
      settings: ConnectClusterSettings,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, ConnectWorkerPort[F]] =
    for {
      // This Connect cluster's own pool, released with its client.
      transport <- HttpTls.resource[F](HttpTlsConfig.Default, policy, TransportCapacity)
      upstream <- UpstreamClient.resource[F](
        upstreamConfig(cluster, settings, policy),
        transport,
        telemetry,
        ConnectApi.Id,
        logger
      )
      tokenBackend <- tokenBackendFor[F](cluster, settings, policy, telemetry, logger)
      credentials <- ConnectCredentials.fromConfig[F](
        settings.auth,
        tokenBackend,
        logger,
        settings.callTimeout
      )
      // The first URL only decides how each path is joined; which worker a request actually goes to is the
      // resilient backend's decision, because failover may send it to the second address. Every worker in
      // a Connect cluster serves the same REST API and forwards what it cannot answer itself, so a second
      // address is genuine failover rather than a second system.
    } yield new ConnectHttp[F](upstream.backend, settings.urls.head, settings.name, credentials)

  /** `private[app]` so that `ConnectWiringSuite` can read the fields that decide where a request goes.
    *
    * `SchemaWiring`'s seam and its reason: the alternative is a suite that starts a server and watches which
    * port is dialled, which is what that rule had instead of a case — nothing, because building the whole
    * composition root needs a worker to dial. One keyword makes the addresses a value a case can assert.
    *
    * `retryableStatuses` is deliberately **empty**, and `RetryPolicy`'s own scaladoc names the status this is
    * about: Connect's `409` "rebalance in progress". Retrying it inside the call would hide, for as long as
    * the retries last, a state the screen is built to show — and a rebalance routinely outlives two backoffs,
    * so the retry would buy a slower request that reports the same thing. `ErrorCode.ConnectRebalancing` is
    * `retryable = true`, which tells the *caller* to ask again, and the screen polls. ADR-054 §4.
    */
  private[app] def upstreamConfig(
      cluster: ClusterId,
      settings: ConnectClusterSettings,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamConfig(
      // Named per cluster *and* per Connect cluster, because one Kafka cluster routinely has two and a
      // dashboard that said "kafka-connect is failing" would not say which.
      name = s"${ConnectHttp.upstreamName(settings.name)}.${cluster.value}",
      urls = settings.urls,
      callTimeout = settings.callTimeout,
      maxConcurrent = MaxConcurrentPerWorker,
      maxRetries = MaxRetries,
      urlPolicy = policy
    )

  /** The transport for an OAuth token endpoint, which is **not** the worker's resilient backend.
    *
    * That one fails over between the Connect cluster's own addresses; a token request routed to a worker
    * because the issuer was briefly slow would be a request carrying a client secret, sent to the wrong
    * system. It gets its own upstream client, with the same protections and its own name.
    *
    * `None` for the two mechanisms that need no issuer, so a deployment using basic or no authentication
    * opens nothing.
    */
  private def tokenBackendFor[F[_]: Async](
      cluster: ClusterId,
      settings: ConnectClusterSettings,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, Option[Backend[F]]] =
    settings.auth match {
      case UpstreamAuthConfig.OAuth(endpoint, _, _, _) =>
        HttpTls
          .resource[F](HttpTlsConfig.Default, policy, TokenTransportCapacity)
          .flatMap(tokenTransport =>
            UpstreamClient
              .resource[F](
                tokenUpstreamConfig(cluster, settings, endpoint, policy),
                tokenTransport,
                telemetry,
                ConnectApi.Id,
                logger
              )
              .map(client => Some(client.backend))
          )
      case _ => Resource.pure(None)
    }

  /** The token endpoint's own upstream, as a value rather than as an expression inside a `Resource`.
    *
    * Lifted out for the reason [[upstreamConfig]] is `private[app]`: "the issuer's address and *only* the
    * issuer's address" is the whole rule, and while it lived inline the only way to check it was to watch a
    * socket. Aimed at `settings.urls` instead, every case in this service stays green and KUI posts a client
    * secret to a Kafka Connect worker.
    */
  private[app] def tokenUpstreamConfig(
      cluster: ClusterId,
      settings: ConnectClusterSettings,
      endpoint: SafeUrl,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamConfig(
      name = s"${ConnectCredentials.TokenUpstreamName}.${settings.name.value}.${cluster.value}",
      urls = NonEmptyList.one(endpoint),
      callTimeout = settings.callTimeout,
      maxConcurrent = PositiveInt.unsafe(TokenTransportCapacity.finite),
      // A token request is a POST, and a duplicate one costs an extra token rather than an extra side
      // effect: issuers treat client-credentials grants as repeatable.
      maxRetries = 1,
      urlPolicy = policy
    )

  /** One INFO line per Connect cluster an operator configured, and one that says when none is.
    *
    * "Which Connect cluster is this reading?" is the first question asked when the Connect screen shows
    * something unexpected, and after the fact it is unanswerable unless the process said so at startup. The
    * address is safe to log — it is the operator's own text — and the mechanism is named without its secret.
    *
    * The "no Connect cluster configured" line matters as much as the others: it is what tells an operator who
    * expected a Kafka Connect row that KUI is behaving as configured rather than failing.
    */
  private[app] def startupLog[F[_]: Async](
      clusters: List[ClusterConfig],
      logger: StructuredLogger[F]
  ): F[Unit] = {
    val configured = clusters.filter(_.connect.nonEmpty)

    if configured.isEmpty then
      logger.info(
        "no cluster configures kui.clusters.<n>.connect[].url, so every cluster reports the connect " +
          "feature as not configured and no Connect client is opened"
      )
    else
      configured.traverse_(cluster =>
        cluster.connect.traverse_(settings =>
          logger.info(
            Map(
              "cluster.id" -> cluster.id.value,
              "connect.name" -> settings.name.value,
              "connect.urls" -> settings.urls.toList.map(_.value).mkString(","),
              "connect.auth" -> settings.auth.describe
            )
          )(
            s"cluster ${cluster.id.value} reads the Kafka Connect cluster '${settings.name.value}' at " +
              settings.urls.head.value
          )
        )
      )
  }
}
