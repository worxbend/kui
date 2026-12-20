package kui.ksql.app

import java.nio.charset.StandardCharsets
import java.security.SecureRandom

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import cats.{Functor, Monad, Parallel}
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.config.{
  ClusterConfig,
  HttpTlsConfig,
  KsqlSettings,
  LiveClusterState,
  SafeUrl,
  StreamingConfig,
  UpstreamAuthConfig,
  UrlPolicy
}
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.ReadinessCheck
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.{Sse, SseConfig}
import kui.http.upstream.{HttpTls, UpstreamClient, UpstreamConfig, UpstreamCredentials}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, PositiveInt, Secret}
import kui.ksql.api.{KsqlApi, KsqlCapabilities}
import kui.ksql.application.*
import kui.ksql.infrastructure.*
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the ksql service needs in order to be served, with no listener started.
  *
  * The same shape as every other service's (ADR-010): stopping one step short of a running server is what
  * lets the all-in-one deployment take these routes, add the rest, and start one listener over the lot.
  */
final case class KsqlServer[F[_]](
    routes: List[ServerEndpoint[Fs2Streams[F], F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    capabilities: F[ServiceCapabilities]
)

/** The ksql service's composition root.
  *
  * ==What it contacts, and when==
  *
  * Nothing. Building this opens no connection to any server: an `UpstreamClient` is a circuit breaker, a
  * bulkhead and a failover list around a connection pool, and the pool dials on first use. A ksqlDB that is
  * down therefore delays no start-up and fails no start-up — the service starts, the capability report says
  * that cluster is degraded, and the screen says why.
  *
  * ==One transport per ksqlDB, and two backends over it==
  *
  * Each configured ksqlDB gets its **own** connection pool, sized by [[TransportCapacity]], and around it an
  * `UpstreamClient` for the calls that finish. The **push query uses that server's pool directly**, because a
  * `StreamRequest` needs a `StreamBackend` — which the resilient wrapper is not — and because a bulkhead
  * permit held for the length of a push query is a permit held for minutes, which would let three open
  * queries starve every other call to the same server. `KsqlHttp`'s header says what that trades away and
  * ADR-055 §5 records it.
  *
  * The pool is per server, not per process, for the reason the breaker and the bulkhead are: one process-wide
  * pool of ten connections was shared by every cluster's ksqlDB. A server that stalled within its bulkhead
  * held eight of them and left every other server two; two that stalled held all ten, and a *healthy*
  * server's calls queued for a connection inside their own `callTimeout` — timing out and opening its own
  * breaker for a fault that was not its own. Ten push queries open against one server likewise left none for
  * any other.
  */
object KsqlWiring {

  /** The instrumentation scope this service's tracer and meter are named after. */
  val Instrumentation: String = KsqlService.Instrumentation

  /** How many requests that finish may be in flight to one ksqlDB at once.
    *
    * Eight, and for `ConnectWiring`'s reason rather than by copying its number: a ksqlDB server runs its REST
    * API in the same JVM that runs the persistent queries, and its command runner serialises anything that
    * touches the metastore. A burst of KUI requests is felt by the stream processing, not just by an API.
    * Eight is more than a screen can generate — one object listing per poll, plus whatever an operator runs —
    * and few enough that KUI cannot be the reason a query falls behind.
    *
    * Push queries are outside this bound entirely, which is the trade this object's header states; they are
    * bounded by [[MaxPushQueriesPerServer]] instead.
    */
  val MaxConcurrentPerServer: PositiveInt = PositiveInt.unsafe(8)

  /** How many times a call is repeated when an address refuses a connection.
    *
    * Only the reads are ever repeated, and not because of this number: `RetryPolicy.IdempotentMethods` is
    * `GET`, `HEAD` and `OPTIONS`, and **every** ksqlDB request is a `POST`, so nothing in this service is
    * retried whatever this says. That is the right answer and it is stated rather than left to be inferred: a
    * repeated `CREATE STREAM` is a second statement on the command topic, and a repeated
    * `DROP … DELETE TOPIC` is a second deletion of a topic somebody may have recreated in between.
    */
  val MaxRetries: Int = 2

  /** How many push queries may hold a connection to one ksqlDB at once.
    *
    * Ten, which is what the process-wide pool allowed every ksqlDB *together* before each server had a pool
    * of its own: a deployment with one ksqlDB keeps exactly the budget it had, and every further server gets
    * its own ten instead of sharing them. A push query holds its connection until it ends or its
    * `streamTimeout` interrupts it, so this is also the number of live result panes one server can show.
    */
  val MaxPushQueriesPerServer: PositiveInt = PositiveInt.unsafe(10)

  /** How many requests may wait for one of a server's connections, per pool, before the transport refuses.
    *
    * Small on purpose. The calls that finish are already admitted by the bulkhead no faster than the pool can
    * serve them, so that pool's queue only ever holds the occasional OAuth token refresh. The push-query
    * pool's queue holds queries waiting for one of [[MaxPushQueriesPerServer]] connections, and a queued push
    * query is a result pane that shows nothing until another query ends — so past a handful, refusing at once
    * is the honest answer rather than a screen that never starts.
    */
  val MaxQueuedPerServer: Int = 8

  /** The capacity of the connection pool each configured ksqlDB gets.
    *
    * The finite pool is exactly [[MaxConcurrentPerServer]], so the bulkhead and the pool agree about how many
    * calls one server may have in flight; the streaming pool is [[MaxPushQueriesPerServer]].
    */
  val TransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(
      finite = MaxConcurrentPerServer.value,
      streaming = MaxPushQueriesPerServer.value,
      queuedPerPool = MaxQueuedPerServer
    )

  /** Dedicated small connection pool for an OAuth token issuer so stalled ksqlDB requests never starve token
    * refreshes and slow token refreshes never consume ksqlDB slots.
    */
  val TokenTransportCapacity: HttpTls.Capacity =
    UpstreamCredentials.DefaultTokenTransportCapacity

  /** Builds everything except the listener.
    *
    * @param policy
    *   the address restriction applied to every ksqlDB URL. It is a parameter rather than `UrlPolicy.Strict`,
    *   because a ksqlDB is very often on a private network — `http://ksqldb-server:8088` inside a Compose
    *   network is the ordinary arrangement — and the operator's `KUI_ALLOW_PRIVATE_UPSTREAMS` is what decides
    *   it.
    * @param cursorKey
    *   ADR-026's streaming cursor key, which is what plan tokens are signed with (ADR-045). One secret for a
    *   deployment to configure and one to rotate; this service's use is kept apart from the topic and
    *   consumer services' by the operation name inside the payload.
    */
  def make[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      sse: SseConfig = SseConfig.default
  ): Resource[F, KsqlServer[F]] =
    makeWithLiveReadOnly[F](
      clusters,
      policy,
      rbac,
      cursorKey,
      telemetry,
      principals,
      logger,
      readOnlyOf = Async[F].pure[ClusterId => Option[Boolean]](StaticOnly),
      sse = sse
    )

  /** [[make]], with each cluster's `readOnly` read from a live source on every decision (mirroring
    * `TopicWiring.makeWithLiveReadOnly`).
    *
    * Both `MutationGuard` (via the decorated [[ClusterKsqlSource]]) and this service's [[RbacGuard.live]]
    * consult `readOnlyOf` on every request so runtime `readOnly` toggles take effect immediately without
    * restarting the service. Unknown clusters continue to fail closed to read-only at the RBAC guard.
    */
  def makeWithLiveReadOnly[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      readOnlyOf: F[ClusterId => Option[Boolean]],
      sse: SseConfig = SseConfig.default
  ): Resource[F, KsqlServer[F]] =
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
      sse = sse
    )

  /** [[make]], overlaid with a health-aware [[LiveClusterState]] lookup so runtime `readOnly` toggles and
    * runtime cluster deletions take effect without restarting the service.
    */
  def makeWithLiveClusterState[F[_]: {Async, Parallel}](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      rbac: RbacPolicy,
      cursorKey: Option[Secret[String]],
      telemetry: Telemetry[F],
      principals: PrincipalCodec[F],
      logger: StructuredLogger[F],
      clusterStateOf: F[ClusterId => LiveClusterState],
      sse: SseConfig = SseConfig.default
  ): Resource[F, KsqlServer[F]] =
    for {
      meter <- Resource.eval(telemetry.meter(Instrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[F](meter))
      streamInstruments <- Resource.eval(Sse.instruments[F](telemetry, KsqlApi.StreamName))
      interceptors <- Resource.eval(KsqlApi.interceptors[F](telemetry, rejections, logger))

      // One connection pool per configured ksqlDB, and none at all when no cluster configures one.
      clients <- clientsFor[F](clusters, policy, telemetry, logger)
      _ <- Resource.eval(startupLog[F](clusters, logger))

      configured = new ConfiguredKsqlSource[F](clusters, clients)
      sources = liveClusterSource[F](configured, clusterStateOf)

      key <- Resource.eval(signingKey[F](cursorKey, logger))
      tokens = KsqlPlanToken.make[F](key)
      audit = LoggingKsqlStatementSink.make[F](logger)
      guard = MutationGuard.make[F](sources, audit, logger)
      useCases = KsqlUseCases.make[F](sources, tokens, guard)
      capabilities = KsqlCapabilities.make[F](sources, logger)

      readiness = List.empty[ReadinessCheck[F]]

      permissions = RbacGuard.live[F](
        rbac,
        liveClusterFlagsFromState[F](clusters, clusterStateOf),
        logger
      )
    } yield KsqlServer(
      routes = KsqlApi.routes[F](
        useCases,
        readiness,
        capabilities,
        principals,
        rejections,
        logger,
        permissions,
        streamInstruments,
        sse
      ),
      interceptors = interceptors,
      readiness = readiness,
      capabilities = KsqlApi.capabilityDocument[F](capabilities, logger)
    )

  private val StaticOnly: ClusterId => Option[Boolean] = _ => None

  /** The ksql application's cluster source, with each cluster's `readOnly` overlaid from `readOnlyOf`. */
  private[app] def liveReadOnlySource[F[_]: Monad](
      underlying: ClusterKsqlSource[F],
      readOnlyOf: F[ClusterId => Option[Boolean]]
  ): ClusterKsqlSource[F] =
    liveClusterSource[F](
      underlying,
      readOnlyOf.map(lookup => (cluster: ClusterId) => LiveClusterState.fromReadOnly(lookup(cluster)))
    )

  private[app] def liveClusterSource[F[_]: Monad](
      underlying: ClusterKsqlSource[F],
      clusterStateOf: F[ClusterId => LiveClusterState]
  ): ClusterKsqlSource[F] =
    new ClusterKsqlSource[F] {
      private def overlay(
          lookup: ClusterId => LiveClusterState
      )(view: KsqlProfileView): Option[KsqlProfileView] =
        lookup(view.cluster) match {
          case LiveClusterState.Unloaded => Some(view)
          case LiveClusterState.Present(readOnly) => Some(view.copy(readOnly = readOnly))
          case LiveClusterState.Removed => None
        }

      def profileOf(cluster: ClusterId): F[Either[KuiError, KsqlProfileView]] =
        underlying.profileOf(cluster).flatMap {
          case left @ Left(_) => left.pure[F]
          case Right(view) =>
            clusterStateOf.map(lookup =>
              overlay(lookup)(view).toRight(
                ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
              )
            )
        }

      def all: F[List[KsqlProfileView]] =
        underlying.all.flatMap(views => clusterStateOf.map(lookup => views.flatMap(overlay(lookup))))

      def client(cluster: ClusterId): F[Option[KsqlClient[F]]] =
        clusterStateOf.flatMap { lookup =>
          if lookup(cluster) == LiveClusterState.Removed then Option.empty[KsqlClient[F]].pure[F]
          else underlying.client(cluster)
        }

      override def resolve(
          cluster: ClusterId
      )(using monad: Monad[F]): F[Either[KuiError, (KsqlProfileView, Option[KsqlClient[F]])]] =
        monad.flatMap(clusterStateOf) { lookup =>
          if lookup(cluster) == LiveClusterState.Removed then
            monad.pure(
              ApplicationError
                .NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
                .asLeft[(KsqlProfileView, Option[KsqlClient[F]])]
            )
          else
            monad.map(underlying.resolve(cluster)(using monad)) {
              case left @ Left(_) => left
              case Right((view, clientOpt)) =>
                overlay(lookup)(view)
                  .toRight(
                    ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound): KuiError
                  )
                  .map(updated => (updated, clientOpt))
            }
        }
    }

  /** Live RBAC cluster flags, preserving fail-closed read-only behavior for unknown cluster ids. */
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

  /** One client per configured ksqlDB, each with its own pool, breaker, bulkhead and failover list.
    *
    * A cluster with no `ksql` block contributes nothing, so a deployment that configures no ksqlDB opens no
    * pool at all.
    */
  private def clientsFor[F[_]: Async](
      clusters: List[ClusterConfig],
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, Map[ClusterId, KsqlClient[F]]] =
    clusters
      .flatMap(cluster => cluster.ksql.map(cluster.id -> _))
      .traverse((cluster, settings) =>
        clientFor[F](cluster, settings, policy, telemetry, logger).map(cluster -> _)
      )
      .map(_.toMap)

  private def clientFor[F[_]: Async](
      cluster: ClusterId,
      settings: KsqlSettings,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, KsqlClient[F]] =
    for {
      // This server's own pool, released with the client. Typed as a `StreamBackend` rather than widened
      // to `Backend`, because the push query needs the stream capability.
      pooled <- HttpTls.resource[F](HttpTlsConfig.Default, policy, TransportCapacity)
      upstream <- UpstreamClient.resource[F](
        upstreamConfig(cluster, settings, policy),
        pooled,
        telemetry,
        KsqlApi.Id,
        logger
      )
      credentials <- credentialsFor[F](cluster, settings, policy, telemetry, logger)
      // The first URL only decides how each path is joined; which server a *call* actually goes to is the
      // resilient backend's decision, because failover may send it to the second address. A push query
      // goes to the first address and stays there, because it does not go through that backend at all —
      // and that is the honest behaviour for a query that is held open: failing it over mid-stream would
      // restart the query somewhere else and replay rows the client had already drawn.
    } yield new KsqlHttp[F](
      upstream.backend,
      pooled,
      settings.urls.head,
      settings.streamTimeout,
      credentials
    )

  /** `private[app]` so that `KsqlWiringSuite` can read the fields that decide where a request goes.
    *
    * `SchemaWiring`'s seam and its reason: the alternative is a suite that starts a server and watches which
    * port is dialled, which is what that rule had instead of a case — nothing, because building the whole
    * composition root needs a server to dial. One keyword makes the addresses a value a case can assert.
    *
    * `callTimeout` and **not** `streamTimeout`: this is the budget for the requests that finish, and a push
    * query is bounded by `KsqlHttp`'s own `interruptAfter` instead. Aiming this at the stream timeout would
    * give an object listing five minutes to answer, which is a screen that hangs rather than one that says
    * the server is slow.
    */
  private[app] def upstreamConfig(
      cluster: ClusterId,
      settings: KsqlSettings,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamConfig(
      name = s"${KsqlHttp.UpstreamName}.${cluster.value}",
      urls = settings.urls,
      callTimeout = settings.callTimeout,
      maxConcurrent = MaxConcurrentPerServer,
      maxRetries = MaxRetries,
      urlPolicy = policy
    )

  /** Credentials for a ksqlDB server, using [[UpstreamCredentials.resilientResource]] for OAuth so the token
    * issuer owns its own finite pool and single-endpoint [[UpstreamClient]] (never failing over a client
    * secret onto a ksqlDB server).
    */
  private def credentialsFor[F[_]: Async](
      cluster: ClusterId,
      settings: KsqlSettings,
      policy: UrlPolicy,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, KsqlCredentials[F]] =
    settings.auth match {
      case oauth @ UpstreamAuthConfig.OAuth(endpoint, _, _, _) =>
        val tokenConfig = tokenUpstreamConfig(cluster, settings, endpoint, policy)
        UpstreamCredentials
          .resilientResource[F](
            config = oauth,
            upstreamName = tokenConfig.name,
            telemetry = telemetry,
            serviceName = KsqlApi.Id,
            logger = logger,
            settings = UpstreamCredentials.Settings(requestTimeout = tokenConfig.callTimeout),
            policy = tokenConfig.urlPolicy,
            maxConcurrent = tokenConfig.maxConcurrent.value,
            maxQueued = TokenTransportCapacity.queuedPerPool,
            maxRetries = tokenConfig.maxRetries
          )
          .map(KsqlCredentials.fromOAuth[F](_, logger))
      case other =>
        KsqlCredentials.fromConfig[F](other, None, logger, settings.callTimeout)
    }

  /** The token endpoint's own upstream, as a value rather than as an expression inside a `Resource`.
    *
    * Lifted out for the reason [[upstreamConfig]] is `private[app]`: "the issuer's address and *only* the
    * issuer's address" is the whole rule, and while it lived inline the only way to check it was to watch a
    * socket. Aimed at `settings.urls` instead, every case in this service stays green and KUI posts a client
    * secret to a ksqlDB server.
    */
  private[app] def tokenUpstreamConfig(
      cluster: ClusterId,
      settings: KsqlSettings,
      endpoint: SafeUrl,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamCredentials.tokenUpstreamConfig(
      upstreamName = s"${KsqlCredentials.TokenUpstreamName}.${cluster.value}",
      endpoint = endpoint,
      callTimeout = settings.callTimeout,
      policy = policy,
      maxConcurrent = PositiveInt.unsafe(TokenTransportCapacity.finite),
      // A token request is a POST, and a duplicate one costs an extra token rather than an extra side
      // effect: issuers treat client-credentials grants as repeatable.
      maxRetries = 1
    )

  /** The key plan tokens are signed with: the configured one, or a fresh one for this process.
    *
    * `TopicWiring.signingKey`'s decision, taken again rather than shared, because rule A11 forbids this
    * service from seeing that one's `app` module. The fallback is logged loudly rather than being silent,
    * because its consequence is invisible until a second replica exists: a plan minted by one process is
    * refused by the other, and the operator sees a confirmation that will not confirm.
    *
    * `private[app]` so that `KsqlWiringSuite` can assert both branches and the line each writes.
    */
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
            .flatTap(_ =>
              logger.info("ksqlDB plan tokens are signed with the configured kui.streaming.cursorKey")
            )
      case None =>
        Async[F]
          .blocking(Secret(randomKey()))
          .flatTap(_ =>
            logger.info(
              "no kui.streaming.cursorKey is configured; ksqlDB plan tokens are signed with a key " +
                "generated for this process. A restart invalidates an open confirmation, and a second " +
                "replica rejects this one's tokens. Configure the key before running more than one."
            )
          )
    }

  /** 256 bits from the platform's CSPRNG.
    *
    * `new SecureRandom()` and not `SecureRandom.getInstanceStrong`, for `TopicWiring`'s reason: on Linux the
    * strong instance is `NativePRNGBlocking`, which can stall a freshly booted container's start-up for as
    * long as the kernel takes to gather entropy. The call runs on the blocking pool either way.
    */
  private def randomKey(): Array[Byte] = {
    val bytes = new Array[Byte](32)
    new SecureRandom().nextBytes(bytes)
    bytes
  }

  /** One INFO line per configured ksqlDB, and one that says when none is.
    *
    * "Which ksqlDB is this reading?" is the first question asked when the ksqlDB screen shows something
    * unexpected, and after the fact it is unanswerable unless the process said so at startup. The address is
    * safe to log — it is the operator's own text — and the mechanism is named without its secret.
    *
    * The "no ksqlDB configured" line matters as much as the others: it is what tells an operator who expected
    * a ksqlDB row that KUI is behaving as configured rather than failing.
    */
  private[app] def startupLog[F[_]: Async](
      clusters: List[ClusterConfig],
      logger: StructuredLogger[F]
  ): F[Unit] = {
    val configured = clusters.filter(_.ksql.isDefined)

    if configured.isEmpty then
      logger.info(
        "no cluster configures kui.clusters.<n>.ksql.url, so every cluster reports the ksql feature as " +
          "not configured and no ksqlDB client is opened"
      )
    else
      configured.traverse_(cluster =>
        cluster.ksql.traverse_(settings =>
          logger.info(
            Map(
              "cluster.id" -> cluster.id.value,
              "ksql.urls" -> settings.urls.toList.map(_.value).mkString(","),
              "ksql.auth" -> settings.auth.describe,
              "ksql.streamTimeout" -> settings.streamTimeout.toString
            )
          )(s"cluster ${cluster.id.value} reads ksqlDB at ${settings.urls.head.value}")
        )
      )
  }
}
