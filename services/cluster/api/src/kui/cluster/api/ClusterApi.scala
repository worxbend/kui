package kui.cluster.api

import java.time.Instant

import scala.annotation.unused
import scala.util.control.NonFatal

import cats.Parallel
import cats.effect.kernel.{Async, Sync}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.apispec.openapi.OpenAPI
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.AnyEndpoint
import sttp.tapir.docs.openapi.OpenAPIDocsInterpreter
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.cluster.application.{
  BrokerDetailUseCase,
  CapabilityReportUseCase,
  ClusterProbeUseCase,
  ClusterRegistry,
  ClusterService,
  ClusterTopologyUseCase,
  ClusterWriteUseCase,
  UiSettingsUseCase
}
import kui.cluster.contract.{ClusterEndpoints, ClusterWriteEndpoints, ProfileEndpoints}
import kui.contracts.capability.ServiceCapabilities
import kui.http.health.{HealthEndpoints, ReadinessCheck}
import kui.http.principal.{PrincipalInterceptor, RbacGuard, RequestContext, SecuredRoutes}
import kui.http.sse.{Sse, SseConfig}
import kui.kernel.error.KuiError
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.RbacPolicy

/** Everything `kui-cluster-service` serves, and the one place a typed failure becomes an HTTP response.
  *
  * This module is the template the other ten services copy, so what it does and does not do is worth stating:
  *
  *   - it binds the endpoints `services/cluster/contract` publishes to the use cases in
  *     `services/cluster/application`, and no path is written out here — a hand-written path is a path that
  *     drifts from the contract the gateway and the browser were generated from (ADR-003);
  *   - it verifies the gateway's signed principal before any use case runs (ADR-020);
  *   - it maps `KuiError` to the one error envelope and the one status (ADR-034);
  *   - it maps application types to contract types ([[CapabilityMapping]], [[ClusterMapping]], ADR-033);
  *   - it starts nothing. There is no port, no thread and no `IO` in this file: `services/cluster/app` is the
  *     only module allowed either (ADR-002, ADR-010).
  */
object ClusterApi {

  /** The process's name, as it appears in `service.name` on every log line, span and metric. */
  val ServiceName: String = "kui-cluster"

  /** The service's identity in a signed principal's `aud` claim and in a capability document. */
  export ClusterService.Id

  // -----------------------------------------------------------------------------------------------
  // Routes
  // -----------------------------------------------------------------------------------------------

  /** Shared collaborators required to assemble every route served by `kui-cluster-service`. */
  final case class Dependencies[F[_]](
      registry: ClusterRegistry[F],
      topology: ClusterTopologyUseCase[F],
      brokers: BrokerDetailUseCase[F],
      write: ClusterWriteUseCase[F],
      probe: ClusterProbeUseCase[F],
      uiSettings: UiSettingsUseCase[F],
      capabilities: CapabilityReportUseCase[F],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  )

  /** The routes, in the order the router tries them, resolving SSE instruments from `telemetry`. */
  def routes[F[_]: {Async, Parallel}](
      deps: Dependencies[F],
      telemetry: Telemetry[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    assembleRoutes(
      deps,
      ProfileRoutes[F](deps.registry, deps.principals, deps.rejections, telemetry, deps.logger, deps.guard)
    )

  /** Same as [[routes]], reusing pre-allocated SSE [[Sse.Instruments]] across change-stream connections. */
  def routes[F[_]: {Async, Parallel}](
      deps: Dependencies[F],
      instruments: Sse.Instruments[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](deps, instruments, SseConfig.default)

  /** Same as [[routes]], reusing pre-allocated SSE [[Sse.Instruments]] with an explicit [[SseConfig]]. */
  def routes[F[_]: {Async, Parallel}](
      deps: Dependencies[F],
      instruments: Sse.Instruments[F],
      sse: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    assembleRoutes(
      deps,
      ProfileRoutes[F](
        deps.registry,
        deps.principals,
        deps.rejections,
        instruments,
        deps.logger,
        deps.guard,
        sse
      )
    )

  /** The routes, in the order the router tries them.
    *
    * @param registry
    *   the single resolution point for a cluster id: static configuration overlaid by the metadata store.
    * @param topology
    *   the cluster snapshots. Every call on it is a memory read, which is what keeps the dashboard's response
    *   time a function of this service rather than of the slowest configured cluster.
    * @param brokers
    *   the broker detail use cases. The list comes from the snapshot; configuration and log directories are
    *   read live, because a disk that failed three seconds ago is why the page was opened.
    * @param write
    *   registering, replacing and removing a cluster. Proxied by the gateway and reached from the cluster
    *   administration screen; `ApplicationConfig.Edit` is what a caller needs.
    * @param probe
    *   the connection test the administration form runs before it saves. It is behind the same permission as
    *   the write, because an unguarded one would let any caller use KUI to open connections on its network.
    * @param capabilities
    *   what this service can currently do, recomputed per request rather than cached — the gateway polls it
    *   precisely to learn when the answer changes.
    * @param readiness
    *   what this service checks before saying it can serve.
    * @param principals
    *   the codec that verifies the gateway's signature. It is never optional: a service trusts a signed
    *   principal and nothing else, whatever the network says (ADR-020).
    * @param rejections
    *   the `kui.principal.rejected{reason}` counter.
    */
  def routes[F[_]: {Async, Parallel}](
      registry: ClusterRegistry[F],
      topology: ClusterTopologyUseCase[F],
      brokers: BrokerDetailUseCase[F],
      write: ClusterWriteUseCase[F],
      probe: ClusterProbeUseCase[F],
      uiSettings: UiSettingsUseCase[F],
      capabilities: CapabilityReportUseCase[F],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      // This service's own permission check, run on every route it serves — the same decision the gateway
      // already took, over the same declaration, so the two cannot disagree (ADR-021). It is built by the
      // wiring rather than here because deciding it needs to know which clusters are read-only, which is
      // configuration this module does not hold, and it has no default so that a composition root cannot
      // leave the gateway as the only enforcement point by saying nothing.
      guard: RbacGuard[F],
      // Retained for source compatibility only. `guard` is the one authoritative permission check for every
      // route here, including the cluster writes: a second check over this policy used to run inside
      // `ClusterWriteRoutes` after `guard` had already decided, asked a different question (no cluster,
      // never read-only) and so could only ever disagree with it.
      @unused rbac: RbacPolicy = RbacPolicy.Disabled
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      Dependencies(
        registry,
        topology,
        brokers,
        write,
        probe,
        uiSettings,
        capabilities,
        readiness,
        principals,
        rejections,
        logger,
        guard
      ),
      telemetry
    )

  /** Same as [[routes]], reusing pre-allocated SSE [[Sse.Instruments]] across change-stream connections. */
  def routes[F[_]: {Async, Parallel}](
      registry: ClusterRegistry[F],
      topology: ClusterTopologyUseCase[F],
      brokers: BrokerDetailUseCase[F],
      write: ClusterWriteUseCase[F],
      probe: ClusterProbeUseCase[F],
      uiSettings: UiSettingsUseCase[F],
      capabilities: CapabilityReportUseCase[F],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      Dependencies(
        registry,
        topology,
        brokers,
        write,
        probe,
        uiSettings,
        capabilities,
        readiness,
        principals,
        rejections,
        logger,
        guard
      ),
      instruments,
      SseConfig.default
    )

  /** Same as [[routes]], reusing pre-allocated SSE [[Sse.Instruments]] with an explicit [[SseConfig]]. */
  def routes[F[_]: {Async, Parallel}](
      registry: ClusterRegistry[F],
      topology: ClusterTopologyUseCase[F],
      brokers: BrokerDetailUseCase[F],
      write: ClusterWriteUseCase[F],
      probe: ClusterProbeUseCase[F],
      uiSettings: UiSettingsUseCase[F],
      capabilities: CapabilityReportUseCase[F],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      sse: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      Dependencies(
        registry,
        topology,
        brokers,
        write,
        probe,
        uiSettings,
        capabilities,
        readiness,
        principals,
        rejections,
        logger,
        guard
      ),
      instruments,
      sse
    )

  private def assembleRoutes[F[_]: {Async, Parallel}](
      deps: Dependencies[F],
      profileRoutes: List[ServerEndpoint[Fs2Streams[F], F]]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    // The health endpoints come first because nothing else can match their paths and a probe should
    // travel the shortest route through the router. They are `ServerEndpoint[Any, F]` — "needs no
    // capability from the server" — and `ServerEndpoint` is contravariant in that parameter, so they
    // fit into a list typed on `Fs2Streams` that the streaming endpoints need.
    HealthEndpoints.make[F](deps.readiness, capabilityDocument[F](deps.capabilities, deps.logger)) ++
      // The literal /clusters/stream must win over /clusters/{clusterId}: "stream" is a valid id.
      profileRoutes ++
      ClusterRoutes[F](
        deps.registry,
        deps.topology,
        deps.brokers,
        deps.principals,
        deps.rejections,
        deps.logger,
        deps.guard
      ) ++
      ClusterWriteRoutes[F](
        deps.write,
        deps.probe,
        deps.principals,
        deps.rejections,
        deps.logger,
        deps.guard
      ) ++
      UiSettingsRoutes[F](deps.uiSettings, deps.principals, deps.rejections, deps.logger, deps.guard)

  /** The cross-cutting chain, outermost first, composed by [[PrincipalInterceptor.serviceInterceptors]]:
    *
    *   1. `KuiInterceptors` first — correlation, tracing, metrics — so the id exists before anything records
    *      it and missing-principal 401s still name their span and record `kui.http.server.duration`;
    *   1. [[PrincipalInterceptor]] next, so a missing principal header becomes the same 401 as a forged one
    *      before the shared handler can call it a 400;
    *   1. `ErrorInterceptor` last, so it is innermost and sees a failure closest to where it happened.
    */
  def interceptors[F[_]: Async](
      telemetry: Telemetry[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F]
  ): F[List[Interceptor[F]]] =
    PrincipalInterceptor.serviceInterceptors[F](telemetry, ServiceName, rejections, logger)

  // -----------------------------------------------------------------------------------------------
  // Binding an endpoint to a use case
  // -----------------------------------------------------------------------------------------------

  /** Everything a route needs in order to be verified and to fail correctly, bundled once.
    *
    * The mechanism itself is `kui.http.principal.SecuredRoutes`, shared by every service. It used to be five
    * copies of the same eight lines, one per `api` module, which is a poor place for five copies: those eight
    * lines are where a route could accidentally be served unverified, and a route that forgot them would look
    * exactly like one that did not. It became untenable rather than merely untidy when ADR-020 Amendment 1
    * added a second, different binding for endpoints that carry a request body — a rule five modules would
    * each have had to discover for themselves, which is what the amendment was written to stop.
    *
    * The name stays so that this service's routes read as they always have. A streaming route uses the same
    * value's `stream` method rather than a second class: Tapir's `ServerEndpoint` is invariant in its
    * capability parameter, so the two bindings cannot be one *method*, but they are one *object*.
    */
  type Securing[F[_]] = SecuredRoutes[F]

  def Securing[F[_]: Async](
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): SecuredRoutes[F] = new SecuredRoutes[F](principals, Id, rejections, logger, guard)

  /** The two halves of an error response: the body the contract fixes and the status the code decides. */
  private[api] type Failure = SecuredRoutes.Failure

  private[api] def failure[F[_]: Sync](error: KuiError, ctx: RequestContext): F[Failure] =
    SecuredRoutes.failure[F](error, ctx)

  // -----------------------------------------------------------------------------------------------
  // Capabilities
  // -----------------------------------------------------------------------------------------------

  /** What `GET /capabilities` answers, including when this service is having a bad day.
    *
    * The endpoint must answer even when the service cannot do its job, because the gateway's registry needs
    * the report most exactly when things are wrong: a `/capabilities` that failed would tell the browser
    * nothing at all, and the sidebar would have to guess. So a failure inside the use case is logged and
    * becomes a document reporting no working clusters, rather than a 500.
    */
  def capabilityDocument[F[_]: Sync](
      capabilities: CapabilityReportUseCase[F],
      logger: StructuredLogger[F]
  ): F[ServiceCapabilities] =
    Sync[F]
      .defer(capabilities.report)
      .map(CapabilityMapping.toWire)
      .handleErrorWith {
        case NonFatal(error) =>
          Sync[F]
            .defer(
              logger.error(error)("the capability report failed; answering that nothing is available")
            )
            .recover { case NonFatal(_) => () }
            .as(ServiceCapabilities(Id, Map.empty))
        case fatal =>
          Sync[F].raiseError(fatal)
      }

  // -----------------------------------------------------------------------------------------------
  // OpenAPI
  // -----------------------------------------------------------------------------------------------

  /** Every endpoint this service publishes, health included.
    *
    * The health and capability endpoints are not in `ClusterEndpoints.all` — they are identical in all eleven
    * services and come from `libs/http` — but they are absolutely part of what this service serves, and the
    * gateway merges this document rather than the contract file (ADR-003, GW-007).
    */
  def documented[F[_]]: List[AnyEndpoint] =
    ClusterEndpoints.all ++ ClusterWriteEndpoints.all ++ ProfileEndpoints.all ++
      ClusterStreamEndpoint.endpoints[F] ++
      List(HealthEndpoints.live, HealthEndpoints.ready, HealthEndpoints.capabilities)

  /** The service's OpenAPI document. */
  def openApi[F[_]]: OpenAPI =
    OpenAPIDocsInterpreter().toOpenAPI(documented[F], Title, Version)

  val Title: String = "KUI Cluster Registry service"

  /** The document's version, which is the *contract's* version and not the build's.
    *
    * A build number here would make every commit a change to the committed document and every diff noise. The
    * number changes when the endpoints do, which is the question a reader of an OpenAPI document is asking.
    */
  val Version: String = "1.0.0"

  /** The instant a document is stamped with, when one has to be. Fixed, for the same reason as the version: a
    * generated file that changes every time it is generated cannot be committed and checked.
    */
  val GeneratedAt: Instant = Instant.EPOCH
}
