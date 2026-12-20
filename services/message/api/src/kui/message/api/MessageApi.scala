package kui.message.api

import cats.effect.kernel.{Async, Sync}
import cats.syntax.all.*
import cats.{Functor, Parallel}
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.contracts.capability.{CapabilityState, ClusterCapability, ServiceCapabilities}
import kui.http.health.{HealthEndpoints, ReadinessCheck}
import kui.http.principal.{PrincipalInterceptor, RbacGuard, RequestContext, SecuredRoutes}
import kui.http.sse.{Sse, SseConfig}
import kui.kernel.browse.PollBudget
import kui.kernel.{ClusterId, ServiceId}
import kui.message.application.produce.{ProduceUseCase, ResendLimits, ResendUseCase}
import kui.message.application.purge.PurgeUseCase
import kui.message.application.{BrowseUseCase, FilterUseCase, TrackUseCase}
import kui.message.domain.{BrowseLimits, ProduceRequest}
import kui.observability.Telemetry
import kui.security.PrincipalCodec

/** Everything `kui-message-service` serves, and the one place a typed failure becomes an HTTP response.
  *
  * It is the topic service's `api` module with one difference, and the difference is the milestone: this
  * service's primary answer is a *stream*. That changes exactly two things and nothing else.
  *
  *   - A failure before the stream opens is an ordinary HTTP error response, with a status from
  *     `ErrorEnvelope.statusOf` like every other failure in KUI. A failure *after* it has opened cannot be —
  *     the status line has already gone — so it becomes the stream's terminal `error` event carrying the same
  *     envelope (ADR-034, ADR-035). One envelope, two places it can appear.
  *   - The endpoint's capability is `Fs2Streams[F]` rather than `Any`, which is why [[Securing]] has a
  *     `stream` method of its own rather than reusing the request/response one.
  *
  * Everything else — the signed principal, the interceptor order, the fact that this module starts nothing —
  * is the shape every service copies.
  */
object MessageApi {

  /** The process's name, as it appears in `service.name` on every log line, span and metric. */
  val ServiceName: String = "kui-message"

  /** This service's identity in a signed principal's `aud` claim and in a capability document. It has to
    * equal the id the gateway is configured with, or every call from the gateway is refused with a 401.
    */
  val Id: ServiceId = ServiceId.unsafe("message")

  /** Route-level limits and budgets shared across browse, mutation, and track endpoints. */
  final case class RouteLimits(
      browse: BrowseLimits = BrowseLimits.Default,
      browseBudget: PollBudget = BrowseUseCase.DefaultBudget,
      trackBudget: PollBudget = BrowseUseCase.DefaultBudget,
      produceMaxCount: Int = ProduceRequest.DefaultMaxCount,
      resend: ResendLimits = ResendLimits.Default,
      sse: SseConfig = SseConfig.default
  )

  object RouteLimits {
    val Default: RouteLimits = RouteLimits()
    given CanEqual[RouteLimits, RouteLimits] = CanEqual.derived
  }

  /** The routes, in the order the router tries them. */
  def routes[F[_]: {Async, Parallel}](
      browse: BrowseUseCase[F],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      clusters: List[ClusterId],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      telemetry: Telemetry[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    assembleRoutes[F](
      browseRoutes = MessageRoutes[F](browse, principals, rejections, logger, telemetry, guard),
      filters = filters,
      track = track,
      produce = produce,
      resend = resend,
      purge = purge,
      clusters = clusters.pure[F],
      readiness = readiness,
      principals = principals,
      rejections = rejections,
      logger = logger,
      guard = guard,
      limits = RouteLimits.Default
    )

  /** The routes, reusing pre-allocated SSE [[Sse.Instruments]] for browse streams across connections. */
  def routes[F[_]: {Async, Parallel}](
      browse: BrowseUseCase[F],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      clusters: List[ClusterId],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      browseInstruments: Sse.Instruments[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      browse = browse,
      filters = filters,
      track = track,
      produce = produce,
      resend = resend,
      purge = purge,
      clusters = clusters,
      readiness = readiness,
      principals = principals,
      rejections = rejections,
      logger = logger,
      browseInstruments = browseInstruments,
      guard = guard,
      limits = RouteLimits.Default
    )

  /** The routes, reusing pre-allocated SSE [[Sse.Instruments]] and enforcing explicit [[RouteLimits]]. */
  def routes[F[_]: {Async, Parallel}](
      browse: BrowseUseCase[F],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      clusters: List[ClusterId],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      browseInstruments: Sse.Instruments[F],
      guard: RbacGuard[F],
      limits: RouteLimits
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      browse = browse,
      filters = filters,
      track = track,
      produce = produce,
      resend = resend,
      purge = purge,
      liveClusters = clusters.pure[F],
      readiness = readiness,
      principals = principals,
      rejections = rejections,
      logger = logger,
      browseInstruments = browseInstruments,
      guard = guard,
      limits = limits
    )

  /** The routes, reusing pre-allocated SSE [[Sse.Instruments]] and computing `GET /capabilities` dynamically
    * from `liveClusters` on every request.
    */
  def routes[F[_]: {Async, Parallel}](
      browse: BrowseUseCase[F],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      liveClusters: F[List[ClusterId]],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      browseInstruments: Sse.Instruments[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    routes[F](
      browse = browse,
      filters = filters,
      track = track,
      produce = produce,
      resend = resend,
      purge = purge,
      liveClusters = liveClusters,
      readiness = readiness,
      principals = principals,
      rejections = rejections,
      logger = logger,
      browseInstruments = browseInstruments,
      guard = guard,
      limits = RouteLimits.Default
    )

  /** The routes, reusing pre-allocated SSE [[Sse.Instruments]], enforcing explicit [[RouteLimits]], and
    * computing `GET /capabilities` dynamically from `liveClusters` on every request.
    */
  def routes[F[_]: {Async, Parallel}](
      browse: BrowseUseCase[F],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      liveClusters: F[List[ClusterId]],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      browseInstruments: Sse.Instruments[F],
      guard: RbacGuard[F],
      limits: RouteLimits
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    assembleRoutes[F](
      browseRoutes = MessageRoutes[F](
        browse,
        principals,
        rejections,
        logger,
        browseInstruments,
        guard,
        limits.browse,
        limits.browseBudget,
        limits.sse
      ),
      filters = filters,
      track = track,
      produce = produce,
      resend = resend,
      purge = purge,
      clusters = liveClusters,
      readiness = readiness,
      principals = principals,
      rejections = rejections,
      logger = logger,
      guard = guard,
      limits = limits
    )

  private def assembleRoutes[F[_]: {Async, Parallel}](
      browseRoutes: List[ServerEndpoint[Fs2Streams[F], F]],
      filters: FilterUseCase[F],
      track: TrackUseCase[F],
      produce: ProduceUseCase[F],
      resend: ResendUseCase[F],
      purge: PurgeUseCase[F],
      clusters: F[List[ClusterId]],
      readiness: List[ReadinessCheck[F]],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      limits: RouteLimits
  ): List[ServerEndpoint[Fs2Streams[F], F]] = {
    val secured = Securing[F](principals, rejections, logger, guard)

    HealthEndpoints.make[F](readiness, capabilityDocument[F](clusters)) ++
      browseRoutes ++
      // The writes, and the purge plan that precedes the one destructive one. They are
      // `ServerEndpoint[Any, F]` — no stream capability — and widen into this list because Tapir's
      // capability parameter is contravariant: a route that needs nothing of the interpreter runs on
      // one that offers streaming.
      MessageMutationRoutes[F](produce, resend, purge, secured, limits.produceMaxCount, limits.resend) ++
      // Registering and testing a filter. They are neither browse nor mutation: they change nothing on
      // the cluster and open no Kafka client, which is why they are a third list rather than an addition
      // to either of the other two.
      FilterRoutes[F](filters, secured) ++
      // Following one business event across several topics. It reads Kafka, like a browse, and answers all
      // at once, like a mutation — which is why it is neither of the two lists above.
      TrackRoutes[F](track, secured, limits.trackBudget)
  }

  /** The cross-cutting chain, outermost first, composed by [[PrincipalInterceptor.serviceInterceptors]]:
    * instrumentation, then principal decode failure handling, then the error envelope innermost.
    */
  def interceptors[F[_]: Async](
      telemetry: Telemetry[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F]
  ): F[List[Interceptor[F]]] =
    PrincipalInterceptor.serviceInterceptors[F](telemetry, ServiceName, rejections, logger)

  /** Verification and failure handling, added to every route in one place.
    *
    * The mechanism is `kui.http.principal.SecuredRoutes`, shared by every service, and this service is the
    * reason it is shared. Two of its routes carry a request body — publishing a record and resending a range
    * — and ADR-020 Amendment 1 says how a token is bound to those: by hashing the body the gateway signed,
    * reconstructed from the decoded input through the same contract codec. The consumer service met that wall
    * first and answered it locally; a second local answer here would have been the second half of exactly the
    * drift this project keeps paying for, so the answer moved into `libs/http` and both services call it.
    *
    * `stream` on that class is what this service's browse endpoint uses: a streaming endpoint carries no
    * body, so its digest is the request line, and its logic is handed the request context because a failure
    * after the status line has gone is rendered into the stream rather than into a response (ADR-035).
    */
  type Securing[F[_]] = SecuredRoutes[F]

  def Securing[F[_]: Async](
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): SecuredRoutes[F] = new SecuredRoutes[F](principals, Id, rejections, logger, guard)

  private[api] type Failure = SecuredRoutes.Failure

  private[api] def failure[F[_]: Sync](error: kui.kernel.error.KuiError, ctx: RequestContext): F[Failure] =
    SecuredRoutes.failure[F](error, ctx)

  /** What `GET /capabilities` answers.
    *
    * The message service holds no snapshot and no background scrape: it opens a consumer when somebody
    * browses and closes it again afterwards. So there is nothing it can usefully say about a cluster's health
    * *before* being asked to read one, and claiming a cluster is unhealthy on the strength of no evidence
    * would dim a sidebar entry that works. Every configured cluster is therefore reported available, and a
    * cluster that turns out to be unreachable says so on the stream that tried to read it.
    */
  def capabilityDocument[F[_]: Sync](clusters: List[ClusterId]): F[ServiceCapabilities] =
    capabilityDocument[F](clusters.pure[F])

  /** Dynamic [[capabilityDocument]] recomputed per call from a live cluster id source so clusters removed at
    * runtime disappear from `GET /capabilities` immediately.
    */
  def capabilityDocument[F[_]: Functor](clusters: F[List[ClusterId]]): F[ServiceCapabilities] =
    clusters.map(ids =>
      ServiceCapabilities(
        service = Id,
        clusters = ids.map(id => id -> available).toMap
      )
    )

  private val available: ClusterCapability =
    ClusterCapability(
      configured = true,
      features = Nil,
      status = CapabilityState.Available.status,
      name = None,
      reason = None
    )
}
