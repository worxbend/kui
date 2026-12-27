package kui.gateway.api

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import fs2.Stream
import io.circe.syntax.*
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint

import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{CapabilityChange, CapabilityEntry, CapabilityKey, CapabilitySnapshot}
import kui.contracts.sse.SseEventName
import kui.gateway.api.auth.{EdgeRateLimiter, SessionMiddleware}
import kui.gateway.application.capability.{CapabilityRegistry, Trigger}
import kui.gateway.contract.{CapabilityEndpoints, GatewayEndpoints}
import kui.http.ErrorInterceptor
import kui.http.sse.{Sse, SseConfig, SseEvent}
import kui.kernel.ServiceId
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.observability.{Correlation, Telemetry}
import kui.security.Principal
import kui.security.rbac.{AccessRequest, ClusterFlags, Rbac, RbacPolicy}

/** The three routes that let a browser find out what works, and be told when that changes.
  *
  * This is what makes the milestone's headline demo work: the sidebar dims within seconds of a service dying,
  * without the page polling and without the user reloading.
  */
object CapabilityRoutes {

  /** The event name every capability frame carries. One name for both the opening snapshot and each later
    * change, so a client registers one listener rather than two and cannot forget the second.
    */
  val EventName: String = SseEventName.Capabilities

  /** The streaming endpoint. It lives here rather than in the contract module because describing it needs
    * `fs2` and a server-side event-stream body, and the contract has to link for the browser.
    */
  def streamEndpoint[F[_]]: PublicEndpoint[Unit, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]] =
    GatewayEndpoints.base.get
      .in("capabilities" / "stream")
      .out(Sse.body[F])
      .name("gateway.capabilities.stream")
      .summary("A snapshot, then every capability change as it happens")
      .description(
        "The first event is always a full snapshot, so a client that has just connected -- or " +
          "reconnected -- never has to guess what it missed. There is no cursor and no terminal event: " +
          "the stream ends when the client disconnects. A heartbeat every fifteen seconds keeps " +
          "proxies from closing an idle connection."
      )
      .tag("capabilities")

  /** Every capability endpoint, in the order they are documented. Used by GW-007's OpenAPI merge, which must
    * see the stream too even though the contract module cannot describe it.
    */
  def endpoints[F[_]]: List[AnyEndpoint] =
    List(CapabilityEndpoints.snapshot, streamEndpoint[F], CapabilityEndpoints.probe)

  def apply[F[_]: Async](
      registry: CapabilityRegistry[F],
      trigger: Trigger[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      sse: SseConfig = SseConfig.default,
      rbac: RbacPolicy = RbacPolicy.Disabled
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    List(
      snapshotRoute[F](registry, rbac),
      streamRoute[F](registry, telemetry, logger, sse, rbac),
      probeRoute[F](registry, trigger, rbac)
    )

  /** Same as [[apply]], reusing pre-allocated SSE [[Sse.Instruments]] across connections instead of
    * re-allocating OpenTelemetry instruments on every subscribe/reconnect.
    */
  def apply[F[_]: Async](
      registry: CapabilityRegistry[F],
      trigger: Trigger[F],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      sse: SseConfig,
      rbac: RbacPolicy
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    List(
      snapshotRoute[F](registry, rbac),
      streamRouteWithInstruments[F](registry, instruments, logger, sse, rbac),
      probeRoute[F](registry, trigger, rbac)
    )

  /** Everything known right now, including services that have not been checked yet. */
  def snapshotOf[F[_]: Async](registry: CapabilityRegistry[F]): F[CapabilitySnapshot] =
    (registry.entries, Clock[F].realTimeInstant).mapN(CapabilitySnapshot.apply)

  private def snapshotRoute[F[_]: Async](
      registry: CapabilityRegistry[F],
      rbac: RbacPolicy
  ): ServerEndpoint[Any, F] =
    CapabilityEndpoints.snapshot
      .in(caller)
      .serverLogicSuccess[F](principal =>
        snapshotOf(registry).map(snapshot =>
          snapshot.copy(entries = snapshot.entries.filter(entry => visible(rbac, principal)(entry.key)))
        )
      )

  private val caller = extractFromRequest[Principal](request =>
    request.attribute(SessionMiddleware.Attribute).map(_.principal).getOrElse(Principal.Anonymous)
  )

  /** Per-principal rate limit on `POST /api/v1/capabilities/{service}/probe` (SEC-15) so an admitted user
    * cannot trigger unbounded synchronous upstream readiness checks.
    */
  val MaxProbesPerPrincipalPerWindow: Int = 10
  val ProbeRateLimitWindow: FiniteDuration = 1.minute

  private[api] def visible(policy: RbacPolicy, principal: Principal)(key: CapabilityKey): Boolean =
    key.cluster match {
      // Security (SEC-15): hide service-level topology/health entries from zero-role principals under RBAC.
      case None => mayProbe(policy, principal)
      case Some(id) =>
        Rbac
          .decide(policy, principal, ClusterFlags.Writable, AccessRequest(id, "capabilities.read"))
          .isAllowed
    }

  /** The snapshot as an event, followed by one event per change.
    *
    * The subscription is opened *before* the snapshot is read, and that order is the whole correctness
    * argument: a change that happens between the two is delivered as a delta rather than lost, so replaying
    * the deltas onto the snapshot always reproduces the registry. The other order leaves a window in which a
    * browser's sidebar silently drifts from reality and nothing ever tells it.
    */
  def snapshotThenChanges[F[_]: Async](
      registry: CapabilityRegistry[F],
      allowed: CapabilityKey => Boolean = _ => true
  ): Stream[F, SseEvent] =
    Stream.resource(registry.subscribe).flatMap { deltas =>
      Stream
        .eval(snapshotOf(registry))
        .map(snapshot =>
          snapshotEvent(snapshot.copy(entries = snapshot.entries.filter(entry => allowed(entry.key))))
        ) ++
        deltas.filter(change => allowed(change.entry.key)).map(changeEvent)
    }

  private val serverRequest: EndpointInput[ServerRequest] =
    extractFromRequest[ServerRequest](identity)

  private def streamRoute[F[_]: Async](
      registry: CapabilityRegistry[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      config: SseConfig,
      rbac: RbacPolicy
  ): ServerEndpoint[Fs2Streams[F], F] =
    streamEndpoint[F].in(serverRequest).serverLogicSuccess[F] { request =>
      val principal = principalOf(request)
      ErrorInterceptor.correlationIdOf[F](request).map { correlationId =>
        Sse.encode(
          Sse.stream(
            guardedEvents(registry, rbac, principal, correlationId, logger),
            config,
            EventName,
            telemetry,
            logger
          )
        )
      }
    }

  private def streamRouteWithInstruments[F[_]: Async](
      registry: CapabilityRegistry[F],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      config: SseConfig,
      rbac: RbacPolicy
  ): ServerEndpoint[Fs2Streams[F], F] =
    streamEndpoint[F].in(serverRequest).serverLogicSuccess[F] { request =>
      val principal = principalOf(request)
      ErrorInterceptor.correlationIdOf[F](request).map { correlationId =>
        Sse.encode(
          Sse.stream(
            guardedEvents(registry, rbac, principal, correlationId, logger),
            config,
            EventName,
            instruments,
            logger
          )
        )
      }
    }

  // Without this, a failure raised after the response headers are already on the wire reaches
  // the browser as a truncated body: `EventSource` reconnects, re-runs the same failing
  // subscription and loops, with nothing on screen or in the client's hands to say why. ADR-035
  // requires exactly one terminal `done` or `error` event, and this is the `error` half.
  // Expected backpressure (`SubscriberLimitExceeded`, already logged at WARN by the registry)
  // is mapped to a retryable `KUI-UPSTREAM-UNAVAILABLE` error event without emitting a duplicate
  // ERROR log; all other unexpected failures delegate to `Sse.withErrorEvent` so the correlation
  // id leads to the one ERROR log entry holding the cause while keeping the cause off the wire
  // (ADR-034).
  private def guardedEvents[F[_]: Async](
      registry: CapabilityRegistry[F],
      rbac: RbacPolicy,
      principal: Principal,
      correlationId: kui.kernel.CorrelationId,
      logger: StructuredLogger[F]
  ): Stream[F, SseEvent] = {
    val events = snapshotThenChanges(registry, visible(rbac, principal)).handleErrorWith {
      case _: CapabilityRegistry.SubscriberLimitExceeded =>
        Stream.eval(Clock[F].realTimeInstant).map { now =>
          SseEvent.error(
            ErrorInterceptor.envelope(
              ErrorCode.UpstreamUnavailable,
              "capability stream subscriber limit reached; retry shortly",
              Nil,
              correlationId,
              now
            )
          )
        }
      case other =>
        Stream.raiseError[F](other)
    }

    Sse.withErrorEvent(events, correlationId, logger, EventName)
  }

  /** `POST /capabilities/{service}/probe`: the "Retry now" button.
    *
    * It makes the gateway call another service synchronously, on the caller's behalf, and tells them what it
    * found, so it is held to the same rule as every other route that reaches an upstream: a principal the
    * deployment's roles do not admit at all is refused before anything is called. The status of each answer
    * comes from the one code-to-status table (`ErrorCode.httpStatus`), which the contract's own error output
    * cannot carry; the documented endpoint is unchanged, and an unknown service is still `400`.
    */
  private def probeRoute[F[_]: Async](
      registry: CapabilityRegistry[F],
      trigger: Trigger[F],
      rbac: RbacPolicy
  ): ServerEndpoint[Any, F] = {
    val limiter = EdgeRateLimiter.unsafe[F]()
    CapabilityEndpoints.probe
      .in(serverRequest)
      .errorOut(statusCode)
      .serverLogic[F] { (raw, request) =>
        val principal = principalOf(request)
        if !mayProbe(rbac, principal) then
          renderError[F](request, ApplicationError.Forbidden("You do not have permission to do that"))
        else
          limiter
            .tryAcquireWithRetryAfter(
              s"probe:${principal.name.value}",
              MaxProbesPerPrincipalPerWindow,
              ProbeRateLimitWindow
            )
            .flatMap {
              case Some(_) =>
                renderError[F](
                  request,
                  ApplicationError.Refused(
                    ErrorCode.AuthRateLimited,
                    "too many capability probe requests; wait before trying again"
                  )
                )
              case None =>
                probeTyped(registry, trigger, raw).flatMap {
                  case Right(entry) => Async[F].pure(Right(entry))
                  case Left(error) => renderError[F](request, error)
                }
            }
      }
  }

  /** Whether a principal may make the gateway re-check a service on its behalf.
    *
    * With RBAC off everybody may, as with every other route. With it on, the caller has to be somebody the
    * deployment's roles admit — a role it holds, or a default role that admits everybody — because the probe
    * is an outbound call and a description of an upstream's state, and a principal who may do nothing else in
    * this deployment has no business causing either. Which *clusters* the caller sees in the answer is the
    * snapshot's question ([[visible]]); the probe answers for the service, which has no cluster.
    */
  private[api] def mayProbe(policy: RbacPolicy, principal: Principal): Boolean =
    !policy.enabled || policy.defaultRole.isDefined || policy.held(principal.roles).nonEmpty

  private def principalOf(request: ServerRequest): Principal =
    request.attribute(SessionMiddleware.Attribute).map(_.principal).getOrElse(Principal.Anonymous)

  /** Renders a typed [[KuiError]] with the inbound request's correlation id and the single code-to-status
    * table (`ErrorInterceptor.render`), keeping the JSON envelope aligned with the echoed response header.
    */
  private def renderError[F[_]: Async](
      request: ServerRequest,
      error: KuiError
  ): F[Either[(ErrorEnvelope, StatusCode), CapabilityEntry]] =
    (ErrorInterceptor.correlationIdOf[F](request), Clock[F].realTimeInstant).mapN { (correlationId, now) =>
      ErrorInterceptor.render(error, correlationId, now) match {
        case (status, envelope) => Left((envelope, StatusCode(status)))
      }
    }

  /** Re-checks one service and answers with its recomputed state.
    *
    * The probe waits for the check rather than accepting it and returning: a "Retry now" button that returned
    * before it knew the answer would show the user the state they were already looking at, and they would
    * press it again.
    */
  def probeOne[F[_]: Async](
      registry: CapabilityRegistry[F],
      trigger: Trigger[F],
      raw: String
  ): F[Either[ErrorEnvelope, CapabilityEntry]] =
    probeTyped(registry, trigger, raw).flatMap {
      case Right(entry) => Async[F].pure(Right(entry))
      case Left(error) =>
        (Correlation.newRandom[F], Clock[F].realTimeInstant).mapN { (correlationId, now) =>
          Left(ErrorEnvelope.of(error, correlationId, now))
        }
    }

  private def probeTyped[F[_]: Async](
      registry: CapabilityRegistry[F],
      trigger: Trigger[F],
      raw: String
  ): F[Either[KuiError, CapabilityEntry]] =
    for {
      now <- Clock[F].realTimeInstant
      known <- registry.snapshot.map(_.keySet.map(_.service))
      result <- ServiceId.from(raw).toOption.filter(known.contains) match {
        case None => Async[F].pure(Left(unknownServiceError(raw)))
        case Some(service) =>
          val key = CapabilityKey(service, None)
          trigger.probe(service) *>
            registry.entries.map(entries =>
              Right(
                entries
                  .find(_.key == key)
                  .getOrElse(
                    CapabilityEntry(key, kui.contracts.capability.CapabilityState.NotConfigured, now)
                  )
              )
            )
      }
    } yield result

  /** An unknown service id is a bad request, not a missing page.
    *
    * The task sketch asked for a 404. `ErrorEnvelope.statusOf` is the single code-to-status table in the
    * whole system and maps `KUI-VALIDATION` to 400; adding a second mapping so that one route could answer
    * differently is exactly what that rule exists to prevent. The code the client reads is the one the sketch
    * named, and it is the code the UI branches on.
    */
  private def unknownServiceError(raw: String): KuiError =
    ApplicationError.Invalid(
      s"'$raw' is not a service this deployment is configured with",
      List(kui.kernel.error.FieldError.of("service", "one of the configured service ids"))
    )

  /** One capability frame. Both the opening snapshot and each change use the same event name. */
  def snapshotEvent(snapshot: CapabilitySnapshot): SseEvent =
    SseEvent(EventName, snapshot.asJson)

  def changeEvent(change: CapabilityChange): SseEvent =
    SseEvent(EventName, change.asJson)
}
