package kui.gateway.api.client

import java.time.Instant
import java.util.concurrent.CancellationException

import scala.compiletime.asMatchable
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.control.NonFatal

import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Clock, Outcome, Poll, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.trace.{Span, SpanKind, Tracer}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.model.Header
import sttp.tapir.client.sttp4.SttpClientInterpreter
import sttp.tapir.client.sttp4.stream.StreamSttpClientInterpreter
import sttp.tapir.{DecodeResult, Endpoint, PublicEndpoint}

import kui.config.{SafeUrl, UpstreamServiceConfig, UrlPolicy}
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.gateway.application.client.{CallContext, ServiceClient, TypedStreamRejection}
import kui.http.principal.PrincipalVerification
import kui.http.sse.{SseEvent, SseWire}
import kui.http.upstream.{CircuitEvent, UpstreamClient, UpstreamConfig}
import kui.kernel.ServiceId
import kui.kernel.error.{ApplicationError, FieldError, InfrastructureError, KuiError}
import kui.observability.{
  Correlation,
  KuiInterceptors,
  MetricNames,
  Telemetry,
  UpstreamInstrumentation,
  UpstreamOutcome
}
import kui.security.{PrincipalClaims, PrincipalCodec, RequestDigests, SignedPrincipal}

/** The distributed implementation of `ServiceClient`: a Tapir client interpreter over the resilient backend
  * of ADR-037.
  *
  * ==How one call is assembled==
  *
  *   1. The endpoint value is interpreted into an sttp request against this service's base URL, with a
  *      placeholder principal, purely so that the method, the final path and the encoded body are known.
  *   2. Those three are hashed into a `RequestDigest` and signed into a token whose audience is *this*
  *      service (ADR-020). A token minted for the topic service is therefore useless against the schema
  *      service, and a token for `GET /topics` is useless for `DELETE /topics/x`.
  *   3. The request is interpreted a second time with the real token, and the correlation id and the optional
  *      cluster id are added as headers.
  *   4. It is sent through the `UpstreamClient` backend, which applies this service's own bulkhead, circuit
  *      breaker, retry policy and timeout, and which adds `traceparent` from the current span.
  *
  * Interpreting twice looks wasteful and is the only honest way to do it: the signature covers the request,
  * so the request has to exist before it can be signed, and the token is part of the request. The cost is
  * building an in-memory request object, not a network round trip.
  *
  * ==Why nothing of the browser's request is forwarded==
  *
  * The outbound request is built from the endpoint value and the `CallContext` alone. No inbound header is
  * copied. A browser `Cookie` or `Authorization` therefore cannot reach a service, which is the point of
  * ADR-020: services trust the signed principal and nothing else, so a header the browser controls must never
  * be in a position to be mistaken for one the gateway vouched for.
  */
object SttpServiceClient {

  /** How long a minted principal token is valid. Seconds, because it is spent immediately on the call it was
    * minted for; the only thing it has to survive is clock skew between the two processes.
    */
  val TokenLifetimeSeconds: Long = 30L

  val ClusterHeader: String = "X-Kui-Cluster-Id"

  /** Bounded grace window for closing an unconsumed unsafe streaming response body before abandoning reads.
    */
  private val CloseUnconsumedTimeout: FiniteDuration = 100.milliseconds

  /** Builds a client for one service.
    *
    * `underlying` is the raw transport, supplied rather than constructed here so that a suite can hand in a
    * stub backend and exercise the whole assembly — signing, headers, error mapping — without a socket. The
    * composition root passes the process-wide HTTP backend.
    *
    * @param policy
    *   the deployment's outbound address rule, which `ResilientBackend` re-applies to every request and to
    *   every redirect. It is a parameter rather than the default because the two halves have to be the same
    *   decision: the configuration loader already accepted this URL under the operator's
    *   `KUI_ALLOW_PRIVATE_UPSTREAMS`, and a per-call check that disagrees with the loader refuses at request
    *   time what start-up accepted. Defaulted to `Strict` so that a caller who says nothing gets the safe
    *   answer rather than the convenient one.
    */
  def resource[F[_]: Async](
      service: ServiceId,
      config: UpstreamServiceConfig,
      principals: PrincipalCodec[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      underlying: StreamBackend[F, Fs2Streams[F]],
      policy: UrlPolicy = UrlPolicy.Strict
  ): Resource[F, ServiceClient[F]] =
    for {
      upstream <- UpstreamClient
        .resource[F](upstreamConfig(service, config, policy), underlying, telemetry, service, logger)
      tracer <- Resource.eval(
        telemetry.tracer(s"kui.${KuiInterceptors.contextOf(service.value)}.upstream")
      )
    } yield new Impl[F](
      service,
      config.url.value,
      principals,
      calls = upstream.backend,
      streaming = Some(
        StreamingTransport(
          backend = underlying,
          openCircuitSince = upstream.openCircuitSince,
          // Streaming bypasses `UpstreamClient` so the body remains unbounded, while response-header
          // acquisition is still explicitly bounded by `config.timeout`.
          openTimeout = config.timeout,
          urlPolicy = Some(policy),
          tracer = Some(tracer)
        )
      ),
      circuits = upstream.circuitStates,
      subscribedCircuits = upstream.subscribedCircuitStates,
      // `UpstreamClient` already bounds the call, retries inside that bound and trips a breaker on it.
      // A second timeout here would only be a slower copy of the first.
      callTimeout = None
    )

  /** Builds a finite-only client for a non-streaming service over a plain `Backend[F]`.
    *
    * Allows non-streaming upstreams to use `HttpTls.finiteResource` instead of `HttpTls.resource`, avoiding
    * an idle streaming Blaze NIO pool for every finite-only service. Calling `stream` or `streamBytes` fails
    * cleanly with `UpstreamRejection(ApplicationError.Unsupported(...))`.
    */
  def finiteResource[F[_]: Async](
      service: ServiceId,
      config: UpstreamServiceConfig,
      principals: PrincipalCodec[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      underlying: Backend[F],
      policy: UrlPolicy = UrlPolicy.Strict
  ): Resource[F, ServiceClient[F]] =
    UpstreamClient
      .resource[F](upstreamConfig(service, config, policy), underlying, telemetry, service, logger)
      .map(upstream =>
        new Impl[F](
          service,
          config.url.value,
          principals,
          calls = upstream.backend,
          streaming = None,
          circuits = upstream.circuitStates,
          subscribedCircuits = upstream.subscribedCircuitStates,
          callTimeout = None
        )
      )

  /** The same client over a backend that needs no resilience wrapper.
    *
    * `resource` above puts every request/response call inside a bulkhead, a circuit breaker, a retry policy
    * and a call timeout, because on the far side of those calls is a network and another machine. When the
    * far side is an object in this JVM — the all-in-one deployment of ADR-005 — none of those protections has
    * anything to protect against: there is no connection to refuse, no socket to hang, and no second process
    * whose slowness could exhaust this one's threads independently of its own work. Wrapping an in-memory
    * call in a circuit breaker would only add a way for the process to stop calling itself.
    *
    * Everything above the transport is unchanged, and that is the point of the method existing at all. The
    * signing, the header decoration, the response decoding and the error mapping are the very same lines, so
    * a response cannot differ between the two deployment shapes — which is exactly what ADR-005 says must be
    * impossible.
    *
    * @param baseUrl
    *   the address requests are built against. In the in-process shape nothing dials it, but the path it
    *   produces is what gets hashed into the request digest, so it still has to be a well-formed URL.
    * ==One protection this shape still needs, and why==
    *
    * A bulkhead and a circuit breaker guard against another *process*; a timeout does not. The object on the
    * far side of this call is in this JVM, but what it does is talk to Kafka, and a Kafka `AdminClient` whose
    * broker has vanished takes its own `apiTimeout` — thirty seconds by default — to give up. The HTTP server
    * in front of all of this gives up after twenty, and when Netty is the one that gives up first the client
    * gets a bare `503` with no body, no error code and no correlation id, and the browser reports "the server
    * sent something KUI could not read" for what is only a broker being switched off.
    *
    * So this shape keeps the call timeout and drops the rest, which is a smaller claim than the one this
    * method used to make. Nothing about resilience is being simulated: the point is that KUI, and not Netty,
    * is what answers.
    *
    * @param backend
    *   where a built request is sent. For the all-in-one that is Tapir's stub interpreter over the service's
    *   own routes and interceptors; for a suite it can be any stub at all.
    * @param callTimeout
    *   how long one request/response call may take before it becomes `KUI-UPSTREAM-TIMEOUT`. It must be
    *   shorter than the HTTP server's own response timeout, or the server answers first and the answer is not
    *   KUI's. Streaming bounds response-header acquisition by this timeout while leaving the body stream
    *   unbounded.
    */
  def over[F[_]: Async](
      service: ServiceId,
      baseUrl: String,
      principals: PrincipalCodec[F],
      backend: StreamBackend[F, Fs2Streams[F]],
      callTimeout: FiniteDuration
  ): ServiceClient[F] =
    new Impl[F](
      service,
      baseUrl,
      principals,
      calls = backend,
      streaming = Some(
        StreamingTransport(
          backend = backend,
          openCircuitSince = Async[F].pure(None),
          openTimeout = callTimeout,
          urlPolicy = None,
          tracer = None
        )
      ),
      circuits = Stream.empty,
      subscribedCircuits = Resource.pure(Stream.empty),
      callTimeout = Some(callTimeout)
    )

  /** The gateway's per-service upstream policy, derived from the two knobs an operator sets.
    *
    * Everything else is `UpstreamConfig`'s default, which is deliberate: an operator configures a URL, a
    * timeout and a concurrency cap per service, and the resilience behaviour behind those is one decision
    * (ADR-037) rather than eleven sets of tuning knobs nobody will keep consistent.
    *
    * The address rule is the exception, and it is threaded rather than defaulted for a reason that was
    * measured rather than argued. `UpstreamConfig.urlPolicy` defaults to `Strict`, and `ResilientBackend`
    * applies it to every request; leaving the default in place here meant that a gateway configured with
    * `KUI_ALLOW_PRIVATE_UPSTREAMS=true` and a loopback or ClusterIP upstream *loaded* that address happily —
    * `Main.loadConfig` uses `UrlPolicy.fromEnv` — and then refused every call to it as
    * `KUI-UPSTREAM-UNAVAILABLE` with no connection ever attempted. The distributed Compose stack is not
    * affected, because `SafeUrl` never resolves a host *name* and `kui-cluster` is a name; a developer
    * running the gateway against `http://localhost:8081`, which is the case the environment variable exists
    * for, was. `MetricsWiring` and `SchemaWiring` already thread the policy the same way.
    */
  def upstreamConfig(
      service: ServiceId,
      config: UpstreamServiceConfig,
      policy: UrlPolicy = UrlPolicy.Strict
  ): UpstreamConfig =
    UpstreamConfig(
      name = service.value,
      urls = NonEmptyList.one(config.url),
      callTimeout = config.timeout,
      maxConcurrent = config.maxConcurrent,
      urlPolicy = policy
    )

  /** Turns an upstream's error response back into the `KuiError` the service raised.
    *
    * This is what keeps a business failure a business failure across a process boundary. A missing topic is a
    * 404 `KUI-TOPIC-NOT-FOUND` on the wire; if the gateway decoded it as "the upstream answered 404, so it is
    * `InfrastructureError.Upstream`", then the browser would see a generic upstream error and — worse — the
    * capability registry would dim the topic feature because a user typed a name that does not exist (ADR-039
    * §6). So the envelope's own code wins, and only a response that carries no recognisable envelope falls
    * back to a transport verdict.
    *
    * ==The one envelope that is not passed on==
    *
    * A service refusing the *gateway's own signed principal* ([[refusedThePrincipal]]) is not the browser's
    * problem, and relaying it as the `401` it arrived as made it look like one: the browser reads any `401`
    * as "your session is over", signs the user out and wipes its private state — every user at once, on a key
    * rotation that went wrong or a clock that drifted between two KUI processes — while the capability for
    * that service stayed green, because an `ApplicationError` never dims anything. It is mapped to
    * `InfrastructureError.AuthFailed` instead: `502 KUI-UPSTREAM-AUTH` to the browser, `UPSTREAM_AUTH` on the
    * capability, and the session left alone. A business `401` — the identity service refusing a password —
    * carries a different message and is still passed on unchanged.
    */
  def errorOf(service: ServiceId, status: Int, envelope: ErrorEnvelope): KuiError =
    ErrorEnvelope.codeOf(envelope) match {
      case Some(_) if refusedThePrincipal(status, envelope) => InfrastructureError.AuthFailed(service.value)
      case Some(code) =>
        KuiError.remote(
          code,
          envelope.message,
          envelope.details.map(detail => FieldError(detail.field, detail.restrictions))
        )
      case None => InfrastructureError.Upstream(service.value, status)
    }

  /** Whether an upstream's error response is its refusal of the signed principal this gateway minted.
    *
    * Recognised by the whole of what `PrincipalVerification` makes byte-fixed — status, code *and* message —
    * rather than by status or code alone. That refusal is deliberately uniform (a service that told an
    * attacker *which* check failed would be an oracle), so the one value it is built from is the one value it
    * is matched against, and any other `KUI-UNAUTHENTICATED` keeps its meaning.
    */
  private[api] def refusedThePrincipal(status: Int, envelope: ErrorEnvelope): Boolean = {
    val refusal = PrincipalVerification.Unauthenticated
    status == ErrorEnvelope.statusOf(refusal) &&
    envelope.code == refusal.code.wire &&
    envelope.message == refusal.message
  }

  final private case class StreamingTransport[F[_]](
      backend: StreamBackend[F, Fs2Streams[F]],
      openCircuitSince: F[Option[Instant]],
      openTimeout: FiniteDuration,
      urlPolicy: Option[UrlPolicy],
      tracer: Option[Tracer[F]]
  )

  final private class Impl[F[_]: Async](
      val service: ServiceId,
      baseUrl: String,
      principals: PrincipalCodec[F],
      calls: Backend[F],
      streaming: Option[StreamingTransport[F]],
      circuits: Stream[F, CircuitEvent],
      subscribedCircuits: Resource[F, Stream[F, CircuitEvent]],
      callTimeout: Option[FiniteDuration]
  ) extends ServiceClient[F] {

    private type StreamReq =
      GenericRequest[DecodeResult[Either[ErrorEnvelope, Stream[F, Byte]]], Fs2Streams[F]]
    private type StreamResponse = Response[DecodeResult[Either[ErrorEnvelope, Stream[F, Byte]]]]

    private val baseUri: Option[sttp.model.Uri] = uri"$baseUrl".some

    private val interpreter: SttpClientInterpreter = SttpClientInterpreter()
    private val streamInterpreter: StreamSttpClientInterpreter = StreamSttpClientInterpreter()

    def circuitStates: Stream[F, CircuitEvent] = circuits

    override def subscribedCircuitStates: Resource[F, Stream[F, CircuitEvent]] = subscribedCircuits

    def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
        ctx: CallContext
    ): F[Either[KuiError, O]] = {
      def build(token: SignedPrincipal): GenericRequest[DecodeResult[Either[ErrorEnvelope, O]], Any] =
        applyQueryFilter(
          UpstreamClient.withExactEndpointPath(
            interpreter.toSecureRequest(endpoint, baseUri).apply(token).apply(input)
          ),
          ctx
        )

      prepareSignedRequest(build, ctx).flatMap(send).map {
        case Left(error) => Left(error)
        case Right(response) => decoded(response.code.code, response.body)
      }
    }

    private def decoded[O](
        status: Int,
        body: DecodeResult[Either[ErrorEnvelope, O]],
        failureContext: String = "the response could not be decoded"
    ): Either[KuiError, O] =
      body match {
        case DecodeResult.Value(Right(output)) => Right(output)
        case DecodeResult.Value(Left(envelope)) => Left(errorOf(service, status, envelope))
        case failure: DecodeResult.Failure =>
          Left(
            InfrastructureError.Unreachable(
              service.value,
              s"$failureContext: ${decodeFailureSummary(failure)}"
            )
          )
      }

    private def decodeFailureSummary(failure: DecodeResult.Failure): String =
      failure match {
        case DecodeResult.Missing => "missing"
        case _: DecodeResult.Multiple[?] => "multiple"
        case _: DecodeResult.Mismatch => "mismatch"
        case _: DecodeResult.InvalidValue => "invalid value"
        case DecodeResult.Error(_, error) => UpstreamClient.safeFailureCause(error)
      }

    /** Streaming deliberately bypasses the resilience wrapper that `call` goes through.
      *
      * ADR-037's budget is written for request/response calls: a 10-second call timeout, a bulkhead slot held
      * for the duration of the call, and a circuit breaker that counts a call as failed when it does not
      * finish. A Server-Sent Events stream is meant to stay open for hours, so putting it inside that budget
      * would kill every stream after ten seconds, hold a bulkhead slot per connected browser, and trip the
      * breaker for the request/response traffic that shares it.
      *
      * The protection a stream actually needs is different in kind — the heartbeat and the bounded buffer
      * that `kui.http.sse.Sse.stream` applies on the way out, and the client's own reconnect — so the stream
      * goes out on the plain transport and is protected there instead.
      */
    def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
        ctx: CallContext
    ): F[Either[KuiError, O]] = {
      val raw = UpstreamClient.withExactEndpointPath(interpreter.toRequest(endpoint, baseUri).apply(input))
      val ready = applyQueryFilter(raw, ctx)
      send(decorate(ready, ctx)).map {
        case Left(error) => Left(error)
        case Right(response) => decoded(response.code.code, response.body)
      }
    }

    def stream[I](
        endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
        input: I
    )(ctx: CallContext): Stream[F, SseEvent] =
      streamBytes(endpoint, input)(ctx).through(SseWire.parseBounded())

    override def streamBytes[I](
        endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
        input: I
    )(ctx: CallContext): Stream[F, Byte] =
      streaming match {
        case None =>
          Stream.raiseError[F](
            UpstreamRejection(
              ApplicationError.Unsupported(s"streaming is not enabled for service '${service.value}'")
            )
          )
        case Some(transport) =>
          def build(token: SignedPrincipal): StreamReq =
            applyQueryFilter(
              streamInterpreter
                .toSecureRequest[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]](
                  endpoint,
                  baseUri
                )
                .apply(token)
                .apply(input),
              ctx
            )

          (for {
            signedReq <- Stream.eval(prepareSignedRequest(build, ctx))
            openRequest = signedReq.readTimeout(transport.openTimeout).followRedirects(false)
            _ <- Stream.fromEither[F](checkStreamUrlPolicy(openRequest, transport.urlPolicy))
            _ <- ensureCircuitClosed(transport)
            opened <- Stream.resource(openStreamResource(transport, openRequest))
          } yield opened).flatMap { case (response, bodyFinalized) =>
            decoded(
              response.code.code,
              response.body,
              failureContext = "the stream could not be opened"
            ) match {
              case Right(bytes) => bytes.onFinalize(bodyFinalized.set(true))
              case Left(error) => Stream.raiseError[F](UpstreamRejection(error))
            }
          }
      }

    private def applyQueryFilter[O, R](
        raw: GenericRequest[O, R],
        ctx: CallContext
    ): GenericRequest[O, R] = {
      val uri = filterQueryParams(raw.uri, ctx)
      if uri == raw.uri then raw else raw.method(raw.method, uri)
    }

    private def prepareSignedRequest[O, R](
        build: SignedPrincipal => GenericRequest[O, R],
        ctx: CallContext
    ): F[GenericRequest[O, R]] = {
      val draft = build(Placeholder)
      signed(draft, ctx).map { token =>
        val ready = withSignedPrincipal(draft, token, () => build(token))
        decorate(ready, ctx)
      }
    }

    private def urlPolicyRefusal: UpstreamRejection =
      localRefusal(InfrastructureError.Unreachable(service.value, "refused by the URL policy"))

    private def checkStreamUrlPolicy(
        request: StreamReq,
        urlPolicy: Option[UrlPolicy]
    ): Either[UpstreamRejection, Unit] =
      urlPolicy match {
        case None => Right(())
        case Some(policy) =>
          SafeUrl.from(request.uri.toString, policy) match {
            case Right(_) => Right(())
            case Left(_) => Left(urlPolicyRefusal)
          }
      }

    private def ensureCircuitClosed(transport: StreamingTransport[F]): Stream[F, Unit] =
      Stream.eval(transport.openCircuitSince).flatMap {
        case Some(since) =>
          Stream.raiseError[F](UpstreamRejection(InfrastructureError.CircuitOpen(service.value, since)))
        case None => Stream.emit(())
      }

    private def unwrapOutcome[A](outcome: Outcome[F, Throwable, A], poll: Poll[F]): F[A] =
      outcome match {
        case Outcome.Succeeded(fa) => fa
        case Outcome.Errored(error) => Async[F].raiseError(error)
        case Outcome.Canceled() =>
          poll(Async[F].canceled) *> Async[F].raiseError(
            new CancellationException("stream open canceled")
          )
      }

    private def unwrapJoinOutcome(
        joinOutcome: Outcome[F, Throwable, Outcome[F, Throwable, StreamResponse]],
        poll: Poll[F]
    ): F[StreamResponse] =
      unwrapOutcome(joinOutcome, poll).flatMap(unwrapOutcome(_, poll))

    private def adaptStreamOpenError(
        timeoutRejection: UpstreamRejection
    ): PartialFunction[Throwable, Throwable] = {
      case rejection: UpstreamRejection => rejection
      case error if UpstreamClient.isCapacityExceededCause(error) =>
        localRefusal(
          InfrastructureError.Timeout(s"${service.value} (transport queue full)", 0L)
        )
      case error if UpstreamClient.isTransportClosedCause(error) =>
        localRefusal(InfrastructureError.Unreachable(service.value, "transport closed"))
      case error if UpstreamClient.isAddressRejectedCause(error) => urlPolicyRefusal
      case error if UpstreamInstrumentation.isTimeoutCause(error) => timeoutRejection
    }

    private def sendWithOpenTimeout(
        transport: StreamingTransport[F],
        request: StreamReq,
        poll: Poll[F]
    ): F[StreamResponse] = {
      val timeoutRejection =
        UpstreamRejection(InfrastructureError.Timeout(service.value, transport.openTimeout.toMillis))

      Async[F]
        .start(Async[F].defer(transport.backend.send(request)))
        .flatMap { sendFiber =>
          def cleanupSend: F[Unit] =
            sendFiber.cancel *> sendFiber.join.flatMap {
              case Outcome.Succeeded(fa) => fa.flatMap(closeUnconsumed)
              case Outcome.Errored(_) | Outcome.Canceled() => Async[F].unit
            }

          poll(Async[F].racePair(sendFiber.join, Async[F].sleep(transport.openTimeout)))
            .onCancel(cleanupSend)
            .flatMap {
              case Left((joinOutcome, timerFiber)) =>
                timerFiber.cancel *> unwrapJoinOutcome(joinOutcome, poll)
              case Right((joinFiber, _)) =>
                joinFiber.cancel *> cleanupSend *> Async[F].raiseError(timeoutRejection)
            }
        }
        .adaptError(adaptStreamOpenError(timeoutRejection))
    }

    private def streamOpenOutcome(
        exit: Outcome[F, Throwable, StreamResponse]
    ): F[UpstreamOutcome] =
      exit match {
        case Outcome.Succeeded(fa) =>
          fa.map(response => UpstreamInstrumentation.outcomeOf(Right(response.code.code)))
        case Outcome.Errored(UpstreamRejection(_: InfrastructureError.Timeout)) =>
          Async[F].pure(UpstreamOutcome.Timeout)
        case Outcome.Errored(UpstreamRejection(_: InfrastructureError.CircuitOpen)) =>
          Async[F].pure(UpstreamOutcome.CircuitOpen)
        case Outcome.Errored(error) =>
          Async[F].pure(UpstreamInstrumentation.outcomeOf(Left(error)))
        case Outcome.Canceled() =>
          Async[F].pure(UpstreamOutcome.Canceled)
      }

    private def openStreamResponse(
        transport: StreamingTransport[F],
        request: StreamReq,
        poll: Poll[F]
    ): F[StreamResponse] =
      transport.tracer match {
        case None => sendWithOpenTimeout(transport, request, poll)
        case Some(tracer) =>
          val spanName = s"${request.method.method} ${service.value}"
          Async[F]
            .defer(
              tracer
                .spanBuilder(spanName)
                .withSpanKind(SpanKind.Client)
                .build
                .resource
                .allocatedCase
            )
            .attempt
            .flatMap {
              case Left(NonFatal(_)) =>
                sendWithOpenTimeout(transport, request, poll)
              case Left(fatal) =>
                Async[F].raiseError(fatal)
              case Right((spanRes, release)) =>
                val span = spanRes.span
                val propagated =
                  try withTraceparent(request, span)
                  catch { case NonFatal(_) => request }
                val send =
                  try spanRes.trace(sendWithOpenTimeout(transport, propagated, poll))
                  catch { case NonFatal(_) => sendWithOpenTimeout(transport, propagated, poll) }

                send.guaranteeCase { exit =>
                  val recordAttrs = Async[F]
                    .defer(
                      streamOpenOutcome(exit).flatMap(value =>
                        span.addAttributes(
                          Attribute(MetricNames.Attr.Upstream, service.value),
                          Attribute(MetricNames.Attr.Outcome, value.wire)
                        )
                      )
                    )
                    .recover { case NonFatal(_) => () }

                  val exitCase = exit match {
                    case Outcome.Succeeded(_) => Resource.ExitCase.Succeeded
                    case Outcome.Errored(error) => Resource.ExitCase.Errored(error)
                    case Outcome.Canceled() => Resource.ExitCase.Canceled
                  }

                  val releaseSpan = Async[F]
                    .defer(release(exitCase))
                    .recover { case NonFatal(_) => () }

                  recordAttrs *> releaseSpan
                }
            }
      }

    private def openStreamResource(
        transport: StreamingTransport[F],
        request: StreamReq
    ): Resource[F, (StreamResponse, Ref[F, Boolean])] =
      Resource.makeFull[F, (StreamResponse, Ref[F, Boolean])] { poll =>
        Ref.of[F, Boolean](false).flatMap { bodyFinalized =>
          openStreamResponse(transport, request, poll).map(response => (response, bodyFinalized))
        }
      } { case (response, bodyFinalized) =>
        bodyFinalized.get.flatMap {
          case true => Async[F].unit
          case false => closeUnconsumed(response)
        }
      }

    private def withTraceparent[O, R](
        request: GenericRequest[O, R],
        span: Span[F]
    ): GenericRequest[O, R] = {
      val context = span.context
      if !context.isValid || request.headers.exists(_.is(UpstreamInstrumentation.TraceparentHeader)) then
        request
      else {
        val flags = if context.isSampled then "01" else "00"
        val value = s"00-${context.traceIdHex}-${context.spanIdHex}-$flags"
        request.header(UpstreamInstrumentation.TraceparentHeader, value)
      }
    }

    /** Closes an unconsumed `asStreamUnsafe` response body so its transport socket and streaming pool slot
      * are released even when header open races with a timeout or downstream cancels before pulling the body.
      */
    private def closeUnconsumed(
        response: Response[DecodeResult[Either[ErrorEnvelope, Stream[F, Byte]]]]
    ): F[Unit] =
      response.body match {
        case DecodeResult.Value(Right(bytes)) =>
          Async[F]
            .defer(bytes.take(1).compile.drain)
            .timeoutTo(CloseUnconsumedTimeout, Async[F].unit)
            .handleError(_ => ())
        case _ => Async[F].unit
      }

    private def withSignedPrincipal[O, R](
        draft: GenericRequest[O, R],
        token: SignedPrincipal,
        fallback: () => GenericRequest[O, R]
    ): GenericRequest[O, R] =
      if draft.header(KuiEndpoint.PrincipalHeader).contains(Placeholder.value) then
        draft.header(KuiEndpoint.PrincipalHeader, token.value, DuplicateHeaderBehavior.Replace)
      else fallback()

    /** Mints a token whose audience is this service and whose digest covers this exact request including
      * canonical query parameters (SEC-10).
      */
    private def signed(request: GenericRequest[?, ?], ctx: CallContext): F[SignedPrincipal] =
      Clock[F].realTimeInstant.flatMap { now =>
        principals.sign(
          PrincipalClaims(
            subject = ctx.principal.name,
            roles = ctx.principal.roles,
            kind = ctx.principal.kind,
            sessionRef = ctx.sessionRef,
            issuedAt = now,
            expiresAt = now.plusSeconds(TokenLifetimeSeconds),
            audience = service,
            requestDigest = RequestDigests.of(
              request.method.method,
              pathOf(request),
              bodyBytes(request),
              kui.security.RequestDigest.canonicalQuery(
                request.uri.params.toMultiSeq.flatMap { case (k, vs) => vs.map(k -> _) }
              )
            )
          )
        )
      }

    private def filterQueryParams(uri: sttp.model.Uri, ctx: CallContext): sttp.model.Uri =
      ctx.presentQueryKeys match {
        case None => uri
        case Some(present) =>
          val filtered = uri.querySegments.filter {
            case sttp.model.Uri.QuerySegment.KeyValue(key, _, _, _) => present.contains(key)
            case sttp.model.Uri.QuerySegment.Value(value, _) => present.contains(value)
            case _: sttp.model.Uri.QuerySegment.Plain => true
          }
          if filtered.size == uri.querySegments.size then uri
          else uri.copy(querySegments = filtered)
      }

    private def decorate[O, R](
        request: GenericRequest[O, R],
        ctx: CallContext
    ): GenericRequest[O, R] =
      request.headers(edgeHeaders(ctx)*)

    private def edgeHeaders(ctx: CallContext): List[Header] =
      Header(Correlation.HeaderName, ctx.correlationId.value) ::
        ctx.cluster.map(cluster => Header(ClusterHeader, cluster.value)).toList

    /** Sends, and gives up.
      *
      * `callTimeout` is `None` for the networked shape, where [[UpstreamClient]] has already applied one
      * further out, and is set for the in-process shape, where nothing else does. Either way a request that
      * does not finish becomes `InfrastructureError.Timeout` — the same error, the same envelope, the same
      * `503` and the same capability signal — which is what ADR-005 requires of the two deployments.
      */
    private def send[O](request: GenericRequest[O, Any]): F[Either[KuiError, Response[O]]] = {
      val sent = calls.send(request)

      callTimeout
        .fold(sent)(bound =>
          Async[F].timeoutTo(
            sent,
            bound,
            Async[F].raiseError[Response[O]](
              kui.http.upstream.UpstreamFailure(InfrastructureError.Timeout(service.value, bound.toMillis))
            )
          )
        )
        .attempt
        .map(_.leftMap(transportError(service, _)))
    }
  }

  /** The token used only to shape the request that is about to be signed. It never leaves the process: the
    * request carrying it is discarded once the digest has been taken from it.
    */
  private val Placeholder: SignedPrincipal = SignedPrincipal.unsafe("unsigned")

  /** Wraps a typed error so it can travel through an `fs2.Stream`, which has no error channel of its own.
    * `ContractRouting` (GW-006) unwraps it again.
    */
  final class UpstreamRejection private (
      val error: KuiError,
      override val isLocalRefusal: Boolean
  ) extends Exception(error.message)
      with TypedStreamRejection
      with Product
      with Serializable {

    def this(error: KuiError) = this(error, isLocalRefusal = false)

    def copy(error: KuiError = this.error): UpstreamRejection =
      new UpstreamRejection(error, this.isLocalRefusal)

    override def productPrefix: String = "UpstreamRejection"

    override def productArity: Int = 2

    override def productElement(n: Int): Any =
      (error, isLocalRefusal).productElement(n)

    override def productElementName(n: Int): String =
      UpstreamRejection.ProductElementNames(n)

    override def canEqual(that: Any): Boolean =
      that.isInstanceOf[UpstreamRejection]

    override def equals(other: Any): Boolean =
      other.asMatchable match {
        case that: UpstreamRejection =>
          this.error == that.error && this.isLocalRefusal == that.isLocalRefusal
        case _ => false
      }

    override def hashCode(): Int =
      scala.runtime.ScalaRunTime._hashCode(this)

    override def toString: String =
      if isLocalRefusal then s"UpstreamRejection($error, isLocalRefusal = true)"
      else s"UpstreamRejection($error)"
  }

  object UpstreamRejection {

    private val ProductElementNames: Array[String] = Array("error", "isLocalRefusal")

    def apply(error: KuiError): UpstreamRejection =
      new UpstreamRejection(error, isLocalRefusal = false)

    private[api] def localRefusal(error: KuiError): UpstreamRejection =
      new UpstreamRejection(error, isLocalRefusal = true)

    def unapply(rejection: UpstreamRejection): Some[KuiError] =
      Some(rejection.error)

    given CanEqual[UpstreamRejection, UpstreamRejection] = CanEqual.derived
  }

  /** Marks an [[UpstreamRejection]] as a local client transport/pool/policy refusal so callers receive the
    * typed error while `CapabilityReportingServiceClient` skips dimming a healthy upstream.
    */
  private[api] def localRefusal(error: KuiError): UpstreamRejection =
    UpstreamRejection.localRefusal(error)

  /** The path exactly as it goes on the wire, which is what the service will hash on the other side. */
  def pathOf(request: GenericRequest[?, ?]): String =
    request.uri.path.mkString("/", "/", "")

  /** The encoded body, for the digest. A body sttp cannot show us as bytes is hashed as empty rather than
    * guessed at: the receiving service hashes what it actually read, so a guess would fail the check on every
    * such request instead of failing loudly here. KUI's contracts encode JSON to a string, so this fallback
    * is unreachable today and exists so that adding a file upload later fails visibly.
    */
  def bodyBytes(request: GenericRequest[?, ?]): Array[Byte] =
    request.body match {
      case StringBody(value, encoding, _) => value.getBytes(encoding)
      case ByteArrayBody(value, _) => value
      case _ => Array.emptyByteArray
    }

  /** Everything that reached us as a thrown exception rather than as a response. */
  def transportError(error: Throwable): KuiError =
    transportErrorFor("upstream", error)

  /** Everything that reached us from `service` as a thrown exception rather than as a response. */
  def transportError(service: ServiceId, error: Throwable): KuiError =
    transportErrorFor(service.value, error)

  private def transportErrorFor(upstream: String, error: Throwable): KuiError =
    error match {
      case kui.http.upstream.UpstreamFailure(typed) => typed
      case UpstreamRejection(typed) => typed
      case other =>
        InfrastructureError.Unreachable(
          upstream,
          UpstreamClient.safeFailureCause(other)
        )
    }
}
