package kui.allinone

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Outcome, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.trace.{Span, SpanKind, Tracer}
import sttp.capabilities.Effect
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{GenericRequest, Response, StreamBackend}
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.config.UpstreamServiceConfig
import kui.gateway.api.client.SttpServiceClient
import kui.gateway.application.client.ServiceClient
import kui.kernel.ServiceId
import kui.observability.{KuiInterceptors, MetricNames, Telemetry, UpstreamInstrumentation, UpstreamOutcome}
import kui.security.PrincipalCodec

/** The second `ServiceClient[F]`: one service, called without a socket.
  *
  * ==What "the same code path" actually means here==
  *
  * ADR-005 exists to stop the gateway growing two ways of calling a service, because two ways drift and the
  * bug only ever shows up in the shape nobody tests. The strongest available defence against that is not to
  * write a second implementation at all, and that is what this file does. It builds no requests, decodes no
  * responses and maps no errors. It assembles a *transport* — Tapir's stub interpreter, running the service's
  * own routes behind the service's own interceptors, in memory — and hands it to [[SttpServiceClient.over]],
  * which is the identical client code the distributed deployment runs.
  *
  * So the chain a call travels is, line for line:
  *
  *   1. the gateway's contract-derived route (`ContractRouting`, shared);
  *   1. `SttpServiceClient`'s signing, header decoration and request building (shared);
  *   1. **here**: instead of a TCP connection, Tapir's stub hands the request straight to the service's
  *      interceptor chain and server logic;
  *   1. `SttpServiceClient`'s response decoding and error mapping (shared).
  *
  * Only step 3 differs between the two deployment shapes. A `KuiError` a use case returns therefore reaches
  * the browser as the same envelope with the same status either way — including the failures, which is the
  * half that would otherwise go untested.
  *
  * ==Why the services still bind nothing==
  *
  * The routes assembled here are never added to the process's Netty listener. They are reachable only through
  * the gateway, which is the same rule the distributed deployment enforces with a network policy
  * (`ARCHITECTURE.md` §14: services must not be exposed outside the cluster network). It also means the
  * eleven services' identical `/health/live`, `/health/ready` and `/capabilities` paths never have to be
  * disambiguated, because they never share a router.
  *
  * ==What is honestly missing==
  *
  * There is no circuit breaker, because there is no circuit: `circuitStates` is an empty stream and the
  * capability registry folds that as "no breaker signal", not as "the breaker is closed". Fault isolation in
  * this shape is at the code level and not at the process level — a use case that fails is still reported as
  * `Unavailable` and the UI still degrades, but a JVM that dies takes everything with it. ADR-005 says so and
  * so does `README.md`; nobody should read this file and conclude otherwise.
  *
  * There *is* a call timeout, and there has to be. See `SttpServiceClient.over`: the service on the far side
  * of this call is in this JVM, but the Kafka broker it talks to may not exist any more, and a `AdminClient`
  * takes thirty seconds to admit that. Without a bound the HTTP server in front gives up first, at twenty,
  * with a bare `503` carrying no error code and no correlation id — a failure shape KUI otherwise never
  * produces, and one the browser can only report as its own inability to read the answer.
  */
object InProcessServiceClient {

  /** The address in-process requests are built against.
    *
    * Nothing dials it. It exists because a signed principal's request digest covers the method and the path
    * (ADR-020), so a request has to be a real request before it can be signed, and a real request needs a
    * base URL to hang a path off. The service id is used as the host so that anything which does end up
    * printing a URL — a log line, a span attribute, a failed-assertion message — names the service it was
    * meant for rather than something like `http://localhost`, which would suggest a hop that never happened.
    */
  def baseUrlFor(service: ServiceId): String = s"http://${service.value}.in-process"

  /** A client for one in-process service.
    *
    * @param service
    *   the id the gateway configures, routes, signs for and keys the capability registry on
    * @param serverEndpoints
    *   the service's routes, exactly as its own `<Name>Wiring.make` assembled them for its own listener
    * @param interceptors
    *   the service's cross-cutting chain, outermost first, exactly as its own wiring assembled it. It is a
    *   parameter and not something skipped for convenience: the 401 for a missing principal and the shared
    *   error envelope are produced by interceptors, so a client that ran the routes without them would answer
    *   differently from the same service behind a socket — the one thing ADR-005 forbids.
    * @param principals
    *   the unsigned, claim-carrying codec of ADR-005. Both sides of the call are handed the same instance, so
    *   the audience, expiry and request-binding checks still run and are still exercised by every request
    *   this process serves.
    */
  /** Builds the shared in-process Tapir stub backend for a service's routes and interceptors. */
  private[allinone] def stubBackend[F[_]: Async](
      serverEndpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]]
  ): StreamBackend[F, Fs2Streams[F]] =
    TapirStreamStubInterpreter[F, Fs2Streams[F]](
      interceptors,
      StreamBackendStub[F, Fs2Streams[F]](summon)
    ).whenServerEndpointsRunLogic(serverEndpoints).backend()

  def make[F[_]: Async](
      service: ServiceId,
      serverEndpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]],
      principals: PrincipalCodec[F],
      callTimeout: FiniteDuration = UpstreamServiceConfig.DefaultTimeout
  ): ServiceClient[F] =
    SttpServiceClient.over[F](
      service,
      baseUrlFor(service),
      principals,
      stubBackend[F](serverEndpoints, interceptors),
      callTimeout
    )

  /** Builds an in-process client with W3C `traceparent` propagation so downstream service server spans join
    * the active gateway trace instead of starting disconnected root traces (ADR-005 transport parity).
    */
  def make[F[_]: Async](
      service: ServiceId,
      serverEndpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]],
      principals: PrincipalCodec[F],
      telemetry: Telemetry[F]
  ): ServiceClient[F] =
    make[F](
      service,
      serverEndpoints,
      interceptors,
      principals,
      telemetry,
      UpstreamServiceConfig.DefaultTimeout
    )

  /** Builds an in-process client with W3C `traceparent` propagation and an explicit per-call timeout. */
  def make[F[_]: Async](
      service: ServiceId,
      serverEndpoints: List[ServerEndpoint[Fs2Streams[F], F]],
      interceptors: List[Interceptor[F]],
      principals: PrincipalCodec[F],
      telemetry: Telemetry[F],
      callTimeout: FiniteDuration
  ): ServiceClient[F] =
    SttpServiceClient.over[F](
      service,
      baseUrlFor(service),
      principals,
      tracedBackend[F](service, stubBackend[F](serverEndpoints, interceptors), telemetry),
      callTimeout
    )

  private def tracedBackend[F[_]: Async](
      service: ServiceId,
      delegate: StreamBackend[F, Fs2Streams[F]],
      telemetry: Telemetry[F]
  ): StreamBackend[F, Fs2Streams[F]] =
    new TracingStreamBackend[F](service, delegate, telemetry)

  /** Lightweight `StreamBackend` wrapper that opens a `Client` span and injects W3C `traceparent` on outgoing
    * in-process requests (both finite and streaming) when none is already present, while isolating telemetry
    * failures so tracing issues never break or leak service calls.
    */
  final private class TracingStreamBackend[F[_]: Async](
      service: ServiceId,
      delegate: StreamBackend[F, Fs2Streams[F]],
      telemetry: Telemetry[F]
  ) extends DelegateBackend[F, Fs2Streams[F]](delegate)
      with StreamBackend[F, Fs2Streams[F]] {

    private val scope: String = s"kui.${KuiInterceptors.contextOf(service.value)}.upstream"
    private val cachedTracer = new AtomicReference[Option[Tracer[F]]](None)

    private def resolveTracer: F[Option[Tracer[F]]] =
      Async[F].delay(cachedTracer.get()).flatMap {
        case found @ Some(_) => Async[F].pure(found)
        case None =>
          Async[F].defer(telemetry.tracer(scope)).attempt.flatMap {
            case Right(tracer) =>
              Async[F].delay {
                val _ = cachedTracer.compareAndSet(None, Some(tracer))
                cachedTracer.get().orElse(Some(tracer))
              }
            case Left(NonFatal(_)) => Async[F].pure(None)
            case Left(fatal) => Async[F].raiseError(fatal)
          }
      }

    override def send[T](request: GenericRequest[T, Fs2Streams[F] & Effect[F]]): F[Response[T]] =
      if request.headers.exists(_.is(UpstreamInstrumentation.TraceparentHeader)) then delegate.send(request)
      else
        resolveTracer.flatMap {
          case None => delegate.send(request)
          case Some(tracer) =>
            val spanName = s"${request.method.method} ${service.value}"
            Async[F].uncancelable { poll =>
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
                  case Left(NonFatal(_)) => poll(delegate.send(request))
                  case Left(fatal) => Async[F].raiseError(fatal)
                  case Right((spanRes, release)) =>
                    val span = spanRes.span
                    val propagated =
                      try withTraceparent(request, span)
                      catch { case NonFatal(_) => request }
                    val call =
                      try spanRes.trace(delegate.send(propagated))
                      catch { case NonFatal(_) => delegate.send(propagated) }

                    poll(call).guaranteeCase { exit =>
                      val recordAttrs = Async[F]
                        .defer(
                          outcomeOf(exit).flatMap(value =>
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
        }

    private def outcomeOf[T](exit: Outcome[F, Throwable, Response[T]]): F[UpstreamOutcome] =
      exit match {
        case Outcome.Succeeded(fa) =>
          fa.map(response => UpstreamInstrumentation.outcomeOf(Right(response.code.code)))
        case Outcome.Errored(error) =>
          Async[F].pure(UpstreamInstrumentation.outcomeOf(Left(error)))
        case Outcome.Canceled() =>
          Async[F].pure(UpstreamOutcome.Canceled)
      }

    private def withTraceparent[T](
        request: GenericRequest[T, Fs2Streams[F] & Effect[F]],
        span: Span[F]
    ): GenericRequest[T, Fs2Streams[F] & Effect[F]] = {
      val context = span.context
      if !context.isValid || request.headers.exists(_.is(UpstreamInstrumentation.TraceparentHeader)) then
        request
      else {
        val flags = if context.isSampled then "01" else "00"
        val value = s"00-${context.traceIdHex}-${context.spanIdHex}-$flags"
        request.header(UpstreamInstrumentation.TraceparentHeader, value)
      }
    }
  }
}
