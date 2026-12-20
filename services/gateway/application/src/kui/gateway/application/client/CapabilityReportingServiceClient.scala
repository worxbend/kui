package kui.gateway.application.client

import java.util.concurrent.CancellationException

import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import fs2.Stream
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.contracts.ErrorEnvelope
import kui.gateway.application.capability.CapabilitySignals
import kui.http.sse.SseEvent
import kui.http.upstream.{CircuitEvent, UpstreamClient, UpstreamFailure}
import kui.kernel.ServiceId
import kui.kernel.error.{InfrastructureError, KuiError}
import kui.observability.UpstreamInstrumentation
import kui.security.SignedPrincipal

/** `ServiceClient` Decorator that reports request-path infrastructure failures to [[CapabilitySignals]]
  * (ADR-039 §6).
  *
  *   - `call` reports `Left(infra: InfrastructureError)` and ignores non-infrastructure business errors (404,
  *     403, validation).
  *   - `stream` and `streamBytes` intercept typed stream rejections carrying an `InfrastructureError` as well
  *     as unexpected transport exceptions, reporting them before re-raising the original error untouched.
  *   - `callPublic` delegates untouched so `ReadinessPoller` retains sole ownership of readiness polling
  *     updates.
  */
final class CapabilityReportingServiceClient[F[_]: Async] private (
    delegate: ServiceClient[F],
    private[client] val signals: CapabilitySignals[F]
) extends ServiceClient[F] {

  val service: ServiceId = delegate.service

  def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
      ctx: CallContext
  ): F[Either[KuiError, O]] =
    delegate.call(endpoint, input)(ctx).flatTap {
      case Left(infra: InfrastructureError) =>
        Async[F]
          .defer(signals.reportTransportFailure(service, infra))
          .recover { case NonFatal(_) => () }
      case _ => Async[F].unit
    }

  def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
      ctx: CallContext
  ): F[Either[KuiError, O]] =
    delegate.callPublic(endpoint, input)(ctx)

  def stream[I](
      endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      input: I
  )(ctx: CallContext): Stream[F, SseEvent] =
    delegate
      .stream(endpoint, input)(ctx)
      .handleErrorWith(cause =>
        Stream.eval(CapabilityReportingServiceClient.reportStreamFailure(service, signals, cause)).drain ++
          Stream.raiseError[F](cause)
      )

  override def streamBytes[I](
      endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      input: I
  )(ctx: CallContext): Stream[F, Byte] =
    delegate
      .streamBytes(endpoint, input)(ctx)
      .handleErrorWith(cause =>
        Stream.eval(CapabilityReportingServiceClient.reportStreamFailure(service, signals, cause)).drain ++
          Stream.raiseError[F](cause)
      )

  def circuitStates: Stream[F, CircuitEvent] = delegate.circuitStates

  override def subscribedCircuitStates: Resource[F, Stream[F, CircuitEvent]] =
    delegate.subscribedCircuitStates
}

object CapabilityReportingServiceClient {

  /** Wraps `delegate` so request-path infrastructure failures dim `delegate.service` in `signals`.
    *
    * Idempotent when `delegate` is already reporting to the same `signals` instance.
    */
  def wrap[F[_]: Async](
      delegate: ServiceClient[F],
      signals: CapabilitySignals[F]
  ): ServiceClient[F] =
    if isReportingTo(delegate, signals) then delegate
    else new CapabilityReportingServiceClient[F](delegate, signals)

  /** Wraps every client in `clients` with [[wrap]]. */
  def wrapAll[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F]
  ): ServiceClients[F] =
    ServiceClients.of[F](clients.all.map(wrap(_, signals)))

  /** Whether `client` is already decorated to report transport failures to `signals`. */
  def isReportingTo[F[_]](client: ServiceClient[F], signals: CapabilitySignals[F]): Boolean =
    client match {
      case reporting: CapabilityReportingServiceClient[?] => reporting.signals eq signals
      case _ => false
    }

  /** Reports a stream failure to `signals` when it represents an upstream infrastructure failure, ignoring
    * business refusals (`ApplicationError` / `DomainError`) and cancellations, and never masking the
    * underlying stream error if reporting itself fails non-fatally.
    */
  def reportStreamFailure[F[_]: Async](
      service: ServiceId,
      signals: CapabilitySignals[F],
      cause: Throwable
  ): F[Unit] =
    Async[F]
      .defer {
        cause match {
          case typed: TypedStreamRejection if typed.isLocalRefusal =>
            Async[F].unit
          case typed: TypedStreamRejection =>
            signals.reportTransportFailure(service, typed.error)
          case UpstreamFailure(typed) =>
            signals.reportTransportFailure(service, typed)
          case _: CancellationException =>
            Async[F].unit
          case other
              if UpstreamClient.isTransportRefusalCause(other) ||
                UpstreamClient.isAddressRejectedCause(other) =>
            Async[F].unit
          case NonFatal(other) =>
            val infra =
              if UpstreamInstrumentation.isTimeoutCause(other) then
                InfrastructureError.Timeout(service.value, 0L)
              else InfrastructureError.Unreachable(service.value, UpstreamClient.safeFailureCause(other))
            signals.reportTransportFailure(service, infra)
          case _ =>
            Async[F].unit
        }
      }
      .recover { case NonFatal(_) => () }
}
