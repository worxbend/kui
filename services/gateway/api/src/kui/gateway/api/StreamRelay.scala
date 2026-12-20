package kui.gateway.api

import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import fs2.Stream
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.{extractFromRequest, statusCode, Endpoint}

import kui.contracts.ErrorEnvelope
import kui.contracts.rbac.EndpointAuthorization
import kui.gateway.api.routing.{ContractRouting, RbacPreCheck}
import kui.gateway.application.capability.CapabilitySignals
import kui.gateway.application.client.{
  CallContext,
  CapabilityReportingServiceClient,
  ServiceClient,
  TypedStreamRejection
}
import kui.http.upstream.UpstreamFailure
import kui.kernel.ClusterId
import kui.kernel.error.{InfrastructureError, KuiError}
import kui.observability.UpstreamInstrumentation
import kui.security.SignedPrincipal

/** Shared scaffolding for hand-written SSE relay routes (`MessageStreamRoutes`, `AlertsStreamRoutes`,
  * `KsqlStreamRoutes`).
  *
  * Centralising prefix rewriting, edge RBAC authorization (`StreamAuthorization.authorize`), `CallContext`
  * assembly, `Sse.encode`, and `StreamProxy.withTerminalEventOnFailure` keeps every relayed stream on the
  * same security boundary and ensures the fallback error timestamp is sampled lazily when an upstream
  * actually drops without a terminal frame — and that an upstream's typed refusal to open a stream reaches
  * the browser as that refusal ([[terminalErrorOf]]).
  */
private[api] object StreamRelay {

  def publicEndpoint[F[_], I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]]
  ): Endpoint[ServerRequest, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]] =
    Endpoint(
      securityInput = extractFromRequest[ServerRequest](identity),
      input = ContractRouting.rewritePrefix(internal.input),
      errorOutput = internal.errorOutput,
      output = internal.output,
      info = internal.info
    )

  def route[F[_]: Async, I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      client: ServiceClient[F],
      rbac: RbacPreCheck[F],
      upstreamName: String
  )(clusterOf: I => ClusterId): ServerEndpoint[Fs2Streams[F], F] =
    route[F, I](internal, client, rbac, upstreamName, signals = None)(clusterOf)

  def route[F[_]: Async, I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      client: ServiceClient[F],
      rbac: RbacPreCheck[F],
      upstreamName: String,
      signals: Option[CapabilitySignals[F]]
  )(clusterOf: I => ClusterId): ServerEndpoint[Fs2Streams[F], F] = {
    val compiled = EndpointAuthorization.compile(internal)
    publicEndpoint[F, I](internal)
      .errorOut(statusCode)
      .serverSecurityLogic[StreamAuthorization.Authorized, F](request =>
        StreamAuthorization.authorize[F](request, internal, compiled, rbac)
      )
      .serverLogicSuccess(authorized =>
        input =>
          Async[F].pure(
            relay[F, I](internal, client, authorized, input, clusterOf(input), upstreamName, signals)
          )
      )
  }

  def relay[F[_]: Async, I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      client: ServiceClient[F],
      authorized: StreamAuthorization.Authorized,
      input: I,
      cluster: ClusterId,
      upstreamName: String
  ): Stream[F, Byte] =
    relay[F, I](internal, client, authorized, input, cluster, upstreamName, signals = None)

  def relay[F[_]: Async, I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      client: ServiceClient[F],
      authorized: StreamAuthorization.Authorized,
      input: I,
      cluster: ClusterId,
      upstreamName: String,
      signals: Option[CapabilitySignals[F]]
  ): Stream[F, Byte] = {
    val context = CallContext(authorized.principal, authorized.correlationId, Some(cluster))
    val upstream = client.streamBytes(internal, input)(context)

    StreamProxy.withTerminalEventOnFailure(
      upstream,
      failure => {
        val terminalError = terminalErrorOf(failure, upstreamName)
        val report = Async[F]
          .defer(
            signals.traverse_ { target =>
              failure match {
                case None =>
                  target.reportTransportFailure(client.service, terminalError)
                case Some(cause) if !CapabilityReportingServiceClient.isReportingTo(client, target) =>
                  CapabilityReportingServiceClient.reportStreamFailure(client.service, target, cause)
                case Some(_) =>
                  Async[F].unit
              }
            }
          )
          .recover { case NonFatal(_) => () }
        report *> Clock[F].realTimeInstant.map(now =>
          ErrorEnvelope.of(terminalError, authorized.correlationId, now)
        )
      }
    )
  }

  /** What the browser is told when a relayed stream ended without a terminal event of its own.
    *
    * A service that refuses a stream before it starts — a ksql statement that is not a push query, a browse
    * naming a topic that does not exist, a cursor combined with a seek — answers with a typed error response,
    * which the client raises through the body as a [[TypedStreamRejection]] (such as
    * `SttpServiceClient.UpstreamRejection`). Upstream transport wrappers may likewise raise an
    * [[UpstreamFailure]] (carrying e.g. `CircuitOpen` or `Timeout`) or a timeout cause recognised by
    * [[UpstreamInstrumentation.isTimeoutCause]]. Preserving those typed errors ensures the browser sees the
    * actual code, message, and retryability rather than a generic "unreachable" fallback.
    *
    * Anything else — a connection that died mid-body, a clean close with nothing terminal — is the case the
    * fallback was written for, and the gateway genuinely does not know more than that the stream stopped.
    */
  private[api] def terminalErrorOf(failure: Option[Throwable], upstreamName: String): KuiError =
    failure match {
      case Some(typed: TypedStreamRejection) => typed.error
      case Some(UpstreamFailure(typed)) => typed
      case Some(other) if UpstreamInstrumentation.isTimeoutCause(other) =>
        InfrastructureError.Timeout(upstreamName, 0L)
      case _ => InfrastructureError.Unreachable(upstreamName, "the stream ended without saying why")
    }
}
