package kui.gateway.api

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import fs2.Stream
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.{extractFromRequest, statusCode, Endpoint}

import kui.contracts.ErrorEnvelope
import kui.gateway.api.routing.{ContractRouting, RbacPreCheck}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.http.sse.Sse
import kui.kernel.ClusterId
import kui.kernel.error.InfrastructureError
import kui.security.SignedPrincipal

/** Shared scaffolding for hand-written SSE relay routes (`MessageStreamRoutes`, `AlertsStreamRoutes`,
  * `KsqlStreamRoutes`).
  *
  * Centralising prefix rewriting, edge RBAC authorization (`StreamAuthorization.authorize`), `CallContext`
  * assembly, `Sse.encode`, and `StreamProxy.withTerminalEventF` keeps every relayed stream on the same
  * security boundary and ensures the fallback error timestamp is sampled lazily when an upstream actually
  * drops without a terminal frame.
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
    publicEndpoint[F, I](internal)
      .errorOut(statusCode)
      .serverSecurityLogic[StreamAuthorization.Authorized, F](request =>
        StreamAuthorization.authorize[F](request, internal, rbac)
      )
      .serverLogicSuccess(authorized =>
        input =>
          Async[F].pure(relay[F, I](internal, client, authorized, input, clusterOf(input), upstreamName))
      )

  def relay[F[_]: Async, I](
      internal: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      client: ServiceClient[F],
      authorized: StreamAuthorization.Authorized,
      input: I,
      cluster: ClusterId,
      upstreamName: String
  ): Stream[F, Byte] = {
    val context = CallContext(authorized.principal, authorized.correlationId, Some(cluster))
    val upstream = Sse.encode(client.stream(internal, input)(context))

    StreamProxy.withTerminalEventF(
      upstream,
      Clock[F].realTimeInstant.map(now =>
        ErrorEnvelope.of(
          InfrastructureError.Unreachable(upstreamName, "the stream ended without saying why"),
          authorized.correlationId,
          now
        )
      )
    )
  }
}
