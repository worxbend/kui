package kui.gateway.application.client

import cats.effect.kernel.Resource
import fs2.Stream
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.contracts.ErrorEnvelope
import kui.http.sse.{Sse, SseEvent}
import kui.http.upstream.CircuitEvent
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, CorrelationId, ServiceId}
import kui.security.{Principal, SignedPrincipal}

/** Marker trait mixed into stream exceptions carrying a typed [[KuiError]] (such as
  * `SttpServiceClient.UpstreamRejection`), allowing application-layer `ServiceClient` decorators to
  * distinguish upstream business refusals from infrastructure failures without depending on
  * `services/gateway/api`.
  */
trait TypedStreamRejection {
  def error: KuiError

  /** Whether this rejection originated from a local client pool, shutdown, or URL-policy refusal rather than
    * an upstream failure. Local refusals still surface their typed error to the browser without dimming a
    * healthy upstream in `CapabilityRegistry`.
    */
  def isLocalRefusal: Boolean = false
}

/** Everything a call carries that is not part of the endpoint's own input.
  *
  * Who is asking, which request this belongs to, and — when the operation is about one Kafka cluster — which
  * cluster. The gateway holds these three things per inbound request and hands the same three to every
  * upstream it fans out to, which is what makes one browser request readable as one trace.
  *
  * @param presentQueryKeys
  *   when `Some(keys)`, the query parameter keys actually present on the original inbound browser request.
  *   Transport clients strip Tapir-re-encoded default query parameters whose keys were omitted from the
  *   browser request so downstream services can apply server-configured defaults (`kui.topics.*`). `None`
  *   leaves all encoded query parameters intact (used by direct internal fan-out calls).
  */
final case class CallContext(
    principal: Principal,
    correlationId: CorrelationId,
    cluster: Option[ClusterId],
    presentQueryKeys: Option[Set[String]] = None,
    sessionRef: Option[kui.security.SessionRef] = None
)

object CallContext {

  /** 3-argument compatibility constructor preserving binary and source compatibility. */
  def apply(
      principal: Principal,
      correlationId: CorrelationId,
      cluster: Option[ClusterId]
  ): CallContext =
    new CallContext(principal, correlationId, cluster, None, None)

  /** 4-argument compatibility constructor preserving binary and source compatibility. */
  def apply(
      principal: Principal,
      correlationId: CorrelationId,
      cluster: Option[ClusterId],
      presentQueryKeys: Option[Set[String]]
  ): CallContext =
    new CallContext(principal, correlationId, cluster, presentQueryKeys, None)
}

/** One service, reachable by calling the endpoint values it published.
  *
  * This is the seam that makes the all-in-one deployment honest (ADR-005). The routing, the capability
  * registry and the aggregation code above this port are byte-for-byte the same whether the service is a
  * process on another machine or an object in this JVM, because both shapes are this one trait. A bug that
  * only appears in one shape therefore has nowhere to hide: there is no second code path for it to live in.
  *
  * Two implementations exist. `SttpServiceClient` (in `api`) speaks HTTP over the resilient backend of
  * ADR-037. `InProcessServiceClient` (AIO-001, in `apps/allinone`) interprets the very same endpoint values
  * against the service's server logic without a socket.
  *
  * ==Why the input is an endpoint value and not a URL==
  *
  * A `ServiceClient` is never told a path. It is handed an `Endpoint` the owning service published in its
  * `contract` module, and derives method, path, query, headers and codecs from it. A path the gateway calls
  * therefore cannot drift from the path the service serves: there is only one definition, and both sides read
  * it. ADR-003 forbids hand-written path lists for exactly this reason, and ADR-041 rule A4 makes "only
  * through the contract" a build failure rather than a review convention.
  *
  * ==Why errors are values==
  *
  * Every failure comes back as `Left(KuiError)`. Nothing throws past this port. The route layer above has to
  * turn *both* outcomes into a response anyway, and the capability registry has to see the failures (ADR-039
  * §6 keys on whether the error is an `InfrastructureError` or an `ApplicationError`), so an exception
  * escaping here would mean one of the two forgot.
  */
trait ServiceClient[F[_]] {

  /** Which service this client talks to. Used as the audience of the signed principal, as the metric and span
    * label, and as the capability registry's key.
    */
  def service: ServiceId

  /** Calls a request/response endpoint and returns its output, or the error it failed with. */
  def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
      ctx: CallContext
  ): F[Either[KuiError, O]]

  /** Calls an endpoint that carries no principal, such as a service's `/health/ready`.
    *
    * The health and capability endpoints of `libs/http` are deliberately unauthenticated: a readiness probe
    * has to work when authentication is exactly what is broken, and a load balancer calling one cannot hold a
    * KUI principal. There is therefore nothing for `call` to sign, and a separate method says so in the types
    * rather than by convention.
    */
  def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
      ctx: CallContext
  ): F[Either[KuiError, O]]

  /** Calls a streaming endpoint and re-emits its Server-Sent Events one at a time.
    *
    * The output type is pinned to `Stream[F, Byte]` rather than left open, because that is what
    * `kui.http.sse.Sse.body` — the only way a KUI service declares an SSE endpoint — produces. Pinning it
    * keeps the wire-to-`SseEvent` parse in one place instead of once per caller.
    *
    * The result is lazy and unbuffered: an event reaches the browser as it arrives, and a consumer that stops
    * reading stops the upstream call.
    */
  def stream[I](
      endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      input: I
  )(ctx: CallContext): Stream[F, SseEvent]

  /** Calls a streaming endpoint and returns its raw upstream bytes without parsing or re-encoding SSE frames.
    *
    * Defaults to encoding [[stream]] for backwards compatibility with test fakes and custom implementations.
    * Transport implementations such as `SttpServiceClient` override this to stream upstream bytes directly so
    * relays can forward frames without a Circe parse/print round-trip.
    */
  def streamBytes[I](
      endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[F, Byte], Fs2Streams[F]],
      input: I
  )(ctx: CallContext): Stream[F, Byte] =
    Sse.encode(stream(endpoint, input)(ctx))

  /** Every circuit-breaker transition of this client's upstream.
    *
    * On the port rather than only on the sttp implementation because `ServiceClients.circuitStates` has to
    * merge them, and the registry (GW-003/GW-004) consumes the merged stream without knowing which shape it
    * is deployed in. An in-process client has no circuit to open and returns an empty stream, which is the
    * truthful answer rather than a stub.
    */
  def circuitStates: Stream[F, CircuitEvent]

  /** The same circuit-breaker transition stream, acquired as a `Resource` whose subscription is registered
    * before the resource yields.
    *
    * Defaults to wrapping [[circuitStates]] for backwards compatibility with test fakes and custom
    * implementations. Transport implementations such as `SttpServiceClient` override this to register their
    * `Topic` subscription synchronously during startup so early `Open` transitions cannot be missed.
    */
  def subscribedCircuitStates: Resource[F, Stream[F, CircuitEvent]] =
    Resource.pure(circuitStates)
}
