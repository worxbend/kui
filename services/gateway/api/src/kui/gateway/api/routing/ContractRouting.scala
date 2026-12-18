package kui.gateway.api.routing

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint

import kui.contracts.{ErrorEnvelope, PublicApi}
import kui.gateway.api.auth.SessionMiddleware
import kui.gateway.application.capability.CapabilitySignals
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.http.ErrorInterceptor
import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.kernel.{ClusterId, CorrelationId, ServiceId}
import kui.security.Principal

/** Turns another service's published endpoints into gateway routes, with no path written by hand.
  *
  * ADR-003 forbids hand-written path lists, and this is where that rule stops being an aspiration. The
  * gateway is handed the `List[AnyEndpoint]` the owning team published; it rewrites the `/internal/v1` prefix
  * to `/api/v1`, keeps every input, output and codec exactly as declared, and delegates to that service's
  * `ServiceClient`. A route the gateway serves therefore cannot drift from the route the service serves,
  * because there is one definition and both sides read it.
  *
  * Eleven services and a few hundred endpoints are coming. Writing this now, against one endpoint, is the
  * difference between a gateway that stays a thin composition layer and one that slowly becomes a
  * hand-maintained copy of everybody else's API.
  */
object ContractRouting {

  val InternalPrefix: List[String] = List("internal", "v1")

  /** The public prefix, read off `PublicApi.prefix` rather than spelled out again.
    *
    * `kui.contracts.PublicApi` exists to hold `/api/v1` once, for both the gateway and the browser. A second
    * literal here is a second thing to change on the day the public API becomes `v2`, and the browser and the
    * gateway disagreeing about the prefix is a 404 on every route.
    */
  val PublicPrefix: List[String] = pathSegments(PublicApi.prefix)

  /** Every endpoint of one service, as gateway routes.
    *
    * Returns `Left` rather than throwing, and it does so at *construction*: a contract whose paths are not
    * under `/internal/v1` fails the composition root before the server binds, rather than producing a route
    * that 404s in production. A malformed contract must not be able to ship.
    */
  def derive[F[_]: Async](
      service: ServiceId,
      endpoints: List[AnyEndpoint],
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F]
  ): Either[String, List[ServerEndpoint[Fs2Streams[F], F]]] =
    endpoints.traverse(route(service, _, client, signals, rbac))

  /** The public path of one endpoint, for logs, metrics and the merged OpenAPI document. */
  def publicPathOf(endpoint: AnyEndpoint): Either[String, String] =
    rewrittenSegments(endpoint).map(_.mkString("/", "/", ""))

  private def rewrittenSegments(endpoint: AnyEndpoint): Either[String, List[String]] = {
    val segments = pathSegments(endpoint.input)
    if segments.take(2) == InternalPrefix then Right(PublicPrefix ++ segments.drop(2))
    else
      Left(
        s"${endpoint.info.name.getOrElse(endpoint.showShort)} is not under /internal/v1 " +
          s"(its path is ${segments.mkString("/", "/", "")}); the public prefix belongs to the gateway, " +
          "so a service's own endpoints must all sit under /internal/v1"
      )
  }

  /** The fixed path segments of an input, in order. Path *parameters* are not segments here: they are not
    * part of the prefix and are carried through untouched.
    */
  def pathSegments(input: EndpointInput[?]): List[String] =
    leaves(input).collect { case EndpointInput.FixedPath(segment, _, _) => segment }

  private def leaves(input: EndpointInput[?]): List[EndpointInput[?]] =
    input match {
      case EndpointInput.Pair(left, right, _, _) => leaves(left) ++ leaves(right)
      case EndpointIO.Pair(left, right, _, _) => leaves(left) ++ leaves(right)
      case EndpointInput.MappedPair(wrapped, _) => leaves(wrapped)
      case EndpointIO.MappedPair(wrapped, _) => leaves(wrapped)
      case leaf => List(leaf)
    }

  private def route[F[_]: Async](
      service: ServiceId,
      endpoint: AnyEndpoint,
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F]
  ): Either[String, ServerEndpoint[Fs2Streams[F], F]] =
    rewrittenSegments(endpoint).map { _ =>
      val typed = Unsafe.narrow(endpoint)

      val public: Endpoint[ServerRequest, Any, ErrorEnvelope, Any, Fs2Streams[F]] =
        Endpoint(
          securityInput = extractFromRequest[ServerRequest](identity),
          input = rewritePrefix(typed.input),
          errorOutput = typed.errorOutput,
          output = typed.output,
          info = typed.info
        )

      public
        .errorOut(statusCode)
        .serverSecurityLogic[(Principal, CorrelationId, Option[ClusterId], List[String]), F](callerOf[F])
        .serverLogic { case (principal, correlationId, cluster, segments) =>
          input =>
            proxy(
              service,
              endpoint,
              typed,
              client,
              signals,
              rbac,
              principal,
              correlationId,
              cluster,
              segments,
              input
            )
        }
    }

  /** Replaces the first fixed path segment, which `rewrittenSegments` has already proved is `internal`.
    *
    * Only the first, and only a *path* segment. An endpoint whose path is `/internal/v1/connect/internal`
    * keeps its second `internal`, and a query parameter or header whose value happens to be `internal` is
    * never looked at. A blanket string replacement would corrupt both, silently, on some service nobody is
    * thinking about today.
    */
  def rewritePrefix[T](input: EndpointInput[T]): EndpointInput[T] = {
    var replaced = false

    def go[A](in: EndpointInput[A]): EndpointInput[A] =
      in match {
        case EndpointInput.Pair(left, right, combine, split) =>
          val rewrittenLeft = go(left)
          Unsafe.retype[A](EndpointInput.Pair(rewrittenLeft, go(right), combine, split))
        case EndpointInput.MappedPair(wrapped, mapping) =>
          Unsafe.retype[A](
            EndpointInput.MappedPair(Unsafe.asPair(go(wrapped)), Unsafe.asMapping[A](mapping))
          )
        case fixed @ EndpointInput.FixedPath(segment, codec, info) if !replaced =>
          replaced = true
          if segment == InternalPrefix.head then
            Unsafe.retype[A](EndpointInput.FixedPath(PublicPrefix.head, codec, info))
          else fixed
        case other => other
      }

    go(input)
  }

  /** One proxied call: check permission, call the service, translate the failure.
    *
    * The order is the point. The permission check happens before the upstream call, so a denied request costs
    * the service nothing.
    */
  private def proxy[F[_]: Async](
      service: ServiceId,
      original: AnyEndpoint,
      typed: Endpoint[Any, Any, ErrorEnvelope, Any, Any],
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F],
      principal: Principal,
      correlationId: CorrelationId,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      input: Any
  ): F[Either[(ErrorEnvelope, StatusCode), Any]] =
    for {
      permitted <- rbac.check(principal, original, cluster, requestSegments)
      result <- permitted match {
        case Left(denied) => Async[F].pure(Left(denied))
        case Right(_) =>
          client.call(Unsafe.secured(typed), input)(CallContext(principal, correlationId, cluster))
      }
      answer <- result match {
        case Right(output) => Async[F].pure(Right(output))
        case Left(error) => reportIfInfrastructure(service, signals, error).as(Left(error))
      }
      envelope <- answer match {
        case Right(output) => Async[F].pure(Right(output))
        case Left(error) =>
          Clock[F].realTimeInstant.map(now =>
            Left((ErrorEnvelope.of(error, correlationId, now), StatusCode(ErrorEnvelope.statusOf(error))))
          )
      }
    } yield envelope

  /** Only transport failures dim a capability (ADR-039 §6).
    *
    * A user asking for a topic that does not exist gets a 404, and that 404 says something about the request,
    * not about the topic service, which answered correctly and promptly. Reporting it would let anyone dim a
    * feature for everyone else by typing a bad URL. The other direction matters just as much: an unreachable
    * upstream *must* be reported, or the page shows an error while the sidebar still looks green and nothing
    * on screen explains the failure.
    */
  def reportIfInfrastructure[F[_]](
      service: ServiceId,
      signals: CapabilitySignals[F],
      error: KuiError
  ): F[Unit] =
    signals.reportTransportFailure(service, error)

  /** Who is calling, and under which correlation id.
    *
    * The principal comes from the session the edge attached: anonymous when there is none, which in M0 is
    * always, because authentication is disabled and the session exists to carry the CSRF secret (ADR-019).
    *
    * The correlation id is *read off the request*, never minted here. `EdgeHeaders.stripInterceptor` has
    * already put the authoritative id into the request, and `EdgeHeaders.echoInterceptor` puts that same id
    * on the response header while the access log and the span use it too. Generating a second id would mean
    * the `correlationId` a user quotes from an error body matches no log line anywhere, and that the id the
    * downstream service logs is not the id the gateway logged for the same request.
    */
  /** Which cluster the request is about is decided here too, and a malformed id fails *here*.
    *
    * The security logic runs before the endpoint's own input decoding finishes and before `client.call`, so a
    * request that cannot be about any cluster costs the cluster service nothing - the same place, and the
    * same reason, as an RBAC denial.
    *
    * The id always comes from the path. An inbound `X-Kui-Cluster-Id` header is stripped at the edge by
    * prefix (ADR-040) and is never read, so a caller cannot label another cluster's metrics as its own.
    *
    * The path is the one the router matched ([[RequestSegments.of]]), never `request.uri.path`: the latter
    * keeps the empty segments of a `//` or a trailing `/`, which the router ignores, and a cluster or a
    * resource name read off it would describe a different path from the one the route acts on.
    */
  private[api] def callerOf[F[_]: Async](
      request: ServerRequest
  ): F[Either[(ErrorEnvelope, StatusCode), (Principal, CorrelationId, Option[ClusterId], List[String])]] =
    ErrorInterceptor.correlationIdOf[F](request).flatMap { correlationId =>
      val principal = request
        .attribute(SessionMiddleware.Attribute)
        .map(_.principal)
        .getOrElse(Principal.Anonymous)

      val segments = RequestSegments.of(request)

      ClusterScope.of(segments) match {
        case ClusterScope.Scope.Malformed(raw, error) =>
          Clock[F].realTimeInstant.map { now =>
            val invalid: KuiError = ApplicationError.Invalid(
              s"'$raw' is not a cluster id",
              List(FieldError(Some(ClusterIdField), List(error.message)))
            )

            Left((ErrorEnvelope.of(invalid, correlationId, now), StatusCode(ErrorEnvelope.statusOf(invalid))))
          }

        case scope =>
          Async[F].pure(Right((principal, correlationId, ClusterScope.clusterOf(scope), segments)))
      }
    }

  /** The field a malformed cluster id is reported against, matching the contract's path parameter name. */
  val ClusterIdField: String = kui.cluster.contract.ClusterEndpoints.ClusterIdParam

}

/** The casts this file cannot avoid, in one place with one justification.
  *
  * `AnyEndpoint` is `Endpoint[?, ?, ?, ?, ?]`: Tapir erases an endpoint's type parameters as soon as it is
  * put in a list, and there is no supported way to recover them. Attaching server logic needs them, so
  * deriving routes from a published contract needs a cast. `DisableSyntax.asInstanceOf` is right to forbid
  * this everywhere else, and the suppression is scoped to this object rather than sprinkled over the routing
  * logic so that a reader can check the whole argument at once.
  *
  * Why each one is sound:
  *
  *   - `narrow` and `secured`: `KuiEndpoint.internal` is the only way a KUI service builds an internal
  *     endpoint, so its security input is a `SignedPrincipal` and its error output is an `ErrorEnvelope`.
  *     `PingDtosSuite` and its equivalent in every service's contract assert exactly that, per endpoint,
  *     which is what makes this a checked assumption rather than a hope.
  *   - `retype`, `asPair` and `asMapping`: the path rewrite rebuilds an input tree node for node with the
  *     same shape and the same combine/split functions, replacing one fixed path segment with another fixed
  *     path segment. The value type is unchanged by construction -- a `FixedPath` carries `Unit` either way
  *     -- and the compiler simply cannot see it through the existential.
  *
  * The alternative is a hand-written, type-preserving route per endpoint, which is the hand-maintained copy
  * of everybody else's API that ADR-003 forbids and that this file exists to remove.
  */
// scalafix:off DisableSyntax.asInstanceOf
private object Unsafe {

  def narrow(endpoint: AnyEndpoint): Endpoint[Any, Any, ErrorEnvelope, Any, Any] =
    endpoint.asInstanceOf[Endpoint[Any, Any, ErrorEnvelope, Any, Any]]

  def secured(
      endpoint: Endpoint[Any, Any, ErrorEnvelope, Any, Any]
  ): Endpoint[kui.security.SignedPrincipal, Any, ErrorEnvelope, Any, Any] =
    endpoint.asInstanceOf[Endpoint[kui.security.SignedPrincipal, Any, ErrorEnvelope, Any, Any]]

  def retype[A](input: EndpointInput[?]): EndpointInput[A] = input.asInstanceOf[EndpointInput[A]]

  def asPair(input: EndpointInput[?]): EndpointInput.Pair[Any, Any, Any] =
    input.asInstanceOf[EndpointInput.Pair[Any, Any, Any]]

  def asMapping[A](mapping: sttp.tapir.Mapping[?, ?]): sttp.tapir.Mapping[Any, A] =
    mapping.asInstanceOf[sttp.tapir.Mapping[Any, A]]
}
// scalafix:on DisableSyntax.asInstanceOf
