package kui.gateway.api.routing

import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import sttp.capabilities.fs2.Fs2Streams
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.ServerEndpoint

import kui.contracts.rbac.EndpointAuthorization
import kui.contracts.{ErrorEnvelope, PublicApi}
import kui.gateway.api.auth.SessionMiddleware
import kui.gateway.application.capability.CapabilitySignals
import kui.gateway.application.client.{CallContext, CapabilityReportingServiceClient, ServiceClient}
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
    if hasLeadingPrefix(endpoint.input, InternalPrefix) then
      Right(PublicPrefix ++ segments.drop(InternalPrefix.length))
    else
      Left(
        s"${endpoint.info.name.getOrElse(endpoint.showShort)} is not under /internal/v1 " +
          s"(its path is ${endpoint.showPathTemplate(showQueryParam = None)}); the public prefix belongs to " +
          "the gateway, so a service's own endpoints must all sit under /internal/v1"
      )
  }

  /** Whether the ordered path leaves of `input` start with `prefix` as consecutive fixed path segments, with
    * no preceding or intervening path captures (`PathCapture` / `PathsCapture`).
    */
  private[api] def hasLeadingPrefix(input: EndpointInput[?], prefix: List[String]): Boolean = {
    val pathLeaves = leaves(input).collect {
      case EndpointInput.FixedPath(segment, _, _) => Some(segment)
      case _: EndpointInput.PathCapture[?] => None
      case _: EndpointInput.PathsCapture[?] => None
    }

    @scala.annotation.tailrec
    def loop(leavesLeft: List[Option[String]], prefixLeft: List[String]): Boolean =
      (leavesLeft, prefixLeft) match {
        case (_, Nil) => true
        case (Some(segment) :: restLeaves, expected :: restPrefix) if segment == expected =>
          loop(restLeaves, restPrefix)
        case _ => false
      }

    loop(pathLeaves, prefix)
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

  final private case class ProxyTarget[F[_]](
      service: ServiceId,
      original: AnyEndpoint,
      compiled: EndpointAuthorization.Compiled,
      typed: Endpoint[Any, Any, ErrorEnvelope, Any, Any],
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F]
  )

  final private case class CallerContext(
      principal: Principal,
      correlationId: CorrelationId,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      presentQueryKeys: Set[String],
      sessionRef: Option[kui.security.SessionRef]
  )

  final private case class RewriteState[A](
      input: EndpointInput[A],
      remaining: List[(String, String)]
  )

  private def route[F[_]: Async](
      service: ServiceId,
      endpoint: AnyEndpoint,
      client: ServiceClient[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F]
  ): Either[String, ServerEndpoint[Fs2Streams[F], F]] =
    rewrittenSegments(endpoint).map { _ =>
      val compiled = EndpointAuthorization.compile(endpoint)
      val typed = Unsafe.narrow(endpoint)
      val target = ProxyTarget(service, endpoint, compiled, typed, client, signals, rbac)
      val scope = scopeFor(compiled)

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
        .serverSecurityLogic[CallerContext, F](callerContextOf[F](_, scope))
        .serverLogic(caller => input => proxy(target, caller, input))
    }

  private def scopeFor(compiled: EndpointAuthorization.Compiled): List[String] => ClusterScope.Scope =
    if hasClusterIdPathParam(compiled) then clusterScopeFor(compiled)
    else _ => ClusterScope.Scope.None

  /** Whether this endpoint declares `/internal/v1/clusters/{clusterId}` as its path prefix. Static endpoints
    * under `/internal/v1/clusters/...` without a `{clusterId}` path capture (such as `cluster.probe` at
    * `/internal/v1/clusters/connection-test`) are not cluster-scoped and must not stamp `X-Kui-Cluster-Id`.
    */
  private def hasClusterIdPathParam(compiled: EndpointAuthorization.Compiled): Boolean =
    compiled.hasFixedPrefix(InternalPrefix :+ ClusterScope.Segment) &&
      compiled.parameterAt(InternalPrefix.length + 1).contains(ClusterIdField)

  /** Extracts and validates `{clusterId}` by right-aligning against the compiled path template so base paths
    * containing `/api/v1` cannot misalign cluster scoping and no Tapir AST walk runs per request.
    */
  private def clusterScopeFor(compiled: EndpointAuthorization.Compiled)(
      segments: List[String]
  ): ClusterScope.Scope =
    compiled.pathValue(ClusterIdField, segments) match {
      case Some(raw) =>
        ClusterId.from(raw) match {
          case Right(id) => ClusterScope.Scope.Cluster(id)
          case Left(error) => ClusterScope.Scope.Malformed(raw, error)
        }
      case None => ClusterScope.Scope.None
    }

  /** Replaces the leading fixed prefix segments (`InternalPrefix` -> `PublicPrefix`) in lockstep with
    * `rewrittenSegments`.
    *
    * Only the leading prefix, and only fixed *path* segments. An endpoint whose path is
    * `/internal/v1/connect/internal/v1/status` keeps its later `internal` and `v1` segments, and a query
    * parameter or header whose value happens to match is never looked at. A blanket string replacement would
    * corrupt both, silently, on some service nobody is thinking about today.
    */
  def rewritePrefix[T](input: EndpointInput[T]): EndpointInput[T] =
    rewritePrefixSegments(input, InternalPrefix, PublicPrefix)

  private[routing] def rewritePrefixSegments[T](
      input: EndpointInput[T],
      from: List[String],
      to: List[String]
  ): EndpointInput[T] =
    if from.length != to.length || !hasLeadingPrefix(input, from) then input
    else {
      def go[A](in: EndpointInput[A], remaining: List[(String, String)]): RewriteState[A] =
        if remaining.isEmpty then RewriteState(in, Nil)
        else
          in match {
            case EndpointInput.Pair(left, right, combine, split) =>
              val leftState = go(left, remaining)
              val rightState = go(right, leftState.remaining)
              RewriteState(
                Unsafe.retype[A](
                  EndpointInput.Pair(leftState.input, rightState.input, combine, split)
                ),
                rightState.remaining
              )
            case EndpointInput.MappedPair(wrapped, mapping) =>
              val wrappedState = go(wrapped, remaining)
              RewriteState(
                Unsafe.retype[A](
                  EndpointInput.MappedPair(Unsafe.asPair(wrappedState.input), Unsafe.asMapping[A](mapping))
                ),
                wrappedState.remaining
              )
            case fixed @ EndpointInput.FixedPath(segment, codec, info) =>
              remaining match {
                case (expected, replacement) :: tail if segment == expected =>
                  RewriteState(Unsafe.retype[A](EndpointInput.FixedPath(replacement, codec, info)), tail)
                case _ =>
                  RewriteState(fixed, Nil)
              }
            case _: EndpointInput.PathCapture[?] | _: EndpointInput.PathsCapture[?] =>
              RewriteState(in, Nil)
            case other => RewriteState(other, remaining)
          }

      go(input, from.zip(to)).input
    }

  /** One proxied call: check permission, call the service, translate the failure.
    *
    * The order is the point. The permission check happens before the upstream call, so a denied request costs
    * the service nothing.
    */
  private def proxy[F[_]: Async](
      target: ProxyTarget[F],
      caller: CallerContext,
      input: Any
  ): F[Either[(ErrorEnvelope, StatusCode), Any]] =
    for {
      permitted <- target.rbac.checkCompiled(
        caller.principal,
        target.compiled,
        target.original,
        caller.cluster,
        caller.requestSegments
      )
      result <- permitted match {
        case Left(denied) => Async[F].pure(Left(denied))
        case Right(_) =>
          target.client.call(Unsafe.secured(target.typed), input)(
            CallContext(
              caller.principal,
              caller.correlationId,
              caller.cluster,
              Some(caller.presentQueryKeys),
              caller.sessionRef
            )
          )
      }
      answer <- result match {
        case Right(output) => Async[F].pure(Right(output))
        case Left(error) =>
          Async[F]
            .unlessA(CapabilityReportingServiceClient.isReportingTo(target.client, target.signals))(
              Async[F]
                .defer(reportIfInfrastructure(target.service, target.signals, error))
                .recover { case NonFatal(_) => () }
            )
            .as(Left(error))
      }
      envelope <- answer match {
        case Right(output) => Async[F].pure(Right(output))
        case Left(error) =>
          Clock[F].realTimeInstant.map(now =>
            Left(
              (ErrorEnvelope.of(error, caller.correlationId, now), StatusCode(ErrorEnvelope.statusOf(error)))
            )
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

  /** Who is calling, under which correlation id, and about which cluster.
    *
    * The principal comes from the session the edge attached: anonymous when there is none, which in M0 is
    * always, because authentication is disabled and the session exists to carry the CSRF secret (ADR-019).
    *
    * The correlation id is *read off the request*, never minted here. `EdgeHeaders.stripInterceptor` has
    * already put the authoritative id into the request, and `EdgeHeaders.echoInterceptor` puts that same id
    * on the response header while the access log and the span use it too. Generating a second id would mean
    * the `correlationId` a user quotes from an error body matches no log line anywhere, and that the id the
    * downstream service logs is not the id the gateway logged for the same request.
    *
    * Which cluster the request is about is decided here too, and a malformed id fails *here*. The security
    * logic runs before the endpoint's own input decoding finishes and before `client.call`, so a request that
    * cannot be about any cluster costs the cluster service nothing - the same place, and the same reason, as
    * an RBAC denial.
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
    callerContextOf[F](request, ClusterScope.of).map(
      _.map(ctx => (ctx.principal, ctx.correlationId, ctx.cluster, ctx.requestSegments))
    )

  /** Endpoint-aware counterpart to [[callerOf]], extracting `{clusterId}` by right-aligning against
    * `endpoint`'s path template so base paths containing `/api/v1` cannot misalign cluster scoping.
    */
  private[api] def callerOf[F[_]: Async](
      request: ServerRequest,
      endpoint: AnyEndpoint
  ): F[Either[(ErrorEnvelope, StatusCode), (Principal, CorrelationId, Option[ClusterId], List[String])]] =
    callerOf[F](request, EndpointAuthorization.compile(endpoint))

  /** Precompiled counterpart to [[callerOf]], avoiding per-request Tapir AST traversals. */
  private[api] def callerOf[F[_]: Async](
      request: ServerRequest,
      compiled: EndpointAuthorization.Compiled
  ): F[Either[(ErrorEnvelope, StatusCode), (Principal, CorrelationId, Option[ClusterId], List[String])]] =
    callerContextOf[F](request, scopeFor(compiled)).map(
      _.map(ctx => (ctx.principal, ctx.correlationId, ctx.cluster, ctx.requestSegments))
    )

  private def sessionRefOf(request: ServerRequest): Option[kui.security.SessionRef] =
    request.attribute(SessionMiddleware.Attribute).map { session =>
      // Security (SEC-10): propagate a pseudonymous digest of the session ID for gateway-to-service
      // audit correlation without ever exposing the raw session cookie secret downstream.
      val digest = java.security.MessageDigest
        .getInstance("SHA-256")
        .digest(session.id.value.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      kui.security.SessionRef(java.util.HexFormat.of().formatHex(digest, 0, 8))
    }

  private def callerContextOf[F[_]: Async](
      request: ServerRequest,
      scopeFor: List[String] => ClusterScope.Scope
  ): F[Either[(ErrorEnvelope, StatusCode), CallerContext]] =
    ErrorInterceptor.correlationIdOf[F](request).flatMap { correlationId =>
      val principal = request
        .attribute(SessionMiddleware.Attribute)
        .map(_.principal)
        .getOrElse(Principal.Anonymous)

      val segments = RequestSegments.of(request)

      scopeFor(segments) match {
        case ClusterScope.Scope.Malformed(raw, error) =>
          Clock[F].realTimeInstant.map { now =>
            val invalid: KuiError = ApplicationError.Invalid(
              s"'$raw' is not a cluster id",
              List(FieldError(Some(ClusterIdField), List(error.message)))
            )

            Left((ErrorEnvelope.of(invalid, correlationId, now), StatusCode(ErrorEnvelope.statusOf(invalid))))
          }

        case scope =>
          Async[F].pure(
            Right(
              CallerContext(
                principal,
                correlationId,
                ClusterScope.clusterOf(scope),
                segments,
                request.uri.paramsMap.keySet,
                sessionRefOf(request)
              )
            )
          )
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
