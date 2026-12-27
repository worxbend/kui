package kui.gateway.api.auth

import java.time.Instant

import scala.annotation.tailrec
import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Clock, Sync}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.model.headers.{Cookie, CookieWithMeta}
import sttp.model.{Header, StatusCode}
import sttp.monad.MonadError
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.interceptor.{
  DecodeFailureContext,
  DecodeSuccessContext,
  EndpointHandler,
  EndpointInterceptor,
  Interceptor,
  RequestInterceptor,
  RequestResult,
  Responder,
  SecurityFailureContext
}
import sttp.tapir.server.interpreter.BodyListener
import sttp.tapir.server.model.{ServerResponse, ValuedEndpointOutput}
import sttp.tapir.{statusCode, AttributeKey, EndpointOutput}

import kui.contracts.ErrorEnvelope.given
import kui.contracts.{ErrorEnvelope, HttpHeaders}
import kui.gateway.api.LogSafe
import kui.gateway.api.openapi.DocsRoutes
import kui.gateway.api.routing.RequestSegments
import kui.gateway.application.session.{Session, SessionId, SessionRef, SessionStore}
import kui.gateway.contract.GatewayEndpoints
import kui.http.{BasePath, ErrorInterceptor}
import kui.kernel.error.ErrorCode
import kui.security.{Principal, PrincipalKind}

/** The session and CSRF boundary every request passes through (ADR-019).
  *
  * Three interceptors, in the order [[interceptors]] returns them, mirroring the split `EdgeHeaders` already
  * uses and for the identical reason: a request has to be attached to a session *before* Tapir decodes any
  * endpoint's inputs, or an endpoint that reads the request via `sttp.tapir.extractFromRequest` — which
  * `AuthRoutes` does — captures the pre-attachment version and never sees it. That rules out doing this as a
  * single [[EndpointInterceptor]], which only runs *after* decoding:
  *
  *   1. **Attach a session** ([[RequestInterceptor.transformServerRequest]]). The cookie the request carries
  *      is looked up; a missing, unrecognised or expired one gets a fresh anonymous session instead of a
  *      failure, except for recently retired pre-login ids, which cannot issue a cookie over a login's
  *      replacement — anonymous mode issues a session to every browser precisely so the CSRF machinery is
  *      exercised in CI for six milestones before login exists. That applies to the gateway's own API only: a
  *      static asset or a health probe carries no session unless it presented a valid cookie of its own, and
  *      [[ensureSession]] says why. The session, when there is one, is attached to the request as an
  *      attribute ([[SessionMiddleware.Attribute]]), which both later steps and `AuthRoutes` read.
  *   1. **Enforce authentication and CSRF** (an [[EndpointInterceptor]], which alone has a [[Responder]] in
  *      hand to answer with something other than the endpoint's own logic). [[CsrfCheck.verdict]] is applied
  *      once an endpoint has matched; a `Denied` verdict answers `403 KUI-FORBIDDEN` immediately, without
  *      that endpoint's logic ever running, and is logged at `WARN` — a CSRF rejection is a signal worth
  *      alerting on, not a client error to note and move past. The same boundary is applied on *every* exit a
  *      matched endpoint has, not only on a successful decode: a route's own security logic refusing
  *      (`onSecurityFailure`) and a malformed input on a matched endpoint (`onDecodeFailure`) both answer the
  *      boundary's `401`/`429`/`403` first. Otherwise an unauthenticated caller could read an endpoint's
  *      schema out of its `400 KUI-VALIDATION` detail, or be told `403` by a relay's RBAC check where every
  *      other route says `401`. A decode failure that only means "not this endpoint" is left to the router,
  *      so an unmatched path or method still answers `404`.
  *   1. **Stamp `Set-Cookie`** ([[RequestInterceptor.transformResultEffect]]), reading the same attribute
  *      back off the request once a response exists, only when attachment minted a new session. Existing
  *      sessions are never restamped: a delayed response must not overwrite a later sign-in's rotation.
  *      Sign-in routes explicitly output their rotated cookie. The same step marks every API response, and
  *      every response carrying a session cookie, `Cache-Control: no-store` ([[withCachePolicy]]).
  *
  * Installed as a block, after `EdgeHeaders` and before `KuiInterceptors`, in `GatewayWiring`'s chain:
  * `Cookie` is not an `X-Kui-*` header so the edge strip does not touch it, and this decision belongs beside
  * authentication, ahead of tracing and metrics recording an endpoint that never ran.
  */
object SessionMiddleware {

  /** The cookie name ADR-019 fixes. */
  val CookieName: String = "kui_session"

  /** Wire error code emitted when gateway authentication or session creation is rate-limited (HTTP 429). */
  private[auth] val AuthRateLimitedCode: String = ErrorCode.AuthRateLimited.wire

  /** The header a non-`GET` cookie-authenticated request must echo the session's CSRF secret in.
    *
    * The name itself lives in `kui.contracts.HttpHeaders`, which the browser's `ApiClient` compiles against
    * too, so that the two halves cannot drift apart the way they once did. `HttpHeaders.Csrf` explains why
    * the name is deliberately outside the `X-Kui-*` family.
    */
  val CsrfHeaderName: String = HttpHeaders.Csrf

  /** Where the resolved session lives for the rest of the request pipeline to read. */
  val Attribute: AttributeKey[Session] = new AttributeKey[Session]("kui.gateway.session")

  private val ResolutionAttribute: AttributeKey[Resolution] =
    new AttributeKey[Resolution]("kui.gateway.session-resolution")

  private enum Resolution {
    case Active(session: Session)
    case Minted(session: Session)
    case Throttled(retryAfter: String)
    case Absent, Retired
  }

  private[auth] val PerIpSessionLimit: Int = 30
  private[auth] val GlobalSessionLimit: Int = 600
  private[auth] val SessionLimitWindow: FiniteDuration = 1.minute
  private[auth] val GlobalSessionKey: String = "all"

  /** The three interceptors, in the order `GatewayWiring` installs them. */
  def interceptors[F[_]: Sync](
      store: SessionStore[F],
      logger: StructuredLogger[F],
      basePath: String,
      secureCookies: Boolean,
      authenticationRequired: Boolean = false,
      trustedProxies: Set[String] = Set.empty,
      creationLimiter: Option[EdgeRateLimiter[F]] = None
  ): List[Interceptor[F]] =
    interceptorsWithLimiters[F](
      store = store,
      logger = logger,
      basePath = basePath,
      secureCookies = secureCookies,
      authenticationRequired = authenticationRequired,
      trustedProxies = trustedProxies,
      perIpLimiter = creationLimiter.getOrElse(EdgeRateLimiter.unsafe[F]()),
      globalLimiter = EdgeRateLimiter.unsafe[F](maxEntries = 1)
    )

  /** Pure `F`-allocated variant owning isolated per-IP and global [[EdgeRateLimiter]] instances for anonymous
    * session creation.
    */
  def makeInterceptors[F[_]: Sync](
      store: SessionStore[F],
      logger: StructuredLogger[F],
      basePath: String,
      secureCookies: Boolean,
      authenticationRequired: Boolean = false,
      trustedProxies: Set[String] = Set.empty
  ): F[List[Interceptor[F]]] =
    (EdgeRateLimiter.make[F](), EdgeRateLimiter.make[F](maxEntries = 1)).mapN {
      (perIpLimiter, globalLimiter) =>
        interceptorsWithLimiters[F](
          store = store,
          logger = logger,
          basePath = basePath,
          secureCookies = secureCookies,
          authenticationRequired = authenticationRequired,
          trustedProxies = trustedProxies,
          perIpLimiter = perIpLimiter,
          globalLimiter = globalLimiter
        )
    }

  private[auth] def interceptorsWithLimiters[F[_]: Sync](
      store: SessionStore[F],
      logger: StructuredLogger[F],
      basePath: String,
      secureCookies: Boolean,
      authenticationRequired: Boolean = false,
      trustedProxies: Set[String] = Set.empty,
      perIpLimiter: EdgeRateLimiter[F],
      globalLimiter: EdgeRateLimiter[F],
      perIpLimit: Int = PerIpSessionLimit,
      globalLimit: Int = GlobalSessionLimit
  ): List[Interceptor[F]] = {
    val baseSegments = BasePath.segments(basePath)
    List(
      attachInterceptor[F](
        store,
        baseSegments,
        perIpLimiter,
        globalLimiter,
        trustedProxies,
        perIpLimit,
        globalLimit
      ),
      CsrfInterceptor[F](logger, baseSegments, authenticationRequired),
      stampCookieInterceptor[F](basePath, baseSegments, secureCookies, authenticationRequired)
    )
  }

  /** The session this request should carry, if it should carry one at all.
    *
    * A valid cookie always resolves to its session, whatever the request is for. A request with no usable
    * cookie (unless recently retired) gets a *new* anonymous session only when it is addressed to the
    * gateway's own API, and that restriction is doing two jobs.
    *
    * The first is cache poisoning. Every response the gateway produces used to have `Set-Cookie` appended to
    * it, static assets included -- and a hashed asset is served `Cache-Control: public, max-age=31536000,
    * immutable`. A response that is both publicly cacheable for a year and carries a per-user credential is a
    * session-fixation bug waiting for a shared cache or CDN to store it, after which every visitor is handed
    * the first visitor's session. KUI supports running behind a reverse proxy (`server.basePath` exists for
    * it), so that topology is not hypothetical. A request that never gets a session never gets a
    * `Set-Cookie`, whatever its cache headers say.
    *
    * The second is allocation pressure. Static assets and health probes need no session and do not create
    * one. API creation is rate-limited, and the store isolates anonymous and authenticated capacity.
    */
  private def ensureSession[F[_]: Sync](
      store: SessionStore[F],
      request: ServerRequest,
      baseSegments: List[String],
      now: Instant,
      creationBudget: () => F[Option[FiniteDuration]]
  ): F[Resolution] =
    cookieValue(request) match {
      case None => mint[F](store, request, baseSegments, now, creationBudget)
      case Some(raw) =>
        store.get(SessionId.unsafe(raw), now).flatMap {
          case Some(session) => (Resolution.Active(session): Resolution).pure[F]
          case None =>
            store.isRetired(SessionId.unsafe(raw), now).flatMap {
              case true => (Resolution.Retired: Resolution).pure[F]
              case false => mint[F](store, request, baseSegments, now, creationBudget)
            }
        }
    }

  private def mint[F[_]: Sync](
      store: SessionStore[F],
      request: ServerRequest,
      baseSegments: List[String],
      now: Instant,
      creationBudget: () => F[Option[FiniteDuration]]
  ): F[Resolution] =
    if needsSessionUnder(underBaseSegments(RequestSegments.of(request), baseSegments)) then
      creationBudget().flatMap {
        case None => store.create(Principal.Anonymous, now).map(Resolution.Minted(_))
        case Some(retryAfter) =>
          (Resolution.Throttled(EdgeRateLimiter.retryAfterSeconds(retryAfter)): Resolution).pure[F]
      }
    else (Resolution.Absent: Resolution).pure[F]

  /** Whether a request with no session of its own should be given one.
    *
    * The gateway's own API, and nothing else. Health probes are excluded even though they live under the same
    * prefix: they are called by an orchestrator on a timer, forever, and have no user behind them.
    */
  def needsSession(request: ServerRequest, basePath: String): Boolean =
    needsSession(RequestSegments.of(request), basePath)

  /** The same decision over a path that has already been split into segments.
    *
    * It exists so that the rule can be checked against the *route table* rather than against one request at a
    * time, which is what makes the CSRF check's `session.fold(PrincipalKind.Anonymous)(...)` safe: that fold
    * is a fail-open the moment the gateway serves a non-safe method outside the set of paths that mint a
    * session, and whether it does is a property of the endpoint list. `EveryMutatingRouteMintsASession` in
    * `SessionMiddlewareSuite` is the case, and it needs this shape because a `ServerRequest` cannot be
    * conjured out of an endpoint's path template.
    */
  def needsSession(pathSegments: List[String], basePath: String): Boolean =
    needsSessionUnder(underBaseSegments(pathSegments, BasePath.segments(basePath)))

  private def needsSessionUnder(under: Option[List[String]]): Boolean =
    under.exists(api => api.startsWith(ApiSegments) && !api.drop(ApiSegments.size).startsWith(HealthSegments))

  private val ApiSegments: List[String] = BasePath.segments(GatewayEndpoints.ApiPrefix)
  private val HealthSegments: List[String] = List("health")

  /** Swagger UI and the document it renders (`/api/docs`, `/api/docs/docs.yaml`).
    *
    * Outside `/api/v1`, and still the whole API's description: every path, every parameter and every schema
    * the gateway proxies. A deployment that requires sign-in requires it here too, or the one page that lists
    * everything a caller could try is the one page an anonymous caller can read.
    */
  private val DocsSegments: List[String] = BasePath.segments(DocsRoutes.DocsPath)

  /** The paths under `/api/v1` that answer without a signed-in session, because signing in needs them. */
  private val PublicApiPaths: Set[List[String]] = Set(
    List("info"),
    List("health", "live"),
    List("health", "ready"),
    List("auth", "me"),
    List("auth", "settings"),
    List("auth", "login"),
    List("auth", "password"),
    List("auth", "logout"),
    List("auth", "oidc", "start"),
    List("auth", "oidc", "callback")
  )

  /** Whether a deployment that requires sign-in requires it for this path: the API outside the few routes
    * signing in itself needs, and the API's documentation.
    *
    * `private[auth]` so the table can be asserted as a table, path by path, without a server.
    */
  private[auth] def needsAuthentication(pathSegments: List[String], basePath: String): Boolean =
    needsAuthenticationUnder(underBaseSegments(pathSegments, BasePath.segments(basePath)))

  private def needsAuthenticationUnder(under: Option[List[String]]): Boolean =
    under.exists(path =>
      (path.startsWith(ApiSegments) && !PublicApiPaths.contains(path.drop(ApiSegments.size))) ||
        path.startsWith(DocsSegments)
    )

  /** The path below the deployment's base path, or `None` when the request is not under it at all.
    *
    * Checked rather than assumed: dropping the base path's *length* without checking its *value* would read
    * `/elsewhere/api/v1/...` under a `/kui` deployment as though it were `/kui/api/v1/...`. Every route is
    * served under the base path (`KuiServer` prefixes them all), so a request outside it reaches none of them
    * and needs neither a session nor a sign-in.
    */
  private def underBaseSegments(
      pathSegments: List[String],
      baseSegments: List[String]
  ): Option[List[String]] = {
    val routed = RequestSegments.normalize(pathSegments)
    Option.when(routed.startsWith(baseSegments))(routed.drop(baseSegments.size))
  }

  /** The `kui_session` cookie's value from the request's `Cookie` headers, if present and well-formed.
    *
    * Scans all `Cookie` headers (RFC 9113 §8.2.3 allows HTTP/2 proxies to split `Cookie` across multiple
    * header fields) and evaluates each `;`-delimited pair independently so an unrelated malformed sibling
    * cookie (`; ;`, `=val`, non-token name) cannot drop a valid `kui_session`. Matching pairs are validated
    * with `Cookie.safeApply` to preserve RFC 6265 control-character rejection and exact-name matching.
    */
  def cookieValue(request: ServerRequest): Option[String] =
    request.headers.iterator
      .filter(_.is("Cookie"))
      .flatMap(header => parseCookieHeaderForSession(header.value))
      .nextOption()

  private def parseCookieHeaderForSession(raw: String): Option[String] = {
    @tailrec
    def loop(start: Int): Option[String] =
      if start >= raw.length then None
      else {
        val semi = raw.indexOf(';', start)
        val end = if semi < 0 then raw.length else semi
        val eq = raw.indexOf('=', start)
        val found =
          if eq > start && eq < end then {
            val name = trimOws(raw, start, eq)
            if name == CookieName then {
              val value = trimOws(raw, eq + 1, end)
              Cookie.safeApply(name, value).toOption.map(_.value)
            } else None
          } else None

        found match {
          case some @ Some(_) => some
          case None => if semi < 0 then None else loop(semi + 1)
        }
      }

    loop(0)
  }

  private def trimOws(raw: String, from: Int, to: Int): String = {
    @tailrec
    def trimLeft(i: Int): Int =
      if i < to && isOws(raw.charAt(i)) then trimLeft(i + 1) else i

    @tailrec
    def trimRight(left: Int, i: Int): Int =
      if i > left && isOws(raw.charAt(i - 1)) then trimRight(left, i - 1) else i

    val left = trimLeft(from)
    val right = trimRight(left, to)
    raw.substring(left, right)
  }

  private def isOws(c: Char): Boolean = c == ' ' || c == '\t'

  /** The `Set-Cookie` value for a session, exactly as ADR-019 specifies it.
    *
    * `secure` defaults to `true`; the one escape hatch is `devInsecureCookies` (`GatewayWiring`), meant for
    * `localhost` development over plain HTTP, and refused outright by CFG-001 when the deployment's
    * configured base URL is `https` — a flag meant for a laptop must not be reachable in a configuration that
    * could also describe production.
    */
  def setCookie(session: Session, basePath: String, secure: Boolean): CookieWithMeta =
    CookieWithMeta.unsafeApply(
      name = CookieName,
      value = session.id.value,
      path = Some(if basePath.isEmpty then "/" else s"$basePath/"),
      secure = secure,
      httpOnly = true,
      sameSite = Some(Cookie.SameSite.Lax)
    )

  /** Emits an expired `Set-Cookie: kui_session=; Max-Age=0` header so browsers drop the session cookie
    * immediately on `POST /api/v1/auth/logout` (SEC-14).
    */
  def clearCookie(basePath: String, secure: Boolean): CookieWithMeta =
    CookieWithMeta.unsafeApply(
      name = CookieName,
      value = "",
      maxAge = Some(0L),
      path = Some(if basePath.isEmpty then "/" else s"$basePath/"),
      secure = secure,
      httpOnly = true,
      sameSite = Some(Cookie.SameSite.Lax)
    )

  // -----------------------------------------------------------------------------------------------
  // 1. Attach a session, ahead of any endpoint's own input decoding.
  // -----------------------------------------------------------------------------------------------

  private[auth] def acquireSessionBudget[F[_]: Sync](
      clientBucket: => String,
      perIpLimiter: EdgeRateLimiter[F],
      globalLimiter: EdgeRateLimiter[F],
      perIpLimit: Int = PerIpSessionLimit,
      globalLimit: Int = GlobalSessionLimit
  ): F[Option[FiniteDuration]] =
    Sync[F].defer {
      // 1. Read-only global check first: once the global cap is exhausted under a distributed flood,
      // unseen IPs fail immediately without populating per-IP table slots.
      globalLimiter.retryAfterIfExhausted(GlobalSessionKey, globalLimit).flatMap {
        case denied @ Some(_) => denied.pure[F]
        case None =>
          // 2. Spend per-IP budget before global so one abusive IP cannot drain everyone else's allowance.
          perIpLimiter.tryAcquireWithRetryAfter(clientBucket, perIpLimit, SessionLimitWindow).flatMap {
            case denied @ Some(_) => denied.pure[F]
            case None =>
              // 3. Spend one global token from the isolated single-key limiter so per-IP table capacity
              // can never starve "all" on window rollover.
              globalLimiter.tryAcquireWithRetryAfter(GlobalSessionKey, globalLimit, SessionLimitWindow)
          }
      }
    }

  private def attachInterceptor[F[_]: Sync](
      store: SessionStore[F],
      baseSegments: List[String],
      perIpLimiter: EdgeRateLimiter[F],
      globalLimiter: EdgeRateLimiter[F],
      trustedProxies: Set[String],
      perIpLimit: Int,
      globalLimit: Int
  ): RequestInterceptor[F] = {
    val canonicalProxies = ClientAddress.canonicalize(trustedProxies)
    RequestInterceptor.transformServerRequest[F] { request =>
      for {
        now <- Clock[F].realTimeInstant
        session <- ensureSession[F](
          store,
          request,
          baseSegments,
          now,
          () =>
            // Deferred so ClientAddress.bucketOfCanonical runs only when actually minting a new session.
            acquireSessionBudget[F](
              ClientAddress.bucketOfCanonical(request, canonicalProxies),
              perIpLimiter,
              globalLimiter,
              perIpLimit,
              globalLimit
            )
        )
      } yield session match {
        case active @ Resolution.Active(resolved) =>
          request.attribute(Attribute, resolved).attribute(ResolutionAttribute, active)
        case minted @ Resolution.Minted(resolved) =>
          request.attribute(Attribute, resolved).attribute(ResolutionAttribute, minted)
        case other @ (Resolution.Throttled(_) | Resolution.Retired | Resolution.Absent) =>
          request.attribute(ResolutionAttribute, other)
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // 2. CSRF: an EndpointInterceptor, because only this extension point hands over a Responder capable
  //    of answering with a whole different response before the endpoint's own logic runs.
  // -----------------------------------------------------------------------------------------------

  final private class CsrfInterceptor[F[_]: Sync](
      logger: StructuredLogger[F],
      baseSegments: List[String],
      authenticationRequired: Boolean
  ) extends EndpointInterceptor[F] {

    /** The boundary's own answer for a request that matched an endpoint, or `None` to let it through.
      *
      * One decision, taken the same way whichever exit the endpoint is about to leave by — its logic, its
      * security logic refusing, or its inputs failing to decode — so that no exit is a way around it. The
      * order is the order of the questions: a retired session is told to retry with its replacement; a
      * request the creation budget left with no session is throttled; a protected path with nobody signed in
      * is `401`; and only then is the CSRF verdict asked.
      */
    private def refusal[B](
        responder: Responder[F, B],
        request: ServerRequest
    ): Option[F[ServerResponse[B]]] = {
      val under = underBaseSegments(RequestSegments.of(request), baseSegments)
      val apiSession = needsSessionUnder(under)
      val signInRequired = authenticationRequired && needsAuthenticationUnder(under)

      request.attribute(ResolutionAttribute) match {
        case Some(Resolution.Retired) if apiSession || signInRequired =>
          Some(
            CsrfInterceptor.respond[F, B](
              responder,
              request,
              ErrorCode.Unauthenticated,
              "this session was replaced; retry with the current session"
            )
          )

        case Some(Resolution.Throttled(retryAfter)) =>
          Some(
            CsrfInterceptor.respond[F, B](
              responder,
              request,
              ErrorCode.AuthRateLimited,
              "too many new sessions; try again later",
              retryAfter = Some(retryAfter)
            )
          )

        case Some(Resolution.Active(session)) =>
          checkAuthAndCsrf(responder, request, Some(session), signInRequired)

        case Some(Resolution.Minted(session)) =>
          checkAuthAndCsrf(responder, request, Some(session), signInRequired)

        case Some(Resolution.Retired | Resolution.Absent) =>
          checkAuthAndCsrf(responder, request, None, signInRequired)

        case None =>
          checkAuthAndCsrf(responder, request, request.attribute(Attribute), signInRequired)
      }
    }

    private def checkAuthAndCsrf[B](
        responder: Responder[F, B],
        request: ServerRequest,
        session: Option[Session],
        signInRequired: Boolean
    ): Option[F[ServerResponse[B]]] =
      if signInRequired && session.forall(_.principal.kind == PrincipalKind.Anonymous) then
        Some(
          CsrfInterceptor.respond[F, B](
            responder,
            request,
            ErrorCode.Unauthenticated,
            "sign in to access this resource"
          )
        )
      else
        // A request can legitimately arrive with no session at all: static assets and health probes are
        // never given one. `CsrfCheck` already has the right answer for that -- a safe method is allowed,
        // and a mutation with no session to check the token against is denied. Passing the absence through
        // rather than special-casing it keeps every CSRF decision in the one function whose table is the
        // specification, and keeps the fail-closed direction for a mutation.
        CsrfCheck.verdict(
          method = request.method.method,
          authKind = session.fold(PrincipalKind.Anonymous)(_.principal.kind),
          headerToken = request.header(CsrfHeaderName),
          sessionSecret = session.map(_.csrfSecret.value),
          secFetchSite = request.header("Sec-Fetch-Site")
        ) match {
          case CsrfCheck.Verdict.Allowed => None
          case CsrfCheck.Verdict.Denied(reason) =>
            Some(CsrfInterceptor.forbidden[F, B](responder, logger, request, session, reason))
        }

    def apply[B](responder: Responder[F, B], delegate: EndpointHandler[F, B]): EndpointHandler[F, B] =
      new EndpointHandler[F, B] {

        def onDecodeSuccess[A, U, I](ctx: DecodeSuccessContext[F, A, U, I])(using
            monad: MonadError[F],
            bodyListener: BodyListener[F, B]
        ): F[ServerResponse[B]] =
          refusal(responder, ctx.request).getOrElse(delegate.onDecodeSuccess(ctx))

        // A route's own security logic refusing is still a matched endpoint: the stream relays run their
        // RBAC check there, and an unauthenticated caller must be told `401` by them exactly as by every
        // other protected route, not `403` because the anonymous principal happens to hold no role.
        def onSecurityFailure[A](ctx: SecurityFailureContext[F, A])(using
            monad: MonadError[F],
            bodyListener: BodyListener[F, B]
        ): F[ServerResponse[B]] =
          refusal(responder, ctx.request).getOrElse(delegate.onSecurityFailure(ctx))

        // Only the decode failures KUI would *answer* — a matched endpoint with a malformed input. A
        // failure that means "not this endpoint" is the router's, and answering it here would stop every
        // later endpoint from being tried, turning an unmatched path or method into a 401 rather than the
        // 404 `ErrorInterceptor` gives it.
        def onDecodeFailure(ctx: DecodeFailureContext)(using
            monad: MonadError[F],
            bodyListener: BodyListener[F, B]
        ): F[Option[ServerResponse[B]]] =
          if ErrorInterceptor.answersDecodeFailure(ctx) then
            refusal(responder, ctx.request).fold(delegate.onDecodeFailure(ctx))(_.map(_.some))
          else delegate.onDecodeFailure(ctx)
      }
  }

  private object CsrfInterceptor {

    private val errorOutput: EndpointOutput[(StatusCode, ErrorEnvelope, Option[String])] =
      statusCode.and(jsonBody[ErrorEnvelope]).and(sttp.tapir.header[Option[String]]("Retry-After"))

    /** How much of a `Sec-Fetch-Site` header is worth logging. The four values a browser sends are at most
      * eleven characters; anything longer was written by something that is not a browser, and the log only
      * needs to show that it was.
      */
    private val MaxSecFetchSiteLength: Int = 64

    def forbidden[F[_]: Sync, B](
        responder: Responder[F, B],
        logger: StructuredLogger[F],
        request: ServerRequest,
        session: Option[Session],
        reason: String
    ): F[ServerResponse[B]] =
      for {
        // Both values are the caller's own text — a URL-decoded path and a raw header — so both are made
        // log-safe: a CR/LF in either would otherwise split this WARN line and let the caller write the
        // next one.
        _ <- logger.warn(
          Map(
            "path" -> LogSafe(request.uri.path.mkString("/", "/", "")),
            "secFetchSite" -> request
              .header("Sec-Fetch-Site")
              .fold("absent")(LogSafe(_, MaxSecFetchSiteLength)),
            "session.ref" -> session.fold("-")(active => SessionRef.of(active.id).value)
          )
        )(s"CSRF rejected: $reason")
        response <- respond[F, B](
          responder,
          request,
          ErrorCode.Forbidden,
          reason
        )
      } yield response

    def respond[F[_]: Sync, B](
        responder: Responder[F, B],
        request: ServerRequest,
        code: ErrorCode,
        message: String,
        retryAfter: Option[String] = None
    ): F[ServerResponse[B]] =
      for {
        correlationId <- ErrorInterceptor.correlationIdOf[F](request)
        at <- Clock[F].realTimeInstant
        body = ErrorInterceptor.envelope(code, message, Nil, correlationId, at)
        response <- responder.apply(
          request,
          ValuedEndpointOutput(errorOutput, (StatusCode(code.httpStatus), body, retryAfter))
        )
      } yield response
  }

  // -----------------------------------------------------------------------------------------------
  // 3. Stamp Set-Cookie, and the API's cache policy, on whatever response came back, for every endpoint
  //    at once.
  // -----------------------------------------------------------------------------------------------

  private def stampCookieInterceptor[F[_]: Sync](
      basePath: String,
      baseSegments: List[String],
      secureCookies: Boolean,
      authenticationRequired: Boolean
  ): RequestInterceptor[F] =
    RequestInterceptor.transformResultEffect[F](
      new RequestInterceptor.RequestResultEffectTransform[F] {
        def apply[B](request: ServerRequest, result: F[RequestResult[B]]): F[RequestResult[B]] =
          result.map {
            case RequestResult.Response(response, source) =>
              RequestResult.Response(
                stamped(request, response, basePath, baseSegments, secureCookies, authenticationRequired),
                source
              )
            case failure => failure
          }
      }
    )

  /** The response as it leaves the session boundary: the cookie of a session minted for this request, if
    * there was one, and then the API's cache policy ([[withCachePolicy]]).
    */
  private def stamped[B](
      request: ServerRequest,
      response: ServerResponse[B],
      basePath: String,
      baseSegments: List[String],
      secure: Boolean,
      authenticationRequired: Boolean
  ): ServerResponse[B] = {
    val mintedSession = request.attribute(ResolutionAttribute) match {
      case Some(Resolution.Minted(session)) => Some(session)
      case Some(Resolution.Active(_) | Resolution.Throttled(_) | Resolution.Absent | Resolution.Retired) |
          None =>
        None
    }
    val under = underBaseSegments(RequestSegments.of(request), baseSegments)
    val protectedResponse =
      isApiUnder(under) || (authenticationRequired && needsAuthenticationUnder(under))
    applyResponseHeaders(response, mintedSession, basePath, secure, protectedResponse)
  }

  /** Whether a path is the gateway's own API (`/api/v1/...`, under the base path), health probes included.
    */
  private[auth] def isApi(pathSegments: List[String], basePath: String): Boolean =
    isApiUnder(underBaseSegments(pathSegments, BasePath.segments(basePath)))

  private def isApiUnder(under: Option[List[String]]): Boolean =
    under.exists(_.startsWith(ApiSegments))

  /** `Cache-Control: no-store` on every API response, and on any response that carries a session cookie.
    *
    * The API answers per-user state — `/auth/me` carries the session's CSRF secret beside the principal and
    * its permissions — and the first response of a session carries the session cookie itself. Neither may be
    * kept by a shared cache or a CDN in front of the gateway (a deployment behind a reverse proxy is what
    * `server.basePath` exists for), and a response with no cache directive at all is one such a cache is
    * allowed to store heuristically. That is the session-fixation hazard [[ensureSession]] describes, closed
    * from the other side.
    *
    * Two different strengths, on purpose:
    *
    *   - **A response that carries a session cookie is always `no-store`**, replacing whatever the route
    *     said: the route chose its policy without knowing a credential would be attached to its answer, and a
    *     cacheable credential is never right.
    *   - **Any other API response gets `no-store` only if it declares no policy of its own.** A route that
    *     knows its answer is safe to cache can still say so.
    *
    * `X-Content-Type-Options: nosniff` rides along on API responses, so an error body that echoes a path the
    * caller typed can never be content-sniffed into something a browser would render. The static assets under
    * `/ui/` are touched by neither: they keep their own `no-cache` and `ETag` revalidation policy.
    *
    * `private[auth]` so the table can be asserted directly, including the route-declared case no route
    * exercises today.
    */
  private[auth] def withCachePolicy[B](response: ServerResponse[B], api: Boolean): ServerResponse[B] =
    applyResponseHeaders(response, mintedSession = None, basePath = "", secure = false, api = api)

  private val CacheControl: String = "Cache-Control"
  private[auth] val NoStore: String = "no-store"
  private val ContentTypeOptions: String = "X-Content-Type-Options"
  private val NoSniff: String = "nosniff"
  private val ReferrerPolicy: String = "Referrer-Policy"
  private val FrameOptions: String = "X-Frame-Options"
  private val PermissionsPolicy: String = "Permissions-Policy"
  private val CrossOriginOpenerPolicy: String = "Cross-Origin-Opener-Policy"
  private val ContentSecurityPolicy: String = "Content-Security-Policy"
  private val StrictTransportSecurity: String = "Strict-Transport-Security"
  private val CookiePrefix: String = s"$CookieName="
  private val NoStoreHeader: Header = Header(CacheControl, NoStore)
  private val NoSniffHeader: Header = Header(ContentTypeOptions, NoSniff)
  private val ReferrerPolicyHeader: Header = Header(ReferrerPolicy, "no-referrer")
  private val FrameOptionsHeader: Header = Header(FrameOptions, "DENY")
  private val PermissionsPolicyHeader: Header =
    Header(PermissionsPolicy, "camera=(), microphone=(), geolocation=()")
  private val CoopHeader: Header = Header(CrossOriginOpenerPolicy, "same-origin")

  /** Matches `deployment/frontend/entrypoint.sh` so standalone gateway / all-in-one deployments enforce the
    * same strict same-origin browser CSP (SEC-08).
    */
  private[auth] val BrowserCspHeader: Header = Header(
    ContentSecurityPolicy,
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; " +
      "font-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
  )

  /** Conservative initial HSTS rollout (`max-age=300`, no `includeSubDomains`/`preload`) emitted only when
    * secure cookies are active (i.e. not `devInsecureCookies`) per RFC 6797 and security-best-practices.
    */
  private[auth] val HstsHeader: Header = Header(StrictTransportSecurity, "max-age=300")

  /** Applies minted session cookie stamping, `Cache-Control: no-store`, and baseline browser security headers
    * (`X-Content-Type-Options`, `Referrer-Policy`, `X-Frame-Options`, `Permissions-Policy`, `COOP`, `CSP`,
    * and opt-in `HSTS` when `secure` is true) in a single header inspection pass (SEC-08).
    *
    * Sign-in routes declare their rotated cookie as an endpoint output, so when the response already carries
    * a `kui_session` cookie this step stands aside rather than emitting a duplicate `Set-Cookie`.
    */
  private def applyResponseHeaders[B](
      response: ServerResponse[B],
      mintedSession: Option[Session],
      basePath: String,
      secure: Boolean,
      api: Boolean
  ): ServerResponse[B] = {
    var hasSessionCookie = false
    var hasCacheControl = false
    var hasContentTypeOptions = false
    var hasReferrerPolicy = false
    var hasFrameOptions = false
    var hasPermissionsPolicy = false
    var hasCoop = false
    var hasCsp = false
    var hasHsts = false

    val iter = response.headers.iterator
    while iter.hasNext do {
      val header = iter.next()
      if !hasSessionCookie && isSessionCookieHeader(header) then hasSessionCookie = true
      if !hasCacheControl && header.is(CacheControl) then hasCacheControl = true
      if !hasContentTypeOptions && header.is(ContentTypeOptions) then hasContentTypeOptions = true
      if !hasReferrerPolicy && header.is(ReferrerPolicy) then hasReferrerPolicy = true
      if !hasFrameOptions && header.is(FrameOptions) then hasFrameOptions = true
      if !hasPermissionsPolicy && header.is(PermissionsPolicy) then hasPermissionsPolicy = true
      if !hasCoop && header.is(CrossOriginOpenerPolicy) then hasCoop = true
      if !hasCsp && header.is(ContentSecurityPolicy) then hasCsp = true
      if !hasHsts && header.is(StrictTransportSecurity) then hasHsts = true
    }

    val needsCookie = mintedSession.isDefined && !hasSessionCookie
    val carriesSessionCookie = hasSessionCookie || needsCookie
    val replaceCacheControl = carriesSessionCookie && hasCacheControl
    val addCacheControl = !hasCacheControl && (carriesSessionCookie || api)
    val addNoSniff = !hasContentTypeOptions
    val addReferrer = !hasReferrerPolicy
    val addFrame = !hasFrameOptions
    val addPermissions = !hasPermissionsPolicy
    val addCoop = !hasCoop
    val addCsp = !hasCsp
    val addHsts = secure && !hasHsts

    if !needsCookie && !replaceCacheControl && !addCacheControl && !addNoSniff && !addReferrer &&
      !addFrame && !addPermissions && !addCoop && !addCsp && !addHsts
    then response
    else {
      val builder = Vector.newBuilder[Header]
      if replaceCacheControl then {
        val copyIter = response.headers.iterator
        while copyIter.hasNext do {
          val header = copyIter.next()
          if !header.is(CacheControl) then builder += header
        }
      } else builder ++= response.headers

      if needsCookie then
        mintedSession.foreach(session =>
          builder += Header("Set-Cookie", setCookie(session, basePath, secure).toString)
        )
      if replaceCacheControl || addCacheControl then builder += NoStoreHeader
      if addNoSniff then builder += NoSniffHeader
      if addReferrer then builder += ReferrerPolicyHeader
      if addFrame then builder += FrameOptionsHeader
      if addPermissions then builder += PermissionsPolicyHeader
      if addCoop then builder += CoopHeader
      if addCsp then builder += BrowserCspHeader
      if addHsts then builder += HstsHeader

      response.copy(headers = builder.result())
    }
  }

  private def isSessionCookieHeader(header: Header): Boolean =
    header.name.equalsIgnoreCase("Set-Cookie") && header.value.startsWith(CookiePrefix)

  /** Whether the route already put a session cookie on this response.
    *
    * `private[auth]` rather than `private` so that the rule above it can be asserted directly: this is the
    * whole session-fixation defence on the login path, and the only route that sets its own cookie is one
    * that needs an identity service to reach, so a case going through a server could not exercise it.
    */
  private[auth] def alreadyCarriesSessionCookie[B](
      response: ServerResponse[B]
  ): Boolean =
    response.headers.exists(isSessionCookieHeader)
}
