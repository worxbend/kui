package kui.http.upstream

import java.nio.charset.StandardCharsets
import java.util.Base64

import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.kernel.{Async, Clock, Outcome, Ref, Resource}
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.syntax.all.*
import io.circe.{parser, HCursor}
import org.typelevel.log4cats.StructuredLogger
import sttp.client4.*
import sttp.model.{HeaderNames, Uri}

import kui.config.{HttpTlsConfig, SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{PositiveInt, Secret, ServiceId}
import kui.observability.Telemetry

/** Credentials applied to one upstream HTTP request.
  *
  * The configured value is authoritative: Basic and bearer authentication replace every caller-supplied
  * `Authorization` header, so a request can never leave with two competing credentials. Implementations
  * render only [[describe]], never the header value they hold.
  */
sealed trait UpstreamCredentials[F[_]] {
  def authenticate[T](request: Request[T]): F[Either[UpstreamCredentials.Failure, Request[T]]]

  def authenticateStream[T, S](
      request: StreamRequest[T, S]
  ): F[Either[UpstreamCredentials.Failure, StreamRequest[T, S]]]

  /** Safe for logs and diagnostics. */
  def describe: String

  final override def toString: String = s"UpstreamCredentials($describe)"
}

object UpstreamCredentials {

  sealed trait Failure extends Product with Serializable {
    def message: String
  }

  object Failure {
    final case class TimedOut(after: FiniteDuration) extends Failure {
      val message: String = s"the OAuth token endpoint did not answer within $after"
    }

    final case class Rejected(statusCode: Int) extends Failure {
      val message: String = s"the OAuth token endpoint refused the request with HTTP $statusCode"
    }

    final case class ResponseTooLarge(limitBytes: Long) extends Failure {
      val message: String = s"the OAuth token response exceeded the $limitBytes-byte limit"
    }

    final case class Malformed(reason: MalformedReason) extends Failure {
      val message: String = s"the OAuth token response was malformed: ${reason.message}"
    }

    case object Transport extends Failure {
      val message: String = "the OAuth token endpoint failed at the transport boundary"
    }
  }

  enum MalformedReason {
    case InvalidJson
    case MissingToken
    case EmptyToken
    case InvalidToken
    case MissingExpiry
    case InvalidExpiry

    def message: String = this match {
      case InvalidJson => "invalid JSON"
      case MissingToken => "missing access_token"
      case EmptyToken => "empty access_token"
      case InvalidToken => "access_token is not a valid bearer token"
      case MissingExpiry => "missing expires_in"
      case InvalidExpiry => "expires_in must be a positive, bounded whole number of seconds"
    }
  }

  final case class Settings(
      requestTimeout: FiniteDuration = DefaultRequestTimeout,
      maxResponseBytes: Long = DefaultMaxResponseBytes,
      refreshBefore: FiniteDuration = DefaultRefreshBefore
  ) {
    require(requestTimeout > 0.seconds, "the OAuth request timeout must be positive")
    require(maxResponseBytes > 0L, "the OAuth response limit must be positive")
    require(refreshBefore >= 0.seconds, "the OAuth refresh margin must not be negative")
  }

  val DefaultRequestTimeout: FiniteDuration = 5.seconds
  val DefaultMaxResponseBytes: Long = 64L * 1024L
  val DefaultRefreshBefore: FiniteDuration = 30.seconds
  val MaxTokenLifetime: FiniteDuration = 365.days

  /** Default pool budget for an isolated OAuth token-endpoint client.
    *
    * Token refresh is single-flight inside [[OAuthCredentials]], so a small dedicated finite pool keeps a
    * stalled issuer isolated from the primary upstream pool without over-allocating sockets.
    */
  val DefaultTokenTransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(finite = 2, streaming = 1, queuedPerPool = 2)

  def anonymous[F[_]: Async]: UpstreamCredentials[F] = new Anonymous[F]

  def basic[F[_]: Async](username: String, password: Secret[String]): UpstreamCredentials[F] = {
    val encoded = Base64.getEncoder.encodeToString(
      s"$username:${password.value}".getBytes(StandardCharsets.UTF_8)
    )
    new HeaderCredentials[F](s"Basic $encoded", "basic")
  }

  def bearer[F[_]: Async](token: Secret[String]): UpstreamCredentials[F] = {
    val raw = token.value
    if raw.trim.isEmpty then
      new RejectedCredentials[F](Failure.Malformed(MalformedReason.EmptyToken), "bearer")
    else if raw.exists(c => c <= 0x20 || c >= 0x7f) then
      new RejectedCredentials[F](Failure.Malformed(MalformedReason.InvalidToken), "bearer")
    else new HeaderCredentials[F](s"Bearer $raw", "bearer")
  }

  /** Build credentials for the static cases in [[UpstreamAuthConfig]].
    *
    * OAuth is deliberately `None` here because it owns an effectful token client; [[resource]] constructs
    * every mechanism behind one uniform interface.
    */
  def static[F[_]: Async](config: UpstreamAuthConfig): Option[UpstreamCredentials[F]] =
    config match {
      case UpstreamAuthConfig.Anonymous => Some(anonymous[F])
      case UpstreamAuthConfig.Basic(username, password) => Some(basic[F](username, password))
      case UpstreamAuthConfig.Bearer(token) => Some(bearer[F](token))
      case _: UpstreamAuthConfig.OAuth => None
    }

  /** Translate a credential-source failure without exposing response bodies, credentials, or endpoint URLs.
    */
  def toKuiError(upstream: String, failure: Failure): KuiError =
    failure match {
      case Failure.Rejected(status) if status == 401 || status == 403 =>
        InfrastructureError.AuthFailed(upstream)
      case Failure.Rejected(status) => InfrastructureError.Upstream(upstream, status)
      case Failure.TimedOut(_) | Failure.Transport =>
        InfrastructureError.Unreachable(upstream, failure.message)
      case Failure.ResponseTooLarge(_) | Failure.Malformed(_) =>
        InfrastructureError.Remote(ErrorCode.UpstreamAuth, s"$upstream: ${failure.message}", Nil)
    }

  /** Credentials using a source-owned finite token transport with the JVM's default trust configuration. */
  def resource[F[_]: Async](
      config: UpstreamAuthConfig,
      settings: Settings = Settings(),
      policy: UrlPolicy = UrlPolicy.Strict
  ): Resource[F, UpstreamCredentials[F]] =
    config match {
      case UpstreamAuthConfig.Anonymous => Resource.pure(anonymous[F])
      case UpstreamAuthConfig.Basic(username, password) => Resource.pure(basic[F](username, password))
      case UpstreamAuthConfig.Bearer(token) => Resource.pure(bearer[F](token))
      case oauth: UpstreamAuthConfig.OAuth =>
        HttpTls.finiteResource[F](HttpTlsConfig.Default, policy).flatMap(withBackend(oauth, _, settings))
    }

  /** Builds the single-endpoint [[UpstreamConfig]] for an OAuth token issuer.
    *
    * Targets only `endpoint` so a client secret can never fail over onto a primary upstream replica.
    */
  def tokenUpstreamConfig(
      upstreamName: String,
      endpoint: SafeUrl,
      callTimeout: FiniteDuration = DefaultRequestTimeout,
      policy: UrlPolicy = UrlPolicy.Strict,
      maxConcurrent: PositiveInt = PositiveInt.unsafe(DefaultTokenTransportCapacity.finite),
      maxRetries: Int = 1
  ): UpstreamConfig =
    UpstreamConfig(
      name = upstreamName,
      urls = NonEmptyList.one(endpoint),
      callTimeout = callTimeout,
      maxConcurrent = maxConcurrent,
      maxRetries = maxRetries,
      urlPolicy = policy
    )

  /** Credentials backed by an isolated finite HTTP pool and single-endpoint [[UpstreamClient]] for OAuth.
    *
    * Static mechanisms (`Anonymous`, `Basic`, `Bearer`) open no HTTP pool and no upstream client. For
    * `OAuth`, this owns a dedicated [[HttpTls.finiteResource]] pool (without allocating an unused streaming
    * pool) and a single-endpoint [[UpstreamClient.resource]] targeting only `oauth.tokenEndpoint`, so stalled
    * primary upstream requests cannot starve token refreshes and a client secret can never fail over onto a
    * primary upstream replica.
    */
  def resilientResource[F[_]: Async](
      config: UpstreamAuthConfig,
      upstreamName: String,
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F],
      settings: Settings = Settings(),
      policy: UrlPolicy = UrlPolicy.Strict,
      tls: HttpTlsConfig = HttpTlsConfig.Default,
      maxConcurrent: Int = DefaultTokenTransportCapacity.finite,
      maxQueued: Int = DefaultTokenTransportCapacity.queuedPerPool,
      maxRetries: Int = 1
  ): Resource[F, UpstreamCredentials[F]] =
    config match {
      case UpstreamAuthConfig.Anonymous => Resource.pure(anonymous[F])
      case UpstreamAuthConfig.Basic(username, password) => Resource.pure(basic[F](username, password))
      case UpstreamAuthConfig.Bearer(token) => Resource.pure(bearer[F](token))
      case oauth: UpstreamAuthConfig.OAuth =>
        resilientOAuthWithClient[F](
          oauth = oauth,
          upstreamName = upstreamName,
          transport = HttpTls.finiteResource[F](tls, policy, maxConcurrent, maxQueued),
          telemetry = telemetry,
          serviceName = serviceName,
          logger = logger,
          settings = settings,
          policy = policy,
          maxConcurrent = maxConcurrent,
          maxRetries = maxRetries
        ).map(_._1)
    }

  /** Overload of [[resilientResource]] accepting a pre-built [[UpstreamConfig]] (for example from
    * [[tokenUpstreamConfig]]) so callers do not have to unpack its fields by hand.
    *
    * Always pins `urls` to `oauth.tokenEndpoint` so a client secret can never fail over onto a primary
    * upstream replica.
    */
  def resilientResource[F[_]: Async](
      config: UpstreamAuthConfig,
      upstreamConfig: UpstreamConfig,
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F]
  ): Resource[F, UpstreamCredentials[F]] =
    resilientResource[F](
      config = config,
      upstreamConfig = upstreamConfig,
      telemetry = telemetry,
      serviceName = serviceName,
      logger = logger,
      settings = Settings(requestTimeout = upstreamConfig.callTimeout),
      tls = HttpTlsConfig.Default,
      maxQueued = DefaultTokenTransportCapacity.queuedPerPool
    )

  /** Full-control overload of [[resilientResource]] accepting a pre-built [[UpstreamConfig]] alongside
    * explicit token settings, TLS config, and transport queue depth.
    *
    * Always pins `urls` to `oauth.tokenEndpoint` so a client secret can never fail over onto a primary
    * upstream replica.
    */
  def resilientResource[F[_]: Async](
      config: UpstreamAuthConfig,
      upstreamConfig: UpstreamConfig,
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F],
      settings: Settings,
      tls: HttpTlsConfig,
      maxQueued: Int
  ): Resource[F, UpstreamCredentials[F]] =
    config match {
      case UpstreamAuthConfig.Anonymous => Resource.pure(anonymous[F])
      case UpstreamAuthConfig.Basic(username, password) => Resource.pure(basic[F](username, password))
      case UpstreamAuthConfig.Bearer(token) => Resource.pure(bearer[F](token))
      case oauth: UpstreamAuthConfig.OAuth =>
        val tokenConfig = upstreamConfig.copy(urls = NonEmptyList.one(oauth.tokenEndpoint))
        resilientOAuthWithConfig[F](
          oauth = oauth,
          upstreamConfig = tokenConfig,
          transport = HttpTls.finiteResource[F](
            tls,
            tokenConfig.urlPolicy,
            tokenConfig.maxConcurrent.value,
            maxQueued
          ),
          telemetry = telemetry,
          serviceName = serviceName,
          logger = logger,
          settings = settings
        ).map(_._1)
    }

  /** Internal seam shared by [[resilientResource]] and deterministic `TestControl` suites.
    *
    * Timeout enforcement is delegated solely to `upstream.backend` (`UpstreamClient` with
    * `callTimeout = settings.requestTimeout` inside `CircuitBreaker`) by setting
    * `enforceOuterTimeout = false` on [[OAuthCredentials]], so consecutive token-endpoint hangs record
    * `UpstreamOutcome.Timeout` and trip the circuit breaker instead of being cancelled by a competing outer
    * timer.
    */
  private[upstream] def resilientOAuthWithClient[F[_]: Async](
      oauth: UpstreamAuthConfig.OAuth,
      upstreamName: String,
      transport: Resource[F, Backend[F]],
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F],
      settings: Settings = Settings(),
      policy: UrlPolicy = UrlPolicy.Strict,
      maxConcurrent: Int = DefaultTokenTransportCapacity.finite,
      maxRetries: Int = 1
  ): Resource[F, (UpstreamCredentials[F], UpstreamClient[F])] = {
    val upstreamConfig = tokenUpstreamConfig(
      upstreamName = upstreamName,
      endpoint = oauth.tokenEndpoint,
      callTimeout = settings.requestTimeout,
      policy = policy,
      maxConcurrent = PositiveInt.unsafe(math.max(1, maxConcurrent)),
      maxRetries = maxRetries
    )
    resilientOAuthWithConfig[F](
      oauth = oauth,
      upstreamConfig = upstreamConfig,
      transport = transport,
      telemetry = telemetry,
      serviceName = serviceName,
      logger = logger,
      settings = settings
    )
  }

  private[upstream] def resilientOAuthWithConfig[F[_]: Async](
      oauth: UpstreamAuthConfig.OAuth,
      upstreamConfig: UpstreamConfig,
      transport: Resource[F, Backend[F]],
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F],
      settings: Settings = Settings()
  ): Resource[F, (UpstreamCredentials[F], UpstreamClient[F])] = {
    val pinnedConfig = upstreamConfig.copy(urls = NonEmptyList.one(oauth.tokenEndpoint))
    for {
      backend <- transport
      upstream <- UpstreamClient.resource[F](pinnedConfig, backend, telemetry, serviceName, logger)
      credentials <- withBackendInternal[F](
        oauth,
        upstream.backend,
        settings,
        enforceOuterTimeout = false
      )
    } yield (credentials, upstream)
  }

  /** Test seam for the token endpoint transport. Production uses [[resource]] and JVM trust. */
  private[kui] def withBackend[F[_]: Async](
      config: UpstreamAuthConfig.OAuth,
      backend: Backend[F],
      settings: Settings = Settings()
  ): Resource[F, UpstreamCredentials[F]] =
    withBackendInternal(config, backend, settings, enforceOuterTimeout = true)

  private def withBackendInternal[F[_]: Async](
      config: UpstreamAuthConfig.OAuth,
      backend: Backend[F],
      settings: Settings,
      enforceOuterTimeout: Boolean
  ): Resource[F, UpstreamCredentials[F]] =
    for {
      state <- Resource.eval(Ref.of[F, OAuthState[F]](OAuthState(None, None, None)))
      supervisor <- Supervisor[F]
      _ <- Resource.onFinalize {
        state
          .modify(current => (current.copy(refreshing = None, closed = true), current.refreshing))
          .flatMap(_.traverse_(_.complete(RefreshOutcome.Closed).void))
      }
    } yield new OAuthCredentials[F](config, backend, settings, state, supervisor, enforceOuterTimeout)

  final private class Anonymous[F[_]: Async] extends UpstreamCredentials[F] {
    def authenticate[T](request: Request[T]): F[Either[Failure, Request[T]]] =
      request
        .withHeaders(request.headers.filterNot(_.is(HeaderNames.Authorization)))
        .asRight[Failure]
        .pure[F]

    def authenticateStream[T, S](
        request: StreamRequest[T, S]
    ): F[Either[Failure, StreamRequest[T, S]]] =
      request
        .withHeaders(request.headers.filterNot(_.is(HeaderNames.Authorization)))
        .asRight[Failure]
        .pure[F]

    val describe: String = UpstreamAuthConfig.Anonymous.describe
  }

  final private class HeaderCredentials[F[_]: Async](value: String, val describe: String)
      extends UpstreamCredentials[F] {
    def authenticate[T](request: Request[T]): F[Either[Failure, Request[T]]] =
      request
        .header(HeaderNames.Authorization, value, DuplicateHeaderBehavior.Replace)
        .asRight[Failure]
        .pure[F]

    def authenticateStream[T, S](
        request: StreamRequest[T, S]
    ): F[Either[Failure, StreamRequest[T, S]]] =
      request
        .header(HeaderNames.Authorization, value, DuplicateHeaderBehavior.Replace)
        .asRight[Failure]
        .pure[F]
  }

  final private class RejectedCredentials[F[_]: Async](failure: Failure, val describe: String)
      extends UpstreamCredentials[F] {
    def authenticate[T](request: Request[T]): F[Either[Failure, Request[T]]] =
      failure.asLeft[Request[T]].pure[F]

    def authenticateStream[T, S](
        request: StreamRequest[T, S]
    ): F[Either[Failure, StreamRequest[T, S]]] =
      failure.asLeft[StreamRequest[T, S]].pure[F]
  }

  /** A token and the two instants that matter about it, on the monotonic clock.
    *
    * @param refreshAt
    *   when a new token starts being fetched: `refreshBefore` ahead of expiry, so that while the issuer is
    *   healthy no request is ever sent with a token about to expire in flight
    * @param expiresAt
    *   when the issuer stops honouring this one. Between the two the token is due for refresh and still
    *   valid, which is what lets a refresh that fails for a transient reason fall back to it
    */
  final private case class CachedToken(
      token: Secret[String],
      authorizationHeader: String,
      refreshAt: FiniteDuration,
      expiresAt: FiniteDuration
  ) {
    def isFresh(now: FiniteDuration): Boolean = now < refreshAt
    def isValid(now: FiniteDuration): Boolean = now < expiresAt
    override def toString: String = "CachedToken(<redacted>)"
  }

  private enum RefreshOutcome {
    case Completed(value: Either[Failure, CachedToken])
    case Closed
  }

  /** @param retryAfter
    *   while the cached token is still valid, no refresh is started before this instant, because the last one
    *   failed for a transient reason. Once the token has expired it no longer applies: every caller then
    *   needs a new token and waits for one anyway
    */
  final private case class OAuthState[F[_]](
      cached: Option[CachedToken],
      refreshing: Option[Deferred[F, RefreshOutcome]],
      retryAfter: Option[FiniteDuration],
      closed: Boolean = false
  )

  /** Pure classification of [[OAuthState]] shared by the lock-free fast path and the atomic claim step. */
  private enum StateDecision[F[_]] {
    case Closed[F[_]]() extends StateDecision[F]
    case Serve[F[_]](cached: CachedToken) extends StateDecision[F]
    case Await[F[_]](
        running: Deferred[F, RefreshOutcome],
        fallback: Option[CachedToken]
    ) extends StateDecision[F]
    case NeedsFetch[F[_]](fallback: Option[CachedToken]) extends StateDecision[F]
  }

  private def inspectState[F[_]](now: FiniteDuration, current: OAuthState[F]): StateDecision[F] =
    if current.closed then StateDecision.Closed()
    else {
      val valid = current.cached.filter(_.isValid(now))
      valid match {
        case Some(cached) if cached.isFresh(now) => StateDecision.Serve(cached)
        case Some(cached) if current.retryAfter.exists(now < _) => StateDecision.Serve(cached)
        case _ =>
          current.refreshing match {
            case Some(running) => StateDecision.Await(running, valid)
            case None => StateDecision.NeedsFetch(valid)
          }
      }
    }

  /** What one call to the token source does, decided atomically against the shared state. */
  sealed private trait TokenStep[F[_]]

  private object TokenStep {

    /** The credentials resource has been released; reject immediately without starting or waiting. */
    final case class Closed[F[_]]() extends TokenStep[F]

    /** Hand out the cached token; nothing else to do. */
    final case class Serve[F[_]](cached: CachedToken) extends TokenStep[F]

    /** Another caller's refresh is running: wait for it. `fallback` is the cached token if it was still valid
      * when this caller arrived.
      */
    final case class Await[F[_]](
        running: Deferred[F, RefreshOutcome],
        fallback: Option[CachedToken]
    ) extends TokenStep[F]

    /** Nothing is running: start the refresh `gate` announces, and wait for it. `fallback` as for [[Await]].
      */
    final case class Fetch[F[_]](
        gate: Deferred[F, RefreshOutcome],
        fallback: Option[CachedToken]
    ) extends TokenStep[F]
  }

  /** Whether a refresh failure says the token endpoint is briefly unavailable, rather than that the request
    * or its answer is wrong.
    *
    * Only these fall back to a still-valid token. A refused client (`401`, `403`), a bad request (`400`) or
    * an answer KUI cannot use is a configuration or contract problem that waiting will not fix, so it is
    * reported as soon as it happens — the same split the metrics client draws between failures that may serve
    * a stale answer and failures that may not.
    */
  private def isTransient(failure: Failure): Boolean =
    failure match {
      case Failure.TimedOut(_) | Failure.Transport => true
      case Failure.Rejected(status) => status == 429 || status >= 500
      case Failure.ResponseTooLarge(_) | Failure.Malformed(_) => false
    }

  /** How long a refresh that failed for a transient reason is left before the next one is tried, while the
    * cached token is still valid. Without it, a token endpoint answering `503` at once would be asked again
    * by every upstream call inside the refresh margin, and one that hangs would hold every such call for the
    * full request timeout.
    */
  private val EarlyRefreshRetryInterval: FiniteDuration = 5.seconds

  final private class OAuthCredentials[F[_]: Async](
      config: UpstreamAuthConfig.OAuth,
      backend: Backend[F],
      settings: Settings,
      state: Ref[F, OAuthState[F]],
      supervisor: Supervisor[F],
      enforceOuterTimeout: Boolean
  ) extends UpstreamCredentials[F] {

    val describe: String = OAuthDescription

    private val closedResult: F[Either[Failure, CachedToken]] =
      Failure.Transport.asLeft[CachedToken].pure[F]

    def authenticate[T](request: Request[T]): F[Either[Failure, Request[T]]] =
      cachedToken.map(
        _.map(cached =>
          request.header(
            HeaderNames.Authorization,
            cached.authorizationHeader,
            DuplicateHeaderBehavior.Replace
          )
        )
      )

    def authenticateStream[T, S](
        request: StreamRequest[T, S]
    ): F[Either[Failure, StreamRequest[T, S]]] =
      cachedToken.map(
        _.map(cached =>
          request.header(
            HeaderNames.Authorization,
            cached.authorizationHeader,
            DuplicateHeaderBehavior.Replace
          )
        )
      )

    /** The token to send: refreshed ahead of its expiry, and kept through a token-endpoint blip.
      *
      *   - **Fresh** (before `refreshAt`): served from the cache via a lock-free `state.get` fast path with
      *     no `Deferred` allocation, no `uncancelable` overhead, and no `Ref.modify` CAS write.
      *   - **Due** (from `refreshAt`): callers wait for one shared refresh, so that while the issuer is
      *     healthy every request carries a token with at least `refreshBefore` to live. If that refresh fails
      *     for a [[isTransient transient]] reason while the cached token is still valid, the cached token is
      *     the answer instead of the failure: upstream still honours it, so a token endpoint that is down for
      *     the last thirty seconds of a token's life no longer fails every call it would have authenticated.
      *     The next refresh is then held off for [[EarlyRefreshRetryInterval]], during which the cached token
      *     is served without waiting.
      *   - **Expired, or none yet**: every caller waits for one shared refresh and gets its outcome, failure
      *     included — there is nothing valid to fall back to. A non-transient failure is reported at once
      *     whatever the cached token's state.
      *
      * Claiming the refresh and starting it are one uncancelable step, so a caller cancelled in between
      * cannot leave a refresh announced that nobody will ever finish; only the wait itself is cancelable, and
      * cancelling it leaves the shared refresh running for everyone else.
      */
    private def cachedToken: F[Either[Failure, CachedToken]] =
      Clock[F].monotonic.flatMap { now =>
        state.get.flatMap { current =>
          inspectState(now, current) match {
            case StateDecision.Closed() => closedResult
            case StateDecision.Serve(cached) => cached.asRight[Failure].pure[F]
            case StateDecision.Await(running, fallback) => running.get.flatMap(orFallback(fallback))
            case StateDecision.NeedsFetch(_) => claimOrAwaitRefresh(now)
          }
        }
      }

    private def claimOrAwaitRefresh(now: FiniteDuration): F[Either[Failure, CachedToken]] =
      Async[F].uncancelable { poll =>
        for {
          candidate <- Deferred[F, RefreshOutcome]
          step <- state.modify(next(now, candidate))
          result <- step match {
            case TokenStep.Closed() => closedResult
            case TokenStep.Serve(cached) => cached.asRight[Failure].pure[F]
            case TokenStep.Await(running, fallback) => poll(running.get).flatMap(orFallback(fallback))
            case TokenStep.Fetch(mine, fallback) =>
              start(mine) >> poll(mine.get).flatMap(orFallback(fallback))
          }
        } yield result
      }

    private def next(now: FiniteDuration, candidate: Deferred[F, RefreshOutcome])(
        current: OAuthState[F]
    ): (OAuthState[F], TokenStep[F]) =
      inspectState(now, current) match {
        case StateDecision.Closed() => (current, TokenStep.Closed())
        case StateDecision.Serve(cached) => (current, TokenStep.Serve(cached))
        case StateDecision.Await(running, fallback) => (current, TokenStep.Await(running, fallback))
        case StateDecision.NeedsFetch(fallback) =>
          (current.copy(refreshing = Some(candidate)), TokenStep.Fetch(candidate, fallback))
      }

    /** A refresh's outcome for one caller: the outcome itself, unless it is a transient failure and the token
      * the caller could fall back to is still valid **now** — after the wait, which can have outlasted it.
      * Resource closure is never eligible for stale-token fallback.
      */
    private def orFallback(
        fallback: Option[CachedToken]
    )(outcome: RefreshOutcome): F[Either[Failure, CachedToken]] =
      outcome match {
        case RefreshOutcome.Closed => closedResult
        case RefreshOutcome.Completed(result) =>
          (result, fallback) match {
            case (Left(failure), Some(cached)) if isTransient(failure) =>
              Clock[F].monotonic.map(now => if cached.isValid(now) then cached.asRight[Failure] else result)
            case _ => result.pure[F]
          }
      }

    private def isActiveGate(
        current: OAuthState[F],
        gate: Deferred[F, RefreshOutcome]
    ): Boolean =
      !current.closed && current.refreshing.exists(_ eq gate)

    private def updateIfActiveGate(
        gate: Deferred[F, RefreshOutcome]
    )(update: OAuthState[F] => OAuthState[F]): F[Unit] =
      state.update(current => if isActiveGate(current, gate) then update(current) else current)

    /** Runs the refresh `gate` announces on the supervisor. If it cannot even be started — the supervisor is
      * already closed because the credentials are being released — the gate is completed with closure at
      * once, so neither this caller nor any later one waits on a refresh that will never run.
      */
    private def start(gate: Deferred[F, RefreshOutcome]): F[Unit] =
      state.get.flatMap { current =>
        if !isActiveGate(current, gate) then gate.complete(RefreshOutcome.Closed).void
        else
          supervisor
            .supervise(refresh(gate))
            .void
            .handleErrorWith(_ => complete(gate, RefreshOutcome.Closed))
      }

    private def refresh(gate: Deferred[F, RefreshOutcome]): F[Unit] =
      Async[F].uncancelable { poll =>
        state.get.flatMap { current =>
          if !isActiveGate(current, gate) then complete(gate, RefreshOutcome.Closed)
          else
            poll(fetch).guaranteeCase {
              case Outcome.Succeeded(result) =>
                result.flatMap(value => complete(gate, RefreshOutcome.Completed(value)))
              case Outcome.Errored(_) =>
                complete(gate, RefreshOutcome.Completed(Left(Failure.Transport)))
              case Outcome.Canceled() =>
                state.get.flatMap { after =>
                  val outcome =
                    if after.closed then RefreshOutcome.Closed
                    else RefreshOutcome.Completed(Left(Failure.Transport))
                  complete(gate, outcome)
                }
            }.void
        }
      }

    /** Publishes a refresh's outcome. A new token replaces the cached one; a failure keeps it — it may still
      * be valid — and a transient one holds off the next refresh for [[EarlyRefreshRetryInterval]] for as
      * long as it is.
      */
    private def complete(
        gate: Deferred[F, RefreshOutcome],
        outcome: RefreshOutcome
    ): F[Unit] = {
      val updateState = outcome match {
        case RefreshOutcome.Closed =>
          updateIfActiveGate(gate)(_.copy(refreshing = None))
        case RefreshOutcome.Completed(Right(fresh)) =>
          updateIfActiveGate(gate)(_.copy(cached = Some(fresh), refreshing = None, retryAfter = None))
        case RefreshOutcome.Completed(Left(failure)) if isTransient(failure) =>
          Clock[F].monotonic.attempt.flatMap { nowOpt =>
            val retryAfter = nowOpt.toOption.map(_ + EarlyRefreshRetryInterval)
            updateIfActiveGate(gate)(_.copy(refreshing = None, retryAfter = retryAfter))
          }
        case RefreshOutcome.Completed(Left(_)) =>
          updateIfActiveGate(gate)(_.copy(refreshing = None, retryAfter = None))
      }

      updateState.guarantee(gate.complete(outcome).void)
    }

    /** One token request. The token's lifetime is counted from when the request was **sent**, not when the
      * answer arrived: the issuer started the clock somewhere in between, so the earlier instant can only
      * make `expiresAt` too early, never too late.
      */
    private def fetch: F[Either[Failure, CachedToken]] =
      Clock[F].monotonic.flatMap(requestedAt => fetchAt(requestedAt))

    private def fetchAt(requestedAt: FiniteDuration): F[Either[Failure, CachedToken]] =
      endpoint match {
        case Left(_) => Failure.Transport.asLeft[CachedToken].pure[F]
        case Right(tokenUri) =>
          val call = buildTokenRequest(tokenUri)
            .send(backend)
            .attempt
            .map(classifyTokenResponse(_, requestedAt))

          if enforceOuterTimeout then
            call.timeoutTo(
              settings.requestTimeout,
              Failure.TimedOut(settings.requestTimeout).asLeft[CachedToken].pure[F]
            )
          else call
      }

    private def buildTokenRequest(tokenUri: Uri): Request[String] = {
      val form = Map("grant_type" -> "client_credentials") ++ config.scope.map("scope" -> _).toMap
      UpstreamClient.withRepeatableRequest(
        UpstreamClient.withExactEndpointPath(
          basicRequest
            .post(tokenUri)
            .auth
            .basic(config.clientId, config.clientSecret.value)
            .body(form)
            .followRedirects(false)
            .readTimeout(settings.requestTimeout)
            // Http4sBackend enforces this while receiving the stream. ResponseAsInputStream is not supported
            // by Http4sBackend, so the shared OAuth transport must cap before `asStringAlways` instead of
            // delegating to BoundedResponse's InputStream reader.
            .maxResponseBodyLength(settings.maxResponseBytes)
            .response(asStringAlways)
        )
      )
    }

    private def classifyTokenResponse(
        outcome: Either[Throwable, Response[String]],
        requestedAt: FiniteDuration
    ): Either[Failure, CachedToken] =
      outcome match {
        case Left(error)
            if UpstreamClient.isResponseLimitCause(error) ||
              UpstreamClient.isResponseLimitFailure(error) =>
          Failure.ResponseTooLarge(settings.maxResponseBytes).asLeft
        case Left(UpstreamFailure(_: InfrastructureError.Timeout)) =>
          Failure.TimedOut(settings.requestTimeout).asLeft
        case Left(error) if Failover.isTimeoutCause(error) =>
          Failure.TimedOut(settings.requestTimeout).asLeft
        case Left(_) =>
          Failure.Transport.asLeft
        // BackendStub does not enforce request options, and a non-JVM backend may only expose a
        // materialized body. Keep a defensive byte check here while production's Http4sBackend rejects
        // the stream before allocation.
        case Right(response)
            if UpstreamClient.exceedsUtf8ByteLimit(response.body, settings.maxResponseBytes) =>
          Failure.ResponseTooLarge(settings.maxResponseBytes).asLeft
        case Right(response) if !response.code.isSuccess =>
          Failure.Rejected(response.code.code).asLeft
        case Right(response) =>
          parse(response.body, requestedAt)
      }

    private def parse(body: String, requestedAt: FiniteDuration): Either[Failure, CachedToken] =
      for {
        json <- parser.parse(body).leftMap(_ => Failure.Malformed(MalformedReason.InvalidJson))
        _ <- Either.cond(json.isObject, (), Failure.Malformed(MalformedReason.InvalidJson))
        cursor = json.hcursor
        token <- parseAccessToken(cursor)
        lifetime <- parseLifetime(cursor)
      } yield {
        val margin = settings.refreshBefore.min(lifetime / 2L)
        val expiresAt = requestedAt + lifetime
        CachedToken(
          token = token,
          authorizationHeader = s"Bearer ${token.value}",
          refreshAt = expiresAt - margin,
          expiresAt = expiresAt
        )
      }

    private def parseAccessToken(cursor: HCursor): Either[Failure, Secret[String]] =
      cursor.downField("access_token").focus match {
        case None => Failure.Malformed(MalformedReason.MissingToken).asLeft
        case Some(value) =>
          value.asString match {
            case None => Failure.Malformed(MalformedReason.InvalidToken).asLeft
            case Some(raw) if raw.trim.isEmpty => Failure.Malformed(MalformedReason.EmptyToken).asLeft
            case Some(raw) if !BearerTokenPattern.matcher(raw).matches() =>
              Failure.Malformed(MalformedReason.InvalidToken).asLeft
            case Some(raw) => Secret(raw).asRight
          }
      }

    private def parseLifetime(cursor: HCursor): Either[Failure, FiniteDuration] =
      cursor.downField("expires_in").focus match {
        case None => Failure.Malformed(MalformedReason.MissingExpiry).asLeft
        case Some(value) =>
          value.asNumber.flatMap(_.toLong) match {
            case Some(seconds) if seconds > 0L && seconds <= MaxTokenLifetime.toSeconds =>
              seconds.seconds.asRight
            case _ => Failure.Malformed(MalformedReason.InvalidExpiry).asLeft
          }
      }

    private val endpoint: Either[String, Uri] = Uri.parse(config.tokenEndpoint.value)
  }

  private val OAuthDescription = "oauth client credentials"
  private val BearerTokenPattern = java.util.regex.Pattern.compile("[A-Za-z0-9._~+/-]+={0,}")
}
