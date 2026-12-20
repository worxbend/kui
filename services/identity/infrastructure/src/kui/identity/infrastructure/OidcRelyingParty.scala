package kui.identity.infrastructure

import java.net.URI
import java.nio.charset.StandardCharsets
import java.security.{MessageDigest, SecureRandom}
import java.time.Instant
import java.util.{Base64, Locale}

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Clock, Resource, Sync}
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jwt.JWTClaimsSet
import io.circe.parser
import org.typelevel.log4cats.StructuredLogger
import sttp.client4.Backend
import sttp.model.{StatusCode, Uri}

import kui.config.OidcConfig
import kui.identity.application.{OidcProviderPort, PendingLogin}
import kui.identity.domain.Identity
import kui.kernel.Secret
import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}

/** An OpenID Connect relying party, hand-rolled over sttp and nimbus-jose-jwt (ADR-015).
  *
  * ==What it implements, and what each piece is for==
  *
  *   - **discovery** — `<issuer>/.well-known/openid-configuration`, read once per process and kept, so an
  *     operator configures one URL rather than four. It is fetched lazily on the first sign-in, not at
  *     start-up: a provider that is down must not stop KUI from starting, because the operator most likely to
  *     need KUI at that moment is the one investigating why the provider is down;
  *   - **PKCE** (RFC 7636) — a random verifier is kept here and only its SHA-256 goes to the provider, so an
  *     authorization code intercepted on its way back cannot be exchanged by whoever intercepted it;
  *   - **nonce** — a random value in the request that has to reappear inside the ID token, which is what
  *     stops a valid token from another session being replayed into this one;
  *   - **ID token validation** — signature against the provider's published keys, issuer, audience, expiry,
  *     and the nonce. All five, because any four of them is a hole: a token that is correctly signed by the
  *     right provider for somebody else's client is not a login here;
  *   - **`email_verified`** — when the operator chose `email` as the username, a token whose provider says
  *     that address is *not* verified is refused (OpenID Connect Core 1.0 §5.7: an email is not a reliable
  *     identifier unless the provider verified it). The username becomes a `User` role subject, so an
  *     unverified address equal to an administrator's would otherwise sign in with the administrator's roles.
  *     A token that does not carry the claim is accepted as before; see [[emailVerificationAllows]].
  *
  * ==What never leaves this file==
  *
  * The client secret, the access token and the ID token. The service's answer is a name and a set of groups.
  * A product that hands its browser the provider's tokens has turned every cross-site scripting bug into an
  * account takeover at the identity provider rather than merely at KUI.
  *
  * ==What is deliberately not implemented==
  *
  * Per-vendor group extraction — GitHub organisations and teams, Google's `hd`, Cognito's `cognito:groups` —
  * is RB-002 and needs one adapter per provider, each with its own extra HTTP call. What is here is the
  * generic case every compliant provider can be configured for: a claim that holds the name and a claim that
  * holds the groups, both named by the operator. `userinfo` is not called either: everything KUI needs is in
  * the ID token when the provider is configured to put it there.
  */
object OidcRelyingParty {

  /** How long any single call to the provider may take.
    *
    * The provider is reached with a plain sttp backend rather than through `libs/http`'s `UpstreamClient`,
    * and that is a deliberate exception with one reason: `UpstreamClient` rebases every request onto the
    * configured address, which is exactly right for a KUI service behind a known URL and exactly wrong here.
    * A provider's discovery document names its own token endpoint and its own key set, and those are
    * routinely on different hosts — Google publishes keys on `www.googleapis.com` — so rebasing them onto the
    * issuer would send the token exchange to an address that does not serve it. What is kept is the part that
    * matters for a call a person is waiting on: a bound on how long it may take.
    */
  val CallTimeout: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.FiniteDuration(10, java.util.concurrent.TimeUnit.SECONDS)

  /** How long a fetched JWKS key set is reused before refreshing from the provider. */
  val JwksCacheTtl: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.FiniteDuration(15, java.util.concurrent.TimeUnit.MINUTES)

  /** Minimum interval between cache-bypassing JWKS refreshes triggered by signature verification failures.
    *
    * Allows immediate recovery on a genuine key rotation while preventing repeated invalid tokens from
    * hammering `jwks_uri` or stalling valid sign-ins.
    */
  val JwksForceRefreshCooldown: scala.concurrent.duration.FiniteDuration =
    scala.concurrent.duration.FiniteDuration(30, java.util.concurrent.TimeUnit.SECONDS)

  /** The well-known path RFC 8414 fixes. */
  val DiscoveryPath: String = "/.well-known/openid-configuration"

  /** Maximum UTF-8 bytes accepted for an OIDC discovery document. */
  val MaxDiscoveryResponseBytes: Long = 256L * 1024L

  /** Maximum UTF-8 bytes accepted for an OIDC provider's JWKS document. */
  val MaxJwksResponseBytes: Long = 1024L * 1024L

  /** Maximum UTF-8 bytes accepted for an OIDC token-exchange response. */
  val MaxTokenResponseBytes: Long = 256L * 1024L

  /** What discovery tells us. Four fields; the rest of the document is ignored. */
  final case class Discovered(
      issuer: String,
      authorizationEndpoint: String,
      tokenEndpoint: String,
      jwksUri: String
  )

  def resource[F[_]: Async](
      config: OidcConfig,
      backend: Backend[F],
      logger: StructuredLogger[F]
  ): Resource[F, OidcProviderPort[F]] =
    resourceWithClock[F](config, backend, Clock[F], logger)

  final private case class CachedJwks(keySet: JWKSet, fetchedAt: FiniteDuration)

  final private case class JwksCache(
      cached: Option[CachedJwks],
      lastForceRefreshAt: Option[FiniteDuration]
  )

  private[infrastructure] def resourceWithClock[F[_]: Async](
      config: OidcConfig,
      backend: Backend[F],
      clock: Clock[F],
      logger: StructuredLogger[F]
  ): Resource[F, OidcProviderPort[F]] =
    resourceWithSupervisor[F](config, backend, clock, Supervisor[F], logger)

  private[infrastructure] def resourceWithSupervisor[F[_]: Async](
      config: OidcConfig,
      backend: Backend[F],
      clock: Clock[F],
      makeSupervisor: Resource[F, Supervisor[F]],
      logger: StructuredLogger[F]
  ): Resource[F, OidcProviderPort[F]] = {
    val unreachableError: KuiError =
      InfrastructureError.Unreachable(config.label, "the provider could not be reached")
    val http = new OidcHttpClient[F](config.label, backend, CallTimeout, logger)

    for {
      _ <- Resource.eval(warnIfUsernameIsEmail[F](config, logger))
      random <- Resource.eval(Sync[F].delay(new SecureRandom()))
      supervisor <- makeSupervisor
      discovery <- OidcSingleFlight.resource[F, Option[Discovered], Discovered](
        initial = None,
        supervisor = supervisor,
        operationLabel = "discovery fetch",
        unreachableError = unreachableError,
        logger = logger
      )
      jwks <- OidcSingleFlight.resource[F, JwksCache, JWKSet](
        initial = JwksCache(None, None),
        supervisor = supervisor,
        operationLabel = "JWKS fetch",
        unreachableError = unreachableError,
        logger = logger
      )
    } yield new Impl[F](config, http, random, discovery, jwks, clock, logger)
  }

  /** One line at start-up when the username is the `email` claim, because that is the one choice of claim
    * whose value a person can often change at the provider.
    *
    * It is a warning and not a refusal: `email` is the documented choice for Google, which verifies every
    * address it issues, and [[emailVerificationAllows]] refuses the tokens that say otherwise. What it
    * records is that a role subject written as an email address is only as stable as the provider's rules for
    * changing one, and that `sub` — or another claim the person cannot edit — is the safer subject.
    */
  private def warnIfUsernameIsEmail[F[_]: Sync](config: OidcConfig, logger: StructuredLogger[F]): F[Unit] =
    logger
      .warn(Map("oidc.usernameClaim" -> config.usernameClaim))(
        "identity: the OIDC username is the 'email' claim; tokens whose provider reports email_verified " +
          "as anything but true are refused, but an address a person can change at the provider is a weak " +
          "RBAC subject. Prefer 'sub' or another immutable claim for role subjects"
      )
      .whenA(usernameIsEmail(config))

  final private class Impl[F[_]: Async](
      config: OidcConfig,
      http: OidcHttpClient[F],
      random: SecureRandom,
      discovery: OidcSingleFlight[F, Option[Discovered], Discovered],
      jwks: OidcSingleFlight[F, JwksCache, JWKSet],
      clock: Clock[F],
      logger: StructuredLogger[F]
  ) extends OidcProviderPort[F] {

    private val validator: OidcTokenValidator = new OidcTokenValidator(config)

    def start(state: String): F[Either[KuiError, (String, PendingLogin)]] =
      discovered.flatMap {
        case Left(error) => error.asLeft[(String, PendingLogin)].pure[F]
        case Right(provider) =>
          for {
            nonce <- randomValue
            verifier <- randomValue
          } yield {
            val challenge = codeChallenge(verifier)
            authorizationUrl(provider, state, nonce, challenge).map(url =>
              (url, PendingLogin(nonce, Secret(verifier)))
            )
          }
      }

    def complete(code: String, pending: PendingLogin): F[Either[KuiError, Identity]] =
      discovered.flatMap {
        case Left(error) => error.asLeft[Identity].pure[F]
        case Right(provider) =>
          exchange(provider, code, pending).flatMap {
            case Left(error) => error.asLeft[Identity].pure[F]
            case Right(idToken) =>
              clock.realTimeInstant.flatMap(now => validateToken(provider, idToken, pending.nonce, now))
          }
      }

    // ---------------------------------------------------------------------------------------------
    // Discovery
    // ---------------------------------------------------------------------------------------------

    /** The discovery document, fetched at most once per process while it keeps succeeding.
      *
      * Concurrent callers coalesce onto one single-flight fetch rather than holding a mutex across HTTP I/O.
      * A failure is *not* cached: a provider that was unreachable during the first sign-in of the morning
      * must not be unreachable for the rest of the day because this process remembered a `None`.
      */
    private def discovered: F[Either[KuiError, Discovered]] =
      discovery
        .resolve { (cached, _) =>
          cached match {
            case Some(document) => OidcSingleFlight.Plan.Serve(document)
            case None => OidcSingleFlight.Plan.Coalesce()
          }
        }(fetchDiscovery) {
          case Right(value) => Sync[F].pure((_: Option[Discovered]) => Some(value))
          case Left(_) => Sync[F].pure(identity[Option[Discovered]])
        }
        .map(_.map(_.value))

    /** Reads the discovery document and refuses one that names a different issuer than the one configured.
      *
      * OpenID Connect Discovery 1.0 §4.3: the `issuer` in the document must be *identical* to the issuer it
      * was fetched for, compared as strings — so a trailing slash on one side and not the other is a
      * mismatch, not an alias. Without this, a misdirected or substituted document would replace the
      * configured trust identity, and every token its keys sign would then pass the issuer check. A mismatch
      * is a failure, so it is not cached either.
      */
    private def fetchDiscovery: F[Either[KuiError, Discovered]] =
      parseDiscovery.flatMap {
        case Right(document) if document.issuer != config.issuer =>
          Async[F]
            .defer(
              logger.warn(
                Map(
                  "configured" -> OidcRelyingParty.sanitizeLogField(config.issuer),
                  "discovered" -> OidcRelyingParty.sanitizeLogField(document.issuer)
                )
              )(
                "identity: the OIDC discovery document names a different issuer than the one configured"
              )
            )
            .handleError(_ => ())
            .as(malformed("the discovery document names a different issuer than the one configured").asLeft)
        case other => other.pure[F]
      }

    private val allowHttpEndpoints: Boolean =
      Uri.parse(config.issuer).toOption.flatMap(_.scheme).exists(_.equalsIgnoreCase("http"))

    private def parseDiscovery: F[Either[KuiError, Discovered]] =
      http
        .get(
          s"${config.issuer.stripSuffix("/")}$DiscoveryPath",
          OidcRelyingParty.MaxDiscoveryResponseBytes,
          "discovery document"
        )
        .map(_.flatMap { body =>
          parser
            .parse(body)
            .leftMap(_ => malformed("the discovery document is not JSON"))
            .flatMap { json =>
              val cursor = json.hcursor
              (
                cursor.get[String]("issuer").toOption,
                cursor.get[String]("authorization_endpoint").toOption,
                cursor.get[String]("token_endpoint").toOption,
                cursor.get[String]("jwks_uri").toOption
              ) match {
                case (Some(issuer), Some(authorization), Some(token), Some(jwks)) =>
                  for {
                    authUri <- OidcRelyingParty
                      .validateDiscoveryEndpoint(
                        "authorization_endpoint",
                        authorization,
                        allowHttp = allowHttpEndpoints,
                        allowFragment = false
                      )
                      .leftMap(malformed)
                    _ <- Either.cond(
                      !OidcRelyingParty.hasReservedAuthorizationParam(authUri),
                      (),
                      malformed(
                        "the discovery document's authorization_endpoint must not pre-populate reserved OIDC query parameters"
                      )
                    )
                    _ <- OidcRelyingParty
                      .validateDiscoveryEndpoint(
                        "token_endpoint",
                        token,
                        allowHttp = allowHttpEndpoints,
                        allowFragment = false
                      )
                      .leftMap(malformed)
                    _ <- OidcRelyingParty
                      .validateDiscoveryEndpoint(
                        "jwks_uri",
                        jwks,
                        allowHttp = allowHttpEndpoints,
                        allowFragment = false
                      )
                      .leftMap(malformed)
                  } yield Discovered(issuer, authorization, token, jwks)
                case _ =>
                  malformed(
                    "the discovery document is missing one of issuer, authorization_endpoint, " +
                      "token_endpoint or jwks_uri"
                  ).asLeft[Discovered]
              }
            }
        })

    // ---------------------------------------------------------------------------------------------
    // The authorization request
    // ---------------------------------------------------------------------------------------------

    private def authorizationUrl(
        provider: Discovered,
        state: String,
        nonce: String,
        challenge: String
    ): Either[KuiError, String] = {
      val parameters = List(
        "response_type" -> "code",
        "client_id" -> config.clientId,
        "redirect_uri" -> config.redirectUri,
        "scope" -> config.scopes.mkString(" "),
        "state" -> state,
        "nonce" -> nonce,
        "code_challenge" -> challenge,
        "code_challenge_method" -> "S256"
      )

      Uri
        .parse(provider.authorizationEndpoint)
        .leftMap(_ => malformed("the discovery document's authorization_endpoint is not a valid URL"))
        .flatMap { uri =>
          Either.cond(
            !OidcRelyingParty.hasReservedAuthorizationParam(uri),
            uri.addParams(parameters*).toString,
            malformed(
              "the discovery document's authorization_endpoint must not pre-populate reserved OIDC query parameters"
            )
          )
        }
    }

    // ---------------------------------------------------------------------------------------------
    // The token exchange
    // ---------------------------------------------------------------------------------------------

    /** Exchanges the code for an ID token.
      *
      * The client secret goes in the body rather than in an `Authorization: Basic` header because the two are
      * equivalent to a compliant provider and the body form works with providers that never implemented the
      * header one. Either way it goes over TLS to the address the provider itself published.
      */
    private def exchange(
        provider: Discovered,
        code: String,
        pending: PendingLogin
    ): F[Either[KuiError, String]] = {
      val form = Map(
        "grant_type" -> "authorization_code",
        "code" -> code,
        "redirect_uri" -> config.redirectUri,
        "client_id" -> config.clientId,
        "client_secret" -> config.clientSecret.value,
        "code_verifier" -> pending.codeVerifier.value
      )

      http
        .postForm(
          url = provider.tokenEndpoint,
          form = form,
          maxBytes = OidcRelyingParty.MaxTokenResponseBytes,
          what = "token response",
          invalidUrlMessage = "the provider's token endpoint is not a URL",
          failureLog = "identity: the OIDC token exchange failed",
          timeoutLog = "identity: the OIDC token exchange timed out",
          onErrorStatus = OidcRelyingParty.classifyTokenExchangeError(config.label, _, _)
        )
        .map(_.flatMap { body =>
          parser
            .parse(body)
            .toOption
            .flatMap(_.hcursor.get[String]("id_token").toOption)
            .toRight(malformed("the provider's token response carried no id_token"))
        })
    }

    // ---------------------------------------------------------------------------------------------
    // ID token validation
    // ---------------------------------------------------------------------------------------------

    private def validateToken(
        provider: Discovered,
        idToken: String,
        nonce: String,
        now: Instant
    ): F[Either[KuiError, Identity]] =
      cachedKeys(provider).flatMap {
        case Left(error) => error.asLeft[Identity].pure[F]
        case Right(resolved) =>
          validator.verifySignature(resolved.value, idToken) match {
            case Right(claims) => validator.identityOf(claims, nonce, now).pure[F]
            case Left(error) =>
              resolved match {
                case OidcSingleFlight.Resolution.Cached(cachedSet) =>
                  // Key rotation recovery: if verification failed against a cached JWKS, bypass the cache
                  // once (subject to cooldown) to fetch freshly published keys and retry verification once.
                  forceRefreshKeys(provider).map {
                    case Left(refreshError) => refreshError.asLeft[Identity]
                    case Right(OidcSingleFlight.Resolution.Cached(freshKeys)) if freshKeys eq cachedSet =>
                      error.asLeft[Identity]
                    case Right(fresh) =>
                      validator
                        .verifySignature(fresh.value, idToken)
                        .flatMap(claims => validator.identityOf(claims, nonce, now))
                  }
                case OidcSingleFlight.Resolution.Fresh(_) => error.asLeft[Identity].pure[F]
              }
          }
      }

    private def cachedKeys(
        provider: Discovered
    ): F[Either[KuiError, OidcSingleFlight.Resolution[JWKSet]]] =
      clock.monotonic.flatMap { monoNow =>
        jwks.resolve { (cache, _) =>
          warmJwks(cache, monoNow) match {
            // Warm reads never block on an in-flight refresh.
            case Some(cached) => OidcSingleFlight.Plan.Serve(cached.keySet)
            case None => OidcSingleFlight.Plan.Coalesce()
          }
        }(fetchKeys(provider))(updateJwksCache)
      }

    private def forceRefreshKeys(
        provider: Discovered
    ): F[Either[KuiError, OidcSingleFlight.Resolution[JWKSet]]] =
      clock.monotonic.flatMap { monoNow =>
        jwks.resolve { (cache, hasInFlight) =>
          warmJwks(cache, monoNow) match {
            case Some(cached)
                if !hasInFlight && isForceRefreshCoolingDown(cache.lastForceRefreshAt, monoNow) =>
              OidcSingleFlight.Plan.Serve(cached.keySet)
            case Some(_) =>
              OidcSingleFlight.Plan.Coalesce(onStart = _.copy(lastForceRefreshAt = Some(monoNow)))
            case None =>
              OidcSingleFlight.Plan.Coalesce()
          }
        }(fetchKeys(provider))(updateJwksCache)
      }

    private def updateJwksCache(result: Either[KuiError, JWKSet]): F[JwksCache => JwksCache] =
      result match {
        case Right(fresh) =>
          clock.monotonic.map { fetchedAt => (cache: JwksCache) =>
            cache.copy(cached = Some(CachedJwks(fresh, fetchedAt)))
          }
        case Left(_) =>
          clock.monotonic.attempt.map { nowOpt => (cache: JwksCache) =>
            val retained = nowOpt.toOption.fold(cache.cached)(monoNow =>
              cache.cached.filter(cached => !isExpired(cached.fetchedAt, monoNow))
            )
            cache.copy(cached = retained)
          }
      }

    private def warmJwks(cache: JwksCache, monoNow: FiniteDuration): Option[CachedJwks] =
      cache.cached.filter(cached => !isExpired(cached.fetchedAt, monoNow))

    private def isExpired(fetchedAt: FiniteDuration, monoNow: FiniteDuration): Boolean =
      (monoNow - fetchedAt) >= OidcRelyingParty.JwksCacheTtl

    private def isForceRefreshCoolingDown(
        lastForceRefreshAt: Option[FiniteDuration],
        monoNow: FiniteDuration
    ): Boolean =
      lastForceRefreshAt.exists(at => (monoNow - at) < OidcRelyingParty.JwksForceRefreshCooldown)

    private def fetchKeys(provider: Discovered): F[Either[KuiError, JWKSet]] =
      http
        .get(provider.jwksUri, OidcRelyingParty.MaxJwksResponseBytes, "key set")
        .map(_.flatMap { body =>
          Either
            .catchNonFatal(JWKSet.parse(body))
            .leftMap(_ => malformed("the provider's key set could not be read"))
        })

    private def randomValue: F[String] =
      Sync[F].delay {
        val bytes = new Array[Byte](32)
        random.nextBytes(bytes)
        Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
      }

    private def malformed(what: String): KuiError =
      InfrastructureError.Unreachable(config.label, what)
  }

  /** Classifies a non-2xx OIDC token-endpoint response per RFC 6749 §5.2 without ever reflecting provider
    * response text or `error_description` into the returned [[KuiError]].
    */
  private[infrastructure] def classifyTokenExchangeError(
      providerLabel: String,
      status: StatusCode,
      body: String
  ): KuiError =
    if status == StatusCode.Unauthorized then InfrastructureError.AuthFailed(providerLabel)
    else if status == StatusCode.BadRequest then
      parseOAuthErrorCode(body) match {
        case Some("invalid_grant" | "invalid_request") => Invalid
        case Some("invalid_client" | "unauthorized_client") =>
          InfrastructureError.AuthFailed(providerLabel)
        case _ => InfrastructureError.Upstream(providerLabel, status.code)
      }
    else InfrastructureError.Upstream(providerLabel, status.code)

  private def parseOAuthErrorCode(body: String): Option[String] =
    parser.parse(body).toOption.flatMap(_.hcursor.get[String]("error").toOption)

  /** What every failed ID-token check answers with.
    *
    * One value for a bad signature, a wrong issuer, a wrong audience, an expired token and a mismatched
    * nonce, because telling a caller which of the five failed tells an attacker which part of a forged token
    * to fix — the same reasoning `PrincipalError` applies to the signed principal header.
    */
  val Invalid: KuiError =
    ApplicationError.Unauthenticated("that sign-in could not be verified; start again")

  /** What a token whose provider has not verified the email address used as the username is refused with.
    *
    * Distinct from [[Invalid]] on purpose. Every check that answers `Invalid` has already passed by the time
    * this one runs — the token is genuine, for this client, and for this sign-in — so naming the reason tells
    * nobody which part of a forgery to fix, and it tells the person what to do: verify the address at the
    * provider, or ask for a deployment whose username is a claim they cannot change.
    */
  val UnverifiedEmail: KuiError =
    ApplicationError.Unauthenticated(
      "the identity provider has not verified the email address this deployment uses as your username; " +
        "verify it with the provider and sign in again"
    )

  /** The claim OpenID Connect Core §5.1 names for an email address, and the one whose verification is
    * reported by [[EmailVerifiedClaim]].
    */
  val EmailClaim: String = "email"

  /** OpenID Connect Core §5.1: `true` if the provider took affirmative steps to verify the address. */
  val EmailVerifiedClaim: String = "email_verified"

  /** Whether the operator chose the `email` claim as the username, compared without regard to case. */
  private[infrastructure] def usernameIsEmail(config: OidcConfig): Boolean =
    OidcTokenValidator.usernameIsEmail(config)

  /** Whether `claims` may sign in as far as `email_verified` is concerned.
    *
    * Always, unless the username is the `email` claim. When it is, the token's own `email_verified` decides,
    * read from the raw value rather than with a typed getter (which throws for the wrong shape):
    *
    *   - absent — accepted, as before this check existed. A provider that does not publish the claim cannot
    *     be held to it, and refusing would lock out every deployment built on one;
    *   - JSON `true`, or the string `"true"` some providers emit in its place — accepted;
    *   - anything else — `false`, `"false"`, a number, an array — refused. Only an affirmative answer is a
    *     verification; a value this process cannot read as one is not.
    */
  private[infrastructure] def emailVerificationAllows(config: OidcConfig, claims: JWTClaimsSet): Boolean =
    OidcTokenValidator.emailVerificationAllows(config, claims)

  /** A claim's value when it is a string, and `None` for an absent claim or one of any other shape. Never
    * throws, unlike `JWTClaimsSet.getStringClaim`.
    */
  private[infrastructure] def stringClaim(claims: JWTClaimsSet, name: String): Option[String] =
    OidcTokenValidator.stringClaim(claims, name)

  /** The PKCE code challenge: base64url of the SHA-256 of the verifier, unpadded (RFC 7636 §4.2). */
  def codeChallenge(verifier: String): String =
    Base64.getUrlEncoder.withoutPadding
      .encodeToString(
        MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.UTF_8))
      )

  /** OIDC authorization request parameters owned by KUI that a discovery `authorization_endpoint` must not
    * pre-populate in its own query string.
    */
  private val ReservedAuthorizationParams: Set[String] = Set(
    "redirect_uri",
    "state",
    "nonce",
    "client_id",
    "response_type",
    "scope",
    "code_challenge",
    "code_challenge_method"
  )

  private val MaxLogFieldLength: Int = 512
  private val LogTruncatedSuffix: String = "...(truncated)"

  private[infrastructure] def hasReservedAuthorizationParam(uri: Uri): Boolean =
    uri.querySegments.exists {
      case Uri.QuerySegment.KeyValue(key, _, _, _) =>
        ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
      case Uri.QuerySegment.Value(key, _) =>
        ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
      case Uri.QuerySegment.Plain(raw, _) =>
        raw.split('&').exists { part =>
          val key = part.takeWhile(_ != '=')
          ReservedAuthorizationParams.contains(key.toLowerCase(Locale.ROOT))
        }
    }

  private[infrastructure] def sanitizeLogField(raw: String, maxLength: Int = MaxLogFieldLength): String = {
    val truncated = raw.length > maxLength
    val bounded =
      if !truncated then raw
      else {
        val limit =
          if maxLength > 0 && Character.isHighSurrogate(raw.charAt(maxLength - 1)) then maxLength - 1
          else maxLength
        raw.take(limit)
      }
    val escaped = if bounded.exists(isUnsafeLogChar) then escapeLogField(bounded) else bounded
    if truncated then s"$escaped$LogTruncatedSuffix" else escaped
  }

  private def isUnsafeLogChar(ch: Char): Boolean =
    ch < 0x20 || ch == 0x7f || (ch >= 0x80 && ch <= 0x9f) || ch == '\u2028' || ch == '\u2029'

  private def escapeLogField(value: String): String = {
    val builder = new java.lang.StringBuilder(value.length + 16)
    value.foreach {
      case '\r' => val _ = builder.append("\\r")
      case '\n' => val _ = builder.append("\\n")
      case '\t' => val _ = builder.append("\\t")
      case c if isUnsafeLogChar(c) => val _ = builder.append(f"\\u${c.toInt}%04x")
      case c => val _ = builder.append(c)
    }
    builder.toString
  }

  /** Validates a URL published in an OIDC discovery document before it is cached or handed to a browser or
    * HTTP client.
    */
  private[infrastructure] def validateDiscoveryEndpoint(
      field: String,
      raw: String,
      allowHttp: Boolean,
      allowFragment: Boolean
  ): Either[String, Uri] =
    if raw.trim.isEmpty then Left(s"the discovery document's $field is blank")
    else if raw.exists(ch =>
        Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029' || ch.isWhitespace
      )
    then Left(s"the discovery document's $field contains control or whitespace characters")
    else if !allowFragment && raw.contains('#') then
      Left(s"the discovery document's $field must not contain a fragment")
    else
      for {
        javaUri <- Either
          .catchNonFatal(new URI(raw))
          .leftMap(_ => s"the discovery document's $field is not a valid URL")
        _ <- Either.cond(
          !Option(javaUri.getRawAuthority).exists(_.endsWith(":")) &&
            (javaUri.getPort == -1 || (javaUri.getPort >= 1 && javaUri.getPort <= 65535)),
          (),
          s"the discovery document's $field specifies an invalid port"
        )
        uri <- Uri.parse(raw).leftMap(_ => s"the discovery document's $field is not a valid URL")
        _ <- Either.cond(
          uri.port.forall(port => port >= 1 && port <= 65535),
          (),
          s"the discovery document's $field specifies an invalid port"
        )
        _ <- Either.cond(
          uri.scheme.map(_.toLowerCase(Locale.ROOT)).exists {
            case "https" => true
            case "http" => allowHttp
            case _ => false
          },
          (),
          s"the discovery document's $field uses a disallowed URL scheme"
        )
        _ <- Either.cond(
          uri.authority.exists(auth => auth.host.trim.nonEmpty && auth.userInfo.isEmpty),
          (),
          s"the discovery document's $field must have a non-empty host and no userinfo"
        )
        _ <- Either.cond(
          allowFragment || uri.fragmentSegment.isEmpty,
          (),
          s"the discovery document's $field must not contain a fragment"
        )
      } yield uri
}

/** The port a deployment with no provider configured gets.
  *
  * It exists so that the OIDC use case is built in every deployment rather than in some of them: one code
  * path, and a refusal that says what is missing rather than a `NullPointerException` or an endpoint that is
  * absent from half the deployments' route lists.
  */
object UnconfiguredOidcProvider {

  val NotConfigured: KuiError =
    ApplicationError.Unsupported("signing in with an identity provider, because kui.auth.oidc is not set")

  def apply[F[_]: Sync]: OidcProviderPort[F] = new OidcProviderPort[F] {

    def start(state: String): F[Either[KuiError, (String, PendingLogin)]] =
      Sync[F].pure(NotConfigured.asLeft)

    def complete(code: String, pending: PendingLogin): F[Either[KuiError, Identity]] =
      Sync[F].pure(NotConfigured.asLeft)
  }
}
