package kui.identity.infrastructure

import java.net.URI
import java.nio.charset.StandardCharsets
import java.security.{MessageDigest, SecureRandom}
import java.time.Instant
import java.util.{Base64, Locale}

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.{Async, Clock, Deferred, Outcome, Ref, Resource, Sync}
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.source.ImmutableJWKSet
import com.nimbusds.jose.proc.{JWSVerificationKeySelector, SecurityContext}
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.proc.DefaultJWTProcessor
import io.circe.parser
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.{asStringAlways, basicRequest, Backend}
import sttp.model.{MediaType, Uri}

import kui.config.OidcConfig
import kui.identity.application.{OidcProviderPort, PendingLogin}
import kui.identity.domain.Identity
import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}
import kui.kernel.{Secret, UserName}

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

  final private case class DiscoveryState[F[_]](
      cached: Option[Discovered],
      inFlight: Option[Deferred[F, Either[KuiError, Discovered]]],
      closed: Boolean = false
  )

  sealed private trait DiscoveryStep[F[_]]

  private object DiscoveryStep {
    final case class Closed[F[_]]() extends DiscoveryStep[F]
    final case class Serve[F[_]](cached: Discovered) extends DiscoveryStep[F]
    final case class Await[F[_]](running: Deferred[F, Either[KuiError, Discovered]]) extends DiscoveryStep[F]
    final case class Fetch[F[_]](gate: Deferred[F, Either[KuiError, Discovered]]) extends DiscoveryStep[F]
  }

  final private case class CachedJwks(keySet: JWKSet, fetchedAt: Instant)

  final private case class JwksState[F[_]](
      cached: Option[CachedJwks],
      inFlight: Option[Deferred[F, Either[KuiError, JWKSet]]],
      lastForceRefreshAt: Option[Instant],
      closed: Boolean = false
  )

  sealed private trait JwksStep[F[_]]

  private object JwksStep {
    final case class Closed[F[_]]() extends JwksStep[F]
    final case class Serve[F[_]](keySet: JWKSet) extends JwksStep[F]
    final case class Await[F[_]](running: Deferred[F, Either[KuiError, JWKSet]]) extends JwksStep[F]
    final case class Fetch[F[_]](gate: Deferred[F, Either[KuiError, JWKSet]]) extends JwksStep[F]
  }

  private[infrastructure] def resourceWithClock[F[_]: Async](
      config: OidcConfig,
      backend: Backend[F],
      clock: Clock[F],
      logger: StructuredLogger[F]
  ): Resource[F, OidcProviderPort[F]] =
    for {
      _ <- Resource.eval(warnIfUsernameIsEmail[F](config, logger))
      random <- Resource.eval(Sync[F].delay(new SecureRandom()))
      discovery <- Resource.eval(Ref.of[F, DiscoveryState[F]](DiscoveryState(None, None)))
      jwks <- Resource.eval(Ref.of[F, JwksState[F]](JwksState(None, None, None)))
      supervisor <- Supervisor[F]
      _ <- Resource.onFinalize {
        val closedError =
          InfrastructureError.Unreachable(config.label, "the provider could not be reached")
        discovery
          .modify(current => (current.copy(inFlight = None, closed = true), current.inFlight))
          .flatMap(_.traverse_(_.complete(Left(closedError)).void)) >>
          jwks
            .modify(current => (current.copy(inFlight = None, closed = true), current.inFlight))
            .flatMap(_.traverse_(_.complete(Left(closedError)).void))
      }
    } yield new Impl[F](config, backend, random, discovery, jwks, supervisor, clock, logger)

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
      backend: Backend[F],
      random: SecureRandom,
      discovery: Ref[F, DiscoveryState[F]],
      jwks: Ref[F, JwksState[F]],
      supervisor: Supervisor[F],
      clock: Clock[F],
      logger: StructuredLogger[F]
  ) extends OidcProviderPort[F] {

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
      Async[F].uncancelable { poll =>
        Deferred[F, Either[KuiError, Discovered]].flatMap { candidate =>
          discovery
            .modify[DiscoveryStep[F]] { current =>
              if current.closed then (current, DiscoveryStep.Closed[F]())
              else
                current.cached match {
                  case Some(cached) => (current, DiscoveryStep.Serve[F](cached))
                  case None =>
                    current.inFlight match {
                      case Some(running) => (current, DiscoveryStep.Await[F](running))
                      case None =>
                        (current.copy(inFlight = Some(candidate)), DiscoveryStep.Fetch[F](candidate))
                    }
                }
            }
            .flatMap {
              case DiscoveryStep.Closed() => unreachable.asLeft[Discovered].pure[F]
              case DiscoveryStep.Serve(cached) => cached.asRight[KuiError].pure[F]
              case DiscoveryStep.Await(running) => poll(running.get)
              case DiscoveryStep.Fetch(mine) =>
                startDiscovery(mine) >> poll(mine.get)
            }
        }
      }

    private def startDiscovery(gate: Deferred[F, Either[KuiError, Discovered]]): F[Unit] =
      discovery.get.flatMap { current =>
        if current.closed || !current.inFlight.exists(_ eq gate) then gate.complete(unreachable.asLeft).void
        else
          supervisor
            .supervise(runDiscovery(gate))
            .void
            .handleErrorWith(_ => completeDiscovery(gate, unreachable.asLeft))
      }

    private def runDiscovery(gate: Deferred[F, Either[KuiError, Discovered]]): F[Unit] =
      fetchDiscovery.guaranteeCase {
        case Outcome.Succeeded(result) => result.flatMap(completeDiscovery(gate, _))
        case Outcome.Errored(_) | Outcome.Canceled() => completeDiscovery(gate, unreachable.asLeft)
      }.void

    private def completeDiscovery(
        gate: Deferred[F, Either[KuiError, Discovered]],
        result: Either[KuiError, Discovered]
    ): F[Unit] =
      discovery
        .update { current =>
          if current.closed || !current.inFlight.exists(_ eq gate) then current
          else
            result match {
              case Right(value) => current.copy(cached = Some(value), inFlight = None)
              case Left(_) => current.copy(inFlight = None)
            }
        }
        .guarantee(gate.complete(result).void)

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
          logger
            .warn(Map("configured" -> config.issuer, "discovered" -> document.issuer))(
              "identity: the OIDC discovery document names a different issuer than the one configured"
            )
            .as(malformed("the discovery document names a different issuer than the one configured").asLeft)
        case other => other.pure[F]
      }

    private val allowHttpEndpoints: Boolean =
      Uri.parse(config.issuer).toOption.flatMap(_.scheme).exists(_.equalsIgnoreCase("http"))

    private def parseDiscovery: F[Either[KuiError, Discovered]] =
      get(
        s"${config.issuer.stripSuffix("/")}$DiscoveryPath",
        OidcRelyingParty.MaxDiscoveryResponseBytes,
        "discovery document"
      ).map(_.flatMap { body =>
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
                  _ <- OidcRelyingParty
                    .validateDiscoveryEndpoint(
                      "authorization_endpoint",
                      authorization,
                      allowHttp = allowHttpEndpoints,
                      allowFragment = false
                    )
                    .leftMap(malformed)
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
        .map(_.addParams(parameters*).toString)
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

      Uri.parse(provider.tokenEndpoint) match {
        case Left(_) => malformed("the provider's token endpoint is not a URL").asLeft[String].pure[F]
        case Right(uri) =>
          basicRequest
            .post(uri)
            .body(form)
            .contentType(MediaType.ApplicationXWwwFormUrlencoded)
            .readTimeout(CallTimeout)
            .maxResponseBodyLength(OidcRelyingParty.MaxTokenResponseBytes)
            .response(asStringAlways)
            .send(backend)
            .map { response =>
              if OidcRelyingParty.exceedsLimit(response.body, OidcRelyingParty.MaxTokenResponseBytes) then
                malformed(
                  s"the provider's token response exceeded the ${OidcRelyingParty.MaxTokenResponseBytes}-byte limit"
                ).asLeft[String]
              else if !response.code.isSuccess then
                // The provider's error body is deliberately not read into the answer: it routinely
                // echoes the request, client id included, and this string reaches a browser.
                InfrastructureError
                  .Upstream(config.label, response.code.code)
                  .asLeft[String]
              else
                parser
                  .parse(response.body)
                  .toOption
                  .flatMap(_.hcursor.get[String]("id_token").toOption)
                  .toRight(malformed("the provider's token response carried no id_token"))
            }
            .handleErrorWith {
              case error if OidcRelyingParty.isResponseLimitCause(error) =>
                logger
                  .warn(Map("limit.bytes" -> OidcRelyingParty.MaxTokenResponseBytes.toString))(
                    "identity: the OIDC token response exceeded the configured size limit"
                  )
                  .as(
                    malformed(
                      s"the provider's token response exceeded the ${OidcRelyingParty.MaxTokenResponseBytes}-byte limit"
                    ).asLeft[String]
                  )
              case error =>
                logger
                  .error(error)("identity: the OIDC token exchange failed")
                  .as(unreachable.asLeft[String])
            }
            .timeoutTo(
              CallTimeout,
              logger
                .warn(Map("timeout" -> CallTimeout.toString))(
                  "identity: the OIDC token exchange timed out"
                )
                .as(unreachable.asLeft[String])
            )
      }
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
      keys(provider, now, forceRefresh = false).flatMap {
        case Left(error) => error.asLeft[Identity].pure[F]
        case Right((keySet, fromCache)) =>
          verifySignature(keySet, idToken) match {
            case Right(claims) => identityOf(claims, nonce, now).pure[F]
            case Left(error) if fromCache =>
              // Key rotation recovery: if verification failed against a cached JWKS, bypass the cache once
              // (subject to cooldown) to fetch freshly published keys and retry verification a single time.
              keys(provider, now, forceRefresh = true).map {
                case Left(refreshError) => refreshError.asLeft[Identity]
                case Right((freshKeys, true)) if freshKeys eq keySet => error.asLeft[Identity]
                case Right((freshKeys, _)) =>
                  verifySignature(freshKeys, idToken).flatMap(claims => identityOf(claims, nonce, now))
              }
            case Left(error) => error.asLeft[Identity].pure[F]
          }
      }

    private def keys(
        provider: Discovered,
        now: Instant,
        forceRefresh: Boolean
    ): F[Either[KuiError, (JWKSet, Boolean)]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Either[KuiError, JWKSet]].flatMap { candidate =>
          jwks
            .modify[JwksStep[F]] { current =>
              if current.closed then (current, JwksStep.Closed[F]())
              else {
                val warm = current.cached.filter(cached => !isExpired(cached.fetchedAt, now))
                warm match {
                  case Some(cached) if !forceRefresh =>
                    // Warm reads never block on an in-flight refresh.
                    (current, JwksStep.Serve[F](cached.keySet))
                  case Some(cached) =>
                    current.inFlight match {
                      case Some(running) => (current, JwksStep.Await[F](running))
                      case None if isForceRefreshCoolingDown(current.lastForceRefreshAt, now) =>
                        (current, JwksStep.Serve[F](cached.keySet))
                      case None =>
                        (
                          current.copy(inFlight = Some(candidate), lastForceRefreshAt = Some(now)),
                          JwksStep.Fetch[F](candidate)
                        )
                    }
                  case None =>
                    current.inFlight match {
                      case Some(running) => (current, JwksStep.Await[F](running))
                      case None =>
                        (current.copy(inFlight = Some(candidate)), JwksStep.Fetch[F](candidate))
                    }
                }
              }
            }
            .flatMap {
              case JwksStep.Closed() => unreachable.asLeft[(JWKSet, Boolean)].pure[F]
              case JwksStep.Serve(keySet) => (keySet, true).asRight[KuiError].pure[F]
              case JwksStep.Await(running) => poll(running.get).map(_.map(ks => (ks, false)))
              case JwksStep.Fetch(mine) =>
                startJwksFetch(provider, mine) >> poll(mine.get).map(_.map(ks => (ks, false)))
            }
        }
      }

    private def startJwksFetch(
        provider: Discovered,
        gate: Deferred[F, Either[KuiError, JWKSet]]
    ): F[Unit] =
      jwks.get.flatMap { current =>
        if current.closed || !current.inFlight.exists(_ eq gate) then gate.complete(unreachable.asLeft).void
        else
          supervisor
            .supervise(runJwksFetch(provider, gate))
            .void
            .handleErrorWith(_ => completeJwks(gate, unreachable.asLeft))
      }

    private def runJwksFetch(
        provider: Discovered,
        gate: Deferred[F, Either[KuiError, JWKSet]]
    ): F[Unit] =
      fetchKeys(provider).guaranteeCase {
        case Outcome.Succeeded(result) => result.flatMap(completeJwks(gate, _))
        case Outcome.Errored(_) | Outcome.Canceled() => completeJwks(gate, unreachable.asLeft)
      }.void

    private def completeJwks(
        gate: Deferred[F, Either[KuiError, JWKSet]],
        result: Either[KuiError, JWKSet]
    ): F[Unit] = {
      val updateState = result match {
        case Right(fresh) =>
          clock.realTimeInstant.flatMap { fetchedAt =>
            jwks.update { current =>
              if current.closed || !current.inFlight.exists(_ eq gate) then current
              else current.copy(cached = Some(CachedJwks(fresh, fetchedAt)), inFlight = None)
            }
          }
        case Left(_) =>
          clock.realTimeInstant.attempt.flatMap { nowOpt =>
            jwks.update { current =>
              if current.closed || !current.inFlight.exists(_ eq gate) then current
              else {
                val retained = nowOpt.toOption.fold(current.cached)(now =>
                  current.cached.filter(cached => !isExpired(cached.fetchedAt, now))
                )
                current.copy(cached = retained, inFlight = None)
              }
            }
          }
      }

      updateState.guarantee(gate.complete(result).void)
    }

    private def isExpired(fetchedAt: Instant, now: Instant): Boolean =
      !now.isBefore(fetchedAt.plusMillis(OidcRelyingParty.JwksCacheTtl.toMillis))

    private def isForceRefreshCoolingDown(lastForceRefreshAt: Option[Instant], now: Instant): Boolean =
      lastForceRefreshAt.exists(last =>
        !now.isBefore(last) && now.isBefore(
          last.plusMillis(OidcRelyingParty.JwksForceRefreshCooldown.toMillis)
        )
      )

    private def fetchKeys(provider: Discovered): F[Either[KuiError, JWKSet]] =
      get(provider.jwksUri, OidcRelyingParty.MaxJwksResponseBytes, "key set").map(_.flatMap { body =>
        Either
          .catchNonFatal(JWKSet.parse(body))
          .leftMap(_ => malformed("the provider's key set could not be read"))
      })

    /** Signature check (RS256) against `keySet`; claims and expiry are checked explicitly in [[checkClaims]]
      * using `Clock[F].realTimeInstant` rather than Nimbus's wall-clock default verifier.
      */
    private def verifySignature(
        keySet: JWKSet,
        idToken: String
    ): Either[KuiError, JWTClaimsSet] =
      Either
        .catchNonFatal {
          val processor = new DefaultJWTProcessor[SecurityContext]()
          processor.setJWSKeySelector(
            new JWSVerificationKeySelector[SecurityContext](
              // RS256 is what essentially every provider signs with; a provider that signs with something
              // else is refused rather than trusted, because an algorithm this process did not expect is
              // the shape of the classic "alg: none" family of attacks.
              JWSAlgorithm.RS256,
              new ImmutableJWKSet[SecurityContext](keySet)
            )
          )
          processor.setJWTClaimsSetVerifier((_, _) => ())
          // Nimbus's `SecurityContext` is its hook for callers that select keys per request; this process
          // selects one fixed key set, so there is nothing to pass and the library's own documented value
          // for "no context" is `null`. There is no Option-shaped overload to use instead.
          // scalafix:off DisableSyntax.null
          processor.process(idToken, null)
          // scalafix:on DisableSyntax.null
        }
        .leftMap(_ => OidcRelyingParty.Invalid)

    /** [[checkClaims]], with nothing allowed to escape as a raised error.
      *
      * Every claim is read from its raw value, so nothing below is expected to throw; this is the net under
      * that expectation rather than a substitute for it. A nimbus getter that throws for a shape it did not
      * expect would otherwise become a raised `F` error: no `Left`, so no refused-sign-in audit record, the
      * single-use `state` already redeemed, and a 500 in the browser. A token this process cannot read is a
      * token it could not verify, and it is answered exactly as one.
      */
    private def identityOf(
        claims: JWTClaimsSet,
        nonce: String,
        now: Instant
    ): Either[KuiError, Identity] =
      Either.catchNonFatal(checkClaims(claims, nonce, now)).leftMap(_ => OidcRelyingParty.Invalid).flatten

    /** Issuer, audience, expiry, not-before, nonce, `email_verified`, username and groups — all checked
      * against `now`.
      *
      * The nonce and the username are read from the raw claim value rather than with `getStringClaim`, which
      * throws `ParseException` for anything but a string: a numeric `preferred_username`, or the array a
      * multi-valued mapper emits, would otherwise escape as an exception (see [[identityOf]]). A nonce that
      * is not a string cannot equal the one this process sent, so it is [[OidcRelyingParty.Invalid]]; a
      * username claim that is not a string is not a valid username, and is refused saying so.
      */
    private def checkClaims(
        claims: JWTClaimsSet,
        nonce: String,
        now: Instant
    ): Either[KuiError, Identity] = {
      val audiences = Option(claims.getAudience).map(_.toArray.toList.map(String.valueOf)).getOrElse(Nil)
      val expiry = Option(claims.getExpirationTime).map(_.toInstant)
      val notBefore = Option(claims.getNotBeforeTime).map(_.toInstant)
      val presentedNonce = OidcRelyingParty.stringClaim(claims, "nonce")

      // The configured issuer, not the discovered one: discovery is trusted only once it has agreed with it.
      if Option(claims.getIssuer).forall(_ != config.issuer) then OidcRelyingParty.Invalid.asLeft
      else if !audiences.contains(config.clientId) then OidcRelyingParty.Invalid.asLeft
      else if expiry.forall(_.isBefore(now)) then OidcRelyingParty.Invalid.asLeft
      else if notBefore.exists(_.isAfter(now)) then OidcRelyingParty.Invalid.asLeft
      else if !presentedNonce.contains(nonce) then OidcRelyingParty.Invalid.asLeft
      else if !OidcRelyingParty.emailVerificationAllows(config, claims) then
        OidcRelyingParty.UnverifiedEmail.asLeft
      else usernameOf(claims).flatMap(name => groupsOf(claims).map(groups => Identity(name, groups)))
    }

    /** The configured username claim as a `UserName`, or the refusal that names the claim to fix. */
    private def usernameOf(claims: JWTClaimsSet): Either[KuiError, UserName] = {
      val claim = config.usernameClaim
      val absent: KuiError =
        ApplicationError.Unauthenticated(
          s"the provider's token carries no '$claim' claim to use as a username"
        )
      val invalid: KuiError =
        ApplicationError.Unauthenticated(s"the provider's '$claim' claim is not a valid username")

      Option(claims.getClaim(claim)) match {
        case None => absent.asLeft
        case Some(raw: String) =>
          Some(raw.trim)
            .filter(_.nonEmpty)
            .toRight(absent)
            .flatMap(trimmed => UserName.from(trimmed).leftMap(_ => invalid))
        case Some(_) => invalid.asLeft
      }
    }

    /** The groups claim, decoded from the raw claim value rather than through nimbus's typed getters, which
      * throw on every shape but the one each of them expects.
      *
      * Three shapes are accepted, the ones providers actually emit: a JSON array of strings, a single string,
      * and a comma-separated string. An absent claim and an empty array both yield no groups, which is a
      * deployment whose roles name users rather than groups — not an error. Anything else — a number, an
      * object, an array holding something other than strings — refuses the sign-in with a message naming the
      * claim, because guessing at the groups of a token we cannot read is guessing at somebody's permissions.
      */
    private def groupsOf(claims: JWTClaimsSet): Either[KuiError, Set[String]] =
      config.groupsClaim.fold(Set.empty[String].asRight[KuiError]) { claim =>
        val refused: KuiError = ApplicationError.Unauthenticated(
          s"the provider's '$claim' claim is neither a list of group names nor a comma-separated string"
        )

        val names: Either[KuiError, List[String]] = Option(claims.getClaim(claim)) match {
          case None => Nil.asRight
          case Some(single: String) => single.split(',').toList.asRight
          case Some(listed: java.util.List[?]) =>
            listed.asScala.toList.traverse {
              case name: String => name.asRight[KuiError]
              case _ => refused.asLeft[String]
            }
          case Some(_) => refused.asLeft
        }

        names.map(_.map(_.trim).filter(_.nonEmpty).toSet)
      }

    // ---------------------------------------------------------------------------------------------

    private def get(url: String, maxBytes: Long, what: String): F[Either[KuiError, String]] =
      Uri.parse(url) match {
        case Left(_) =>
          malformed("the provider published an address KUI cannot parse").asLeft[String].pure[F]
        case Right(uri) =>
          basicRequest
            .get(uri)
            .readTimeout(CallTimeout)
            .maxResponseBodyLength(maxBytes)
            .response(asStringAlways)
            .send(backend)
            .map { response =>
              if OidcRelyingParty.exceedsLimit(response.body, maxBytes) then
                malformed(s"the provider's $what exceeded the $maxBytes-byte limit").asLeft[String]
              else if !response.code.isSuccess then
                InfrastructureError.Upstream(config.label, response.code.code).asLeft[String]
              else response.body.asRight[KuiError]
            }
            .handleErrorWith {
              case error if OidcRelyingParty.isResponseLimitCause(error) =>
                logger
                  .warn(Map("limit.bytes" -> maxBytes.toString))(
                    s"identity: the OIDC $what exceeded the configured size limit"
                  )
                  .as(malformed(s"the provider's $what exceeded the $maxBytes-byte limit").asLeft[String])
              case error =>
                logger
                  .error(error)(s"identity: $url could not be read")
                  .as(unreachable.asLeft[String])
            }
            .timeoutTo(
              CallTimeout,
              logger
                .warn(Map("timeout" -> CallTimeout.toString))(
                  s"identity: reading the OIDC $what timed out"
                )
                .as(unreachable.asLeft[String])
            )
      }

    private def randomValue: F[String] =
      Sync[F].delay {
        val bytes = new Array[Byte](32)
        random.nextBytes(bytes)
        Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
      }

    private def malformed(what: String): KuiError =
      InfrastructureError.Unreachable(config.label, what)

    private def unreachable: KuiError =
      InfrastructureError.Unreachable(config.label, "the provider could not be reached")
  }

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
    config.usernameClaim.trim.toLowerCase(Locale.ROOT) == EmailClaim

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
    !usernameIsEmail(config) || (Option(claims.getClaim(EmailVerifiedClaim)) match {
      case None => true
      case Some(flag: java.lang.Boolean) => flag.booleanValue
      case Some(flag: String) => flag.trim.equalsIgnoreCase("true")
      case Some(_) => false
    })

  /** A claim's value when it is a string, and `None` for an absent claim or one of any other shape. Never
    * throws, unlike `JWTClaimsSet.getStringClaim`.
    */
  private[infrastructure] def stringClaim(claims: JWTClaimsSet, name: String): Option[String] =
    Option(claims.getClaim(name)).collect { case value: String => value }

  /** The PKCE code challenge: base64url of the SHA-256 of the verifier, unpadded (RFC 7636 §4.2). */
  def codeChallenge(verifier: String): String =
    Base64.getUrlEncoder.withoutPadding
      .encodeToString(
        MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.UTF_8))
      )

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
    else if raw.exists(ch => ch <= 0x1f || ch == 0x7f || ch.isWhitespace) then
      Left(s"the discovery document's $field contains control or whitespace characters")
    else if !allowFragment && raw.contains('#') then
      Left(s"the discovery document's $field must not contain a fragment")
    else
      for {
        _ <- Either
          .catchNonFatal(new URI(raw))
          .leftMap(_ => s"the discovery document's $field is not a valid URL")
        uri <- Uri.parse(raw).leftMap(_ => s"the discovery document's $field is not a valid URL")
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

  private def exceedsLimit(body: String, maxBytes: Long): Boolean =
    if body.length.toLong > maxBytes then true
    else if body.length.toLong * 3L <= maxBytes then false
    else body.getBytes(StandardCharsets.UTF_8).length.toLong > maxBytes

  private def isResponseLimitCause(error: Throwable): Boolean = {
    @tailrec
    def loop(current: Throwable, remaining: Int): Boolean =
      current match {
        case _: StreamMaxLengthExceededException => true
        case _ if remaining <= 0 => false
        case _ =>
          Option(current.getCause) match {
            case Some(cause) if cause ne current => loop(cause, remaining - 1)
            case _ => false
          }
      }

    loop(error, 16)
  }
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
