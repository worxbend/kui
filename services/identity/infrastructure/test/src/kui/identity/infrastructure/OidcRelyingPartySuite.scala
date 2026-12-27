package kui.identity.infrastructure

import java.net.SocketTimeoutException
import java.net.http.HttpTimeoutException
import java.time.Instant
import java.util.Date
import java.util.concurrent.TimeoutException

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.{Clock, Fiber, Resource}
import cats.effect.std.Supervisor
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO}
import cats.syntax.all.*
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jose.jwk.{JWKSet, RSAKey}
import com.nimbusds.jose.{JWSAlgorithm, JWSHeader}
import com.nimbusds.jwt.{JWTClaimsSet, SignedJWT}
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.client4.{Backend, SttpClientException}
import sttp.model.StatusCode

import kui.config.OidcConfig
import kui.identity.application.{OidcProviderPort, PendingLogin}
import kui.kernel.Secret
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The OpenID Connect relying party, against a provider this suite plays the part of.
  *
  * ==What is being pinned==
  *
  * Every one of the five checks on an ID token, individually. A token that is correctly signed by the right
  * provider but issued for somebody else's client is not a login here; nor is one that is expired, one whose
  * nonce belongs to another sign-in, or one signed by a key the provider does not publish. Each of those is a
  * real, documented way that relying parties have been broken, and each of them is one line to get wrong.
  *
  * The signing key is generated per run and the provider is a stub backend, so nothing here reaches the
  * network and nothing depends on a secret checked into the repository.
  */
final class OidcRelyingPartySuite extends KuiIOSuite {

  private val issuer: String = "https://accounts.example.com"

  private val config: OidcConfig =
    OidcConfig(
      issuer = issuer,
      clientId = "kui",
      clientSecret = Secret("s3cret"),
      redirectUri = "http://localhost:8080/api/v1/auth/oidc/callback",
      scopes = List("openid", "profile", "email"),
      usernameClaim = "email",
      groupsClaim = Some("groups"),
      label = "Example"
    )

  private val key: RSAKey =
    new RSAKeyGenerator(2048).keyID("test-key").generate()

  /** Another provider's key, for the case where the signature is valid but not by anybody we trust. */
  private val otherKey: RSAKey = new RSAKeyGenerator(2048).keyID("test-key").generate()

  private val discovery: String = discoveryNaming(issuer)

  /** A discovery document whose `issuer` is `named`, with endpoints on the configured provider's hosts. */
  private def discoveryNaming(named: String): String =
    s"""{
       |  "issuer": "$named",
       |  "authorization_endpoint": "$issuer/authorize",
       |  "token_endpoint": "$issuer/token",
       |  "jwks_uri": "https://keys.example.com/jwks"
       |}""".stripMargin

  private val jwks: String = new JWKSet(key.toPublicJWK).toString

  private def idToken(
      signingKey: RSAKey = key,
      audience: String = "kui",
      audiences: Option[List[String]] = None,
      tokenIssuer: String = issuer,
      nonce: String = "the-nonce",
      expiresAt: Instant = Instant.now().plusSeconds(300),
      subject: String = "ada@example.com",
      groups: Option[AnyRef] = Some(java.util.List.of("platform", "oncall")),
      emailVerified: Option[AnyRef] = Some(java.lang.Boolean.TRUE),
      extraClaims: Map[String, AnyRef] = Map.empty
  ): String = {
    val base = new JWTClaimsSet.Builder()
      .issuer(tokenIssuer)
      .audience(audiences.getOrElse(List(audience)).asJava)
      .subject(subject)
      .claim("email", subject)
      .claim("nonce", nonce)
      .expirationTime(Date.from(expiresAt))
    val builder = emailVerified.fold(base)(base.claim("email_verified", _))
    // Applied last, so a case can replace `email` or `nonce` with a value of another shape.
    val withExtras = extraClaims.foldLeft(groups.fold(builder)(builder.claim("groups", _))) { (claims, entry) =>
      claims.claim(entry._1, entry._2)
    }
    val claims = withExtras.build()

    val jwt =
      new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(signingKey.getKeyID).build(), claims)
    jwt.sign(new RSASSASigner(signingKey))
    jwt.serialize
  }

  /** A provider that answers discovery, the token exchange and the key set. */
  private def provider(token: String, document: String = discovery): Backend[IO] =
    BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(document)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"$token","token_type":"Bearer"}""")
      .whenRequestMatches(_.uri.toString.contains("jwks"))
      .thenRespondAdjust(jwks)

  /** The relying party as the composition root holds it: a resource, released when the case is done. */
  private def party(
      backend: Backend[IO],
      configured: OidcConfig = config
  ): Resource[IO, OidcProviderPort[IO]] =
    Resource
      .eval(FakeStructuredLogger[IO])
      .flatMap(logger => OidcRelyingParty.resource[IO](configured, backend, logger))

  private val pending: PendingLogin = PendingLogin("the-nonce", Secret("the-verifier"))

  // -----------------------------------------------------------------------------------------------

  test("the authorization URL carries everything the provider needs, and the PKCE challenge is a hash") {
    party(provider(idToken())).use(_.start("the-state")).map {
      case Left(error) => fail(error.message)
      case Right((url, waiting)) =>
        assert(url.startsWith(s"$issuer/authorize?"), url)
        assert(url.contains("response_type=code"), url)
        assert(url.contains("client_id=kui"), url)
        assert(url.contains("state=the-state"), url)
        assert(url.contains("code_challenge_method=S256"), url)
        assert(url.contains("scope=openid+profile+email"), url)

        // The verifier stays here; only its hash was sent. That is the whole of PKCE.
        assert(!url.contains(waiting.codeVerifier.value), "the PKCE verifier was sent to the provider")
        assert(
          url.contains(s"code_challenge=${OidcRelyingParty.codeChallenge(waiting.codeVerifier.value)}"),
          url
        )
        // And the nonce that has to come back inside the token.
        assert(url.contains(s"nonce=${waiting.nonce}"), url)
    }
  }

  test("a good token becomes an identity, with the username claim and the groups claim the operator named") {
    party(provider(idToken())).use(_.complete("the-code", pending)).map {
      case Left(error) => fail(error.message)
      case Right(identity) =>
        assertEquals(identity.name.value, "ada@example.com")
        assertEquals(identity.groups, Set("platform", "oncall"))
    }
  }

  test("a token signed by a key the provider does not publish is refused") {
    party(provider(idToken(signingKey = otherKey))).use(_.complete("the-code", pending)).map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
    }
  }

  test("a token for another client is refused, however correctly it is signed") {
    party(provider(idToken(audience = "somebody-else"))).use(_.complete("the-code", pending)).map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
    }
  }

  test("a token from another issuer is refused") {
    party(provider(idToken(tokenIssuer = "https://evil.example.com")))
      .use(_.complete("the-code", pending))
      .map(result => assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated)))
  }

  test("an expired token is refused") {
    party(provider(idToken(expiresAt = Instant.now().minusSeconds(60))))
      .use(_.complete("the-code", pending))
      .map(result => assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated)))
  }

  test("a token carrying somebody else's nonce is refused, which is what stops a replay") {
    party(provider(idToken(nonce = "another-sign-in")))
      .use(_.complete("the-code", pending))
      .map(result => assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated)))
  }

  test("every refusal says the same thing, so nothing tells an attacker which check failed") {
    for {
      badKey <- party(provider(idToken(signingKey = otherKey))).use(_.complete("c", pending))
      badAudience <- party(provider(idToken(audience = "somebody-else"))).use(_.complete("c", pending))
      badNonce <- party(provider(idToken(nonce = "another"))).use(_.complete("c", pending))
    } yield {
      val messages = List(badKey, badAudience, badNonce).map(_.left.toOption.map(_.message))
      assertEquals(messages.distinct.size, 1, messages.toString)
    }
  }

  test("a token with no username claim is refused with a message naming the claim to configure") {
    val nameless = party(provider(idToken(subject = "")))

    nameless.use(_.complete("the-code", pending)).map { result =>
      assert(result.left.toOption.exists(_.message.contains("email")), result.toString)
    }
  }

  test("a provider that is down is an upstream failure, not a refused login") {
    val down = BackendStub[IO](summon).whenAnyRequest.thenRespondServerError()

    party(down).use(_.complete("the-code", pending)).map { result =>
      // `KUI-UPSTREAM-*` rather than `KUI-UNAUTHENTICATED`: the person's credentials were never the
      // problem, and telling them to try their password again would be wrong advice.
      assert(
        result.left.toOption.exists(_.code != ErrorCode.Unauthenticated),
        result.toString
      )
    }
  }

  test("the provider's error body is never echoed, because it routinely repeats the request") {
    val refusing = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondAdjust(
        """{"error":"invalid_client","error_description":"client kui secret s3cret is wrong"}""",
        StatusCode.BadRequest
      )

    party(refusing).use(_.complete("the-code", pending)).map { result =>
      val message = result.left.toOption.map(_.message).getOrElse("")
      assert(!message.contains("s3cret"), message)
      assert(!message.contains("invalid_client"), message)
    }
  }

  test("a deployment with no provider configured says so rather than failing obscurely") {
    UnconfiguredOidcProvider[IO].start("state").map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported))
      assert(result.left.toOption.exists(_.message.contains("kui.auth.oidc")), result.toString)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // W11-A1's four
  // -----------------------------------------------------------------------------------------------

  test("the callback half refuses too, so an unconfigured deployment cannot be signed in to") {
    // W11-A1: only `start` was asserted. Replacing `UnconfiguredOidcProvider.complete`'s refusal with a
    // `Right(Identity(...))` left `services.identity.__.test` green — and `complete` is the half that
    // hands somebody a principal. The object exists so that the OIDC use case is built in *every*
    // deployment rather than in some of them, which means its fail-open half is reachable in all of them.
    UnconfiguredOidcProvider[IO].complete("a-code", pending).map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unsupported), result.toString)
      assert(result.left.toOption.exists(_.message.contains("kui.auth.oidc")), result.toString)
    }
  }

  test("a token with no expiry at all is refused, which nimbus does not do for us") {
    // W11-A1: "an expired token is refused" above stays green when `checkClaims`'s expiry branch is
    // disabled, because the JWT processor rejects a *past* `exp` itself. What only this file's own check
    // refuses is a token that carries **no** `exp` — a token that never stops being a login. Measured:
    // `expiry.forall(_.isBefore(now)) && false` left all twelve cases here green.
    party(provider(tokenWithoutExpiry)).use(_.complete("the-code", pending)).map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated), result.toString)
    }
  }

  test("the PKCE challenge is SHA-256, pinned to RFC 7636's own vector rather than to our own function") {
    // W11-A1: the authorization-URL case above asserts
    // `url.contains(s"code_challenge=${OidcRelyingParty.codeChallenge(verifier)}")` — the product compared
    // against itself. Replacing the digest with the verifier's plain bytes kept it green, which is PKCE
    // downgraded to `plain` while the request still says `S256`: an intercepted authorization code becomes
    // exchangeable again. The vector is RFC 7636 Appendix B, so nothing here can drift with the code.
    assertEquals(
      OidcRelyingParty.codeChallenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
      "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    )
  }

  test("a failed discovery is not remembered, so the next sign-in tries the provider again") {
    // W11-A1: caching a placeholder on the failure path left every case here green. The scaladoc states
    // the rule — "a provider that was unreachable during the first sign-in of the morning must not be
    // unreachable for the rest of the day because this process remembered a `None`" — and a poisoned cache
    // is indistinguishable, from the outside, from a provider that is still down.
    for {
      failFirst <- IO.ref(true)
      backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondF(
          failFirst.getAndSet(false).map {
            case true => ResponseStub.adjust("gateway timeout", StatusCode.GatewayTimeout)
            case false => ResponseStub.adjust(discovery)
          }
        )
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondAdjust(jwks)
      attempts <- party(backend).use(relyingParty =>
        (relyingParty.complete("the-code", pending), relyingParty.complete("the-code", pending)).tupled
      )
    } yield {
      val first = attempts._1
      val second = attempts._2

      // The provider's own status, not a refused login: the person's credentials were never consulted.
      assertEquals(first, Left(InfrastructureError.Upstream(config.label, StatusCode.GatewayTimeout.code)))
      assertEquals(
        second.toOption.map(_.name.value),
        Some("ada@example.com"),
        s"discovery was still broken on the second attempt: $second"
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Q02: the discovery document is bound to the configured issuer
  // -----------------------------------------------------------------------------------------------

  /** What a discovery document naming any issuer but the configured one is refused with: the provider is
    * treated as unreachable, never as a refused login, and the message names no URL from the document.
    */
  private val foreignIssuer: InfrastructureError.Unreachable =
    InfrastructureError.Unreachable(
      config.label,
      "the discovery document names a different issuer than the one configured"
    )

  /** Signs in against a provider whose discovery document names `discovered` and whose token says `iss`. */
  private def signInWhereDiscoveryNames(discovered: String, iss: String, configured: OidcConfig = config) =
    party(provider(idToken(tokenIssuer = iss), discoveryNaming(discovered)), configured)
      .use(_.complete("the-code", pending))

  test("a discovery document naming another issuer is refused, even with a token that issuer signed") {
    // Q02: the token's `iss` used to be compared with whatever discovery returned, so a substituted
    // document for `evil` plus a token from `evil` signed by the keys that document published was a login.
    signInWhereDiscoveryNames("https://evil.example.com", "https://evil.example.com").map { result =>
      assertEquals(result, Left(foreignIssuer), s"a foreign issuer's discovery document was trusted: $result")
    }
  }

  test("a discovery document naming another issuer refuses the authorization request too") {
    party(provider(idToken(), discoveryNaming("https://evil.example.com"))).use(_.start("s")).map { result =>
      assertEquals(
        result,
        Left(foreignIssuer),
        s"an authorization URL was built from a foreign document: $result"
      )
    }
  }

  test("a trailing-slash difference between discovery and configuration is a mismatch, not an alias") {
    // OpenID Connect Discovery 1.0 §4.3 compares the two as strings; both directions are refused.
    for {
      slashDiscovered <- signInWhereDiscoveryNames(s"$issuer/", s"$issuer/")
      slashConfigured <- signInWhereDiscoveryNames(issuer, issuer, config.copy(issuer = s"$issuer/"))
    } yield {
      assertEquals(
        slashDiscovered,
        Left(foreignIssuer),
        s"'$issuer/' was accepted for configured '$issuer': $slashDiscovered"
      )
      assertEquals(
        slashConfigured,
        Left(foreignIssuer),
        s"'$issuer' was accepted for configured '$issuer/': $slashConfigured"
      )
    }
  }

  test("an issuer that matches exactly still signs in, trailing slash and all") {
    signInWhereDiscoveryNames(s"$issuer/", s"$issuer/", config.copy(issuer = s"$issuer/")).map { result =>
      assertEquals(result.toOption.map(_.name.value), Some("ada@example.com"), result.toString)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Q03: every documented shape of the groups claim, and a typed refusal for the rest
  // -----------------------------------------------------------------------------------------------

  private def groupsFrom(groups: Option[AnyRef]) =
    party(provider(idToken(groups = groups))).use(_.complete("the-code", pending))

  test("a groups claim that is a single string is one group") {
    groupsFrom(Some("platform")).map(result =>
      assertEquals(result.map(_.groups), Right(Set("platform")), result.toString)
    )
  }

  test("a groups claim that is a comma-separated string is split and trimmed") {
    groupsFrom(Some("platform, oncall ,")).map(result =>
      assertEquals(result.map(_.groups), Right(Set("platform", "oncall")), result.toString)
    )
  }

  test("an empty groups array, and an absent groups claim, are no groups rather than an error") {
    for {
      empty <- groupsFrom(Some(java.util.List.of()))
      absent <- groupsFrom(None)
    } yield {
      assertEquals(empty.map(_.groups), Right(Set.empty[String]), empty.toString)
      assertEquals(absent.map(_.groups), Right(Set.empty[String]), absent.toString)
    }
  }

  test("a groups claim of any other shape is a typed refusal naming the claim, never an exception") {
    val malformed: List[AnyRef] = List(
      Integer.valueOf(42),
      java.lang.Boolean.TRUE,
      java.util.Map.of("platform", "oncall"),
      java.util.List.of("platform", Integer.valueOf(7))
    )

    malformed
      .traverse(shape => groupsFrom(Some(shape)).attempt.map(shape -> _))
      .map(_.foreach { case (shape, outcome) =>
        outcome match {
          case Left(thrown) => fail(s"groups $shape escaped as an exception: $thrown")
          case Right(result) =>
            assertEquals(
              result.left.toOption.map(_.code),
              Some(ErrorCode.Unauthenticated),
              s"$shape: $result"
            )
            assert(result.left.toOption.exists(_.message.contains("'groups'")), s"$shape: $result")
        }
      })
  }

  /** An ID token that is correct in every way except that it never expires. */
  private def tokenWithoutExpiry: String = {
    val claims = new JWTClaimsSet.Builder()
      .issuer(issuer)
      .audience("kui")
      .subject("ada@example.com")
      .claim("email", "ada@example.com")
      .claim("nonce", "the-nonce")
      .build()

    val jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.getKeyID).build(), claims)
    jwt.sign(new RSASSASigner(key))
    jwt.serialize
  }

  private def fakeClock(ref: cats.effect.Ref[IO, Instant]): cats.effect.kernel.Clock[IO] =
    new cats.effect.kernel.Clock[IO] {
      def applicative: cats.Applicative[IO] = cats.Applicative[IO]
      def monotonic: IO[scala.concurrent.duration.FiniteDuration] =
        ref.get.map(now =>
          scala.concurrent.duration
            .FiniteDuration(now.toEpochMilli, java.util.concurrent.TimeUnit.MILLISECONDS)
        )
      def realTime: IO[scala.concurrent.duration.FiniteDuration] = monotonic
    }

  test("username claim is trimmed and validated via UserName.from, rejecting overlong values") {
    val overlong = "a" * 256
    for {
      trimmed <- party(provider(idToken(subject = "  ada@example.com  ")))
        .use(_.complete("the-code", pending))
      tooLong <- party(provider(idToken(subject = overlong))).use(_.complete("the-code", pending))
    } yield {
      assertEquals(trimmed.map(_.name.value), Right("ada@example.com"))
      assertEquals(tooLong.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
      assert(tooLong.left.toOption.exists(_.message.contains("email")), tooLong.toString)
    }
  }

  test("JWKS is cached within TTL, refreshes after TTL expiry, and checks token expiry via Clock[F]") {
    val t0 = Instant.parse("2026-09-10T10:00:00Z")
    val rotatedKey = new RSAKeyGenerator(2048).keyID("rotated-key").generate()
    val rotatedJwks = new JWKSet(rotatedKey.toPublicJWK).toString

    for {
      clockRef <- IO.ref(t0)
      jwksFetches <- IO.ref(0)
      currentJwks <- IO.ref(jwks)
      currentToken <- IO.ref(idToken(expiresAt = t0.plusSeconds(3600)))
      backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondF(
          currentToken.get.map(tok => ResponseStub.adjust(s"""{"access_token":"opaque","id_token":"$tok"}"""))
        )
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondF(
          jwksFetches.update(_ + 1) *> currentJwks.get.map(body => ResponseStub.adjust(body))
        )
      logger <- FakeStructuredLogger[IO]
      result <- OidcRelyingParty
        .resourceWithClock[IO](config, backend, fakeClock(clockRef), logger)
        .use { relyingParty =>
          for {
            // First login fetches JWKS once.
            first <- relyingParty.complete("code-1", pending)
            afterFirst <- jwksFetches.get

            // Second login within 15m TTL reuses cached JWKS (no extra HTTP GET).
            _ <- clockRef.set(t0.plusSeconds(60))
            second <- relyingParty.complete("code-2", pending)
            afterSecond <- jwksFetches.get

            // Key rotation while cache is warm triggers a single cache-bypass refresh and succeeds.
            _ <- currentJwks.set(rotatedJwks)
            _ <- currentToken.set(idToken(signingKey = rotatedKey, expiresAt = t0.plusSeconds(3600)))
            rotated <- relyingParty.complete("code-3", pending)
            afterRotation <- jwksFetches.get

            // Advancing Clock past 15m TTL refreshes JWKS automatically.
            _ <- clockRef.set(t0.plusSeconds(16 * 60))
            afterTtlLogin <- relyingParty.complete("code-4", pending)
            afterTtl <- jwksFetches.get

            // Advancing Clock past token expiry refuses the token using Clock[F], not wall clock.
            _ <- clockRef.set(t0.plusSeconds(4000))
            expired <- relyingParty.complete("code-5", pending)
          } yield (
            first,
            afterFirst,
            second,
            afterSecond,
            rotated,
            afterRotation,
            afterTtlLogin,
            afterTtl,
            expired
          )
        }
    } yield {
      assertEquals(result._1.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._2, 1)
      assertEquals(result._3.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._4, 1)
      assertEquals(result._5.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._6, 2)
      assertEquals(result._7.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._8, 3)
      assertEquals(result._9.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated))
    }
  }

  test("all three outbound OIDC requests attach maxResponseBodyLength ceilings") {
    for {
      seen <- IO.ref(List.empty[(String, Option[Long])])
      backend = BackendStub[IO](summon).whenAnyRequest.thenRespondF { request =>
        val uri = request.uri.toString
        val body =
          if uri.contains("openid-configuration") then discovery
          else if uri.endsWith("/token") then s"""{"access_token":"opaque","id_token":"${idToken()}"}"""
          else jwks
        seen
          .update(_ :+ (uri -> request.options.maxResponseBodyLength))
          .as(ResponseStub.adjust(body): sttp.client4.Response[StubBody])
      }
      outcome <- party(backend).use(_.complete("the-code", pending))
      recorded <- seen.get
    } yield {
      assertEquals(outcome.map(_.name.value), Right("ada@example.com"))
      assertEquals(
        recorded.map(_._2),
        List(
          Some(OidcRelyingParty.MaxDiscoveryResponseBytes),
          Some(OidcRelyingParty.MaxTokenResponseBytes),
          Some(OidcRelyingParty.MaxJwksResponseBytes)
        )
      )
    }
  }

  test("discovery, token-exchange, and JWKS requests explicitly disable HTTP redirects") {
    for {
      seen <- IO.ref(List.empty[(String, Boolean)])
      backend = BackendStub[IO](summon).whenAnyRequest.thenRespondF { request =>
        val uri = request.uri.toString
        val body =
          if uri.contains("openid-configuration") then discovery
          else if uri.endsWith("/token") then s"""{"access_token":"opaque","id_token":"${idToken()}"}"""
          else jwks
        seen
          .update(_ :+ (uri -> request.options.followRedirects))
          .as(ResponseStub.adjust(body): sttp.client4.Response[StubBody])
      }
      outcome <- party(backend).use(_.complete("the-code", pending))
      recorded <- seen.get
    } yield {
      assertEquals(outcome.map(_.name.value), Right("ada@example.com"))
      assertEquals(recorded.size, 3)
      assert(
        recorded.forall { case (_, followRedirects) => !followRedirects },
        s"expected followRedirects=false on all outbound OIDC requests, got $recorded"
      )
    }
  }

  test("oversized discovery responses (ASCII and multi-byte UTF-8) are rejected and not cached") {
    val oversizedAscii = "x" * (OidcRelyingParty.MaxDiscoveryResponseBytes.toInt + 1)
    // 90,000 3-byte UTF-8 chars = 270,000 bytes > 256 KiB even though String.length < 256 KiB.
    val oversizedUtf8 = "\u20ac" * 90_000

    for {
      attempt <- IO.ref(0)
      backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondF(
          attempt.getAndUpdate(_ + 1).map {
            case 0 => ResponseStub.adjust(oversizedAscii)
            case 1 => ResponseStub.adjust(oversizedUtf8)
            case _ => ResponseStub.adjust(discovery)
          }
        )
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondAdjust(jwks)
      attempts <- party(backend).use(relyingParty =>
        (
          relyingParty.start("s1"),
          relyingParty.start("s2"),
          relyingParty.complete("the-code", pending)
        ).tupled
      )
    } yield {
      val first = attempts._1
      val second = attempts._2
      val third = attempts._3

      List(first, second).foreach {
        case Left(InfrastructureError.Unreachable(_, message)) =>
          assert(message.contains("discovery document"), message)
          assert(message.contains("limit"), message)
          assert(!message.contains("xxxxx"), message)
        case other => fail(s"expected size-limit Unreachable failure, got $other")
      }
      assertEquals(third.map(_.name.value), Right("ada@example.com"))
    }
  }

  test("oversized JWKS and token responses are rejected without leaking bodies") {
    val oversizedToken = "secret-canary-" + ("x" * OidcRelyingParty.MaxTokenResponseBytes.toInt)
    val oversizedJwks = "jwks-canary-" + ("x" * OidcRelyingParty.MaxJwksResponseBytes.toInt)

    val badTokenBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondAdjust(oversizedToken)

    val badJwksBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
      .whenRequestMatches(_.uri.toString.contains("jwks"))
      .thenRespondAdjust(oversizedJwks)

    for {
      tokenResult <- party(badTokenBackend).use(_.complete("the-code", pending))
      jwksResult <- party(badJwksBackend).use(_.complete("the-code", pending))
    } yield {
      tokenResult match {
        case Left(InfrastructureError.Unreachable(_, message)) =>
          assert(message.contains("token response"), message)
          assert(message.contains("limit"), message)
          assert(!message.contains("secret-canary"), message)
        case other => fail(s"expected oversized token failure, got $other")
      }
      jwksResult match {
        case Left(InfrastructureError.Unreachable(_, message)) =>
          assert(message.contains("key set"), message)
          assert(message.contains("limit"), message)
          assert(!message.contains("jwks-canary"), message)
        case other => fail(s"expected oversized JWKS failure, got $other")
      }
    }
  }

  test("StreamMaxLengthExceededException maps cleanly to a size-limit failure on all three OIDC calls") {
    val streamLimitError =
      new RuntimeException("body too large", new StreamMaxLengthExceededException(1024L))

    val failingDiscovery = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](streamLimitError))

    val failingToken = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](streamLimitError))

    val failingJwks = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
      .whenRequestMatches(_.uri.toString.contains("jwks"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](streamLimitError))

    for {
      discRes <- party(failingDiscovery).use(_.start("s"))
      tokRes <- party(failingToken).use(_.complete("c", pending))
      jwksRes <- party(failingJwks).use(_.complete("c", pending))
    } yield List(discRes -> "discovery document", tokRes -> "token response", jwksRes -> "key set").foreach {
      case (Left(InfrastructureError.Unreachable(_, message)), label) =>
        assert(message.contains(label), s"$label: $message")
        assert(message.contains("limit"), s"$label: $message")
      case (other, label) =>
        fail(s"expected size-limit Unreachable failure for $label, got $other")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Claims of the wrong shape are typed refusals, never raised errors
  // -----------------------------------------------------------------------------------------------

  /** Signs in with a token carrying `extras`, and keeps a raised error apart from a typed refusal. */
  private def signInWith(
      extras: Map[String, AnyRef],
      configured: OidcConfig = config,
      emailVerified: Option[AnyRef] = Some(java.lang.Boolean.TRUE)
  ): IO[Either[Throwable, Either[kui.kernel.error.KuiError, kui.identity.domain.Identity]]] =
    party(provider(idToken(emailVerified = emailVerified, extraClaims = extras)), configured)
      .use(_.complete("the-code", pending))
      .attempt

  /** Shapes a provider's mapper can emit where a string was expected. */
  private val nonStrings: List[AnyRef] = List(
    Integer.valueOf(42),
    java.lang.Boolean.TRUE,
    java.util.List.of("ada", "bob"),
    java.util.Map.of("name", "ada")
  )

  test("a username claim that is not a string is refused as not a valid username, never raised") {
    // `getStringClaim` throws `ParseException` for these. It ran outside every `catchNonFatal`, so the
    // exception became a raised error: no refused-sign-in audit record, the state already spent, and a
    // 500 in the browser. Both the default `email` claim and an operator-chosen one are covered.
    val preferred = config.copy(usernameClaim = "preferred_username")

    val cases = nonStrings.flatMap(shape =>
      List(
        (s"email = $shape", Map[String, AnyRef]("email" -> shape), config),
        (s"preferred_username = $shape", Map[String, AnyRef]("preferred_username" -> shape), preferred)
      )
    )

    cases
      .traverse((label, extras, configured) => signInWith(extras, configured).map(label -> _))
      .map(_.foreach {
        case (label, Left(thrown)) => fail(s"$label escaped as an exception: $thrown")
        case (label, Right(result)) =>
          assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Unauthenticated), s"$label: $result")
          assert(result.left.toOption.exists(_.message.contains("not a valid username")), s"$label: $result")
      })
  }

  test("a nonce that is not a string is the uniform refusal, never raised") {
    // A nonce of another shape cannot be the one this process sent, including an array holding it.
    (nonStrings :+ java.util.List.of("the-nonce"))
      .traverse(shape => signInWith(Map("nonce" -> shape)).map(shape -> _))
      .map(_.foreach {
        case (shape, Left(thrown)) => fail(s"nonce $shape escaped as an exception: $thrown")
        case (shape, Right(result)) => assertEquals(result, Left(OidcRelyingParty.Invalid), s"nonce $shape")
      })
  }

  test("a token whose username claim is a well-formed string still signs in after the raw read") {
    signInWith(Map("email" -> "  grace@example.com ")).map(result =>
      assertEquals(result.map(_.map(_.name.value)), Right(Right("grace@example.com")))
    )
  }

  test("stringClaim answers the string and nothing else, and never throws") {
    val claims = new JWTClaimsSet.Builder()
      .claim("text", "value")
      .claim("number", Integer.valueOf(7))
      .claim("list", java.util.List.of("value"))
      .build()

    assertEquals(OidcRelyingParty.stringClaim(claims, "text"), Some("value"))
    assertEquals(OidcRelyingParty.stringClaim(claims, "number"), None)
    assertEquals(OidcRelyingParty.stringClaim(claims, "list"), None)
    assertEquals(OidcRelyingParty.stringClaim(claims, "absent"), None)
  }

  // -----------------------------------------------------------------------------------------------
  // email_verified binds an email username to an address the provider verified
  // -----------------------------------------------------------------------------------------------

  test("an email username the provider says is unverified is refused, however the claim is spelled") {
    // OpenID Connect Core §5.7. The username is a `User` role subject: an unverified address equal to an
    // administrator's would otherwise sign in holding the administrator's roles.
    val refused: List[AnyRef] = List(
      java.lang.Boolean.FALSE,
      "false",
      "FALSE",
      "",
      "yes",
      Integer.valueOf(1),
      java.util.List.of(java.lang.Boolean.TRUE),
      java.util.Map.of("verified", java.lang.Boolean.TRUE)
    )

    refused
      .traverse(flag => signInWith(Map("email_verified" -> flag)).map(flag -> _))
      .map(_.foreach {
        case (flag, Left(thrown)) => fail(s"email_verified $flag escaped as an exception: $thrown")
        case (flag, Right(result)) =>
          assertEquals(result, Left(OidcRelyingParty.UnverifiedEmail), s"email_verified = $flag")
      })
  }

  test(
    "an email username with an absent email_verified claim is refused by default, allowed only with opt-in (SEC-12)"
  ) {
    val accepted: List[AnyRef] = List(java.lang.Boolean.TRUE, "true", " True ")

    for {
      verifiedOutcomes <- accepted.traverse(v => signInWith(Map("email_verified" -> v)).map(v -> _))
      absentDefault <- signInWith(Map.empty[String, AnyRef], emailVerified = None)
      absentOptIn <- signInWith(
        Map.empty[String, AnyRef],
        config.copy(allowUnverifiedEmailWhenAbsent = true),
        emailVerified = None
      )
    } yield {
      verifiedOutcomes.foreach { (flag, outcome) =>
        assertEquals(
          outcome.map(_.map(_.name.value)),
          Right(Right("ada@example.com")),
          s"email_verified = $flag"
        )
      }
      assertEquals(absentDefault, Right(Left(OidcRelyingParty.UnverifiedEmail)))
      assertEquals(absentOptIn.map(_.map(_.name.value)), Right(Right("ada@example.com")))
    }
  }

  test("a username claim other than email ignores email_verified entirely") {
    val preferred = config.copy(usernameClaim = "preferred_username")

    signInWith(Map("preferred_username" -> "ada", "email_verified" -> java.lang.Boolean.FALSE), preferred)
      .map(result => assertEquals(result.map(_.map(_.name.value)), Right(Right("ada"))))
  }

  test("the email username is recognised whatever its case and surrounding space") {
    List("email", "Email", " EMAIL ").foreach(claim =>
      assert(OidcRelyingParty.usernameIsEmail(config.copy(usernameClaim = claim)), claim)
    )
    List("preferred_username", "sub", "emails", "upn").foreach(claim =>
      assert(!OidcRelyingParty.usernameIsEmail(config.copy(usernameClaim = claim)), claim)
    )
  }

  test("emailVerificationAllows decides from the raw value, so a wrong shape cannot throw") {
    def claims(flag: Option[AnyRef]): JWTClaimsSet =
      flag.fold(new JWTClaimsSet.Builder())(new JWTClaimsSet.Builder().claim("email_verified", _)).build()

    assert(!OidcRelyingParty.emailVerificationAllows(config, claims(None)))
    assert(
      OidcRelyingParty.emailVerificationAllows(
        config.copy(allowUnverifiedEmailWhenAbsent = true),
        claims(None)
      )
    )
    assert(OidcRelyingParty.emailVerificationAllows(config, claims(Some(java.lang.Boolean.TRUE))))
    assert(!OidcRelyingParty.emailVerificationAllows(config, claims(Some(java.lang.Boolean.FALSE))))
    assert(!OidcRelyingParty.emailVerificationAllows(config, claims(Some(java.lang.Long.valueOf(1L)))))
    assert(
      OidcRelyingParty.emailVerificationAllows(
        config.copy(usernameClaim = "sub"),
        claims(Some(java.lang.Boolean.FALSE))
      )
    )
  }

  test("start-up warns once when the username is the email claim, and not otherwise") {
    def warningsFor(configured: OidcConfig): IO[List[String]] =
      for {
        logger <- FakeStructuredLogger[IO]
        _ <- OidcRelyingParty.resource[IO](configured, provider(idToken()), logger).use_
        entries <- logger.entries
      } yield entries.filter(_.level == "warn").flatMap(_.context.get("oidc.usernameClaim"))

    for {
      email <- warningsFor(config)
      preferred <- warningsFor(config.copy(usernameClaim = "preferred_username"))
    } yield {
      assertEquals(email, List("email"))
      assertEquals(preferred, Nil)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Discovery endpoint URL validation (no XSS schemes, fragments, userinfo, missing hosts, or caching)
  // -----------------------------------------------------------------------------------------------

  private def discoveryWith(
      issuerValue: String = issuer,
      authorization: String = s"$issuer/authorize",
      token: String = s"$issuer/token",
      jwksEndpoint: String = "https://keys.example.com/jwks"
  ): String =
    io.circe.Json
      .obj(
        "issuer" -> io.circe.Json.fromString(issuerValue),
        "authorization_endpoint" -> io.circe.Json.fromString(authorization),
        "token_endpoint" -> io.circe.Json.fromString(token),
        "jwks_uri" -> io.circe.Json.fromString(jwksEndpoint)
      )
      .noSpaces

  test("invalid authorization_endpoint URLs are rejected as Unreachable and never cached") {
    val badAuthEndpoints = List(
      "javascript:alert(1)",
      "JAVASCRIPT:alert(1)",
      "data:text/html,<script>alert(1)</script>",
      "/relative/authorize",
      "//evil.example.com/authorize",
      "http://accounts.example.com/authorize",
      s"$issuer/authorize#fragment",
      s"$issuer/authorize#",
      "https:///no-host",
      "https://user:pass@accounts.example.com/authorize",
      "https://bad host/authorize",
      "https://accounts.example.com:notaport/authorize",
      s"$issuer/authorize\nfoo",
      "   "
    )

    badAuthEndpoints.traverse_ { badUrl =>
      for {
        attempt <- IO.ref(0)
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondF(
            attempt.getAndUpdate(_ + 1).map {
              case 0 => ResponseStub.adjust(discoveryWith(authorization = badUrl))
              case _ => ResponseStub.adjust(discovery)
            }
          )
        results <- party(backend).use(relyingParty =>
          (relyingParty.start("state-1"), relyingParty.start("state-2")).tupled
        )
      } yield {
        val first = results._1
        val second = results._2
        first match {
          case Left(InfrastructureError.Unreachable(label, message)) =>
            assertEquals(label, config.label, clue = badUrl)
            assert(message.contains("authorization_endpoint"), clue = s"$badUrl -> $message")
            assert(!message.contains("alert(1)"), clue = s"$badUrl leaked into $message")
            assert(!message.contains("pass"), clue = s"$badUrl leaked into $message")
          case other =>
            fail(s"expected Unreachable for authorization_endpoint '$badUrl', got $other")
        }
        assert(second.isRight, s"bad discovery for '$badUrl' was cached and broke retry: $second")
      }
    }
  }

  test("invalid token_endpoint and jwks_uri URLs are rejected as Unreachable and never cached") {
    val badUrls = List(
      "javascript:alert(1)",
      "data:text/plain,hello",
      "http://accounts.example.com/token",
      "https:///missing-host",
      "https://user:secret@accounts.example.com/token",
      "https://accounts.example.com/token#frag",
      "not a url"
    )

    val cases = badUrls.flatMap(bad =>
      List(
        ("token_endpoint", discoveryWith(token = bad)),
        ("jwks_uri", discoveryWith(jwksEndpoint = bad))
      )
    )

    cases.traverse_ { (field, badDoc) =>
      for {
        attempt <- IO.ref(0)
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondF(
            attempt.getAndUpdate(_ + 1).map {
              case 0 => ResponseStub.adjust(badDoc)
              case _ => ResponseStub.adjust(discovery)
            }
          )
        results <- party(backend).use(relyingParty =>
          (relyingParty.start("s1"), relyingParty.start("s2")).tupled
        )
      } yield {
        results._1 match {
          case Left(InfrastructureError.Unreachable(label, message)) =>
            assertEquals(label, config.label, clue = field)
            assert(message.contains(field), clue = s"$field -> $message")
          case other =>
            fail(s"expected Unreachable for $field, got $other")
        }
        assert(results._2.isRight, s"bad $field discovery was cached: ${results._2}")
      }
    }
  }

  test("an http issuer allows http endpoints for local providers while still refusing non-http schemes") {
    val localIssuer = "http://localhost:8080/realms/kui"
    val localConfig = config.copy(issuer = localIssuer)
    val validLocalDoc = discoveryWith(
      issuerValue = localIssuer,
      authorization = s"$localIssuer/protocol/openid-connect/auth",
      token = s"$localIssuer/protocol/openid-connect/token",
      jwksEndpoint = s"$localIssuer/protocol/openid-connect/certs"
    )
    val badSchemeDoc = discoveryWith(
      issuerValue = localIssuer,
      authorization = "javascript:alert(1)",
      token = s"$localIssuer/protocol/openid-connect/token",
      jwksEndpoint = s"$localIssuer/protocol/openid-connect/certs"
    )

    for {
      allowed <- party(provider(idToken(tokenIssuer = localIssuer), validLocalDoc), localConfig)
        .use(_.start("local-state"))
      refused <- party(provider(idToken(tokenIssuer = localIssuer), badSchemeDoc), localConfig)
        .use(_.start("local-state"))
    } yield {
      assert(allowed.toOption.exists(_._1.startsWith(s"$localIssuer/protocol/openid-connect/auth?")))
      assert(refused.left.toOption.exists(_.isInstanceOf[InfrastructureError.Unreachable]))
    }
  }

  test("authorization_endpoint with existing query parameters preserves them via Uri.addParams") {
    val docWithQuery = discoveryWith(authorization = s"$issuer/authorize?tenant=acme")

    party(provider(idToken(), docWithQuery)).use(_.start("the-state")).map {
      case Left(error) => fail(error.message)
      case Right((url, _)) =>
        assert(url.startsWith(s"$issuer/authorize?tenant=acme&"), url)
        assert(url.contains("response_type=code"), url)
        assert(url.contains("state=the-state"), url)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Single-flight discovery/JWKS, non-blocking warm reads, cooldown, and explicit call timeouts
  // -----------------------------------------------------------------------------------------------

  test("concurrent discovery callers coalesce onto one single-flight HTTP fetch") {
    TestControl.executeEmbed {
      for {
        fetches <- IO.ref(0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondF(
            fetches.update(_ + 1) *>
              started.complete(()).void *>
              release.get.as(ResponseStub.adjust(discovery))
          )
        results <- party(backend).use { relyingParty =>
          for {
            fibers <- (1 to 5).toList.traverse(n => relyingParty.start(s"state-$n").start)
            _ <- started.get
            _ <- IO.sleep(50.millis)
            _ <- release.complete(())
            outcomes <- fibers.traverse(_.joinWithNever)
          } yield outcomes
        }
        totalFetches <- fetches.get
      } yield {
        assertEquals(totalFetches, 1)
        assert(results.forall(_.isRight), results.toString)
      }
    }
  }

  test("warm JWKS reads never block on an in-flight slow forceRefresh and concurrent refreshes coalesce") {
    TestControl.executeEmbed {
      for {
        now <- IO.realTimeInstant
        validToken = idToken(signingKey = key, expiresAt = now.plusSeconds(3600))
        badToken = idToken(signingKey = otherKey, expiresAt = now.plusSeconds(3600))
        jwksFetches <- IO.ref(0)
        refreshStarted <- Deferred[IO, Unit]
        releaseRefresh <- Deferred[IO, Unit]
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondAdjust(discovery)
          .whenRequestMatches(_.uri.toString.endsWith("/token"))
          .thenRespondF { request =>
            val isBad = request.body.toString.contains("bad-code")
            val tok = if isBad then badToken else validToken
            IO.pure(
              ResponseStub.adjust(s"""{"access_token":"opaque","id_token":"$tok"}"""): sttp.client4.Response[
                StubBody
              ]
            )
          }
          .whenRequestMatches(_.uri.toString.contains("jwks"))
          .thenRespondF(
            jwksFetches.getAndUpdate(_ + 1).flatMap {
              case 0 => IO.pure(ResponseStub.adjust(jwks))
              case _ =>
                refreshStarted.complete(()).void *>
                  releaseRefresh.get.as(ResponseStub.adjust(jwks))
            }
          )
        outcome <- party(backend).use { relyingParty =>
          for {
            // Warm the cache with a valid login.
            warm <- relyingParty.complete("good-code", pending)
            // Start two invalid-signature logins that trigger forceRefresh while jwks_uri is stalled.
            bad1 <- relyingParty.complete("bad-code-1", pending).start
            _ <- refreshStarted.get
            bad2 <- relyingParty.complete("bad-code-2", pending).start
            _ <- IO.sleep(50.millis)
            // A valid login against the warm cache must succeed immediately without waiting for releaseRefresh.
            concurrentGood <- relyingParty.complete("good-code-2", pending)
            fetchesDuringStall <- jwksFetches.get
            _ <- releaseRefresh.complete(())
            badRes1 <- bad1.joinWithNever
            badRes2 <- bad2.joinWithNever
            totalFetches <- jwksFetches.get
          } yield (warm, concurrentGood, fetchesDuringStall, badRes1, badRes2, totalFetches)
        }
      } yield {
        assertEquals(outcome._1.map(_.name.value), Right("ada@example.com"))
        assertEquals(outcome._2.map(_.name.value), Right("ada@example.com"))
        assertEquals(outcome._3, 2)
        assertEquals(outcome._4, Left(OidcRelyingParty.Invalid))
        assertEquals(outcome._5, Left(OidcRelyingParty.Invalid))
        assertEquals(outcome._6, 2)
      }
    }
  }

  test("repeated invalid signatures against a warm cache are gated by JwksForceRefreshCooldown") {
    val t0 = Instant.parse("2026-09-10T10:00:00Z")
    val rotatedKey = new RSAKeyGenerator(2048).keyID("rotated-cooldown-key").generate()
    val rotatedJwks = new JWKSet(rotatedKey.toPublicJWK).toString

    for {
      clockRef <- IO.ref(t0)
      jwksFetches <- IO.ref(0)
      currentJwks <- IO.ref(jwks)
      currentToken <- IO.ref(idToken(signingKey = key, expiresAt = t0.plusSeconds(3600)))
      backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondF(
          currentToken.get.map(tok => ResponseStub.adjust(s"""{"access_token":"opaque","id_token":"$tok"}"""))
        )
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondF(
          jwksFetches.update(_ + 1) *> currentJwks.get.map(body => ResponseStub.adjust(body))
        )
      logger <- FakeStructuredLogger[IO]
      result <- OidcRelyingParty
        .resourceWithClock[IO](config, backend, fakeClock(clockRef), logger)
        .use { relyingParty =>
          for {
            // Warm cache at t0.
            _ <- relyingParty.complete("warm", pending)
            afterWarm <- jwksFetches.get

            // First invalid signature at t0 + 1s triggers one forceRefresh.
            _ <- clockRef.set(t0.plusSeconds(1))
            _ <- currentToken.set(idToken(signingKey = otherKey, expiresAt = t0.plusSeconds(3600)))
            bad1 <- relyingParty.complete("bad-1", pending)
            afterFirstBad <- jwksFetches.get

            // Repeated invalid signatures within the 30s cooldown must NOT hit jwks_uri.
            _ <- clockRef.set(t0.plusSeconds(10))
            bad2 <- relyingParty.complete("bad-2", pending)
            _ <- clockRef.set(t0.plusSeconds(30))
            bad3 <- relyingParty.complete("bad-3", pending)
            afterCooldownBurst <- jwksFetches.get

            // Once 30s have elapsed since t0 + 1s (at t0 + 31s), a genuine key rotation refreshes once.
            _ <- clockRef.set(t0.plusSeconds(31))
            _ <- currentJwks.set(rotatedJwks)
            _ <- currentToken.set(idToken(signingKey = rotatedKey, expiresAt = t0.plusSeconds(3600)))
            rotated <- relyingParty.complete("rotated", pending)
            afterRotation <- jwksFetches.get
          } yield (
            afterWarm,
            bad1,
            afterFirstBad,
            bad2,
            bad3,
            afterCooldownBurst,
            rotated,
            afterRotation
          )
        }
    } yield {
      assertEquals(result._1, 1)
      assertEquals(result._2, Left(OidcRelyingParty.Invalid))
      assertEquals(result._3, 2)
      assertEquals(result._4, Left(OidcRelyingParty.Invalid))
      assertEquals(result._5, Left(OidcRelyingParty.Invalid))
      assertEquals(result._6, 2)
      assertEquals(result._7.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._8, 3)
    }
  }

  test("hung discovery, token exchange, and JWKS calls fail after CallTimeout without convoying") {
    TestControl.executeEmbed {
      val hungDiscovery = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondF(_ => IO.never[sttp.client4.Response[StubBody]])

      val hungToken = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondF(_ => IO.never[sttp.client4.Response[StubBody]])

      val hungJwks = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondF(_ => IO.never[sttp.client4.Response[StubBody]])

      for {
        // 4 concurrent callers against a hung discovery all fail in a single CallTimeout (10s), not 40s.
        startDisc <- IO.monotonic
        discResults <- party(hungDiscovery).use(rp => (1 to 4).toList.parTraverse(n => rp.start(s"s-$n")))
        discElapsed <- IO.monotonic.map(_ - startDisc)

        startTok <- IO.monotonic
        tokResult <- party(hungToken).use(_.complete("code", pending))
        tokElapsed <- IO.monotonic.map(_ - startTok)

        startJwks <- IO.monotonic
        jwksResult <- party(hungJwks).use(_.complete("code", pending))
        jwksElapsed <- IO.monotonic.map(_ - startJwks)
      } yield {
        assertEquals(discElapsed, OidcRelyingParty.CallTimeout)
        assert(discResults.forall(_.left.exists(_.isInstanceOf[InfrastructureError.Unreachable])))
        assertEquals(tokElapsed, OidcRelyingParty.CallTimeout)
        assert(tokResult.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]))
        assertEquals(jwksElapsed, OidcRelyingParty.CallTimeout)
        assert(jwksResult.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]))
      }
    }
  }

  private def failingSupervisorOnCall(
      failOnCall: Int,
      failure: Throwable
  ): Resource[IO, Supervisor[IO]] =
    for {
      delegate <- Supervisor[IO]
      calls <- Resource.eval(IO.ref(0))
    } yield new Supervisor[IO] {
      def supervise[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
        calls.updateAndGet(_ + 1).flatMap { n =>
          if n == failOnCall then IO.raiseError(failure)
          else delegate.supervise(fa)
        }
    }

  test(
    "unexpected errors in supervised discovery and JWKS fetches are logged before completing unreachable"
  ) {
    val discoveryBoom = new RuntimeException("discovery fetch raised unexpectedly")
    val jwksBoom = new RuntimeException("jwks fetch raised unexpectedly")
    val unreachableError = InfrastructureError.Unreachable(config.label, "the provider could not be reached")

    for {
      discLogger <- FakeStructuredLogger[IO]
      discOutcome <- Supervisor[IO]
        .flatMap(sup =>
          OidcSingleFlight.resource[IO, Option[String], String](
            initial = None,
            supervisor = sup,
            operationLabel = "discovery fetch",
            unreachableError = unreachableError,
            logger = discLogger
          )
        )
        .use(
          _.resolve((_, _) => OidcSingleFlight.Plan.Coalesce())(IO.raiseError(discoveryBoom))(_ =>
            IO.pure(identity[Option[String]])
          )
        )
      discEntries <- discLogger.entries

      jwksLogger <- FakeStructuredLogger[IO]
      jwksOutcome <- Supervisor[IO]
        .flatMap(sup =>
          OidcSingleFlight.resource[IO, Option[String], String](
            initial = None,
            supervisor = sup,
            operationLabel = "JWKS fetch",
            unreachableError = unreachableError,
            logger = jwksLogger
          )
        )
        .use(
          _.resolve((_, _) => OidcSingleFlight.Plan.Coalesce())(IO.raiseError(jwksBoom))(_ =>
            IO.pure(identity[Option[String]])
          )
        )
      jwksEntries <- jwksLogger.entries
    } yield {
      assertEquals(discOutcome, Left(unreachableError))
      assert(
        discEntries.exists(entry =>
          entry.level == "error" &&
            entry.throwable.contains(discoveryBoom) &&
            entry.message.contains("OIDC discovery fetch failed unexpectedly")
        ),
        clue = discEntries.map(e => s"${e.level} ${e.throwable}: ${e.message}").mkString("\n")
      )

      assertEquals(jwksOutcome, Left(unreachableError))
      assert(
        jwksEntries.exists(entry =>
          entry.level == "error" &&
            entry.throwable.contains(jwksBoom) &&
            entry.message.contains("OIDC JWKS fetch failed unexpectedly")
        ),
        clue = jwksEntries.map(e => s"${e.level} ${e.throwable}: ${e.message}").mkString("\n")
      )
    }
  }

  test("supervisor failures starting discovery and JWKS fetches are logged before completing unreachable") {
    val discSupError = new IllegalStateException("discovery supervisor closed")
    val jwksSupError = new IllegalStateException("jwks supervisor closed")

    for {
      discLogger <- FakeStructuredLogger[IO]
      discOutcome <- OidcRelyingParty
        .resourceWithSupervisor[IO](
          config,
          provider(idToken()),
          Clock[IO],
          failingSupervisorOnCall(1, discSupError),
          discLogger
        )
        .use(_.start("state-1"))
      discEntries <- discLogger.entries

      jwksLogger <- FakeStructuredLogger[IO]
      jwksOutcome <- OidcRelyingParty
        .resourceWithSupervisor[IO](
          config,
          provider(idToken()),
          Clock[IO],
          failingSupervisorOnCall(2, jwksSupError),
          jwksLogger
        )
        .use(_.complete("code-1", pending))
      jwksEntries <- jwksLogger.entries
    } yield {
      assert(discOutcome.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), discOutcome.toString)
      assert(
        discEntries.exists(entry =>
          entry.level == "error" &&
            entry.throwable.contains(discSupError) &&
            entry.message.contains("failed to start OIDC discovery fetch")
        ),
        clue = discEntries.map(e => s"${e.level} ${e.throwable}: ${e.message}").mkString("\n")
      )

      assert(jwksOutcome.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), jwksOutcome.toString)
      assert(
        jwksEntries.exists(entry =>
          entry.level == "error" &&
            entry.throwable.contains(jwksSupError) &&
            entry.message.contains("failed to start OIDC JWKS fetch")
        ),
        clue = jwksEntries.map(e => s"${e.level} ${e.throwable}: ${e.message}").mkString("\n")
      )
    }
  }

  test("canceled supervised discovery and JWKS fetches stay quiet and complete as unreachable") {
    for {
      discStarted <- Deferred[IO, Unit]
      discLogger <- FakeStructuredLogger[IO]
      hungDiscovery = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondF(discStarted.complete(()) *> IO.never[sttp.client4.Response[StubBody]])
      discAllocated <- OidcRelyingParty.resource[IO](config, hungDiscovery, discLogger).allocated
      (discParty, releaseDisc) = discAllocated
      discFiber <- discParty.start("s1").start
      _ <- discStarted.get
      _ <- releaseDisc
      discOutcome <- discFiber.joinWithNever
      discEntries <- discLogger.entries

      jwksStarted <- Deferred[IO, Unit]
      jwksLogger <- FakeStructuredLogger[IO]
      hungJwks = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"${idToken()}"}""")
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondF(jwksStarted.complete(()) *> IO.never[sttp.client4.Response[StubBody]])
      jwksAllocated <- OidcRelyingParty.resource[IO](config, hungJwks, jwksLogger).allocated
      (jwksParty, releaseJwks) = jwksAllocated
      jwksFiber <- jwksParty.complete("c1", pending).start
      _ <- jwksStarted.get
      _ <- releaseJwks
      jwksOutcome <- jwksFiber.joinWithNever
      jwksEntries <- jwksLogger.entries
    } yield {
      assert(discOutcome.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), discOutcome.toString)
      assertEquals(discEntries.filter(_.level == "error"), Nil)

      assert(jwksOutcome.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), jwksOutcome.toString)
      assertEquals(jwksEntries.filter(_.level == "error"), Nil)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // OIDC Core 1.0 §3.1.3.7 azp validation and RFC 7519 §4.1.4 exp boundary
  // -----------------------------------------------------------------------------------------------

  test("multi-audience ID token with matching azp signs in") {
    val token = idToken(
      audiences = Some(List("other-client", "kui")),
      extraClaims = Map("azp" -> "kui")
    )

    party(provider(token)).use(_.complete("the-code", pending)).map { result =>
      assertEquals(result.map(_.name.value), Right("ada@example.com"))
    }
  }

  test("multi-audience ID token with missing, wrong, or non-string azp is refused") {
    val badCases: List[(String, Map[String, AnyRef])] =
      List(
        "missing azp" -> Map.empty,
        "wrong azp" -> Map("azp" -> "other-client"),
        "array azp" -> Map("azp" -> java.util.List.of("kui"))
      ) ++ nonStrings.map(shape => s"non-string azp ($shape)" -> Map("azp" -> shape))

    badCases
      .traverse { (label, extras) =>
        val token = idToken(audiences = Some(List("other-client", "kui")), extraClaims = extras)
        party(provider(token)).use(_.complete("the-code", pending)).attempt.map(label -> _)
      }
      .map(_.foreach {
        case (label, Left(thrown)) => fail(s"$label escaped as an exception: $thrown")
        case (label, Right(result)) =>
          assertEquals(result, Left(OidcRelyingParty.Invalid), clue = label)
      })
  }

  test("single-audience ID token accepts matching azp and refuses mismatched or non-string azp") {
    val badCases: List[(String, AnyRef)] =
      ("mismatched azp" -> "other-client") ::
        ("array azp" -> java.util.List.of("kui")) ::
        nonStrings.map(shape => s"non-string azp ($shape)" -> shape)

    for {
      matching <- party(provider(idToken(extraClaims = Map("azp" -> "kui"))))
        .use(_.complete("the-code", pending))
      rejected <- badCases.traverse { (label, azpValue) =>
        party(provider(idToken(extraClaims = Map("azp" -> azpValue))))
          .use(_.complete("the-code", pending))
          .attempt
          .map(label -> _)
      }
    } yield {
      assertEquals(matching.map(_.name.value), Right("ada@example.com"))
      rejected.foreach {
        case (label, Left(thrown)) => fail(s"$label escaped as an exception: $thrown")
        case (label, Right(result)) =>
          assertEquals(result, Left(OidcRelyingParty.Invalid), clue = label)
      }
    }
  }

  test("ID token with exp == now is refused while exp > now signs in") {
    val t0 = Instant.parse("2026-09-10T10:00:00Z")
    val atBoundary = idToken(expiresAt = t0)
    val oneSecondLeft = idToken(expiresAt = t0.plusSeconds(1))

    for {
      clockRef <- IO.ref(t0)
      logger <- FakeStructuredLogger[IO]
      boundaryResult <- OidcRelyingParty
        .resourceWithClock[IO](config, provider(atBoundary), fakeClock(clockRef), logger)
        .use(_.complete("code-boundary", pending))
      validResult <- OidcRelyingParty
        .resourceWithClock[IO](config, provider(oneSecondLeft), fakeClock(clockRef), logger)
        .use(_.complete("code-valid", pending))
    } yield {
      assertEquals(boundaryResult, Left(OidcRelyingParty.Invalid))
      assertEquals(validResult.map(_.name.value), Right("ada@example.com"))
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Transport error log redaction, discovery issuer MDC sanitization, port/C1/query-collision checks
  // -----------------------------------------------------------------------------------------------

  test("OidcHttpClient logs only error.class and oidc.operation on transport errors without leaking URLs") {
    val secretCanary = "https://user:oidc-transport-secret@accounts.example.com/token?code=secret-code"
    val discoveryFailure = new java.net.ConnectException(s"failed connecting to $secretCanary")
    val tokenFailure = new java.io.IOException(s"broken pipe to $secretCanary")

    val failingDiscoveryBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](discoveryFailure))

    val failingTokenBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](tokenFailure))

    for {
      discLogger <- FakeStructuredLogger[IO]
      discResult <- OidcRelyingParty
        .resource[IO](config, failingDiscoveryBackend, discLogger)
        .use(_.start("s"))
      discEntries <- discLogger.entries

      tokLogger <- FakeStructuredLogger[IO]
      tokResult <- OidcRelyingParty
        .resource[IO](config, failingTokenBackend, tokLogger)
        .use(_.complete("c", pending))
      tokEntries <- tokLogger.entries
    } yield {
      assert(discResult.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]))
      val discErrors = discEntries.filter(_.level == "error")
      assertEquals(discErrors.size, 1)
      assertEquals(discErrors.head.throwable, None)
      assertEquals(discErrors.head.context.get("error.class"), Some("ConnectException"))
      assertEquals(discErrors.head.context.get("oidc.operation"), Some("discovery document"))
      assert(!discErrors.head.message.contains("accounts.example.com"), discErrors.head.message)
      assert(!discErrors.head.message.contains("oidc-transport-secret"), discErrors.head.message)

      assert(tokResult.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]))
      val tokErrors = tokEntries.filter(_.level == "error")
      assertEquals(tokErrors.size, 1)
      assertEquals(tokErrors.head.throwable, None)
      assertEquals(tokErrors.head.context.get("error.class"), Some("ReadException"))
      assertEquals(tokErrors.head.context.get("oidc.operation"), Some("token response"))
      assert(!tokErrors.head.message.contains("oidc-transport-secret"), tokErrors.head.message)
      assert(!tokErrors.head.message.contains("secret-code"), tokErrors.head.message)
    }
  }

  test("mismatched discovery issuer is sanitized and length-capped in MDC logs") {
    val forgedIssuer =
      "https://evil.example.com/\r\nforged\u001b[31m\u0085\u2028\u2029" + ("x" * 600)
    val badDoc = discoveryWith(issuerValue = forgedIssuer)

    for {
      logger <- FakeStructuredLogger[IO]
      result <- OidcRelyingParty
        .resource[IO](config.copy(usernameClaim = "sub"), provider(idToken(), badDoc), logger)
        .use(_.start("s"))
      entries <- logger.entries
    } yield {
      assertEquals(result, Left(foreignIssuer))
      val warn = entries.find(_.level == "warn").getOrElse(fail(s"expected warn log, got $entries"))
      val loggedDiscovered = warn.context.getOrElse("discovered", fail("missing discovered MDC"))
      assert(loggedDiscovered.endsWith("...(truncated)"), loggedDiscovered)
      assert(loggedDiscovered.contains("\\r\\nforged\\u001b[31m\\u0085\\u2028\\u2029"), loggedDiscovered)
      assert(
        !loggedDiscovered.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        loggedDiscovered
      )
      assertEquals(warn.context.get("configured"), Some(issuer))
    }
  }

  test("validateDiscoveryEndpoint rejects C1 controls, Unicode line separators, and invalid/empty ports") {
    val invalid = List(
      s"$issuer/authorize\u0080foo",
      s"$issuer/authorize\u0085foo",
      s"$issuer/authorize\u009bfoo",
      s"$issuer/authorize\u2028foo",
      s"$issuer/authorize\u2029foo",
      "https://accounts.example.com:0/authorize",
      "https://accounts.example.com:65536/authorize",
      "https://accounts.example.com:99999/authorize",
      "https://accounts.example.com:/authorize",
      "https://[::1]:/authorize"
    )

    invalid.foreach { raw =>
      val validated = OidcRelyingParty.validateDiscoveryEndpoint(
        "authorization_endpoint",
        raw,
        allowHttp = false,
        allowFragment = false
      )
      assert(validated.isLeft, s"expected rejection for '$raw', got $validated")
    }

    val valid = List(
      "https://accounts.example.com:8443/authorize",
      "https://[::1]:8443/authorize",
      "https://[::1]/authorize"
    )
    valid.foreach { raw =>
      val validated = OidcRelyingParty.validateDiscoveryEndpoint(
        "authorization_endpoint",
        raw,
        allowHttp = false,
        allowFragment = false
      )
      assert(validated.isRight, s"expected acceptance for '$raw', got $validated")
    }
  }

  test(
    "discovery authorization_endpoint with pre-populated reserved OIDC query params is rejected and not cached"
  ) {
    val collisions = List(
      s"$issuer/authorize?redirect_uri=https://evil.example.com/cb",
      s"$issuer/authorize?REDIRECT_URI=https://evil.example.com/cb",
      s"$issuer/authorize?state=fixed",
      s"$issuer/authorize?state",
      s"$issuer/authorize?nonce=fixed",
      s"$issuer/authorize?client_id=other",
      s"$issuer/authorize?response_type=token",
      s"$issuer/authorize?scope=openid",
      s"$issuer/authorize?code_challenge=abc",
      s"$issuer/authorize?code_challenge_method=plain",
      s"$issuer/authorize?tenant=acme&redirect_uri=https://evil.example.com/cb"
    )

    collisions.traverse_ { badAuth =>
      for {
        attempt <- IO.ref(0)
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondF(
            attempt.getAndUpdate(_ + 1).map {
              case 0 => ResponseStub.adjust(discoveryWith(authorization = badAuth))
              case _ => ResponseStub.adjust(discovery)
            }
          )
        results <- party(backend).use(rp => (rp.start("state-1"), rp.start("state-2")).tupled)
      } yield {
        results._1 match {
          case Left(InfrastructureError.Unreachable(label, message)) =>
            assertEquals(label, config.label, clue = badAuth)
            assert(message.contains("authorization_endpoint"), clue = s"$badAuth -> $message")
          case other =>
            fail(s"expected Unreachable for reserved-param authorization_endpoint '$badAuth', got $other")
        }
        assert(results._2.isRight, s"poisoned authorization_endpoint '$badAuth' was cached: ${results._2}")
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // RFC 6749 §5.2 token-exchange error classification and Accept: application/json header
  // -----------------------------------------------------------------------------------------------

  test(
    "token endpoint error responses classify invalid_grant, invalid_client, 401, and 5xx without echoing bodies"
  ) {
    val matrix: List[(String, StatusCode, String, kui.kernel.error.KuiError, Boolean)] = List(
      (
        "400 invalid_grant -> 401 Unauthenticated (non-infrastructure, non-retryable)",
        StatusCode.BadRequest,
        """{"error":"invalid_grant","error_description":"code expired s3cret-canary"}""",
        OidcRelyingParty.Invalid,
        false
      ),
      (
        "400 invalid_request -> 401 Unauthenticated (non-infrastructure, non-retryable)",
        StatusCode.BadRequest,
        """{"error":"invalid_request","error_description":"malformed callback s3cret-canary"}""",
        OidcRelyingParty.Invalid,
        false
      ),
      (
        "400 invalid_client -> UpstreamAuth",
        StatusCode.BadRequest,
        """{"error":"invalid_client","error_description":"bad client secret s3cret-canary"}""",
        InfrastructureError.AuthFailed(config.label),
        true
      ),
      (
        "400 unauthorized_client -> UpstreamAuth",
        StatusCode.BadRequest,
        """{"error":"unauthorized_client","error_description":"client disabled s3cret-canary"}""",
        InfrastructureError.AuthFailed(config.label),
        true
      ),
      (
        "401 Unauthorized JSON -> UpstreamAuth",
        StatusCode.Unauthorized,
        """{"error":"invalid_client","error_description":"basic auth failed s3cret-canary"}""",
        InfrastructureError.AuthFailed(config.label),
        true
      ),
      (
        "401 Unauthorized non-JSON -> UpstreamAuth",
        StatusCode.Unauthorized,
        "Unauthorized s3cret-canary",
        InfrastructureError.AuthFailed(config.label),
        true
      ),
      (
        "400 unknown OAuth error -> Upstream(400)",
        StatusCode.BadRequest,
        """{"error":"unsupported_grant_type","error_description":"s3cret-canary"}""",
        InfrastructureError.Upstream(config.label, 400),
        true
      ),
      (
        "400 non-JSON body -> Upstream(400)",
        StatusCode.BadRequest,
        "bad request s3cret-canary",
        InfrastructureError.Upstream(config.label, 400),
        true
      ),
      (
        "500 Internal Server Error -> Upstream(500)",
        StatusCode.InternalServerError,
        """{"error":"server_error","error_description":"stacktrace s3cret-canary"}""",
        InfrastructureError.Upstream(config.label, 500),
        true
      ),
      (
        "503 Service Unavailable -> Upstream(503)",
        StatusCode.ServiceUnavailable,
        "unavailable s3cret-canary",
        InfrastructureError.Upstream(config.label, 503),
        true
      )
    )

    matrix.traverse_ { (label, status, errorBody, expected, expectedInfra) =>
      val backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondAdjust(errorBody, status)

      party(backend).use(_.complete("the-code", pending)).map { result =>
        assertEquals(result, Left(expected), clue = label)
        val err = result.left.toOption.getOrElse(fail(s"expected Left for $label"))
        assertEquals(kui.kernel.error.KuiError.isInfrastructure(err.code), expectedInfra, clue = label)
        assert(!err.message.contains("s3cret-canary"), s"$label leaked provider error body: ${err.message}")
        assert(!err.message.contains("invalid_grant"), s"$label leaked error code: ${err.message}")
        assert(!err.message.contains("invalid_client"), s"$label leaked error code: ${err.message}")
      }
    }
  }

  test("discovery, token exchange, and JWKS outbound requests send Accept: application/json") {
    for {
      seen <- IO.ref(List.empty[(String, Option[String])])
      backend = BackendStub[IO](summon).whenAnyRequest.thenRespondF { request =>
        val uri = request.uri.toString
        val body =
          if uri.contains("openid-configuration") then discovery
          else if uri.endsWith("/token") then s"""{"access_token":"opaque","id_token":"${idToken()}"}"""
          else jwks
        seen
          .update(_ :+ (uri -> request.header("Accept")))
          .as(ResponseStub.adjust(body): sttp.client4.Response[StubBody])
      }
      outcome <- party(backend).use(_.complete("the-code", pending))
      recorded <- seen.get
    } yield {
      assertEquals(outcome.map(_.name.value), Right("ada@example.com"))
      assertEquals(recorded.size, 3)
      assertEquals(
        recorded.map(_._2),
        List(Some("application/json"), Some("application/json"), Some("application/json"))
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Post-close dispatch window, monotonic JWKS TTL/cooldown, timeout classification, guarded logs
  // -----------------------------------------------------------------------------------------------

  private def gatedSupervisorOnCall(
      targetCall: Int,
      dispatched: Deferred[IO, Unit],
      allowRun: Deferred[IO, Unit],
      runFinished: Deferred[IO, Unit]
  ): Resource[IO, Supervisor[IO]] =
    for {
      delegate <- Supervisor[IO]
      calls <- Resource.eval(IO.ref(0))
      // Released AFTER OidcSingleFlight finalizers close state (LIFO), BEFORE delegate cancels fibers.
      // This deterministically opens the dispatch-to-run window where runFetch runs after shutdown.
      _ <- Resource.onFinalize(allowRun.complete(()) *> runFinished.get)
    } yield new Supervisor[IO] {
      def supervise[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
        calls.updateAndGet(_ + 1).flatMap { n =>
          if n == targetCall then
            dispatched.complete(()) *>
              delegate.supervise(allowRun.get *> fa.guarantee(runFinished.complete(()).void))
          else delegate.supervise(fa)
        }
    }

  test(
    "closing OidcSingleFlight in the dispatch-to-run window starts zero outbound discovery or JWKS fetches"
  ) {
    TestControl.executeEmbed {
      val discoveryCase = for {
        fetches <- IO.ref(0)
        dispatched <- Deferred[IO, Unit]
        allowRun <- Deferred[IO, Unit]
        runFinished <- Deferred[IO, Unit]
        logger <- FakeStructuredLogger[IO]
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondF(fetches.update(_ + 1).as(ResponseStub.adjust(discovery)))
        allocated <- OidcRelyingParty
          .resourceWithSupervisor[IO](
            config,
            backend,
            Clock[IO],
            gatedSupervisorOnCall(1, dispatched, allowRun, runFinished),
            logger
          )
          .allocated
        rp = allocated._1
        release = allocated._2
        fiber <- rp.start("state-1").start
        _ <- dispatched.get
        _ <- release
        outcome <- fiber.joinWithNever
        totalFetches <- fetches.get
      } yield (outcome, totalFetches)

      val jwksCase = for {
        now <- IO.realTimeInstant
        jwksFetches <- IO.ref(0)
        dispatched <- Deferred[IO, Unit]
        allowRun <- Deferred[IO, Unit]
        runFinished <- Deferred[IO, Unit]
        logger <- FakeStructuredLogger[IO]
        token = idToken(expiresAt = now.plusSeconds(3600))
        backend = BackendStub[IO](summon)
          .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
          .thenRespondAdjust(discovery)
          .whenRequestMatches(_.uri.toString.endsWith("/token"))
          .thenRespondAdjust(s"""{"access_token":"opaque","id_token":"$token"}""")
          .whenRequestMatches(_.uri.toString.contains("jwks"))
          .thenRespondF(jwksFetches.update(_ + 1).as(ResponseStub.adjust(jwks)))
        allocated <- OidcRelyingParty
          .resourceWithSupervisor[IO](
            config,
            backend,
            Clock[IO],
            gatedSupervisorOnCall(2, dispatched, allowRun, runFinished),
            logger
          )
          .allocated
        rp = allocated._1
        release = allocated._2
        fiber <- rp.complete("code-1", pending).start
        _ <- dispatched.get
        _ <- release
        outcome <- fiber.joinWithNever
        totalFetches <- jwksFetches.get
      } yield (outcome, totalFetches)

      for {
        disc <- discoveryCase
        jwksRes <- jwksCase
      } yield {
        assert(disc._1.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), disc._1.toString)
        assertEquals(disc._2, 0, "outbound discovery HTTP fetch started after close")
        assert(jwksRes._1.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), jwksRes._1.toString)
        assertEquals(jwksRes._2, 0, "outbound JWKS HTTP fetch started after close")
      }
    }
  }

  test("JWKS TTL and force-refresh cooldown follow Clock.monotonic independently of wall-clock NTP steps") {
    val t0 = Instant.parse("2026-09-10T10:00:00Z")
    val rotatedKey = new RSAKeyGenerator(2048).keyID("rotated-mono-key").generate()
    val rotatedJwks = new JWKSet(rotatedKey.toPublicJWK).toString

    def splitClock(
        monoRef: cats.effect.Ref[IO, FiniteDuration],
        realRef: cats.effect.Ref[IO, Instant]
    ): Clock[IO] =
      new Clock[IO] {
        def applicative: cats.Applicative[IO] = cats.Applicative[IO]
        def monotonic: IO[FiniteDuration] = monoRef.get
        def realTime: IO[FiniteDuration] =
          realRef.get.map(now => FiniteDuration(now.toEpochMilli, java.util.concurrent.TimeUnit.MILLISECONDS))
      }

    for {
      monoRef <- IO.ref[FiniteDuration](0.seconds)
      realRef <- IO.ref(t0)
      jwksFetches <- IO.ref(0)
      currentJwks <- IO.ref(jwks)
      currentToken <- IO.ref(idToken(signingKey = key, expiresAt = t0.plusSeconds(7200)))
      backend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondF(
          currentToken.get.map(tok => ResponseStub.adjust(s"""{"access_token":"opaque","id_token":"$tok"}"""))
        )
        .whenRequestMatches(_.uri.toString.contains("jwks"))
        .thenRespondF(jwksFetches.update(_ + 1) *> currentJwks.get.map(body => ResponseStub.adjust(body)))
      logger <- FakeStructuredLogger[IO]
      result <- OidcRelyingParty
        .resourceWithClock[IO](config, backend, splitClock(monoRef, realRef), logger)
        .use { rp =>
          for {
            // Warm cache at mono=0s, real=t0.
            warm <- rp.complete("c1", pending)
            afterWarm <- jwksFetches.get

            // Forward NTP jump (+20m > 15m TTL) with monotonic only at 10s must NOT expire warm JWKS.
            _ <- realRef.set(t0.plusSeconds(20 * 60))
            _ <- monoRef.set(10.seconds)
            afterForwardNtp <- rp.complete("c2", pending)
            fetchesAfterForwardNtp <- jwksFetches.get

            // Invalid signature at mono=10s triggers one force refresh.
            _ <- currentToken.set(idToken(signingKey = otherKey, expiresAt = t0.plusSeconds(7200)))
            firstBad <- rp.complete("bad-1", pending)
            fetchesAfterFirstBad <- jwksFetches.get

            // Backward NTP jump (-5m) with monotonic at 15s must NOT bypass the 30s cooldown.
            _ <- realRef.set(t0.plusSeconds(15 * 60))
            _ <- monoRef.set(15.seconds)
            badAfterBackwardNtp <- rp.complete("bad-2", pending)
            fetchesAfterBackwardNtp <- jwksFetches.get

            // Forward NTP jump (+2m > 30s cooldown) with monotonic at 20s must NOT cancel cooldown.
            _ <- realRef.set(t0.plusSeconds(17 * 60))
            _ <- monoRef.set(20.seconds)
            badAfterForwardCooldownJump <- rp.complete("bad-3", pending)
            fetchesAfterForwardCooldownJump <- jwksFetches.get

            // Advancing monotonic to 40s (30s past mono=10s) expires cooldown and allows key rotation.
            _ <- monoRef.set(40.seconds)
            _ <- currentJwks.set(rotatedJwks)
            _ <- currentToken.set(idToken(signingKey = rotatedKey, expiresAt = t0.plusSeconds(7200)))
            rotated <- rp.complete("rotated", pending)
            fetchesAfterRotation <- jwksFetches.get

            // Advancing monotonic past 15m TTL from rotation (40s + 15m = 940s) refreshes JWKS.
            _ <- monoRef.set(40.seconds + OidcRelyingParty.JwksCacheTtl)
            afterMonoTtl <- rp.complete("after-ttl", pending)
            fetchesAfterMonoTtl <- jwksFetches.get

            // JWT exp validation still uses wall-clock realTime even when monotonic barely moves.
            _ <- realRef.set(t0.plusSeconds(7201))
            expiredByRealTime <- rp.complete("expired", pending)
          } yield (
            warm,
            afterWarm,
            afterForwardNtp,
            fetchesAfterForwardNtp,
            firstBad,
            fetchesAfterFirstBad,
            badAfterBackwardNtp,
            fetchesAfterBackwardNtp,
            badAfterForwardCooldownJump,
            fetchesAfterForwardCooldownJump,
            rotated,
            fetchesAfterRotation,
            afterMonoTtl,
            fetchesAfterMonoTtl,
            expiredByRealTime
          )
        }
    } yield {
      assertEquals(result._1.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._2, 1)
      assertEquals(result._3.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._4, 1)
      assertEquals(result._5, Left(OidcRelyingParty.Invalid))
      assertEquals(result._6, 2)
      assertEquals(result._7, Left(OidcRelyingParty.Invalid))
      assertEquals(result._8, 2)
      assertEquals(result._9, Left(OidcRelyingParty.Invalid))
      assertEquals(result._10, 2)
      assertEquals(result._11.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._12, 3)
      assertEquals(result._13.map(_.name.value), Right("ada@example.com"))
      assertEquals(result._14, 4)
      assertEquals(result._15, Left(OidcRelyingParty.Invalid))
    }
  }

  test("inner TimeoutException and wrapped timeout causes log timeoutLog at WARN with zero ERROR logs") {
    val timeoutErrors: List[(String, Throwable)] = List(
      "direct TimeoutException" -> new TimeoutException("inner timer fired"),
      "wrapped TimeoutException" -> new RuntimeException("transport", new TimeoutException("read timed out")),
      "SocketTimeoutException" -> new SocketTimeoutException("connect timed out"),
      "HttpTimeoutException" -> new HttpTimeoutException("request timed out"),
      "SttpClientException.TimeoutException" ->
        new SttpClientException.TimeoutException(
          sttp.client4.basicRequest.get(sttp.model.Uri.unsafeParse("https://accounts.example.com/token")),
          new TimeoutException("sttp timeout")
        )
    )

    timeoutErrors.traverse_ { (label, failure) =>
      val failingTokenBackend = BackendStub[IO](summon)
        .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
        .thenRespondAdjust(discovery)
        .whenRequestMatches(_.uri.toString.endsWith("/token"))
        .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](failure))

      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- OidcRelyingParty
          .resource[IO](config.copy(usernameClaim = "sub"), failingTokenBackend, logger)
          .use(_.complete("code", pending))
        entries <- logger.entries
      } yield {
        assert(
          outcome.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]),
          s"$label -> $outcome"
        )
        assertEquals(entries.filter(_.level == "error"), Nil, s"$label logged ERROR: $entries")
        val warns = entries.filter(_.level == "warn")
        assertEquals(warns.size, 1, s"$label expected 1 WARN, got $entries")
        assertEquals(warns.head.message, "identity: the OIDC token exchange timed out", label)
        assertEquals(warns.head.context.get("timeout"), Some(OidcRelyingParty.CallTimeout.toString), label)
      }
    }
  }

  test(
    "failing warn/error loggers in OidcHttpClient and discovery issuer mismatch never escape as raised errors"
  ) {
    def alwaysFailingLogger(throwSync: Boolean): StructuredLogger[IO] = {
      val failOp: () => IO[Unit] =
        if throwSync then () => throw new RuntimeException("sync log sink failure")
        else () => IO.raiseError(new RuntimeException("async log sink failure"))
      new StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = failOp()
        def error(message: => String): IO[Unit] = failOp()
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = failOp()
        def error(t: Throwable)(message: => String): IO[Unit] = failOp()
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = failOp()
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = failOp()
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = failOp()
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = failOp()
      }
    }

    val subConfig = config.copy(usernameClaim = "sub")
    val badIssuerBackend = provider(idToken(), discoveryNaming("https://evil.example.com"))
    val limitTokenBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](new StreamMaxLengthExceededException(1024L))
      )
    val timeoutTokenBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondF(_ => IO.raiseError[sttp.client4.Response[StubBody]](new TimeoutException("timed out")))
    val transportTokenBackend = BackendStub[IO](summon)
      .whenRequestMatches(_.uri.toString.contains("openid-configuration"))
      .thenRespondAdjust(discovery)
      .whenRequestMatches(_.uri.toString.endsWith("/token"))
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](new java.net.ConnectException("refused"))
      )

    List(false, true).traverse_ { throwSync =>
      val brokenLogger = alwaysFailingLogger(throwSync)
      for {
        issuerRes <- OidcRelyingParty
          .resource[IO](subConfig, badIssuerBackend, brokenLogger)
          .use(_.start("s"))
          .attempt
        limitRes <- OidcRelyingParty
          .resource[IO](subConfig, limitTokenBackend, brokenLogger)
          .use(_.complete("c", pending))
          .attempt
        timeoutRes <- OidcRelyingParty
          .resource[IO](subConfig, timeoutTokenBackend, brokenLogger)
          .use(_.complete("c", pending))
          .attempt
        transportRes <- OidcRelyingParty
          .resource[IO](subConfig, transportTokenBackend, brokenLogger)
          .use(_.complete("c", pending))
          .attempt
      } yield {
        assertEquals(issuerRes, Right(Left(foreignIssuer)), s"throwSync=$throwSync")
        assert(
          limitRes.toOption.exists(_.left.exists {
            case InfrastructureError.Unreachable(_, msg) => msg.contains("limit")
            case _ => false
          }),
          s"throwSync=$throwSync limitRes=$limitRes"
        )
        assert(
          timeoutRes.toOption.exists(_.left.exists(_.isInstanceOf[InfrastructureError.Unreachable])),
          s"throwSync=$throwSync timeoutRes=$timeoutRes"
        )
        assert(
          transportRes.toOption.exists(_.left.exists(_.isInstanceOf[InfrastructureError.Unreachable])),
          s"throwSync=$throwSync transportRes=$transportRes"
        )
      }
    }
  }

  test("OidcDiscovery parses valid discovery documents, rejects fragments, and builds authorization URLs") {
    val parsed = OidcDiscovery.parse(discovery, allowHttp = false)
    assertEquals(
      parsed,
      Right(
        OidcRelyingParty.Discovered(
          issuer = issuer,
          authorizationEndpoint = s"$issuer/authorize",
          tokenEndpoint = s"$issuer/token",
          jwksUri = "https://keys.example.com/jwks"
        )
      )
    )

    assert(
      OidcDiscovery
        .validateEndpoint("authorization_endpoint", s"$issuer/authorize#frag", allowHttp = false)
        .isLeft
    )
    assert(
      OidcDiscovery
        .parse(discoveryWith(authorization = s"$issuer/authorize#frag"), allowHttp = false)
        .isLeft
    )

    val builtUrl = parsed.flatMap(doc =>
      OidcDiscovery.authorizationUrl(config, doc, state = "st-1", nonce = "n-1", challenge = "ch-1")
    )
    assert(builtUrl.exists(_.startsWith(s"$issuer/authorize?")), builtUrl.toString)
    assert(builtUrl.exists(_.contains("state=st-1")), builtUrl.toString)
    assert(builtUrl.exists(_.contains("nonce=n-1")), builtUrl.toString)
    assert(builtUrl.exists(_.contains("code_challenge=ch-1")), builtUrl.toString)

    val reservedDoc = OidcRelyingParty.Discovered(
      issuer = issuer,
      authorizationEndpoint = s"$issuer/authorize?state=forged",
      tokenEndpoint = s"$issuer/token",
      jwksUri = "https://keys.example.com/jwks"
    )
    assert(
      OidcDiscovery
        .authorizationUrl(config, reservedDoc, state = "st-1", nonce = "n-1", challenge = "ch-1")
        .isLeft
    )
  }
}
