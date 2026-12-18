package kui.identity.api

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.syntax.all.*
import io.circe.parser
import munit.CatsEffectSuite
import sttp.client4.*
import sttp.model.{Method, StatusCode}

import kui.contracts.KuiEndpoint
import kui.contracts.capability.ServiceCapabilities
import kui.identity.api.IdentityTestServer.*
import kui.identity.application.{IdentityConfig, ProviderSummary}
import kui.identity.contract.dto.*
import kui.identity.domain.{AuthMode, PasswordRules}
import kui.kernel.error.{DomainError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, Secret, ServiceId}
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind, RequestDigest, RequestDigests, SignedPrincipal}

/** `IdentityApi.routes` behind `IdentityApi.interceptors`, driven over HTTP through Tapir's stub interpreter.
  *
  * `IdentityMappingSuite` proves the wire shapes one function at a time; this suite proves what only exists
  * once the routes, the principal check and the error chain are assembled: that every published endpoint is
  * served, that a call the gateway did not sign for *this* service and *this* body is refused before a
  * password is compared or a provider is asked anything, and that a failure leaves as an envelope carrying
  * nothing the caller sent.
  */
final class IdentityRoutesSuite extends CatsEffectSuite {

  /** Anyone in the group `platform`, from the login form or from the provider, is an operator on `local`. */
  private val policy: RbacPolicy =
    RbacPolicy(
      List(
        Role(
          name = Operators,
          clusters = Set(ClusterId.unsafe("local")),
          subjects = List(
            Subject(Provider.Form, SubjectKind.Group, "platform", isRegex = false),
            Subject(Provider.Oauth, SubjectKind.Group, "platform", isRegex = false)
          ),
          permissions = List(RbacPolicy.allPermission(Resource.Topic, Some(ResourcePattern.Everything)))
        )
      ),
      None
    )

  private val form: IdentityConfig = IdentityConfig(AuthMode.Form, None, policy)

  private val oidc: IdentityConfig = IdentityConfig(AuthMode.Oidc, Some(ProviderSummary("Example")), policy)

  private val credentials: LoginRequest = LoginRequest("ada", Password)

  private def decode[A: io.circe.Decoder](response: Response[String]): A =
    parser.decode[A](response.body).fold(error => fail(s"${error.getMessage} in ${response.body}"), identity)

  /** The two fields of an error envelope a caller acts on: the code and the message. */
  private def envelope(response: Response[String]): (String, String) = {
    val cursor = json(response).hcursor
    (
      cursor.get[String]("code").fold(error => fail(s"no code in ${response.body}: $error"), identity),
      cursor.get[String]("message").fold(error => fail(s"no message in ${response.body}: $error"), identity)
    )
  }

  private def assertRefusedWith(response: Response[String], error: KuiError): Unit = {
    assertEquals(response.code.code, error.code.httpStatus, response.body)
    assertEquals(envelope(response), (error.code.wire, error.message), response.body)
  }

  // -----------------------------------------------------------------------------------------------
  // (1) What is served
  // -----------------------------------------------------------------------------------------------

  test("every documented endpoint is served, and nothing undocumented is") {
    rig(form).map { rig =>
      // Name, method and path template: `show` also renders the server-side inputs a route adds (the request
      // context, the correlation header), which are implementation rather than contract.
      val served = rig.routes.map(route =>
        (route.endpoint.info.name, route.endpoint.method, route.endpoint.showPathTemplate())
      )
      val documented = IdentityApi
        .documented[IO]
        .map(endpoint => (endpoint.info.name, endpoint.method, endpoint.showPathTemplate()))

      assertEquals(served.size, documented.size, served.mkString("\n"))
      assertEquals(served.toSet, documented.toSet)
    }
  }

  test("GET /capabilities answers unsigned with this service's id and no clusters") {
    rig(form)
      .flatMap(rig => send(rig, basicRequest.get(address("/capabilities"))))
      .map { response =>
        assertEquals(response.code, StatusCode.Ok, response.body)
        assertEquals(decode[ServiceCapabilities](response), ServiceCapabilities(IdentityApi.Id, Map.empty))
        assertEquals(json(response).hcursor.get[String]("service"), Right("identity"))
      }
  }

  test("GET /settings describes the deployment's sign-in and nothing more") {
    rig(oidc).flatMap(rig => get(rig, settingsPath)).map { response =>
      assertEquals(response.code, StatusCode.Ok, response.body)
      assertEquals(
        decode[AuthSettingsDto](response),
        AuthSettingsDto("oidc", Some("Example"), rbacEnabled = true)
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // (2) Authentication happens first
  // -----------------------------------------------------------------------------------------------

  /** One call to one route, described well enough to be signed correctly or deliberately not. */
  final private case class Call(method: Method, path: String, body: Option[Array[Byte]]) {

    def digest: RequestDigest =
      body.fold(RequestDigest.ofRequestLine(method.method, path))(RequestDigests.of(method.method, path, _))

    def request(token: Option[SignedPrincipal]): Request[Either[String, String]] = {
      val bare = basicRequest.method(method, address(path))
      val bodied =
        body.fold(bare)(bytes => bare.body(new String(bytes, "UTF-8")).contentType("application/json"))
      token.fold(bodied)(signed => bodied.header(KuiEndpoint.PrincipalHeader, signed.value))
    }
  }

  private val calls: List[Call] = List(
    Call(Method.POST, loginPath, Some(kui.http.principal.SecuredRoutes.bodyBytes(credentials))),
    Call(
      Method.POST,
      passwordPath,
      Some(kui.http.principal.SecuredRoutes.bodyBytes(ChangePasswordRequest("challenge", "a" * 16)))
    ),
    Call(Method.GET, permissionsPath, None),
    Call(Method.POST, oidcStartPath, None),
    Call(
      Method.POST,
      oidcCallbackPath,
      Some(kui.http.principal.SecuredRoutes.bodyBytes(OidcCallbackRequest("the-code", "the-state")))
    )
  )

  /** Every way of presenting a token the service must not accept, each paired with a description. */
  private def badTokens(call: Call): List[(String, IO[Option[SignedPrincipal]])] = List(
    "no principal header" -> IO.pure(None),
    "a header that is not a token" -> IO.pure(SignedPrincipal.from("not-a-token").toOption),
    "a token signed with a key nobody here trusts" -> token(call.digest, signer = forger).map(Some(_)),
    "a token for another service" -> token(call.digest, audience = ServiceId.unsafe("topic")).map(Some(_)),
    "an expired token" -> token(call.digest, validFor = 60.seconds, issuedAgo = 10.minutes).map(Some(_))
  )

  test("an unsigned, misdirected or expired token is a 401 before any use case consults anything") {
    List(form, oidc).traverse_ { config =>
      calls.traverse_ { call =>
        badTokens(call).traverse_ { case (what, presented) =>
          for {
            rig <- rig(config)
            signed <- presented
            response <- send(rig, call.request(signed))
            consulted <- rig.dependencyCalls
          } yield {
            val label = s"${call.method} ${call.path} with $what under ${config.mode.wire}"
            assertEquals(response.code, StatusCode.Unauthorized, s"$label: ${response.body}")
            assertEquals(envelope(response)._1, ErrorCode.Unauthenticated.wire, label)
            assertEquals(consulted, 0, s"$label reached a dependency")
          }
        }
      }
    }
  }

  test("the same calls, correctly signed, do reach the use case: the refusals above are not vacuous") {
    for {
      formRig <- rig(form)
      login <- post(formRig, loginPath, credentials)
      looked <- formRig.directory.lookups.get
      oidcRig <- rig(oidc)
      started <- postEmpty(oidcRig, oidcStartPath)
      asked <- oidcRig.provider.starts.get
    } yield {
      assertEquals(login.code, StatusCode.Ok, login.body)
      assertEquals(looked, 1)
      assertEquals(started.code, StatusCode.Ok, started.body)
      assertEquals(asked.size, 1)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // (3) A bodied call's token covers its body
  // -----------------------------------------------------------------------------------------------

  test("a login whose token was signed over another body is refused, and no password is compared") {
    for {
      rig <- rig(form)
      signed <- token(bodyDigest("POST", loginPath, LoginRequest("ada", "a different password")))
      response <- postSigned(rig, loginPath, credentials, signed)
      consulted <- rig.dependencyCalls
    } yield {
      assertEquals(response.code, StatusCode.Unauthorized, response.body)
      assertEquals(consulted, 0)
    }
  }

  test("a password change whose token was signed over another body is refused, and nothing is hashed") {
    val request = ChangePasswordRequest("challenge", "a brand new passphrase")

    for {
      rig <- rig(form)
      signed <- token(bodyDigest("POST", passwordPath, request.copy(newPassword = "another new passphrase")))
      response <- postSigned(rig, passwordPath, request, signed)
      consulted <- rig.dependencyCalls
    } yield {
      assertEquals(response.code, StatusCode.Unauthorized, response.body)
      assertEquals(consulted, 0)
    }
  }

  test("an OIDC callback whose token was signed over another body is refused, and the provider is not asked") {
    for {
      rig <- rig(oidc)
      signed <- token(bodyDigest("POST", oidcCallbackPath, OidcCallbackRequest("stolen-code", "the-state")))
      response <- postSigned(rig, oidcCallbackPath, OidcCallbackRequest("the-code", "the-state"), signed)
      consulted <- rig.dependencyCalls
    } yield {
      assertEquals(response.code, StatusCode.Unauthorized, response.body)
      assertEquals(consulted, 0)
    }
  }

  test("a bodied call signed over its request line alone is refused, because the body is part of the call") {
    List(
      loginPath -> new String(kui.http.principal.SecuredRoutes.bodyBytes(credentials), "UTF-8"),
      oidcCallbackPath -> String(
        kui.http.principal.SecuredRoutes.bodyBytes(OidcCallbackRequest("the-code", "the-state")),
        "UTF-8"
      )
    ).traverse_ { case (path, body) =>
      for {
        rig <- rig(oidc)
        signed <- token(RequestDigest.ofRequestLine("POST", path))
        response <- postRaw(rig, path, body, Some(signed))
        consulted <- rig.dependencyCalls
      } yield {
        assertEquals(response.code, StatusCode.Unauthorized, s"$path: ${response.body}")
        assertEquals(consulted, 0, path)
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // (4) What each route does with a verified call
  // -----------------------------------------------------------------------------------------------

  test("permissions answer for the principal the gateway signed, not for a fixed one") {
    val held = Principal(Ada, Set(Operators), PrincipalKind.Session)
    val expected = PermissionsResponse(Rbac.grants(policy, held).map(IdentityMapping.grant))

    for {
      rig <- rig(form)
      operator <- get(rig, permissionsPath, Set(Operators))
      nobody <- get(rig, permissionsPath)
    } yield {
      assertEquals(operator.code, StatusCode.Ok, operator.body)
      assertEquals(decode[PermissionsResponse](operator), expected)
      assertEquals(expected.permissions.map(_.clusters), List(List("local")))
      // The same request line, a token without the role: the role in the token is what was answered.
      assertEquals(nobody.code, StatusCode.Ok, nobody.body)
      assertEquals(decode[PermissionsResponse](nobody), PermissionsResponse(Nil))
    }
  }

  test("a right password renders SignedIn with the resolved roles, sorted") {
    for {
      rig <- rig(form, accounts = List(account(groups = Set("platform"))))
      response <- post(rig, loginPath, credentials)
    } yield {
      assertEquals(response.code, StatusCode.Ok, response.body)
      assertEquals(
        decode[LoginResponse](response),
        LoginResponse.SignedIn(IdentityPrincipalDto("ada", List("operators"), PrincipalKind.Session.wire))
      )
      assert(!response.body.contains(Password), response.body)
    }
  }

  test("an account that must change its password renders PasswordChangeRequired, and the challenge works") {
    for {
      rig <- rig(form, accounts = List(account(mustChangePassword = true)))
      login <- post(rig, loginPath, credentials)
      challenge = decode[LoginResponse](login) match {
        case LoginResponse.PasswordChangeRequired(value) => value
        case other => fail(s"expected a required password change, got $other")
      }
      changed <- post(rig, passwordPath, ChangePasswordRequest(challenge, "a brand new passphrase"))
      stored <- rig.directory.snapshot
    } yield {
      assertEquals(login.code, StatusCode.Ok, login.body)
      assert(!login.body.contains("principal"), login.body)
      assert(changed.code.isSuccess, s"${changed.code}: ${changed.body}")
      assertEquals(stored.get("ada").map(_.mustChangePassword), Some(false))
    }
  }

  test("OIDC start hands back the provider's address and the state; the callback with it signs Ada in") {
    for {
      rig <- rig(oidc, providerGroups = Set("platform"))
      started <- postEmpty(rig, oidcStartPath)
      redirect = decode[OidcStartResponse](started)
      asked <- rig.provider.starts.get
      callback <- post(rig, oidcCallbackPath, OidcCallbackRequest("the-code", redirect.state))
      exchanged <- rig.provider.completions.get
    } yield {
      assertEquals(started.code, StatusCode.Ok, started.body)
      assertEquals(asked, List(redirect.state))
      assertEquals(redirect.authorizationUrl, s"$AuthorizeUrl?state=${redirect.state}")
      assertEquals(callback.code, StatusCode.Ok, callback.body)
      assertEquals(exchanged, List("the-code"))
      assertEquals(
        decode[LoginResponse](callback),
        LoginResponse.SignedIn(IdentityPrincipalDto("ada", List("operators"), PrincipalKind.Session.wire))
      )
      // Nothing the provider uses to prove the flow leaves the service.
      assert(!callback.body.contains("the-verifier"), callback.body)
      assert(!callback.body.contains("the-nonce"), callback.body)
    }
  }

  test("an OIDC callback with a state this process never issued is refused without asking the provider") {
    for {
      rig <- rig(oidc)
      response <- post(rig, oidcCallbackPath, OidcCallbackRequest("the-code", "a-forged-state"))
      exchanged <- rig.provider.completions.get
    } yield {
      assertEquals(response.code, StatusCode.Unauthorized, response.body)
      assertEquals(envelope(response)._1, ErrorCode.Unauthenticated.wire)
      assertEquals(exchanged, Nil)
      assert(!response.body.contains("a-forged-state"), response.body)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Failures leave as envelopes, and carry nothing the caller sent
  // -----------------------------------------------------------------------------------------------

  test("a wrong password is the use case's refusal, as a 401 envelope that does not echo the password") {
    val wrong = LoginRequest("ada", "hunter2-is-not-it")

    rig(form).flatMap(rig => post(rig, loginPath, wrong)).map { response =>
      assertRefusedWith(response, kui.identity.application.LoginUseCase.Refusal)
      assert(!response.body.contains(wrong.password), response.body)
    }
  }

  test("a new password that breaks the rules is a validation envelope that does not echo it") {
    val short = "tiny-pw"
    val expected: KuiError =
      PasswordRules.check(Secret(short)).fold(DomainError.fromValidation, _ => fail("expected a refusal"))

    rig(form).flatMap(rig => post(rig, passwordPath, ChangePasswordRequest("challenge", short))).map {
      response =>
        assertRefusedWith(response, expected)
        assert(!response.body.contains(short), response.body)
    }
  }

  test("a body that is not JSON is a 400 from the error chain, and the secret in it is not repeated") {
    val leaked = "s3cret-in-a-broken-body"

    for {
      rig <- rig(form)
      signed <- token(RequestDigest.ofRequestLine("POST", loginPath))
      response <- postRaw(rig, loginPath, s"""{"username":"ada","password":"$leaked"""", Some(signed))
      consulted <- rig.dependencyCalls
    } yield {
      assertEquals(response.code, StatusCode.BadRequest, response.body)
      assertEquals(envelope(response)._1, ErrorCode.Validation.wire, response.body)
      assert(!response.body.contains(leaked), response.body)
      assertEquals(consulted, 0)
    }
  }

  test("a dependency that throws is a 500 envelope; the exception's text and the password stay inside") {
    rig(form, brokenDirectory = true).flatMap(rig => post(rig, loginPath, credentials)).map { response =>
      assertEquals(response.code, StatusCode.InternalServerError, response.body)
      assertEquals(envelope(response)._1, ErrorCode.Internal.wire, response.body)
      assert(!response.body.contains(Canary), response.body)
      assert(!response.body.contains(Password), response.body)
    }
  }
}
