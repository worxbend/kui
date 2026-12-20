package kui.gateway.api.auth

import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.decode
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.{asStringAlways, basicRequest}
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody

import kui.config.{AuthConfig, AuthType}
import kui.contracts.ErrorEnvelope
import kui.gateway.api.openapi.DocsRoutes
import kui.gateway.api.routing.RbacPreCheck
import kui.gateway.api.{GatewayTestServer, MessageStreamRoutes}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.contract.dto.AuthMeResponse
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.KuiError
import kui.kernel.{ServiceId, UserName}
import kui.observability.Correlation
import kui.security.{Principal, PrincipalKind, SignedPrincipal}
import kui.testkit.KuiIOSuite

final class AuthenticationBoundarySuite extends KuiIOSuite {
  private val protectedRead = endpoint.get
    .in("api" / "v1" / "protected")
    .out(stringBody)
    .serverLogicSuccess[IO](_ => IO.pure("private"))
  private val protectedWrite = endpoint.post
    .in("api" / "v1" / "protected")
    .out(stringBody)
    .serverLogicSuccess[IO](_ => IO.pure("changed"))

  test("anonymous session creation is throttled without blocking existing sessions") {
    GatewayTestServer.resource().use { server =>
      for {
        me <- server.get("/api/v1/auth/me")
        cookie = me.header("Set-Cookie").get.takeWhile(_ != ';')
        flood <- (1 to 30).toList.traverse(_ => server.get("/api/v1/auth/me"))
        retained <- server.get("/api/v1/auth/me", Map("Cookie" -> cookie))
      } yield {
        assertEquals(flood.last.code.code, 429)
        assertEquals(flood.last.header("Set-Cookie"), None)
        val retryAfter = flood.last
          .header("Retry-After")
          .flatMap(_.toIntOption)
          .getOrElse(fail(s"missing integer Retry-After on 429: ${flood.last.headers}"))
        assert(retryAfter >= 1 && retryAfter <= 60, s"unexpected Retry-After: $retryAfter")
        assertEquals(retained.header("Retry-After"), None)
        val throttled = decode[ErrorEnvelope](flood.last.body)
          .fold(err => fail(s"${flood.last.body} (${err.getMessage})"), identity)
        assertEquals(throttled.code, SessionMiddleware.AuthRateLimitedCode)
        assertEquals(throttled.retryable, true)
        assert(throttled.correlationId.nonEmpty, throttled.toString)
        assertEquals(flood.last.header(Correlation.HeaderName), Some(throttled.correlationId))
        assertEquals(retained.code.code, 200)
      }
    }
  }

  test("a throttled sender cannot spend the global session budget for other clients") {
    val auth = AuthConfig.Default.copy(trustedProxies = Set("127.0.0.1", "::1"))
    GatewayTestServer.resource(auth = auth).use { server =>
      for {
        flood <- (1 to 600).toList
          .traverse(_ => server.get("/api/v1/auth/me", Map("X-Forwarded-For" -> "198.51.100.1")))
        other <- server.get("/api/v1/auth/me", Map("X-Forwarded-For" -> "198.51.100.2"))
      } yield {
        assertEquals(flood.count(_.code.code == 200), 30)
        assert(flood.drop(30).forall(_.code.code == 429))
        assert(flood.drop(30).forall(_.header("Set-Cookie").isEmpty))
        assertEquals(other.code.code, 200, other.body)
        assert(other.header("Set-Cookie").isDefined)
      }
    }
  }

  List(AuthType.Form, AuthType.Oidc).foreach { mode =>
    test(s"$mode without RBAC still requires authentication for reads and writes") {
      GatewayTestServer
        .resource(auth = AuthConfig(mode, Nil, None), extraRoutes = List(protectedRead, protectedWrite))
        .use { server =>
          for {
            me <- server.get("/api/v1/auth/me")
            csrf = decode[AuthMeResponse](me.body).toOption.get.csrfToken
            cookie = me.header("Set-Cookie").get.takeWhile(_ != ';')
            read <- server.get("/api/v1/protected", Map("Cookie" -> cookie))
            write <- server.post(
              "/api/v1/protected",
              Map("Cookie" -> cookie, SessionMiddleware.CsrfHeaderName -> csrf)
            )
            info <- server.get("/api/v1/info")
            settings <- server.get("/api/v1/auth/settings")
          } yield {
            assertEquals(read.code.code, 401)
            assertEquals(write.code.code, 401)
            assertEquals(info.code.code, 200)
            assertEquals(settings.code.code, 200)
          }
        }
    }
  }

  test("authentication-disabled deployments retain anonymous access") {
    GatewayTestServer.resource(extraRoutes = List(protectedRead)).use { server =>
      server.get("/api/v1/protected").map(response => assertEquals(response.code.code, 200))
    }
  }

  test("a signed-in session accesses mounted APIs but still needs CSRF for writes") {
    GatewayTestServer
      .resource(
        basePath = "/console",
        auth = AuthConfig(AuthType.Form, Nil, None),
        extraRoutes = List(protectedRead, protectedWrite)
      )
      .use { server =>
        for {
          now <- IO.realTimeInstant
          session <- server.sessions.create(
            Principal(UserName.unsafe("ada"), Set.empty, PrincipalKind.Session),
            now
          )
          headers = Map("Cookie" -> s"${SessionMiddleware.CookieName}=${session.id.value}")
          read <- server.get("/console/api/v1/protected", headers)
          forged <- server.post("/console/api/v1/protected", headers)
          write <- server.post(
            "/console/api/v1/protected",
            headers.updated(SessionMiddleware.CsrfHeaderName, session.csrfSecret.value)
          )
          anonymous <- server.get("/console/api/v1/protected")
        } yield {
          assertEquals(read.code.code, 200)
          assertEquals(forged.code.code, 403)
          assertEquals(forged.header("Retry-After"), None)
          assertEquals(write.code.code, 200)
          assertEquals(anonymous.code.code, 401)
          assertEquals(anonymous.header("Retry-After"), None)
        }
      }
  }

  test("build info and auth settings agree in a secured deployment") {
    GatewayTestServer.resource(auth = AuthConfig(AuthType.Form, Nil, None)).use { server =>
      server.get("/api/v1/info").map { response =>
        assertEquals(
          io.circe.parser.parse(response.body).toOption.get.hcursor.get[String]("authType"),
          Right("form")
        )
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Every exit a matched endpoint has goes through the same boundary
  // -----------------------------------------------------------------------------------------------

  /** A protected write with a JSON body, so that a malformed body is a decode failure on a matched endpoint.
    */
  private val protectedJson = endpoint.post
    .in("api" / "v1" / "protected-json")
    .in(jsonBody[Map[String, String]])
    .out(stringBody)
    .serverLogicSuccess[IO](_ => IO.pure("accepted"))

  /** The merged document and Swagger UI, mounted exactly as the composition root mounts them. */
  private val docs =
    DocsRoutes[IO](DocsRoutes.document[IO](Nil, List("/")).fold(problem => fail(problem), identity), "")

  /** A client that must never be called: the relay below refuses every request before opening a stream. */
  private val unreachable: ServiceClient[IO] = new ServiceClient[IO] {
    val service: ServiceId = ServiceId.unsafe("message")
    def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

    def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
        ctx: CallContext
    ): IO[Either[KuiError, O]] = IO.raiseError(new AssertionError("the upstream was called"))

    def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
        ctx: CallContext
    ): IO[Either[KuiError, O]] = IO.raiseError(new AssertionError("the upstream was called"))

    def stream[I](
        endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
        input: I
    )(ctx: CallContext): Stream[IO, SseEvent] = Stream.raiseError[IO](new AssertionError("streamed"))
  }

  /** The message browse relay behind an RBAC check that refuses everybody — a refusal in its security logic.
    */
  private val deniedRelay = MessageStreamRoutes[IO](unreachable, RbacPreCheck.denyAll[IO]("not for you"))

  private val streamPath = "/api/v1/clusters/prod-eu/topics/orders/messages/stream"

  private def anonymousSession(server: GatewayTestServer.Running): IO[Map[String, String]] =
    server.get("/api/v1/auth/me").map { me =>
      Map(
        "Cookie" -> me.header("Set-Cookie").getOrElse(fail("no session cookie")).takeWhile(_ != ';'),
        SessionMiddleware.CsrfHeaderName ->
          decode[AuthMeResponse](me.body).fold(error => fail(error.getMessage), _.csrfToken)
      )
    }

  private def signedIn(server: GatewayTestServer.Running): IO[Map[String, String]] =
    for {
      now <- IO.realTimeInstant
      session <- server.sessions.create(
        Principal(UserName.unsafe("ada"), Set.empty, PrincipalKind.Session),
        now
      )
    } yield Map(
      "Cookie" -> s"${SessionMiddleware.CookieName}=${session.id.value}",
      SessionMiddleware.CsrfHeaderName -> session.csrfSecret.value
    )

  private def codeOf(body: String): String =
    decode[ErrorEnvelope](body).fold(error => fail(s"$body (${error.getMessage})"), _.code)

  test("the API documentation requires sign-in wherever the API does") {
    // Swagger UI and the document it renders list every path, parameter and schema the gateway serves.
    // They sit outside `/api/v1`, and the authentication rule used to stop at that prefix.
    GatewayTestServer.resource(auth = AuthConfig(AuthType.Form, Nil, None), extraRoutes = docs).use { server =>
      for {
        ui <- server.getWithoutFollowing("/api/docs")
        uiAssets <- server.get("/api/docs/")
        yaml <- server.get("/api/docs/docs.yaml")
        merged <- server.get("/api/v1/openapi.json")
        headers <- signedIn(server)
        uiSignedIn <- server.get("/api/docs/", headers)
        yamlSignedIn <- server.get("/api/docs/docs.yaml", headers)
        mergedSignedIn <- server.get("/api/v1/openapi.json", headers)
      } yield {
        List(ui, uiAssets, yaml, merged).foreach { response =>
          assertEquals(response.code.code, 401, response.body)
          assertEquals(codeOf(response.body), "KUI-UNAUTHENTICATED")
          assertEquals(response.header("Cache-Control"), Some("no-store"))
          assertEquals(response.header("X-Content-Type-Options"), Some("nosniff"))
        }
        assertEquals(uiSignedIn.code.code, 200, uiSignedIn.body)
        assertEquals(uiSignedIn.header("Cache-Control"), Some("no-store"))
        assertEquals(uiSignedIn.header("X-Content-Type-Options"), Some("nosniff"))
        assertEquals(yamlSignedIn.code.code, 200, yamlSignedIn.body)
        assertEquals(yamlSignedIn.header("Cache-Control"), Some("no-store"))
        assertEquals(yamlSignedIn.header("X-Content-Type-Options"), Some("nosniff"))
        assertEquals(mergedSignedIn.code.code, 200, mergedSignedIn.body)
        assertEquals(mergedSignedIn.header("Cache-Control"), Some("no-store"))
        assertEquals(mergedSignedIn.header("X-Content-Type-Options"), Some("nosniff"))
      }
    }
  }

  test("a deployment without sign-in still serves its documentation to anyone") {
    GatewayTestServer.resource(extraRoutes = docs).use { server =>
      server.get("/api/docs/docs.yaml").map(response => assertEquals(response.code.code, 200, response.body))
    }
  }

  test("a malformed write from somebody who has not signed in is 401, not a 400 describing the schema") {
    GatewayTestServer
      .resource(auth = AuthConfig(AuthType.Form, Nil, None), extraRoutes = List(protectedJson))
      .use { server =>
        for {
          anonymous <- anonymousSession(server)
          refused <- server.postJson("/api/v1/protected-json", "{not json", anonymous)
          headers <- signedIn(server)
          malformed <- server.postJson("/api/v1/protected-json", "{not json", headers)
          accepted <- server.postJson("/api/v1/protected-json", "{}", headers)
        } yield {
          assertEquals(refused.code.code, 401, refused.body)
          assertEquals(codeOf(refused.body), "KUI-UNAUTHENTICATED")
          // Once the boundary is satisfied, a malformed body is still the caller's own 400.
          assertEquals(malformed.code.code, 400, malformed.body)
          assertEquals(codeOf(malformed.body), "KUI-VALIDATION")
          assertEquals(accepted.code.code, 200, accepted.body)
        }
      }
  }

  test("a malformed write with no CSRF token is refused by the CSRF check before its body is described") {
    GatewayTestServer.resource(extraRoutes = List(protectedJson)).use { server =>
      for {
        headers <- anonymousSession(server)
        forged <- server.postJson(
          "/api/v1/protected-json",
          "{not json",
          headers.removed(SessionMiddleware.CsrfHeaderName)
        )
        malformed <- server.postJson("/api/v1/protected-json", "{not json", headers)
      } yield {
        assertEquals(forged.code.code, 403, forged.body)
        assertEquals(codeOf(forged.body), "KUI-FORBIDDEN")
        assertEquals(malformed.code.code, 400, malformed.body)
      }
    }
  }

  test("a route whose own security logic refuses still answers 401 to somebody who has not signed in") {
    // The stream relays run their RBAC check as security logic. Anonymous holds no role, so that check
    // refuses — and the caller used to be told 403 by these routes where every other route says 401.
    GatewayTestServer
      .resource(auth = AuthConfig(AuthType.Form, Nil, None), extraRoutes = deniedRelay)
      .use { server =>
        for {
          anonymous <- server.get(streamPath)
          headers <- signedIn(server)
          refused <- server.get(streamPath, headers)
        } yield {
          assertEquals(anonymous.code.code, 401, anonymous.body)
          assertEquals(codeOf(anonymous.body), "KUI-UNAUTHENTICATED")
          // Signed in, the route's own refusal is what the caller hears.
          assertEquals(refused.code.code, 403, refused.body)
          assertEquals(codeOf(refused.body), "KUI-FORBIDDEN")
        }
      }
  }

  test("without sign-in the relay's own refusal is unchanged") {
    GatewayTestServer.resource(extraRoutes = deniedRelay).use { server =>
      server.get(streamPath).map { response =>
        assertEquals(response.code.code, 403, response.body)
        assertEquals(codeOf(response.body), "KUI-FORBIDDEN")
      }
    }
  }

  test("a path or method nothing serves is still 404, signed in or not") {
    // The boundary answers only decode failures on an endpoint that matched. A failure that means "not this
    // endpoint" belongs to the router; answering it would stop every later endpoint from being tried.
    GatewayTestServer
      .resource(auth = AuthConfig(AuthType.Form, Nil, None), extraRoutes = List(protectedJson))
      .use { server =>
        for {
          unmatched <- server.get("/api/v1/nothing-serves-this")
          wrongMethod <- basicRequest
            .put(server.at("/api/v1/protected-json"))
            .response(asStringAlways)
            .send(server.backend)
        } yield {
          assertEquals(unmatched.code.code, 404, unmatched.body)
          assertEquals(wrongMethod.code.code, 404, wrongMethod.body)
        }
      }
  }

  test("the session and sign-in rules apply only under the deployment's own base path") {
    // The base path's segments used to be dropped by count, never compared, so `/elsewhere/api/v1/...` under
    // a `/kui` deployment was treated as `/kui/api/v1/...`.
    assert(SessionMiddleware.needsSession(List("kui", "api", "v1", "topics"), "/kui"))
    assert(!SessionMiddleware.needsSession(List("elsewhere", "api", "v1", "topics"), "/kui"))
    assert(!SessionMiddleware.needsSession(List("api", "v1", "topics"), "/kui"))
    assert(SessionMiddleware.needsSession(List("api", "v1", "topics"), ""))

    assert(SessionMiddleware.needsAuthentication(List("kui", "api", "v1", "topics"), "/kui"))
    assert(!SessionMiddleware.needsAuthentication(List("elsewhere", "api", "v1", "topics"), "/kui"))
  }

  test("which paths a deployment that requires sign-in protects") {
    val table = List(
      List("api", "v1", "topics") -> true,
      List("api", "v1", "openapi.json") -> true,
      List("api", "docs") -> true,
      List("api", "docs", "docs.yaml") -> true,
      List("api", "docs", "index.html") -> true,
      List("api", "v1", "info") -> false,
      List("api", "v1", "health", "live") -> false,
      List("api", "v1", "auth", "me") -> false,
      List("api", "v1", "auth", "login") -> false,
      List("api", "v1", "auth", "oidc", "callback") -> false,
      List("ui", "index.html") -> false,
      List("api", "documents") -> false
    )

    table.foreach { (path, expected) =>
      assertEquals(SessionMiddleware.needsAuthentication(path, ""), expected, path.mkString("/", "/", ""))
      assertEquals(
        SessionMiddleware.needsAuthentication("console" :: path, "/console"),
        expected,
        s"/console${path.mkString("/", "/", "")}"
      )
    }
  }
}
