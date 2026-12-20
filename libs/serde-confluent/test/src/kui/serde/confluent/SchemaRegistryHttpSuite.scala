package kui.serde.confluent

import cats.data.NonEmptyList
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.StatusCode

import kui.config.{SafeUrl, UpstreamAuthConfig}
import kui.http.upstream.UpstreamCredentials
import kui.kernel.Secret
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.testkit.{KuiIOSuite, RedactionAssertions}

/** What the registry client does with each answer a registry can give.
  *
  * A stub rather than a running registry: every promise here is a promise about a *response*, and a real
  * registry is the slowest possible way to produce one — and cannot be made to produce most of them at all.
  */
final class SchemaRegistryHttpSuite extends KuiIOSuite {

  private val base: SafeUrl = SafeUrl.unsafe("http://registry:8081")

  private def registry(
      auth: SchemaRegistryAuth = SchemaRegistryAuth.Anonymous
  )(respond: PartialFunction[String, (StatusCode, String)]): SchemaRegistry[IO] = {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val path = "/" + request.uri.path.mkString("/")
        val (status, body) = respond.applyOrElse(path, (missing: String) => (StatusCode.NotFound, missing))
        IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody])
      }
    SchemaRegistry.http[IO](backend, base, auth)
  }

  test("a schema fetched by id keeps its text verbatim and takes its id from the request") {
    val client = registry() { case "/schemas/ids/7" =>
      (StatusCode.Ok, """{"schema":"\"string\"","schemaType":"AVRO"}""")
    }
    client.schemaById(7).map(assertEquals(_, Right(RegistrySchema(7, SchemaType.Avro, "\"string\""))))
  }

  test("a schema with no schemaType field is Avro, because that is what the registry means by omitting it") {
    val client = registry() { case "/schemas/ids/1" => (StatusCode.Ok, """{"schema":"\"int\""}""") }
    client.schemaById(1).map(_.map(_.schemaType)).assertEquals(Right(SchemaType.Avro))
  }

  test("a schema id the registry does not have is a not-found, not an infrastructure failure") {
    val client = registry() { case "/never" => (StatusCode.Ok, "") }
    client.schemaById(99).map {
      case Left(error) => assertEquals(error.code, ErrorCode.SchemaNotFound)
      case Right(found) => fail(s"expected a not-found, got $found")
    }
  }

  test("a subject that does not exist is an answer, not a failure") {
    val client = registry() { case "/never" => (StatusCode.Ok, "") }
    client.latestForSubject("orders-value").assertEquals(Right(None))
  }

  test("the latest version of a subject carries the id from the response body") {
    val client = registry() { case "/subjects/orders-value/versions/latest" =>
      (StatusCode.Ok, """{"subject":"orders-value","version":4,"id":31,"schema":"\"string\""}""")
    }
    client.latestForSubject("orders-value").map(_.map(_.map(_.id))).assertEquals(Right(Some(31)))
  }

  test("a rejected credential is reported as an authentication failure against the named upstream") {
    val client = registry() { case "/schemas/ids/1" => (StatusCode.Unauthorized, "nope") }
    client.schemaById(1).assertEquals(Left(InfrastructureError.AuthFailed(SchemaRegistry.UpstreamName)))
  }

  test("a 500 carries the status and never the registry's response body") {
    val client = registry() { case "/schemas/ids/1" =>
      (StatusCode.InternalServerError, "postgres password=hunter2 refused")
    }
    client.schemaById(1).map {
      case Left(error) =>
        assertEquals(error, InfrastructureError.Upstream(SchemaRegistry.UpstreamName, 500))
        assert(!error.message.contains("hunter2"), error.message)
      case Right(found) => fail(s"expected an upstream failure, got $found")
    }
  }

  test("an answer that is not the shape the registry documents is reported as such, not parsed hopefully") {
    val client = registry() { case "/schemas/ids/1" => (StatusCode.Ok, """{"unexpected":true}""") }
    client.schemaById(1).map {
      // The sentence has to be in `message`, not in a `cause` field the user never sees: an operator whose
      // "registry" is really a proxy's error page learns nothing from "schema-registry could not be reached".
      case Left(error) => assert(error.message.contains("could not be understood"), error.message)
      case Right(found) => fail(s"expected a parse failure, got $found")
    }
  }

  test("basic credentials are sent, and a registry that requires them answers") {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val authorized = request.headers.exists(header =>
          header.name == "Authorization" && header.value.startsWith("Basic ")
        )
        val response =
          if authorized then ResponseStub.adjust("""{"schema":"\"string\""}""", StatusCode.Ok)
          else ResponseStub.adjust("", StatusCode.Unauthorized)
        IO.pure(response: sttp.client4.Response[StubBody])
      }
    SchemaRegistry
      .http[IO](backend, base, SchemaRegistryAuth.Basic("kui", "secret"))
      .schemaById(3)
      .map(_.map(_.id))
      .assertEquals(Right(3))
  }

  test("a transport failure becomes an unreachable upstream, and its sentence names only the upstream") {
    val canary = "https://user:registry-secret@registry.internal"
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](new java.net.ConnectException(canary))
      )
    SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous).schemaById(1).map {
      case Left(InfrastructureError.Unreachable(upstream, cause)) =>
        assertEquals(upstream, SchemaRegistry.UpstreamName)
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("registry-secret"), cause)
        assertEquals(
          InfrastructureError.Unreachable(upstream, cause).message,
          "schema-registry could not be reached"
        )
      case other => fail(s"expected an unreachable upstream, got $other")
    }
  }

  test("the subject of a topic is the topic, a dash, and which half of the record it is") {
    assertEquals(SchemaRegistry.subjectFor("orders-v2", "value"), "orders-v2-value")
    assertEquals(SchemaRegistry.subjectFor("orders-v2", "key"), "orders-v2-key")
  }

  test("SchemaRegistryAuth and SchemaRegistryConfig redact passwords and bearer tokens in toString") {
    val password = "kui-super-secret-password"
    val token = "kui-super-secret-bearer-token"

    val basic = SchemaRegistryAuth.Basic("kui-user", password)
    val basicFromSecret = SchemaRegistryAuth.basic("kui-user", Secret(password))
    val bearer = SchemaRegistryAuth.Bearer(token)
    val bearerFromSecret = SchemaRegistryAuth.bearer(Secret(token))

    assertEquals(SchemaRegistryAuth.Anonymous.toString, "Anonymous")
    assertEquals(SchemaRegistryAuth.External.toString, "External")
    assertEquals(basic.toString, "Basic(kui-user, ***)")
    assertEquals(basicFromSecret, basic)
    assertEquals(bearer.toString, "Bearer(***)")
    assertEquals(bearerFromSecret, bearer)

    RedactionAssertions.assertNoLeak(basic.toString, password)
    RedactionAssertions.assertNoLeak(bearer.toString, token)

    val basicConfig = SchemaRegistryConfig(NonEmptyList.one(base), auth = basic)
    val bearerConfig = SchemaRegistryConfig(NonEmptyList.one(base), auth = bearer)
    val externalConfig = SchemaRegistryConfig(NonEmptyList.one(base), auth = SchemaRegistryAuth.External)

    RedactionAssertions.assertNoLeak(basicConfig.toString, password)
    RedactionAssertions.assertNoLeak(bearerConfig.toString, token)
    assert(basicConfig.toString.contains("Basic(kui-user, ***)"), basicConfig.toString)
    assert(bearerConfig.toString.contains("Bearer(***)"), bearerConfig.toString)
    assert(externalConfig.toString.contains("External"), externalConfig.toString)
  }

  test(
    "every request sends the Schema Registry Accept header, disables redirects, and configures maxResponseBodyLength"
  ) {
    for {
      seenOptions <- Ref.of[IO, List[(Option[String], Boolean, Option[Long])]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val accept = request.headers.find(_.name.equalsIgnoreCase("Accept")).map(_.value)
          val followRedirects = request.options.followRedirects
          val maxLen = request.options.maxResponseBodyLength
          val body =
            if request.uri.path.startsWith(List("subjects")) then
              """{"subject":"orders-value","version":1,"id":5,"schema":"\"string\""}"""
            else """{"schema":"\"string\""}"""
          seenOptions
            .update(_ :+ (accept, followRedirects, maxLen))
            .as(ResponseStub.adjust(body, StatusCode.Ok))
        }
      defaultClient = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous)
      customClient = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous, 4096L)
      _ <- defaultClient.schemaById(5)
      _ <- customClient.latestForSubject("orders-value")
      observed <- seenOptions.get
    } yield assertEquals(
      observed,
      List(
        (Some(SchemaRegistry.AcceptHeader), false, Some(SchemaRegistry.DefaultMaxResponseBytes)),
        (Some(SchemaRegistry.AcceptHeader), false, Some(4096L))
      )
    )
  }

  test("3xx redirect responses are never followed and map to an upstream status error") {
    val statuses = List(StatusCode.Found, StatusCode.TemporaryRedirect)
    statuses.traverse_ { status =>
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          assertEquals(request.options.followRedirects, false)
          IO.pure(ResponseStub.adjust("redirecting", status): sttp.client4.Response[StubBody])
        }

      SchemaRegistry
        .http[IO](backend, base, SchemaRegistryAuth.Basic("kui", "secret"))
        .schemaById(1)
        .assertEquals(Left(InfrastructureError.Upstream(SchemaRegistry.UpstreamName, status.code)))
    }
  }

  test("baseUrl path, query parameters, and fragment are stripped from generated request URIs") {
    val dirtyBase = SafeUrl.unsafe(
      "https://registry.example.test:8443/apis/ccompat/v7?flag&token=kui-secret-query#section-frag"
    )
    for {
      seenUris <- Ref.of[IO, List[sttp.model.Uri]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val body =
            if request.uri.path.startsWith(List("subjects")) then
              """{"subject":"orders-value","version":1,"id":7,"schema":"\"string\""}"""
            else """{"schema":"\"string\""}"""
          seenUris.update(_ :+ request.uri).as(ResponseStub.adjust(body, StatusCode.Ok))
        }
      client = SchemaRegistry.http[IO](backend, dirtyBase, SchemaRegistryAuth.Anonymous)
      byId <- client.schemaById(7)
      bySubject <- client.latestForSubject("orders-value")
      uris <- seenUris.get
    } yield {
      assert(byId.isRight, byId.toString)
      assert(bySubject.isRight, bySubject.toString)
      assertEquals(
        uris.map(_.toString),
        List(
          "https://registry.example.test:8443/schemas/ids/7",
          "https://registry.example.test:8443/subjects/orders-value/versions/latest"
        )
      )
      uris.foreach { uri =>
        assertEquals(uri.querySegments, Nil)
        assertEquals(uri.fragment, None)
      }
    }
  }

  test("oversized registry responses are rejected before parsing, including multi-byte UTF-8 bodies") {
    val limit = 64L
    val oversizedAscii = s"""{"schema":"${"a" * 80}"}"""
    // 25 3-byte UTF-8 characters = 75 bytes (> 64), even though String.length is only 39 chars.
    val oversizedUtf8 = s"""{"schema":"${"\u20ac" * 25}"}"""

    def clientFor(body: String): SchemaRegistry[IO] = {
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, StatusCode.Ok)))
      SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous, limit)
    }

    for {
      ascii <- clientFor(oversizedAscii).schemaById(1)
      utf8 <- clientFor(oversizedUtf8).schemaById(1)
    } yield List(ascii, utf8).foreach {
      case Left(InfrastructureError.Remote(code, message, Nil)) =>
        assertEquals(code, ErrorCode.UpstreamUnavailable)
        assert(message.contains("exceeded its configured size limit"), message)
      case other => fail(s"expected size-limit Remote failure, got $other")
    }
  }

  test("StreamMaxLengthExceededException from the HTTP backend becomes a size-limit Remote failure") {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](
          new RuntimeException("stream failed", new StreamMaxLengthExceededException(64L))
        )
      )

    SchemaRegistry
      .http[IO](backend, base, SchemaRegistryAuth.Anonymous, 64L)
      .schemaById(1)
      .map {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("exceeded its configured size limit"), message)
        case other => fail(s"expected size-limit Remote failure, got $other")
      }
  }

  test("BoundedResponse.LimitExceeded from the HTTP stack is a size-limit failure too, not an unreachable") {
    // The registry used to keep its own copy of the cause walker, which had drifted and missed this refusal.
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.raiseError[sttp.client4.Response[StubBody]](
          new RuntimeException("stream failed", kui.http.upstream.BoundedResponse.LimitExceeded(64L))
        )
      )

    SchemaRegistry
      .http[IO](backend, base, SchemaRegistryAuth.Anonymous, 64L)
      .schemaById(1)
      .map {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("exceeded its configured size limit"), message)
        case other => fail(s"expected size-limit Remote failure, got $other")
      }
  }

  test("a multi-byte body exactly at the byte ceiling is accepted") {
    // `{"schema":"` + 9 x 3-byte euro + `"}` = 11 + 27 + 2 = 40 bytes, at a 40-byte limit: neither fast path
    // decides it, so this pins the exact comparison.
    val body = s"""{"schema":"${"\u20ac" * 9}"}"""
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, StatusCode.Ok)))

    SchemaRegistry
      .http[IO](backend, base, SchemaRegistryAuth.Anonymous, 40L)
      .schemaById(1)
      .map(result => assertEquals(result.map(_.definition), Right("\u20ac" * 9)))
  }

  test("latestForSubject rejects invalid or dot-segment subjects before issuing any HTTP request") {
    val invalidSubjects = List(
      "",
      "   ",
      ".",
      "..",
      " . ",
      " .. ",
      "orders/value",
      "orders\\value",
      "orders?format=raw",
      "orders#fragment",
      "../config",
      "orders\r\nvalue",
      "orders\u0000value",
      "orders\u007fvalue",
      "a" * 256
    )

    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.Ok)))
      client = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Basic("kui", "secret"))
      results <- invalidSubjects.traverse(subject => client.latestForSubject(subject).map(subject -> _))
      made <- calls.get
    } yield {
      assertEquals(made, 0, "invalid subjects must never reach the HTTP backend")
      results.foreach { (subject, result) =>
        result match {
          case Left(ApplicationError.Invalid(_, fields)) =>
            assertEquals(fields.map(_.field), List(Some("subject")), s"subject=$subject")
          case other => fail(s"expected ApplicationError.Invalid for subject '$subject', got $other")
        }
      }
    }
  }

  test("latestForSubject rejects path-traversal and URI-delimiter characters with zero HTTP calls") {
    val delimiterSubjects = List(
      "orders/value",
      "orders\\value",
      "orders?version=1",
      "orders#frag",
      "../config"
    )

    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.Ok)))
      client = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous)
      results <- delimiterSubjects.traverse(subject => client.latestForSubject(subject).map(subject -> _))
      made <- calls.get
    } yield {
      assertEquals(made, 0, "subjects containing '/', '\\', '?' or '#' must never reach the HTTP backend")
      results.foreach { (subject, result) =>
        assertEquals(
          result,
          Left(
            ApplicationError.Invalid(
              "schema registry subject must not contain '/', '\\', '?' or '#'",
              List(kui.kernel.error.FieldError.of("subject", "must not contain '/', '\\', '?' or '#'"))
            )
          ),
          s"subject=$subject"
        )
      }
    }
  }

  test("latestForSubject accepts a 255-character subject") {
    val subject = "a" * 255
    val client = registry() {
      case path if path == s"/subjects/$subject/versions/latest" =>
        (StatusCode.Ok, s"""{"subject":"$subject","version":1,"id":9,"schema":"\\"string\\""}""")
    }

    client.latestForSubject(subject).map(_.map(_.map(_.id))).assertEquals(Right(Some(9)))
  }

  test("schemaById rejects non-positive schema ids before issuing any HTTP request") {
    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.Ok)))
      client = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.Anonymous)
      results <- List(0, -1, Int.MinValue).traverse(id => client.schemaById(id).map(id -> _))
      made <- calls.get
    } yield {
      assertEquals(made, 0, "non-positive ids must never reach the HTTP backend")
      results.foreach { (id, result) =>
        result match {
          case Left(ApplicationError.Invalid(_, fields)) =>
            assertEquals(fields.map(_.field), List(Some("id")), s"id=$id")
          case other => fail(s"expected ApplicationError.Invalid for id $id, got $other")
        }
      }
    }
  }

  test("parseSchema rejects non-string schemaType instead of coercing it to Avro") {
    val malformedBodies = List(
      """{"schema":"\"string\"","schemaType":123}""",
      """{"schema":"\"string\"","schemaType":true}""",
      """{"schema":"\"string\"","schemaType":["AVRO"]}""",
      """{"schema":"\"string\"","schemaType":{"type":"AVRO"}}"""
    )

    malformedBodies.traverse_ { body =>
      val client = registry() { case "/schemas/ids/1" => (StatusCode.Ok, body) }
      client.schemaById(1).map {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("schemaType"), message)
        case other => fail(s"expected malformed schemaType failure for $body, got $other")
      }
    }
  }

  test("parseSchema treats null schemaType as Avro") {
    val client = registry() { case "/schemas/ids/1" =>
      (StatusCode.Ok, """{"schema":"\"string\"","schemaType":null}""")
    }
    client.schemaById(1).map(_.map(_.schemaType)).assertEquals(Right(SchemaType.Avro))
  }

  test("parseSchema rejects non-positive schema ids returned for a subject") {
    List(0, -7).traverse_ { badId =>
      val client = registry() { case "/subjects/orders-value/versions/latest" =>
        (StatusCode.Ok, s"""{"subject":"orders-value","version":1,"id":$badId,"schema":"\\"string\\""}""")
      }
      client.latestForSubject("orders-value").map {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("positive"), message)
        case other => fail(s"expected malformed id failure for id=$badId, got $other")
      }
    }
  }

  test("httpWithCredentials authenticates requests using OAuth UpstreamCredentials") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://auth.example.test/oauth/token"),
      clientId = "kui-message",
      clientSecret = Secret("oauth-super-secret"),
      scope = Some("schema-registry.read")
    )
    val tokenBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"oauth-tok-123","expires_in":300}""",
            StatusCode.Ok
          ): sttp.client4.Response[StubBody]
        )
      )
    val registryBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val authorized = request.headers.exists(header =>
          header.name == "Authorization" && header.value == "Bearer oauth-tok-123"
        )
        val response =
          if authorized then ResponseStub.adjust("""{"schema":"\"string\""}""", StatusCode.Ok)
          else ResponseStub.adjust("", StatusCode.Unauthorized)
        IO.pure(response: sttp.client4.Response[StubBody])
      }

    UpstreamCredentials.withBackend[IO](oauthConfig, tokenBackend).use { credentials =>
      SchemaRegistry
        .httpWithCredentials[IO](registryBackend, base, credentials)
        .schemaById(42)
        .map(assertEquals(_, Right(RegistrySchema(42, SchemaType.Avro, "\"string\""))))
    }
  }

  test("httpWithCredentials maps OAuth credential failures via UpstreamCredentials.toKuiError") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://auth.example.test/oauth/token"),
      clientId = "kui-message",
      clientSecret = Secret("oauth-super-secret"),
      scope = None
    )

    def runWithTokenStatus(status: StatusCode): IO[(Either[kui.kernel.error.KuiError, RegistrySchema], Int)] =
      for {
        registryCalls <- Ref.of[IO, Int](0)
        tokenBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ => IO.pure(ResponseStub.adjust("secret=hunter2", status)))
        registryBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ => registryCalls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.Ok)))
        outcome <- UpstreamCredentials.withBackend[IO](oauthConfig, tokenBackend).use { credentials =>
          SchemaRegistry.httpWithCredentials[IO](registryBackend, base, credentials).schemaById(1)
        }
        calls <- registryCalls.get
      } yield (outcome, calls)

    for {
      unauthorized <- runWithTokenStatus(StatusCode.Unauthorized)
      serverError <- runWithTokenStatus(StatusCode.BadGateway)
    } yield {
      assertEquals(unauthorized._1, Left(InfrastructureError.AuthFailed(SchemaRegistry.UpstreamName)))
      assertEquals(unauthorized._2, 0, "registry backend must not be called when OAuth fails")
      assertEquals(serverError._1, Left(InfrastructureError.Upstream(SchemaRegistry.UpstreamName, 502)))
      assertEquals(serverError._2, 0)
      assert(!serverError._1.left.exists(_.message.contains("hunter2")))
    }
  }

  test("SchemaRegistryAuth.External fails closed in SchemaRegistry.http with zero HTTP requests") {
    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust("", StatusCode.Ok)))
      client = SchemaRegistry.http[IO](backend, base, SchemaRegistryAuth.External)
      byId <- client.schemaById(1)
      bySubject <- client.latestForSubject("orders-value")
      invalidId <- client.schemaById(0)
      invalidSubject <- client.latestForSubject("../secret")
      made <- calls.get
    } yield {
      assertEquals(made, 0, "External auth passed to SchemaRegistry.http must never send anonymous requests")
      assertEquals(byId, Left(InfrastructureError.AuthFailed(SchemaRegistry.UpstreamName)))
      assertEquals(byId.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(bySubject, Left(InfrastructureError.AuthFailed(SchemaRegistry.UpstreamName)))
      assertEquals(bySubject.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(invalidId.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(invalidSubject.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

}
