package kui.http

import java.time.Instant

import cats.effect.IO
import cats.syntax.all.*
import io.circe.parser.decode
import io.circe.syntax.*
import io.circe.{Codec as CirceCodec, HCursor, Json}
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.{asStringAlways, basicRequest, Response}
import sttp.model.{Method, Uri}
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.model.{ConnectionInfo, ServerRequest}
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.DecodeFailureContext

import kui.contracts.ErrorEnvelope
import kui.contracts.ErrorEnvelope.given
import kui.contracts.KernelCodecs.given
import kui.contracts.KernelSchemas.given
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, CorrelationId}
import kui.observability.{ContextKeys, Correlation}
import kui.testkit.fakes.FailingStructuredLogger

/** That every way a request can fail produces the same body, with the right code, and that nothing escapes in
  * it that should not.
  */
final class ErrorInterceptorSuite extends CatsEffectSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val correlationId = CorrelationId.unsafe("abc123")

  // ---------------------------------------------------------------------------------------------
  // The pure mapping
  // ---------------------------------------------------------------------------------------------

  private val everyErrorCase: List[KuiError] = List(
    DomainError.InvariantViolation("a topic must have at least one partition"),
    ApplicationError.NotFound("cluster", "prod-eu", ErrorCode.ClusterNotFound),
    ApplicationError.NotFound("topic", "orders", ErrorCode.TopicNotFound),
    ApplicationError.Conflict("the group is rebalancing"),
    ApplicationError.Forbidden("you may not delete topics on this cluster"),
    ApplicationError.Unauthenticated("no principal"),
    ApplicationError.Unsupported("schema registry"),
    ApplicationError.InvalidState("the connector is paused"),
    ApplicationError.Invalid("bad request", List(FieldError.of("pageSize", "must be at most 500"))),
    InfrastructureError.Unreachable("schema-registry", "connection refused"),
    InfrastructureError.Timeout("listTopics", 10000),
    InfrastructureError.AuthFailed("connect"),
    InfrastructureError.Upstream("ksql", 502),
    InfrastructureError.CircuitOpen("connect", at)
  )

  everyErrorCase.foreach { error =>
    test(s"mapsEveryKuiErrorCaseToItsStatusAndCode: ${error.getClass.getSimpleName} ${error.code.wire}") {
      val (status, envelope) = ErrorInterceptor.render(error, correlationId, at)

      assertEquals(status, error.code.httpStatus)
      assertEquals(envelope.code, error.code.wire)
      assertEquals(envelope.message, error.message)
      assertEquals(envelope.correlationId, correlationId.value)
      assertEquals(envelope.retryable, error.code.retryable)
      assertEquals(envelope.timestamp, at)
    }
  }

  test("the status comes from ErrorEnvelope.statusOf, so there is only one code-to-status table") {
    everyErrorCase.foreach { error =>
      assertEquals(ErrorInterceptor.render(error, correlationId, at)._1, ErrorEnvelope.statusOf(error))
    }
  }

  test("upstreamBodyIsNeverEchoed") {
    // `InfrastructureError.Upstream` carries a status and deliberately not a body: an upstream's
    // response can contain its own internal detail, or its credentials (ADR-034). The type is what
    // makes the rule impossible to break, and this asserts the type has not grown a body field.
    val (_, envelope) = ErrorInterceptor.render(InfrastructureError.Upstream("ksql", 502), correlationId, at)

    assertEquals(envelope.message, "ksql answered with status 502")
    assertEquals(envelope.details, Nil)
  }

  // ---------------------------------------------------------------------------------------------
  // Against a bound port
  // ---------------------------------------------------------------------------------------------

  private val echo: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.get
      .in("echo" / path[ClusterId]("clusterId"))
      .in(query[Int]("limit"))
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO]((cluster, limit) => IO.pure(s"${cluster.value}:$limit"))

  private val boom: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.get
      .in("boom")
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO](_ => IO.raiseError(new RuntimeException("a very secret stack trace")))

  /** The shape a service's `api` layer uses: the status travels with the envelope, so the code and the status
    * can never disagree.
    */
  private val notFound: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.get
      .in("missing")
      .out(stringBody)
      .errorOut(statusCode.and(jsonBody[ErrorEnvelope]))
      .serverLogic[IO] { _ =>
        val error = ApplicationError.NotFound("cluster", "nope", ErrorCode.ClusterNotFound)
        val (status, envelope) = ErrorInterceptor.render(error, correlationId, at)
        IO.pure(Left((sttp.model.StatusCode(status), envelope)))
      }

  private val endpoints = List(echo, boom, notFound)

  private def envelopeOf(body: String): ErrorEnvelope =
    decode[ErrorEnvelope](body).fold(failure => fail(s"not an error envelope: $body ($failure)"), identity)

  test("an unknown route is KUI-ROUTE-NOT-FOUND, not KUI-INTERNAL and not KUI-VALIDATION") {
    TestServer.resource(endpoints).use { server =>
      server.get("/does-not-exist").map { response =>
        assertEquals(response.code.code, 404)
        val envelope = envelopeOf(response.body)
        assertEquals(envelope.code, "KUI-ROUTE-NOT-FOUND")
        assertEquals(envelope.message, "No route for GET /does-not-exist")
      }
    }
  }

  test("decodeFailureBecomesValidationWithFieldDetails: a path parameter that fails its kernel type") {
    TestServer.resource(endpoints).use { server =>
      // `NOT A CLUSTER` is not a lowercase slug, so `ClusterId.from` rejects it.
      server.get("/echo/NOT_A_CLUSTER?limit=5").map { response =>
        assertEquals(response.code.code, 400)
        val envelope = envelopeOf(response.body)
        assertEquals(envelope.code, "KUI-VALIDATION")
        assertEquals(envelope.details.flatMap(_.field), List("clusterId"))
        assert(envelope.details.head.restrictions.nonEmpty, envelope.details.toString)
      }
    }
  }

  test("a query parameter that will not decode names the query parameter") {
    TestServer.resource(endpoints).use { server =>
      server.get("/echo/prod-eu?limit=lots").map { response =>
        assertEquals(response.code.code, 400)
        assertEquals(envelopeOf(response.body).details.flatMap(_.field), List("limit"))
      }
    }
  }

  test("a missing required query parameter names it too") {
    TestServer.resource(endpoints).use { server =>
      server.get("/echo/prod-eu").map { response =>
        assertEquals(response.code.code, 400)
        val envelope = envelopeOf(response.body)
        assertEquals(envelope.code, "KUI-VALIDATION")
        assertEquals(envelope.details.flatMap(_.field), List("limit"))
      }
    }
  }

  test("uncaughtExceptionBecomesInternalAndTheStackTraceIsOnlyLogged") {
    TestServer.resource(endpoints).use { server =>
      for {
        response <- server.get("/boom")
        entries <- server.logger.entries
      } yield {
        assertEquals(response.code.code, 500)

        val envelope = envelopeOf(response.body)
        assertEquals(envelope.code, "KUI-INTERNAL")
        assertEquals(envelope.message, "Internal error")
        assert(!response.body.contains("a very secret stack trace"), response.body)
        assert(!response.body.contains("RuntimeException"), response.body)

        val logged = entries.filter(_.throwable.isDefined)
        assertEquals(logged.map(_.level), List("error"))
        assertEquals(logged.head.throwable.map(_.getMessage), Some("a very secret stack trace"))
        assertEquals(logged.head.context.get("error.code"), Some("KUI-INTERNAL"))
      }
    }
  }

  test("everyErrorResponseCarriesTheCorrelationIdHeaderAndBodyField, and they match") {
    TestServer.resource(endpoints).use { server =>
      server.get("/does-not-exist").map { response =>
        val header = response.header(Correlation.HeaderName)
        val envelope = envelopeOf(response.body)

        assertEquals(header, Some(envelope.correlationId))
        assert(envelope.correlationId.nonEmpty)
      }
    }
  }

  test("a correlation id supplied by the caller is echoed rather than replaced") {
    TestServer.resource(endpoints).use { server =>
      server.get("/does-not-exist", Map(Correlation.HeaderName -> "caller-supplied-1")).map { response =>
        assertEquals(response.header(Correlation.HeaderName), Some("caller-supplied-1"))
        assertEquals(envelopeOf(response.body).correlationId, "caller-supplied-1")
      }
    }
  }

  test("a correlation id that is not safe to echo is replaced with a fresh one") {
    TestServer.resource(endpoints).use { server =>
      server.get("/does-not-exist", Map(Correlation.HeaderName -> "not a valid id")).map { response =>
        assertNotEquals(response.header(Correlation.HeaderName), Some("not a valid id"))
        assertEquals(response.header(Correlation.HeaderName).map(_.length), Some(16))
      }
    }
  }

  test("an error the endpoint's own logic returned keeps its own code and status") {
    TestServer.resource(endpoints).use { server =>
      server.get("/missing").map { response =>
        assertEquals(response.code.code, 404)
        assertEquals(envelopeOf(response.body).code, "KUI-CLUSTER-NOT-FOUND")
      }
    }
  }

  test("a successful request is not logged, because the metrics already count it") {
    TestServer.resource(endpoints).use { server =>
      for {
        response <- server.get("/echo/prod-eu?limit=5")
        entries <- server.logger.entries
      } yield {
        assertEquals(response.body, "prod-eu:5")
        assertEquals(entries.count(_.context.contains("error.code")), 0)
      }
    }
  }

  test("a 4xx is logged at warn and a 5xx at error") {
    TestServer.resource(endpoints).use { server =>
      for {
        _ <- server.get("/does-not-exist")
        _ <- server.get("/boom")
        entries <- server.logger.entries
      } yield {
        val byCode = entries.filter(_.context.contains("error.code")).map { entry =>
          entry.context("error.code") -> entry.level
        }
        assertEquals(byCode.toSet, Set("KUI-ROUTE-NOT-FOUND" -> "warn", "KUI-INTERNAL" -> "error"))
      }
    }
  }

  test("404 rejectHandler sanitizes CRLF and control characters and bounds overlong paths") {
    val overlong = "/" + ("a" * 800)

    TestServer.resource(endpoints).use { server =>
      for {
        injected <- server.get("/x%0d%0aFORGED%09LINE")
        longResp <- server.get(overlong)
        entries <- server.logger.entries
      } yield {
        assertEquals(injected.code.code, 404)
        val injectedEnv = envelopeOf(injected.body)
        assertEquals(injectedEnv.code, "KUI-ROUTE-NOT-FOUND")
        assert(!injectedEnv.message.contains('\r'), injectedEnv.message)
        assert(!injectedEnv.message.contains('\n'), injectedEnv.message)
        assert(!injectedEnv.message.contains('\t'), injectedEnv.message)

        val warnLogs = entries.filter(_.context.get("error.code").contains("KUI-ROUTE-NOT-FOUND"))
        assertEquals(warnLogs.size, 2, warnLogs.toString)
        val injectedLog = warnLogs.head
        assert(!injectedLog.message.contains('\r'), injectedLog.message)
        assert(!injectedLog.message.contains('\n'), injectedLog.message)
        assert(!injectedLog.message.contains('\t'), injectedLog.message)
        assert(!injectedLog.context("route").contains('\n'), injectedLog.context.toString)
        assert(!injectedLog.context(ContextKeys.Operation).contains('\n'), injectedLog.context.toString)

        assertEquals(longResp.code.code, 404)
        val longEnv = envelopeOf(longResp.body)
        val renderedPath = longEnv.message.stripPrefix("No route for GET ")
        assert(renderedPath.length <= 512, s"expected capped path length <= 512, got ${renderedPath.length}")
        assert(renderedPath.endsWith("..."), renderedPath)
      }
    }
  }

  test("detailOf never reflects raw input on null-message Error or sensitive Mismatch") {
    val dummyRequest: ServerRequest = new ServerRequest {
      def protocol: String = "HTTP/1.1"
      def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, None)
      def underlying: Any = ()
      def pathSegments: List[String] = List("test")
      def queryParameters: sttp.model.QueryParams = sttp.model.QueryParams.fromSeq(Nil)
      def method: Method = Method.GET
      def uri: Uri = Uri.unsafeParse("http://localhost/test")
      def headers: scala.collection.immutable.Seq[sttp.model.Header] = Nil
      def attribute[T](k: AttributeKey[T]): Option[T] = None
      def attribute[T](k: AttributeKey[T], v: T): ServerRequest = this
      def withUnderlying(underlying: Any): ServerRequest = this
    }
    val dummyEndpoint: AnyEndpoint = endpoint.get.in("test")

    val nullMessageCause = new RuntimeException()
    val errorCtx = DecodeFailureContext(
      failingInput = header[String]("Authorization"),
      failure = DecodeResult.Error("Bearer SECRET_CANARY_TOKEN", nullMessageCause),
      endpoint = dummyEndpoint,
      request = dummyRequest
    )
    val errorDetail = ErrorInterceptor.detailOf(errorCtx)
    assertEquals(errorDetail.field, Some("Authorization"))
    assertEquals(errorDetail.restrictions, List("could not be decoded"))
    assert(!errorDetail.restrictions.mkString.contains("SECRET_CANARY_TOKEN"))

    val headerMismatch = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = header[String]("Authorization"),
        failure = DecodeResult.Mismatch("Bearer ...", "Bearer SECRET_HEADER_CANARY"),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(headerMismatch.restrictions, List("expected 'Bearer ...'"))
    assert(!headerMismatch.restrictions.mkString.contains("SECRET_HEADER_CANARY"))

    val cookieMismatch = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = cookie[String]("session"),
        failure = DecodeResult.Mismatch("valid", "SECRET_COOKIE_CANARY"),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(cookieMismatch.restrictions, List("expected 'valid'"))
    assert(!cookieMismatch.restrictions.mkString.contains("SECRET_COOKIE_CANARY"))

    val bodyMismatch = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = stringBody,
        failure = DecodeResult.Mismatch("json", "SECRET_BODY_CANARY"),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(bodyMismatch.restrictions, List("expected 'json'"))
    assert(!bodyMismatch.restrictions.mkString.contains("SECRET_BODY_CANARY"))

    val queryMismatch = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("mode"),
        failure = DecodeResult.Mismatch("fast", "slow"),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(queryMismatch.restrictions, List("expected 'fast', got 'slow'"))
  }

  // ---------------------------------------------------------------------------------------------
  // A body that will not decode: described from its structure, never quoted
  // ---------------------------------------------------------------------------------------------

  private val login: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.post
      .in("login")
      .in(jsonBody[ErrorInterceptorSuite.Login])
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO](request => IO.pure(request.username))

  private val target: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.post
      .in("target")
      .in(jsonBody[ErrorInterceptorSuite.Target])
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO](request => IO.pure(request.cluster.value))

  private val tags: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.post
      .in("tags")
      .in(jsonBody[List[String]])
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO](values => IO.pure(values.size.toString))

  private val shaped: ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.post
      .in("shaped")
      .in(jsonBody[ErrorInterceptorSuite.Shaped])
      .out(stringBody)
      .errorOut(jsonBody[ErrorEnvelope])
      .serverLogicSuccess[IO](request => IO.pure(request.name))

  /** One server for every body case. Binding and draining a server costs seconds, and none of these cases
    * reads what the server logged, so they share it rather than paying that cost each.
    */
  private val bodyServer =
    ResourceSuiteLocalFixture("body decoding server", TestServer.resource(List(login, target, tags, shaped)))

  override def munitFixtures = List(bodyServer)

  private def withBodyServer[A](body: TestServer.Running => IO[A]): IO[A] =
    IO(bodyServer()).flatMap(body)

  private def postJson(server: TestServer.Running, path: String, json: String): IO[Response[String]] =
    basicRequest
      .post(server.at(path))
      .contentType("application/json")
      .body(json)
      .response(asStringAlways)
      .send(server.backend)

  /** What no body failure may ever contain: the names a stack trace would have told an attacker. */
  private val classNameCanaries: List[String] =
    List(
      "DecodingFailure",
      "ParsingFailure",
      "JsonDecodeException",
      "io.circe",
      "sttp.",
      "Exception",
      "Got value"
    )

  private def assertNothingQuoted(response: Response[String], canaries: String*): Unit =
    (canaries.toList ++ classNameCanaries).foreach { canary =>
      assert(!response.body.contains(canary), s"'$canary' reached the response: ${response.body}")
    }

  test("a password of the wrong type is never echoed, in the message or in the details") {
    withBodyServer { server =>
      for {
        number <- postJson(server, "/login", """{"username":"a","password":31415926535}""")
        array <- postJson(server, "/login", """{"username":"a","password":["SECRET_PASSWORD_CANARY"]}""")
        obj <- postJson(server, "/login", """{"username":"a","password":{"pin":"SECRET_PIN_CANARY"}}""")
      } yield {
        List(number, array, obj).foreach { response =>
          assertEquals(response.code.code, 400, response.body)
          val envelope = envelopeOf(response.body)
          assertEquals(envelope.code, "KUI-VALIDATION")
          assertEquals(envelope.message, "password: expected string")
          assertEquals(
            envelope.details.map(d => (d.field, d.restrictions)),
            List(Some("body") -> List("password: expected string"))
          )
        }
        assertNothingQuoted(number, "31415926535")
        assertNothingQuoted(array, "SECRET_PASSWORD_CANARY")
        assertNothingQuoted(obj, "SECRET_PIN_CANARY", "pin")
      }
    }
  }

  test("a missing field is named as required") {
    withBodyServer { server =>
      postJson(server, "/login", """{"username":"a"}""").map { response =>
        assertEquals(response.code.code, 400, response.body)
        assertEquals(envelopeOf(response.body).details.flatMap(_.restrictions), List("password: is required"))
      }
    }
  }

  test("an array sent for an object says what was expected and quotes none of it") {
    withBodyServer { server =>
      postJson(server, "/login", """[{"username":"a","password":"SECRET_ARRAY_CANARY"}]""").map { response =>
        assertEquals(response.code.code, 400, response.body)
        val envelope = envelopeOf(response.body)
        assertEquals(envelope.code, "KUI-VALIDATION")
        assertEquals(envelope.details.flatMap(_.field), List("body"))
        // What is reported depends on how the decoder reads: a cursor codec like the gateway login's asks
        // for its first field and is told it is missing, while a derived one checks the shape first. Both
        // say what the body should have been, and neither quotes what it was.
        assert(
          Set("username: is required", "expected object").contains(envelope.message),
          envelope.message
        )
        assertEquals(envelope.details.flatMap(_.restrictions), List(envelope.message))
        assertNothingQuoted(response, "SECRET_ARRAY_CANARY")
      }
    }
  }

  test("a JSON value that is not an object, decoded by a derived decoder, is 'expected object'") {
    withBodyServer { server =>
      for {
        array <- postJson(server, "/shaped", """["SECRET_ROOT_ARRAY_CANARY"]""")
        string <- postJson(server, "/shaped", """"SECRET_ROOT_STRING_CANARY"""")
      } yield {
        List(array, string).foreach { response =>
          assertEquals(response.code.code, 400, response.body)
          assertEquals(envelopeOf(response.body).details.flatMap(_.restrictions), List("expected object"))
        }
        assertNothingQuoted(array, "SECRET_ROOT_ARRAY_CANARY")
        assertNothingQuoted(string, "SECRET_ROOT_STRING_CANARY")
      }
    }
  }

  test("malformed JSON is 'is not valid JSON', with no snippet of the text around the error") {
    withBodyServer { server =>
      for {
        truncated <- postJson(server, "/login", """{"username":"a","password":"SECRET_TRUNCATED_CANARY""")
        garbage <- postJson(server, "/login", """{"username":"a","password":SECRET_BARE_CANARY}""")
      } yield {
        List(truncated, garbage).foreach { response =>
          assertEquals(response.code.code, 400, response.body)
          val envelope = envelopeOf(response.body)
          assertEquals(envelope.message, "is not valid JSON")
          assertEquals(
            envelope.details.map(d => (d.field, d.restrictions)),
            List(Some("body") -> List("is not valid JSON"))
          )
        }
        assertNothingQuoted(truncated, "SECRET_TRUNCATED_CANARY")
        assertNothingQuoted(garbage, "SECRET_BARE_CANARY")
      }
    }
  }

  test("a kernel type's own refusal inside a body reaches the caller, at its JSON path") {
    // The case `KernelCodecs` documents: a body field decoded through a smart constructor is refused
    // with that constructor's message, which `libs/http` renders as `KUI-VALIDATION`. That message is
    // KUI's, and names the rule the value broke.
    val expected = ClusterId.from("NOT_A_CLUSTER").left.toOption.map(_.message).getOrElse(fail("accepted"))

    withBodyServer { server =>
      postJson(server, "/target", """{"cluster":"NOT_A_CLUSTER"}""").map { response =>
        assertEquals(response.code.code, 400, response.body)
        val envelope = envelopeOf(response.body)
        assertEquals(envelope.details.flatMap(_.restrictions), List(s"cluster: $expected"))
        assertEquals(envelope.message, s"cluster: $expected")
      }
    }
  }

  test("an accumulating failure lists at most twenty restrictions and counts the rest") {
    val values = 1.to(25).map(n => s"$n").mkString("[", ",", "]")

    withBodyServer { server =>
      postJson(server, "/tags", values).map { response =>
        assertEquals(response.code.code, 400, response.body)
        val restrictions = envelopeOf(response.body).details.flatMap(_.restrictions)
        assertEquals(restrictions.size, 21, restrictions.toString)
        assert(restrictions.take(20).forall(_.endsWith("expected string")), restrictions.toString)
        assertEquals(restrictions.last, "and 5 more")
      }
    }
  }

  test("a body that decodes is not affected") {
    withBodyServer { server =>
      postJson(server, "/login", """{"username":"alice","password":"hunter2"}""").map { response =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(response.body, "alice")
      }
    }
  }

  test("detailOf never uses a sensitive input's cause message, whatever produced the cause") {
    val dummyEndpoint: AnyEndpoint = endpoint.post.in("test")
    def contextFor(input: EndpointInput[?], cause: Throwable): DecodeFailureContext =
      DecodeFailureContext(
        failingInput = input,
        failure = DecodeResult.Error("SECRET_RAW_CANARY", cause),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )

    val cause = new IllegalArgumentException("Got value 'SECRET_MESSAGE_CANARY' with wrong type")

    val body = ErrorInterceptor.detailOf(contextFor(stringBody, cause))
    val headerDetail = ErrorInterceptor.detailOf(contextFor(header[String]("X-Api-Key"), cause))
    val cookieDetail = ErrorInterceptor.detailOf(contextFor(cookie[String]("session"), cause))
    // A JSON failure from something that is not circe: its errors' messages are not trusted either.
    val foreignJson = ErrorInterceptor.detailOf(
      contextFor(
        stringBody,
        DecodeResult.Error.JsonDecodeException(
          List(DecodeResult.Error.JsonError("SECRET_JSON_ERROR_CANARY", Nil)),
          cause
        )
      )
    )

    assertEquals(body.restrictions, List("could not be decoded"))
    assertEquals(headerDetail.field, Some("X-Api-Key"))
    assertEquals(headerDetail.restrictions, List("could not be decoded"))
    assertEquals(cookieDetail.restrictions, List("could not be decoded"))
    assertEquals(foreignJson.restrictions, List("could not be decoded"))
    List(body, headerDetail, cookieDetail, foreignJson).foreach { detail =>
      val rendered = detail.restrictions.mkString
      assert(!rendered.contains("CANARY"), rendered)
    }

    // A query parameter keeps the decoder's message: it is in the URL, so already in every access log.
    val query = ErrorInterceptor.detailOf(contextFor(sttp.tapir.query[String]("mode"), cause))
    assertEquals(query.restrictions, List(cause.getMessage))
  }

  private lazy val dummyRequest: ServerRequest = new ServerRequest {
    def protocol: String = "HTTP/1.1"
    def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, None)
    def underlying: Any = ()
    def pathSegments: List[String] = List("test")
    def queryParameters: sttp.model.QueryParams = sttp.model.QueryParams.fromSeq(Nil)
    def method: Method = Method.POST
    def uri: Uri = Uri.unsafeParse("http://localhost/test")
    def headers: scala.collection.immutable.Seq[sttp.model.Header] = Nil
    def attribute[T](k: AttributeKey[T]): Option[T] = None
    def attribute[T](k: AttributeKey[T], v: T): ServerRequest = this
    def withUnderlying(underlying: Any): ServerRequest = this
  }

  test("detailOf redacts sensitive InvalidValue inputs, bounds >20 validation errors, and names OneOfBody") {
    val dummyEndpoint: AnyEndpoint = endpoint.post.in("test")
    def contextFor(input: EndpointInput[?], errors: List[ValidationError[?]]): DecodeFailureContext =
      DecodeFailureContext(
        failingInput = input,
        failure = DecodeResult.InvalidValue(errors),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )

    val oneOf = oneOfBody(
      jsonBody[ErrorInterceptorSuite.Shaped],
      stringBody.map(ErrorInterceptorSuite.Shaped(_))(_.name)
    )
    assertEquals(ErrorInterceptor.fieldOf(oneOf), Some("body"))

    val secretCanary = "SECRET_VALIDATOR_CANARY_42"
    val customMessageCanary = s"rejected value $secretCanary"
    val sensitiveErrors: List[ValidationError[?]] = List(
      ValidationError(
        Validator.minLength[String](32),
        secretCanary,
        List(FieldName("password")),
        Some(customMessageCanary)
      ),
      ValidationError(Validator.maxLength[String](8), secretCanary, List(FieldName("token"))),
      ValidationError(Validator.pattern[String]("^[a-z]+$"), secretCanary, List(FieldName("code"))),
      ValidationError(Validator.min(10, exclusive = true), 5, List(FieldName("pin"))),
      ValidationError(Validator.max(99, exclusive = false), 100, List(FieldName("retry"))),
      ValidationError(
        Validator.minSize[String, List](2),
        List(secretCanary),
        List(FieldName("keys"))
      ),
      ValidationError(
        Validator.maxSize[String, List](1),
        List(secretCanary, "extra"),
        List(FieldName("scopes"))
      ),
      ValidationError(
        Validator.enumeration(List("a", "b")),
        secretCanary,
        List(FieldName("kind"))
      ),
      ValidationError(
        Validator
          .Custom[String](_ => ValidationResult.Invalid(customMessageCanary), Some("must be valid")),
        secretCanary,
        List(FieldName("secret")),
        Some(customMessageCanary)
      ),
      ValidationError(
        Validator.Custom[String](_ => ValidationResult.Invalid(customMessageCanary), None),
        secretCanary,
        Nil,
        Some(customMessageCanary)
      )
    )

    val sensitiveInputs: List[(EndpointInput[?], Option[String])] = List(
      stringBody -> Some("body"),
      oneOf -> Some("body"),
      header[String]("X-Api-Key") -> Some("X-Api-Key"),
      cookie[String]("session") -> Some("session")
    )

    sensitiveInputs.foreach { (input, expectedField) =>
      val detail = ErrorInterceptor.detailOf(contextFor(input, sensitiveErrors))
      assertEquals(detail.field, expectedField)
      assertEquals(
        detail.restrictions,
        List(
          "password: expected length to be greater than or equal to 32",
          "token: expected length to be less than or equal to 8",
          "code: expected to match pattern ^[a-z]+$",
          "pin: expected to be greater than 10",
          "retry: expected to be less than or equal to 99",
          "keys: expected size to be greater than or equal to 2",
          "scopes: expected size to be less than or equal to 1",
          "kind: expected to be one of: a, b",
          "secret: must be valid",
          "is not a valid value"
        )
      )
      assert(!detail.restrictions.mkString.contains(secretCanary), detail.restrictions.toString)
    }

    // Empty InvalidValue falls back to "is not a valid value" on both sensitive and non-sensitive inputs.
    assertEquals(
      ErrorInterceptor.detailOf(contextFor(stringBody, Nil)).restrictions,
      List("is not a valid value")
    )
    assertEquals(
      ErrorInterceptor.detailOf(contextFor(query[String]("q"), Nil)).restrictions,
      List("is not a valid value")
    )

    // >20 errors are capped to 20 + "and N more" on both sensitive and non-sensitive inputs,
    // and control characters in non-sensitive validation messages are sanitized.
    val twentyFiveSensitive = 1.to(25).toList.map { i =>
      ValidationError(Validator.minLength[String](8), s"$secretCanary-$i", List(FieldName(s"f$i")))
    }
    val cappedSensitive = ErrorInterceptor.detailOf(contextFor(oneOf, twentyFiveSensitive))
    assertEquals(cappedSensitive.field, Some("body"))
    assertEquals(cappedSensitive.restrictions.size, 21, cappedSensitive.restrictions.toString)
    assertEquals(cappedSensitive.restrictions.last, "and 5 more")
    assert(!cappedSensitive.restrictions.mkString.contains(secretCanary))

    val twentyFiveQuery = 1.to(25).toList.map { i =>
      ValidationError(Validator.minLength[String](8), s"bad\r\nval-$i", List(FieldName(s"q$i")))
    }
    val cappedQuery = ErrorInterceptor.detailOf(contextFor(query[String]("q"), twentyFiveQuery))
    assertEquals(cappedQuery.field, Some("q"))
    assertEquals(cappedQuery.restrictions.size, 21, cappedQuery.restrictions.toString)
    assertEquals(cappedQuery.restrictions.last, "and 5 more")
    assert(cappedQuery.restrictions.forall(r => !r.contains('\r') && !r.contains('\n')))
  }

  test("FixedPath decode failures fall through to subsequent endpoints and to 404") {
    val alpha: ServerEndpoint[Fs2Streams[IO], IO] =
      endpoint.get
        .in("items" / path[String]("id") / "alpha")
        .out(stringBody)
        .errorOut(jsonBody[ErrorEnvelope])
        .serverLogicSuccess[IO](id => IO.pure(s"alpha:$id"))

    val beta: ServerEndpoint[Fs2Streams[IO], IO] =
      endpoint.get
        .in("items" / path[String]("id") / "beta")
        .out(stringBody)
        .errorOut(jsonBody[ErrorEnvelope])
        .serverLogicSuccess[IO](id => IO.pure(s"beta:$id"))

    TestServer.resource(List(alpha, beta)).use { server =>
      for {
        hitBeta <- server.get("/items/42/beta")
        missGamma <- server.get("/items/42/gamma")
      } yield {
        assertEquals(hitBeta.code.code, 200)
        assertEquals(hitBeta.body, "beta:42")
        assertEquals(missGamma.code.code, 404)
        assertEquals(envelopeOf(missGamma.body).code, "KUI-ROUTE-NOT-FOUND")
      }
    }
  }

  test(
    "detailOf redacts Auth, MappedPair, Pair, and unknown/cookies inputs fail-closed, and fieldOf unwraps Auth"
  ) {
    val dummyEndpoint: AnyEndpoint = endpoint.post.in("auth-test")
    val secretCanary = "SECRET_AUTH_CANARY_999"
    val cause = new IllegalArgumentException(s"failed to parse '$secretCanary'")
    val validationErrors: List[ValidationError[?]] = List(
      ValidationError(
        Validator.minLength[String](32),
        secretCanary,
        List(FieldName("credential")),
        Some(s"invalid credential $secretCanary")
      )
    )

    val bearerAuth: EndpointInput[String] = auth.bearer[String]()
    val queryApiKeyAuth: EndpointInput[String] = auth.apiKey(query[String]("api_key"))
    val headerQueryPair: EndpointInput[(String, String)] =
      header[String]("X-Secret").and(query[String]("mode"))
    val mappedHeaderQueryPair: EndpointInput[String] =
      headerQueryPair.map { case (h, q) => s"$h:$q" }(s => (s, s))
    val ioPair: EndpointIO[(String, String)] =
      header[String]("X-Token").and(stringBody)
    val mappedIoPair: EndpointIO[String] =
      ioPair.map { case (h, b) => s"$h:$b" }(s => (s, s))
    val cookiesInput: EndpointInput[List[sttp.model.headers.Cookie]] = cookies

    assertEquals(ErrorInterceptor.fieldOf(bearerAuth), Some("Authorization"))
    assertEquals(ErrorInterceptor.fieldOf(queryApiKeyAuth), Some("api_key"))

    val sensitiveInputs: List[EndpointInput[?]] = List(
      bearerAuth,
      queryApiKeyAuth,
      headerQueryPair,
      mappedHeaderQueryPair,
      ioPair,
      mappedIoPair,
      cookiesInput
    )

    sensitiveInputs.foreach { input =>
      val errorDetail = ErrorInterceptor.detailOf(
        DecodeFailureContext(
          failingInput = input,
          failure = DecodeResult.Error(secretCanary, cause),
          endpoint = dummyEndpoint,
          request = dummyRequest
        )
      )
      assertEquals(errorDetail.restrictions, List("could not be decoded"), input.toString)
      assert(!errorDetail.restrictions.mkString.contains(secretCanary), errorDetail.toString)

      val mismatchDetail = ErrorInterceptor.detailOf(
        DecodeFailureContext(
          failingInput = input,
          failure = DecodeResult.Mismatch("expected-token", secretCanary),
          endpoint = dummyEndpoint,
          request = dummyRequest
        )
      )
      assertEquals(mismatchDetail.restrictions, List("expected 'expected-token'"), input.toString)
      assert(!mismatchDetail.restrictions.mkString.contains(secretCanary), mismatchDetail.toString)

      val invalidDetail = ErrorInterceptor.detailOf(
        DecodeFailureContext(
          failingInput = input,
          failure = DecodeResult.InvalidValue(validationErrors),
          endpoint = dummyEndpoint,
          request = dummyRequest
        )
      )
      assertEquals(
        invalidDetail.restrictions,
        List("credential: expected length to be greater than or equal to 32"),
        input.toString
      )
      assert(!invalidDetail.restrictions.mkString.contains(secretCanary), invalidDetail.toString)
    }

    // A composite pair made solely of public URL inputs remains non-sensitive.
    val publicPair: EndpointInput[String] =
      query[String]("from").and(query[String]("to")).map { case (a, b) => s"$a:$b" }(s => (s, s))
    val publicDetail = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = publicPair,
        failure = DecodeResult.Mismatch("2026-01-01", "not-a-date"),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(publicDetail.restrictions, List("expected '2026-01-01', got 'not-a-date'"))
  }

  test(
    "detailOf bounds and sanitizes non-sensitive Error, Mismatch, and KernelDecodeFailure while preserving short messages"
  ) {
    val dummyEndpoint: AnyEndpoint = endpoint.get.in("sanitize-test")
    val overlong = "x" * 700
    val injected = "bad\r\nvalue\u2028sep\u2029end\u0000"

    val errorInjected = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("q"),
        failure = DecodeResult.Error(injected, new IllegalArgumentException(injected)),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(errorInjected.field, Some("q"))
    assertEquals(errorInjected.restrictions, List("bad??value?sep?end?"))

    val errorOverlong = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("q"),
        failure = DecodeResult.Error(overlong, new IllegalArgumentException(overlong)),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(errorOverlong.restrictions.head.length, 512)
    assert(errorOverlong.restrictions.head.endsWith("..."), errorOverlong.restrictions.head)

    val mismatchInjected = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("mode"),
        failure = DecodeResult.Mismatch("fast", injected),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(mismatchInjected.restrictions, List("expected 'fast', got 'bad??value?sep?end?'"))

    val mismatchOverlong = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("mode"),
        failure = DecodeResult.Mismatch("fast", overlong),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(mismatchOverlong.restrictions.head.length, 512)
    assert(mismatchOverlong.restrictions.head.endsWith("..."), mismatchOverlong.restrictions.head)

    val kernelFailure = kui.contracts.KernelDecodeFailure(
      kui.kernel.ValidationError.Invariant("clusterId", s"invalid\r\ncluster\u2028$overlong")
    )
    val kernelDetail = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = path[String]("clusterId"),
        failure = DecodeResult.Error("raw", kernelFailure),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(kernelDetail.field, Some("clusterId"))
    assertEquals(kernelDetail.restrictions.head.length, 512)
    assert(
      kernelDetail.restrictions.head.startsWith("clusterId is invalid: invalid??cluster?"),
      kernelDetail.restrictions.head
    )
    assert(kernelDetail.restrictions.head.endsWith("..."), kernelDetail.restrictions.head)
  }

  test(
    "detailOf redacts KernelDecodeFailure got values on sensitive inputs while keeping URL inputs unchanged"
  ) {
    val dummyEndpoint: AnyEndpoint = endpoint.post.in("kernel-redaction")
    val secretCanary = "SECRET_KERNEL_CANARY_98765"

    val formatError = kui.kernel.ValidationError.Format(
      field = "apiToken",
      expected = "a lowercase slug",
      got = secretCanary
    )
    val rangeBoth = kui.kernel.ValidationError.Range(
      field = "pin",
      min = Some("1000"),
      max = Some("9999"),
      got = secretCanary
    )
    val rangeMinOnly = kui.kernel.ValidationError.Range(
      field = "attempts",
      min = Some("1"),
      max = None,
      got = secretCanary
    )
    val rangeMaxOnly = kui.kernel.ValidationError.Range(
      field = "ttl",
      min = None,
      max = Some("3600"),
      got = secretCanary
    )
    val rangeUnbounded = kui.kernel.ValidationError.Range(
      field = "nonce",
      min = None,
      max = None,
      got = secretCanary
    )
    val invariantError = kui.kernel.ValidationError.Invariant(
      field = "credentials",
      rule = "token and signature must match\r\nline"
    )

    val errorCases: List[(kui.kernel.ValidationError, String)] = List(
      formatError -> "apiToken must be a lowercase slug",
      rangeBoth -> "pin must be between 1000 and 9999",
      rangeMinOnly -> "attempts must be at least 1",
      rangeMaxOnly -> "ttl must be at most 3600",
      rangeUnbounded -> "nonce must be a valid number",
      invariantError -> "credentials is invalid: token and signature must match??line"
    )

    val sensitiveInputs: List[EndpointInput[?]] = List(
      header[String]("X-Api-Token"),
      cookie[String]("session"),
      auth.bearer[String](),
      auth.apiKey(query[String]("api_key")),
      stringBody,
      header[String]("X-Secret").and(query[String]("mode"))
    )

    sensitiveInputs.foreach { input =>
      errorCases.foreach { (validationError, expectedMessage) =>
        val detail = ErrorInterceptor.detailOf(
          DecodeFailureContext(
            failingInput = input,
            failure = DecodeResult.Error(secretCanary, kui.contracts.KernelDecodeFailure(validationError)),
            endpoint = dummyEndpoint,
            request = dummyRequest
          )
        )
        assertEquals(detail.field, Some(validationError.fieldName), s"$input / $validationError")
        assertEquals(detail.restrictions, List(expectedMessage), s"$input / $validationError")
        assert(
          !detail.restrictions.mkString.contains(secretCanary),
          s"canary leaked for $input: ${detail.restrictions}"
        )
      }
    }

    // Non-sensitive URL inputs (path and query) keep the full kernel ValidationError.message.
    val pathDetail = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = path[String]("clusterId"),
        failure = DecodeResult.Error(
          "BAD_CLUSTER",
          kui.contracts.KernelDecodeFailure(
            kui.kernel.ValidationError.Format("clusterId", "a lowercase slug", "BAD_CLUSTER")
          )
        ),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(pathDetail.field, Some("clusterId"))
    assertEquals(pathDetail.restrictions, List("clusterId must be a lowercase slug, got 'BAD_CLUSTER'"))

    val queryDetail = ErrorInterceptor.detailOf(
      DecodeFailureContext(
        failingInput = query[String]("limit"),
        failure = DecodeResult.Error(
          "999",
          kui.contracts.KernelDecodeFailure(
            kui.kernel.ValidationError.Range("limit", Some("1"), Some("500"), "999")
          )
        ),
        endpoint = dummyEndpoint,
        request = dummyRequest
      )
    )
    assertEquals(queryDetail.field, Some("limit"))
    assertEquals(queryDetail.restrictions, List("limit must be between 1 and 500, got '999'"))
  }

  test("fieldOf extracts FixedHeader name and unwraps single-leaf MappedPair wrappers") {
    val fixedHeaderInput: EndpointIO[Unit] = header("X-Requested-With", "XMLHttpRequest")
    val singleLeafInputMapped: EndpointInput[String] =
      emptyInput.and(query[String]("cursor")).map((s: String) => s)((s: String) => s)
    val emptyIo: EndpointIO[Unit] = EndpointIO.Empty(Codec.idPlain(), EndpointIO.Info.empty)
    val singleLeafIoMapped: EndpointIO[String] =
      emptyIo.and(header[String]("X-Correlation")).map((s: String) => s)((s: String) => s)
    val multiLeafInputMapped: EndpointInput[String] =
      query[String]("a").and(query[String]("b")).map { case (a, b) => s"$a:$b" }(s => (s, s))

    assert(singleLeafInputMapped.isInstanceOf[EndpointInput.MappedPair[?, ?, ?, ?]])
    assert(singleLeafIoMapped.isInstanceOf[EndpointIO.MappedPair[?, ?, ?, ?]])
    assertEquals(ErrorInterceptor.fieldOf(fixedHeaderInput), Some("X-Requested-With"))
    assertEquals(ErrorInterceptor.fieldOf(singleLeafInputMapped), Some("cursor"))
    assertEquals(ErrorInterceptor.fieldOf(singleLeafIoMapped), Some("X-Correlation"))
    assertEquals(ErrorInterceptor.fieldOf(multiLeafInputMapped), None)
  }

  test("ErrorInterceptor still emits typed ErrorEnvelope responses when logging fails or throws") {
    val raisingLogger = new FailingStructuredLogger[IO](new IllegalStateException("appender failed"))
    val throwingLogger = new org.typelevel.log4cats.StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("appender threw synchronously")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

    List(raisingLogger, throwingLogger).traverse_ { badLogger =>
      TestServer
        .resource(endpoints, interceptors = _ => ErrorInterceptor.interceptors[IO](badLogger))
        .use { server =>
          for {
            notFoundResp <- server.get("/does-not-exist", Map(Correlation.HeaderName -> "corr-404"))
            badQueryResp <- server.get("/echo/prod-eu?limit=abc", Map(Correlation.HeaderName -> "corr-400"))
            boomResp <- server.get("/boom", Map(Correlation.HeaderName -> "corr-500"))
          } yield {
            assertEquals(notFoundResp.code.code, 404)
            assertEquals(envelopeOf(notFoundResp.body).code, "KUI-ROUTE-NOT-FOUND")
            assertEquals(notFoundResp.header(Correlation.HeaderName), Some("corr-404"))

            assertEquals(badQueryResp.code.code, 400)
            assertEquals(envelopeOf(badQueryResp.body).code, "KUI-VALIDATION")
            assertEquals(badQueryResp.header(Correlation.HeaderName), Some("corr-400"))

            assertEquals(boomResp.code.code, 500)
            assertEquals(envelopeOf(boomResp.body).code, "KUI-INTERNAL")
            assertEquals(envelopeOf(boomResp.body).message, ErrorInterceptor.InternalMessage)
            assertEquals(boomResp.header(Correlation.HeaderName), Some("corr-500"))
          }
        }
    }
  }
}

object ErrorInterceptorSuite {

  /** The gateway login's shape and codec, so the canaries above are exercised against the real thing. */
  final case class Login(username: String, password: String)

  object Login {
    given CirceCodec[Login] = CirceCodec.from(
      (cursor: HCursor) =>
        for {
          username <- cursor.get[String]("username")
          password <- cursor.get[String]("password")
        } yield Login(username, password),
      (dto: Login) => Json.obj("username" -> dto.username.asJson, "password" -> dto.password.asJson)
    )

    given Schema[Login] = Schema.derived[Login]
  }

  /** A body read by a derived decoder, which checks that it has an object before it reads any field. */
  final case class Shaped(name: String) derives CirceCodec.AsObject

  object Shaped {
    given Schema[Shaped] = Schema.derived[Shaped]
  }

  /** A body field decoded through a kernel smart constructor. */
  final case class Target(cluster: ClusterId)

  object Target {
    given CirceCodec[Target] = CirceCodec.from(
      (cursor: HCursor) => cursor.get[ClusterId]("cluster").map(Target(_)),
      (dto: Target) => Json.obj("cluster" -> dto.cluster.asJson)
    )

    given Schema[Target] = Schema.derived[Target]
  }
}
