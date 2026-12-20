package kui.schema.infrastructure

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicInteger

import cats.data.NonEmptyList
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import sttp.client4.Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.StatusCode

import kui.config.{HttpTlsConfig, SafeUrl, UrlPolicy}
import kui.http.upstream.{
  BoundedResponse,
  CircuitState,
  HttpTls,
  UpstreamClient,
  UpstreamConfig,
  UpstreamFailure
}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{ServiceId, Subject}
import kui.observability.Telemetry
import kui.schema.domain.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What the client does with each answer a Schema Registry can give.
  *
  * A stub rather than a running registry: every promise here is a promise about a *response*, and a real
  * registry is the slowest possible way to produce one — and cannot be made to produce most of them at all.
  * The registry KUI has to survive is the one answering a proxy's HTML error page, a 404 that means three
  * different things depending on the path, and a compatibility level it has never heard of.
  */
final class RegistryHttpSuite extends KuiIOSuite {

  private val base: SafeUrl = SafeUrl.unsafe("http://registry:8081")
  private val orders = Subject.unsafe("orders-value")

  private def registry(respond: PartialFunction[String, (StatusCode, String)]): RegistryHttp[IO] = {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        val path = "/" + request.uri.path.mkString("/")
        val (status, body) = respond.applyOrElse(path, (_: String) => (StatusCode.NotFound, ""))
        IO.pure(ResponseStub.adjust(body, status): sttp.client4.Response[StubBody])
      }
    new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO])
  }

  private val nothing: PartialFunction[String, (StatusCode, String)] = { case "/never" =>
    (StatusCode.Ok, "")
  }

  test("requests are built relative to the root, because failover puts the base path back on") {
    // The defect this pins. `Failover.rebase` replaces the scheme and authority of each request and
    // *prefixes the base URL's own path*, so a client that also built its requests against the full
    // configured URL had that path applied twice. Apicurio serves the Confluent-compatible API at
    // `/apis/ccompat/v7` — it is the registry the quickstart runs — and every schema screen reported
    // "the configured address does not look like a Schema Registry", because the request had gone to
    // `/apis/ccompat/v7/apis/ccompat/v7/subjects` and honestly received a 404.
    //
    // The suite could not see it: every case here used a base with no path at all.
    var asked: String = ""
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        asked = "/" + request.uri.path.mkString("/")
        IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody])
      }
    val subPath = SafeUrl.unsafe("http://registry:8081/apis/ccompat/v7")

    new RegistryHttp[IO](backend, subPath, RegistryCredentials.anonymous[IO]).subjects
      .map(_ => assertEquals(asked, "/subjects"))
  }

  test("the subject list decodes into subjects") {
    registry { case "/subjects" => (StatusCode.Ok, """["orders-value","payments-value"]""") }.subjects
      .map(_.map(_.map(_.value)))
      .assertEquals(Right(List("orders-value", "payments-value")))
  }

  test("a 404 on the subject list is not 'no subjects'; it is an address that is not a registry") {
    // This is the difference between an empty Schemas screen and a message telling the operator their
    // ingress points at the wrong service, and it is the only 404 in this client that is a failure.
    registry(nothing).subjects.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(clue(error.message).contains("does not look like a Schema Registry"))
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("a subject that does not exist is an absence rather than a failure") {
    registry(nothing).versions(orders).assertEquals(Right(None))
  }

  test("a version list arrives sorted, and a nonsense version number is dropped") {
    registry { case "/subjects/orders-value/versions" => (StatusCode.Ok, "[3,1,0,2]") }
      .versions(orders)
      .map(_.map(_.map(_.map(_.value))))
      .assertEquals(Right(Some(List(1, 2, 3))))
  }

  test("a schema keeps its text verbatim and reads its references") {
    val body =
      """{"subject":"orders-value","version":2,"id":11,"schemaType":"JSON",
        |"schema":"{\"type\":\"object\"}",
        |"references":[{"name":"Address","subject":"address-value","version":1}]}""".stripMargin

    registry { case "/subjects/orders-value/versions/2" => (StatusCode.Ok, body) }
      .schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(2)))
      .map {
        case Right(Some(schema)) =>
          assertEquals(schema.definition, """{"type":"object"}""")
          assertEquals(schema.format, SchemaFormat.Json)
          assertEquals(schema.version.value, 2)
          assertEquals(schema.id.value, 11)
          assertEquals(schema.references.map(_.name), List("Address"))
        case other => fail(s"expected a schema, got $other")
      }
  }

  test("a schema with no schemaType or null schemaType is Avro, while mistyped schemaType fails closed") {
    val validBodies = List(
      """{"version":1,"id":1,"schema":"\"string\""}""",
      """{"version":1,"id":1,"schemaType":null,"schema":"\"string\""}"""
    )
    val invalidBodies = List(
      """{"version":1,"id":1,"schemaType":123,"schema":"\"string\""}""",
      """{"version":1,"id":1,"schemaType":true,"schema":"\"string\""}""",
      """{"version":1,"id":1,"schemaType":[],"schema":"\"string\""}""",
      """{"version":1,"id":1,"schemaType":{},"schema":"\"string\""}"""
    )

    validBodies.traverse_ { body =>
      registry { case "/subjects/orders-value/versions/latest" => (StatusCode.Ok, body) }
        .schema(orders, VersionSelector.Latest)
        .map(_.map(_.map(_.format)))
        .assertEquals(Right(Some(SchemaFormat.Avro)))
    } *> invalidBodies.traverse_ { body =>
      registry { case "/subjects/orders-value/versions/latest" => (StatusCode.Ok, body) }
        .schema(orders, VersionSelector.Latest)
        .map {
          case Left(error) =>
            assertEquals(error.code, ErrorCode.UpstreamUnavailable, clue = body)
            assert(clue(error.message).contains("schemaType"))
          case Right(found) => fail(s"expected failure for $body, got $found")
        }
    }
  }

  test("an answer that is not JSON says so, and quotes nothing the registry sent") {
    registry { case "/subjects/orders-value/versions/latest" =>
      (StatusCode.Ok, "<html><body>502 Bad Gateway from squid</body></html>")
    }.schema(orders, VersionSelector.Latest)
      .map {
        case Left(error) =>
          assert(clue(error.message).contains("could not be understood"))
          assert(!error.message.contains("squid"), "an upstream body must never be echoed (ADR-034)")
        case Right(found) => fail(s"expected a failure, got $found")
      }
  }

  test("no global level configured is the registry's own default, because that is what it will apply") {
    registry(nothing).globalCompatibility.assertEquals(Right(CompatibilityLevel.Backward))
  }

  test("both spellings of the level field are read") {
    registry { case "/config" =>
      (StatusCode.Ok, """{"compatibilityLevel":"FULL_TRANSITIVE"}""")
    }.globalCompatibility
      .assertEquals(Right(CompatibilityLevel.FullTransitive)) *>
      registry { case "/config" => (StatusCode.Ok, """{"compatibility":"NONE"}""") }.globalCompatibility
        .assertEquals(Right(CompatibilityLevel.None)) *>
      registry { case "/config" =>
        (StatusCode.Ok, """{"compatibilityLevel":null,"compatibility":"FULL"}""")
      }.globalCompatibility
        .assertEquals(Right(CompatibilityLevel.Full)) *>
      registry { case "/config" => (StatusCode.Ok, """{}""") }.globalCompatibility
        .assertEquals(Right(CompatibilityLevel.Backward)) *>
      registry { case "/config" => (StatusCode.Ok, """{"compatibilityLevel":null}""") }.globalCompatibility
        .assertEquals(Right(CompatibilityLevel.Backward)) *>
      registry { case "/config/orders-value" =>
        (StatusCode.Ok, """{"compatibilityLevel":null}""")
      }.subjectCompatibility(orders)
        .assertEquals(Right(None))
  }

  test("non-object JSON and mistyped compatibility fields fail closed instead of defaulting to BACKWARD") {
    val malformedBodies = List(
      "[]",
      "null",
      "42",
      "\"BACKWARD\"",
      "true",
      """{"compatibilityLevel":123}""",
      """{"compatibility":[]}""",
      """{"compatibilityLevel":true}""",
      """{"compatibilityLevel":null,"compatibility":123}"""
    )

    malformedBodies.traverse_ { body =>
      registry { case "/config" => (StatusCode.Ok, body) }.globalCompatibility.map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.UpstreamUnavailable, clue = body)
        case Right(found) =>
          fail(s"expected globalCompatibility to fail closed for $body, got $found")
      } *> registry { case "/config/orders-value" => (StatusCode.Ok, body) }
        .subjectCompatibility(orders)
        .map {
          case Left(error) =>
            assertEquals(error.code, ErrorCode.UpstreamUnavailable, clue = body)
          case Right(found) =>
            fail(s"expected subjectCompatibility to fail closed for $body, got $found")
        }
    }
  }

  test("a subject with no level of its own answers None rather than failing") {
    registry(nothing).subjectCompatibility(orders).assertEquals(Right(None))
  }

  test("compatibility PUT 404 is a rejected write, not successful absence") {
    for {
      global <- registry(nothing).setGlobalCompatibility(CompatibilityLevel.Full)
      subject <- registry(nothing).setSubjectCompatibility(orders, CompatibilityLevel.Full)
    } yield {
      assert(global.isLeft, clue = global)
      assert(subject.isLeft, clue = subject)
    }
  }

  test("a level KUI does not know is a failure naming the seven it does") {
    registry { case "/config" =>
      (StatusCode.Ok, """{"compatibilityLevel":"SIDEWAYS"}""")
    }.globalCompatibility
      .map {
        case Left(error) => assert(clue(error.message).contains("BACKWARD"))
        case Right(found) => fail(s"expected a failure, got $found")
      }
  }

  test("a 422 from the registry is a validation failure carrying the registry's own explanation") {
    registry { case "/config" =>
      (StatusCode.UnprocessableEntity, """{"error_code":42203,"message":"Invalid compatibility level"}""")
    }.setGlobalCompatibility(CompatibilityLevel.Full)
      .map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assert(clue(error.message).contains("Invalid compatibility level"))
        case Right(_) => fail("expected a failure")
      }
  }

  test("a registration answers the id the registry stored and the version the lookup reports") {
    // Two requests, because the Confluent API's registration response is `{"id": N}` and carries no
    // version. The second is the registry's "which version is *this* schema" lookup and not
    // `versions/latest`, which would be a race: somebody else's registration in between would hand this
    // operator back a version that is not theirs.
    var asked: List[String] = Nil
    val client = registry {
      case "/subjects/orders-value/versions" =>
        asked = asked :+ "/subjects/orders-value/versions"
        (StatusCode.Ok, """{"id":41}""")
      case "/subjects/orders-value" =>
        asked = asked :+ "/subjects/orders-value"
        (StatusCode.Ok, """{"subject":"orders-value","id":41,"version":3,"schema":"{}"}""")
    }

    client.register(orders, ProposedSchema(SchemaFormat.Avro, """{"type":"record"}""", Nil)).map {
      case Right(registered) =>
        assertEquals(registered.id.value, 41)
        assertEquals(registered.version.map(_.value), Some(3))
        assertEquals(registered.subject.value, "orders-value")
        assertEquals(asked, List("/subjects/orders-value/versions", "/subjects/orders-value"))
      case Left(error) => fail(s"expected a registration, got $error")
    }
  }

  test("a registry that rejects the schema says so as a validation failure beside the field") {
    // The whole point of the endpoint. A 409 from a Schema Registry means "incompatible with what this
    // subject already holds", and the sentence after it names the field that broke the rule — which is the
    // only part of the answer an operator can act on. It must not arrive as a 500 and must not be
    // swallowed into "the upstream is unavailable", both of which send them to the wrong person.
    val explanation =
      "Schema being registered is incompatible with an earlier schema for subject 'orders-value'"

    registry { case "/subjects/orders-value/versions" =>
      (StatusCode.Conflict, s"""{"error_code":409,"message":"$explanation"}""")
    }.register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil)).map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assert(clue(error.message).contains(explanation))
        // `details[0]` is where a form reads the text it puts beside the input somebody typed into.
        assertEquals(error.details.map(_.field), List(Some("definition")))
        assertEquals(error.details.flatMap(_.restrictions), List(explanation))
      case Right(registered) => fail(s"expected a refusal, got $registered")
    }
  }

  test("a registration whose version lookup does not answer is still a registration, with no version") {
    // The schema is in the registry by the time the second call is made. Answering `Left` here would tell
    // an operator to register it again, and inventing "the previous latest plus one" would print a version
    // number that may not exist. Absent is the true third answer.
    registry { case "/subjects/orders-value/versions" =>
      (StatusCode.Ok, """{"id":41}""")
    }.register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil)).map {
      case Right(registered) =>
        assertEquals(registered.id.value, 41)
        assertEquals(registered.version, None)
      case Left(error) => fail(s"expected a registration, got $error")
    }
  }

  test("a 404 on the registration itself is an address that is not a registry") {
    // A subject that does not exist is *created* by this call, so there is nothing here that a 404 could
    // honestly mean an absence of. It is the same misconfigured ingress `GET /subjects` reports.
    registry(nothing).register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil)).map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(clue(error.message).contains("does not look like a Schema Registry"))
      case Right(registered) => fail(s"expected a failure, got $registered")
    }
  }

  test("a 401 is an authentication failure and not a generic upstream error") {
    registry { case "/subjects" => (StatusCode.Unauthorized, "nope") }.subjects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamAuth)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("a 503 becomes an upstream failure rather than an empty answer") {
    registry { case "/subjects" => (StatusCode.ServiceUnavailable, "") }.subjects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamUnusable)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("the compatibility verdict carries the registry's messages, and an unknown subject is an absence") {
    val client = registry { case "/compatibility/subjects/orders-value/versions/latest" =>
      (StatusCode.Ok, """{"is_compatible":false,"messages":["field 'total' has no default"]}""")
    }

    client
      .checkCompatibility(orders, VersionSelector.Latest, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
      .assertEquals(Right(Some(CompatibilityVerdict(false, List("field 'total' has no default"))))) *>
      registry(nothing)
        .checkCompatibility(orders, VersionSelector.Latest, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
        .assertEquals(Right(None))
  }

  test("an incompatible verdict with no messages is a real state, not a decode failure") {
    registry { case "/compatibility/subjects/orders-value/versions/latest" =>
      (StatusCode.Ok, """{"is_compatible":false}""")
    }.checkCompatibility(orders, VersionSelector.Latest, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
      .assertEquals(Right(Some(CompatibilityVerdict(false, Nil))))
  }

  test("a summary counts the version list rather than reading the latest version's number") {
    registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[1,2,7]")
      case "/subjects/orders-value/versions/latest" =>
        (StatusCode.Ok, """{"version":7,"id":11,"schemaType":"PROTOBUF","schema":"syntax = \"proto3\";"}""")
      case "/config/orders-value" => (StatusCode.Ok, """{"compatibilityLevel":"FULL"}""")
    }.summary(orders).map {
      case Right(Some(summary)) =>
        // Versions 3 to 6 have been deleted. The latest is 7 and there are three of them, and a row
        // reading "7 versions" would be printing a number the registry never offered as a count.
        assertEquals(summary.versionCount, Some(3))
        assertEquals(summary.format, Some(SchemaFormat.Protobuf))
        assertEquals(summary.compatibility, Some(SubjectCompatibility.own(CompatibilityLevel.Full)))
      case other => fail(s"expected a summary, got $other")
    }
  }

  test("a subject with no level of its own leaves the level absent for the caller to inherit") {
    // The registry answers 404 to `/config/{subject}` for the overwhelming majority of subjects, and
    // resolving that into the global level here would be one extra request per row of every page.
    registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[1]")
      case "/subjects/orders-value/versions/latest" =>
        (StatusCode.Ok, """{"version":1,"id":1,"schema":"\"string\""}""")
    }.summary(orders).map(_.map(_.flatMap(_.compatibility))).assertEquals(Right(None))
  }

  test("a subject that has gone is an absence, and the two decorating requests are never sent") {
    var asked = List.empty[String]
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        asked = asked :+ ("/" + request.uri.path.mkString("/"))
        IO.pure(ResponseStub.adjust("", StatusCode.NotFound): sttp.client4.Response[StubBody])
      }

    new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO]).summary(orders).map { result =>
      assertEquals(result, Right(None))
      // Not three requests for a subject that is no longer there. The version call already answered
      // the only question the other two were going to decorate.
      assertEquals(asked, List("/subjects/orders-value/versions"))
    }
  }

  test("a decorating request that fails refuses the whole row rather than half of it") {
    registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[1]")
      case "/subjects/orders-value/versions/latest" =>
        (StatusCode.Ok, """{"version":1,"id":1,"schema":"\"string\""}""")
      case "/config/orders-value" => (StatusCode.ServiceUnavailable, "")
    }.summary(orders).map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamUnusable)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("a 409 on a read is not reported as a validation failure") {
    // Wave 4 added `StatusCode.Conflict` to the branch that produces `KUI-VALIDATION`, and `errorFrom` is
    // shared by every call this file makes — so a 409 answering `GET /subjects` became a 400 telling the
    // operator their request was invalid, with `details[0].field` null and no form anywhere on the screen.
    // A read sends no body: there is nothing it could have got wrong. A registry mid-election, mid-migration
    // or behind a confused proxy is an upstream problem and says so, which is what a caller can act on.
    val readIsUpstream = registry { case "/subjects" =>
      (StatusCode.Conflict, """{"error_code":40901,"message":"leader election in progress"}""")
    }.subjects.map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assertEquals(error.details, Nil, "a read has no field a refusal could belong beside")
      case Right(found) => fail(s"expected a failure, got $found")
    }

    val configReadIsUpstream = registry { case "/config" =>
      (StatusCode.Conflict, """{"message":"leader election in progress"}""")
    }.globalCompatibility.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamUnavailable)
      case Right(found) => fail(s"expected a failure, got $found")
    }

    // The other half, and it is the half that must not move: the registration's own 409 is the refusal an
    // operator acts on, and it stays `KUI-VALIDATION` beside the field they typed into.
    val writeStaysValidation = registry { case "/subjects/orders-value/versions" =>
      (StatusCode.Conflict, """{"error_code":409,"message":"incompatible with an earlier schema"}""")
    }.register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil)).map {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.map(_.field), List(Some("definition")))
      case Right(registered) => fail(s"expected a refusal, got $registered")
    }

    readIsUpstream *> configReadIsUpstream *> writeStaysValidation
  }

  test("a refusal with no field of its own still carries the registry's sentence, keyed to nothing") {
    // `PUT /config` with a level the registry does not know. There is no form input to mark — the whole
    // request is the level — so `details[0].field` is null, which is the shape ADR-034 gives a refusal
    // about the request rather than about one of its fields. The case that covered this asserted only
    // `error.message`, so the `details` array could be emptied with every case in this service green, and
    // a browser reading `details[0]` for the registry's own words would have found nothing there.
    registry { case "/config" =>
      (StatusCode.UnprocessableEntity, """{"error_code":42203,"message":"Invalid compatibility level"}""")
    }.setGlobalCompatibility(CompatibilityLevel.Full)
      .map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation)
          assertEquals(error.details.map(_.field), List(None))
          assertEquals(error.details.flatMap(_.restrictions), List("Invalid compatibility level"))
        case Right(_) => fail("expected a failure")
      }
  }

  test("a refusal quotes the registry's message and nothing else it sent") {
    // ADR-034 forbids echoing an upstream body: it routinely carries another system's internals. The
    // registry's `message` field is written for a human and is the exception; every other field it sent
    // — a stack trace, an internal host name, a `details` object — is read and thrown away.
    val body =
      """{"error_code":409,"message":"incompatible with an earlier schema",
        |"stack":"at io.confluent.kafka.Internal(Secret.java:41)",
        |"upstream":"http://user:hunter2@registry-internal:8081"}""".stripMargin

    registry { case "/subjects/orders-value/versions" => (StatusCode.Conflict, body) }
      .register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
      .map {
        case Left(error) =>
          assert(clue(error.message).contains("incompatible with an earlier schema"))
          assert(!error.message.contains("hunter2"), "an upstream body must never be echoed (ADR-034)")
          assert(!error.message.contains("Secret.java"), "an upstream body must never be echoed (ADR-034)")
          assertEquals(error.details.flatMap(_.restrictions).size, 1)
        case Right(registered) => fail(s"expected a refusal, got $registered")
      }
  }

  test("a connection failure retains its class but never its potentially sensitive message") {
    val canary = "https://user:registry-secret@registry-internal:8081"
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { _ =>
        IO.raiseError(
          new RuntimeException(
            canary,
            new java.net.ConnectException(canary)
          )
        )
      }

    new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO]).subjects.map {
      case Left(InfrastructureError.Unreachable(upstream, cause)) =>
        assertEquals(upstream, RegistryHttp.UpstreamName)
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("registry-secret"), cause)
      case other => fail(s"expected an unreachable upstream, got $other")
    }
  }

  test("a 403 is an authentication failure, exactly as a 401 is") {
    // Both, because a registry behind an authorising proxy answers 403 where the registry itself answers
    // 401, and "your credentials were refused" is the same sentence and the same screen for either.
    registry { case "/subjects" => (StatusCode.Forbidden, "nope") }.subjects.map {
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamAuth)
      case Right(found) => fail(s"expected a failure, got $found")
    }
  }

  test("the compatibility check asks the registry for its reasons") {
    // Without `verbose=true` the registry answers a bare `{"is_compatible": false}`, and the screen tells
    // an operator "no" with no reason — the least useful possible answer to "why will this not register".
    // The query string is the only place that request differs, so only the asked-for URI can show it.
    var asked: String = ""
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        asked = request.uri.toString
        IO.pure(ResponseStub.adjust("""{"is_compatible":true}""", StatusCode.Ok))
      }

    new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO])
      .checkCompatibility(orders, VersionSelector.Latest, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
      .map(_ => assert(clue(asked).contains("verbose=true")))
  }

  test("the subject a schema names is the registry's own, not the one that was asked for") {
    // Confluent's compatibility layers answer `GET /subjects/{s}/versions/{v}` with the subject the schema
    // is actually stored under, and an ingress or an alias can make those two differ. Printing the
    // requested name over the stored one is a panel claiming a schema belongs to a subject it does not.
    registry { case "/subjects/orders-value/versions/1" =>
      (StatusCode.Ok, """{"subject":"orders-value-v2","version":1,"id":9,"schema":"\"string\""}""")
    }.schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(1)))
      .map(_.map(_.map(_.subject.value)))
      .assertEquals(Right(Some("orders-value-v2")))
  }

  test("a reference pinned to a version that is not a version is dropped, never carried as itself") {
    // Registry versions start at 1 and `-1` is its spelling of "latest", so neither is a number a
    // reference can pin. Carrying one through would put a dependency on screen that nobody can look up;
    // dropping it leaves a schema whose references are the ones that exist.
    val body =
      """{"subject":"orders-value","version":2,"id":11,"schema":"{}",
        |"references":[{"name":"Address","subject":"address-value","version":1},
        |{"name":"Latest","subject":"legacy-value","version":-1},
        |{"name":"Zero","subject":"legacy-value","version":0}]}""".stripMargin

    registry { case "/subjects/orders-value/versions/2" => (StatusCode.Ok, body) }
      .schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(2)))
      .map {
        case Right(Some(schema)) =>
          assertEquals(schema.references.map(_.name), List("Address"))
          assertEquals(schema.references.map(_.version.value), List(1))
        case other => fail(s"expected a schema, got $other")
      }
  }

  test("an empty or oversized subject in the subject list fails closed instead of crossing the boundary") {
    val tooLong = "s" * 256
    List(s"""["orders-value",""]""", s"""["orders-value","$tooLong"]""").traverse_ { body =>
      registry { case "/subjects" => (StatusCode.Ok, body) }.subjects.map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.UpstreamUnavailable)
          assert(!error.message.contains(tooLong), "an upstream value must never be echoed")
        case Right(found) => fail(s"expected a failure, got $found")
      }
    }
  }

  test("a subject of exactly 255 characters is still a subject") {
    val longest = "s" * 255
    registry { case "/subjects" => (StatusCode.Ok, s"""["$longest"]""") }.subjects
      .map(_.map(_.map(_.value)))
      .assertEquals(Right(List(longest)))
  }

  test("an invalid subject in a schema document fails closed rather than overwriting the requested one") {
    val tooLong = "s" * 256
    List(
      """{"subject":"","version":1,"id":9,"schema":"\"string\""}""",
      s"""{"subject":"$tooLong","version":1,"id":9,"schema":"\\"string\\""}""",
      """{"subject":42,"version":1,"id":9,"schema":"\"string\""}"""
    ).traverse_ { body =>
      registry { case "/subjects/orders-value/versions/1" => (StatusCode.Ok, body) }
        .schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(1)))
        .map {
          case Left(error) =>
            assertEquals(error.code, ErrorCode.UpstreamUnavailable, clue = body)
            assert(!error.message.contains(tooLong), "an upstream value must never be echoed")
          case Right(found) => fail(s"expected a failure for $body, got $found")
        }
    }
  }

  test("a schema document without a subject, or with a null one, keeps the requested subject") {
    List(
      """{"version":1,"id":9,"schema":"\"string\""}""",
      """{"subject":null,"version":1,"id":9,"schema":"\"string\""}"""
    ).traverse_ { body =>
      registry { case "/subjects/orders-value/versions/1" => (StatusCode.Ok, body) }
        .schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(1)))
        .map(_.map(_.map(_.subject.value)))
        .assertEquals(Right(Some("orders-value")))
    }
  }

  test("a reference with an empty or oversized subject, or a blank name, is dropped") {
    val body =
      s"""{"subject":"orders-value","version":2,"id":11,"schema":"{}",
         |"references":[{"name":"Address","subject":"address-value","version":1},
         |{"name":"Empty","subject":"","version":1},
         |{"name":"Long","subject":"${"s" * 256}","version":1},
         |{"name":"  ","subject":"blank-name-value","version":1}]}""".stripMargin

    registry { case "/subjects/orders-value/versions/2" => (StatusCode.Ok, body) }
      .schema(orders, VersionSelector.Numbered(SchemaVersion.unsafe(2)))
      .map {
        case Right(Some(schema)) =>
          assertEquals(schema.references.map(_.name), List("Address"))
          assertEquals(schema.references.map(_.subject.value), List("address-value"))
        case other => fail(s"expected a schema, got $other")
      }
  }

  test("KUI sends the vendor content type and accepts plain JSON as well") {
    // Two differences between the registries that speak this API, and both are handled rather than
    // assumed away: several implementations only ever *send* `application/json`, so a strict `Accept`
    // gets a 406 from them, while the vendor type is what the documented API says to send.
    var accept: String = ""
    var contentType: String = ""
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        accept = request.header("Accept").getOrElse("")
        contentType = request.header("Content-Type").getOrElse("")
        IO.pure(ResponseStub.adjust("""{"id":41}""", StatusCode.Ok))
      }

    new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO])
      .register(orders, ProposedSchema(SchemaFormat.Avro, "{}", Nil))
      .map { _ =>
        assert(clue(accept).contains("application/vnd.schemaregistry.v1+json"))
        assert(clue(accept).contains("application/json"), "a registry that only sends JSON answers 406")
        assert(clue(contentType).startsWith("application/vnd.schemaregistry.v1+json"))
      }
  }

  test("dot-segment, delimiter, blank, and control-char subjects are refused with zero outbound HTTP calls") {
    val badSubjects = List(
      ".",
      "..",
      " . ",
      "orders/value",
      "orders\\value",
      "orders?global=true",
      "orders#frag",
      "orders\u0000value",
      "orders\nvalue",
      "orders\u007fvalue",
      "orders\u0080value",
      "orders\u0085value",
      "orders\u009fvalue",
      "orders\u2028value",
      "orders\u2029value",
      "   "
    )
    val proposed = ProposedSchema(SchemaFormat.Avro, "{}", Nil)

    for {
      calls <- Ref.of[IO, Int](0)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { _ =>
          calls.update(_ + 1).as(ResponseStub.adjust("{}", StatusCode.Ok): sttp.client4.Response[StubBody])
        }
      client = new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO])
      _ <- badSubjects.traverse_ { raw =>
        val subject = Subject.unsafe(raw)
        for {
          setCompat <- client.setSubjectCompatibility(subject, CompatibilityLevel.None)
          versions <- client.versions(subject)
          schema <- client.schema(subject, VersionSelector.Latest)
          compat <- client.subjectCompatibility(subject)
          registered <- client.register(subject, proposed)
          checked <- client.checkCompatibility(subject, VersionSelector.Latest, proposed)
          summary <- client.summary(subject)
        } yield {
          assertEquals(setCompat.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(versions.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(schema.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(compat.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(registered.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(checked.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
          assertEquals(summary.left.toOption.map(_.code), Some(ErrorCode.Validation), raw)
        }
      }
      totalCalls <- calls.get
    } yield assertEquals(totalCalls, 0)
  }

  test("legitimate subject names including dotted and context-prefixed subjects are accepted") {
    val validSubjects = List("orders-value", "io.example.Order", ":.context:orders-value")

    validSubjects.traverse_ { raw =>
      val subject = Subject.unsafe(raw)
      registry {
        case path if path == s"/config/$raw" => (StatusCode.Ok, """{"compatibilityLevel":"FULL"}""")
      }.subjectCompatibility(subject)
        .assertEquals(Right(Some(CompatibilityLevel.Full)))
    }
  }

  test("every request configures maxResponseBodyLength and rejects responses exceeding the byte limit") {
    val limit = 64L
    for {
      seenMax <- Ref.of[IO, Option[Long]](None)
      oversizedBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seenMax
            .set(request.options.maxResponseBodyLength)
            .as(ResponseStub.adjust("[" + ("\"a\"," * 32) + "\"b\"]", StatusCode.Ok))
        }
      exactBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]" + (" " * (limit.toInt - 2)), StatusCode.Ok)))
      oversized <- new RegistryHttp[IO](
        oversizedBackend,
        base,
        RegistryCredentials.anonymous[IO],
        limit
      ).subjects
      exact <- new RegistryHttp[IO](exactBackend, base, RegistryCredentials.anonymous[IO], limit).subjects
      configuredLimit <- seenMax.get
    } yield {
      assertEquals(configuredLimit, Some(limit))
      assertEquals(oversized.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnavailable))
      assertEquals(exact, Right(Nil))
    }
  }

  test(
    "HttpTls loopback handles normal JSON and rejects oversized chunked responses without opening circuit"
  ) {
    val oversizedBody = "[" + ("\"subject-name\"," * 50) + "\"last\"]"
    val requests = new AtomicInteger(0)

    val server: Resource[IO, HttpServer] = Resource.make(IO.blocking {
      val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val _ = running.createContext(
        "/subjects",
        exchange => {
          val n = requests.incrementAndGet()
          val payload =
            if n == 1 then """["orders-value","payments-value"]"""
            else oversizedBody
          val bytes = payload.getBytes(StandardCharsets.UTF_8)
          exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
          // Response length 0 forces chunked transfer encoding on the oversized second call.
          val length = if n == 1 then bytes.length.toLong else 0L
          exchange.sendResponseHeaders(200, length)
          val out = exchange.getResponseBody
          out.write(bytes)
          out.close()
          exchange.close()
        }
      )
      running.start()
      running
    })(running => IO.blocking(running.stop(0)))

    server.use { running =>
      val url = SafeUrl.unsafe(s"http://127.0.0.1:${running.getAddress.getPort}")
      val config = UpstreamConfig(
        name = RegistryHttp.UpstreamName,
        urls = NonEmptyList.one(url),
        maxRetries = 2,
        urlPolicy = UrlPolicy.Dev
      )
      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { transport =>
          UpstreamClient
            .resource[IO](config, transport, Telemetry.noop[IO], ServiceId.unsafe("schema"), logger)
            .use { upstream =>
              val client = new RegistryHttp[IO](
                upstream.backend,
                url,
                RegistryCredentials.anonymous[IO],
                maxResponseBytes = 128L
              )
              for {
                small <- client.subjects
                large <- client.subjects
                breakerState <- upstream.currentState
              } yield (small, large, breakerState)
            }
        }
      } yield {
        assertEquals(
          outcome._1.map(_.map(_.value)),
          Right(List("orders-value", "payments-value"))
        )
        outcome._2 match {
          case Left(InfrastructureError.Remote(code, message, Nil)) =>
            assertEquals(code, ErrorCode.UpstreamUnavailable)
            assert(message.contains("128-byte limit"), message)
          case other =>
            fail(s"expected size-limit Remote failure from HttpTls loopback, got $other")
        }
        // Oversized responses must neither be retried (1 normal + 1 oversized = 2 calls) nor trip the circuit.
        assertEquals(requests.get(), 2)
        assertEquals(outcome._3, CircuitState.Closed)
      }
    }
  }

  test("BoundedResponse.LimitExceeded causes and multi-byte UTF-8 overflow map to responseTooLarge") {
    val limit = 16L
    val wrappedLimit: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(new RuntimeException("wrapped", BoundedResponse.LimitExceeded(limit))))
    // 10 multi-byte UTF-8 characters = 10 UTF-16 units (<= 16), 30 UTF-8 bytes (> 16).
    val multibyteBody = "[\"" + ("\u20ac" * 10) + "\"]"
    val multibyteBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(multibyteBody, StatusCode.Ok)))

    for {
      fromCause <- new RegistryHttp[IO](
        wrappedLimit,
        base,
        RegistryCredentials.anonymous[IO],
        maxResponseBytes = limit
      ).subjects
      fromUtf8 <- new RegistryHttp[IO](
        multibyteBackend,
        base,
        RegistryCredentials.anonymous[IO],
        maxResponseBytes = limit
      ).subjects
    } yield {
      fromCause match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains(s"$limit-byte limit"), message)
        case other => fail(s"expected responseTooLarge Remote error, got $other")
      }
      fromUtf8 match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains(s"$limit-byte limit"), message)
        case other => fail(s"expected responseTooLarge Remote error for UTF-8 body, got $other")
      }
    }
  }

  test("RegistryHttp disables followRedirects on GET, POST, and PUT and maps 302/307 to typed errors") {
    val proposed = ProposedSchema(SchemaFormat.Avro, "{}", Nil)

    for {
      seenRedirects <- Ref.of[IO, List[Boolean]](Nil)
      statusRef <- Ref.of[IO, StatusCode](StatusCode.Found)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seenRedirects.update(_ :+ request.options.followRedirects) *>
            statusRef.get.map(code => ResponseStub.adjust("", code): sttp.client4.Response[StubBody])
        }
      client = new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO])
      get302 <- client.subjects
      post302 <- client.register(orders, proposed)
      put302 <- client.setGlobalCompatibility(CompatibilityLevel.Full)
      _ <- statusRef.set(StatusCode.TemporaryRedirect)
      get307 <- client.subjects
      redirects <- seenRedirects.get
    } yield {
      assertEquals(redirects, List(false, false, false, false))
      assertEquals(get302.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(post302.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(put302.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
      assertEquals(get307.left.toOption.map(_.code), Some(ErrorCode.UpstreamUnusable))
    }
  }

  test("errorFrom bounds upstream messages at 1024 chars without splitting surrogates and strips controls") {
    val exact1024 = "a" * 1024
    val over1025 = "b" * 1025
    val surrogateAtBoundary = ("c" * 1020) + "\uD83D\uDE00" + "trailing"
    val withControls = "bad\r\nschema\u0000\u001b[31m\u007f\u0085\u2028\u2029tail"
    val controlOnly = "\u0085\u2028\u2029"
    val proposed = ProposedSchema(SchemaFormat.Avro, "{}", Nil)

    def jsonBody(msg: String): String =
      io.circe.Json.obj("message" -> io.circe.Json.fromString(msg)).noSpaces

    def assertNoControls(text: String): Unit =
      assert(
        !text.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        s"unexpected control char in: $text"
      )

    def assertValidUtf16(text: String): Unit =
      0.until(text.length).foreach { i =>
        val c = text.charAt(i)
        if Character.isHighSurrogate(c) then
          assert(
            i + 1 < text.length && Character.isLowSurrogate(text.charAt(i + 1)),
            s"unpaired high surrogate at $i"
          )
      }

    for {
      exact409 <- registry { case "/subjects/orders-value/versions" =>
        (StatusCode.Conflict, jsonBody(exact1024))
      }.register(orders, proposed)
      over409 <- registry { case "/subjects/orders-value/versions" =>
        (StatusCode.Conflict, jsonBody(over1025))
      }.register(orders, proposed)
      surr409 <- registry { case "/subjects/orders-value/versions" =>
        (StatusCode.Conflict, jsonBody(surrogateAtBoundary))
      }.register(orders, proposed)
      ctrl500 <- registry { case "/subjects" =>
        (StatusCode.InternalServerError, jsonBody(withControls))
      }.subjects
      ctrlOnly409 <- registry { case "/subjects/orders-value/versions" =>
        (StatusCode.Conflict, jsonBody(controlOnly))
      }.register(orders, proposed)
    } yield {
      assertEquals(exact409.left.toOption.map(_.details.flatMap(_.restrictions)), Some(List(exact1024)))

      val overRestriction =
        over409.left.toOption.flatMap(_.details.flatMap(_.restrictions).headOption).getOrElse(fail("detail"))
      assertEquals(overRestriction.length, 1024)
      assert(overRestriction.endsWith("..."), overRestriction)
      assert(over409.left.toOption.exists(_.message.endsWith("...")))

      val surrRestriction =
        surr409.left.toOption.flatMap(_.details.flatMap(_.restrictions).headOption).getOrElse(fail("detail"))
      assert(surrRestriction.length <= 1024 && surrRestriction.endsWith("..."), surrRestriction)
      assertValidUtf16(surrRestriction)

      val ctrlMsg = ctrl500.left.toOption.map(_.message).getOrElse(fail("expected Left"))
      assertNoControls(ctrlMsg)
      assert(ctrlMsg.contains("bad") && ctrlMsg.contains("tail"), ctrlMsg)

      assertEquals(ctrlOnly409.left.toOption.map(_.code), Some(ErrorCode.Validation))
      assertEquals(ctrlOnly409.left.toOption.map(_.details), Some(Nil))
    }
  }

  test("summary short-circuits and never calls GET /config/{subject} when GET /versions/latest fails") {
    for {
      asked <- Ref.of[IO, List[String]](Nil)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          val path = "/" + request.uri.path.mkString("/")
          asked.update(_ :+ path).as {
            path match {
              case "/subjects/orders-value/versions" =>
                ResponseStub.adjust("[1,2]", StatusCode.Ok): sttp.client4.Response[StubBody]
              case "/subjects/orders-value/versions/latest" =>
                ResponseStub.adjust("", StatusCode.ServiceUnavailable): sttp.client4.Response[StubBody]
              case _ =>
                ResponseStub.adjust(
                  """{"compatibilityLevel":"FULL"}""",
                  StatusCode.Ok
                ): sttp.client4.Response[StubBody]
            }
          }
        }
      result <- new RegistryHttp[IO](backend, base, RegistryCredentials.anonymous[IO]).summary(orders)
      paths <- asked.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnusable))
      assertEquals(paths, List("/subjects/orders-value/versions", "/subjects/orders-value/versions/latest"))
    }
  }

  test("versions deduplicates repeated positive version numbers while dropping non-positive entries") {
    registry { case "/subjects/orders-value/versions" => (StatusCode.Ok, "[3,1,2,2,0,-1,3,1]") }
      .versions(orders)
      .map(_.map(_.map(_.map(_.value))))
      .assertEquals(Right(Some(List(1, 2, 3))))
  }

  test(
    "summary emits versionCount = None instead of Some(0) on empty/non-positive versions and deduplicates"
  ) {
    val emptyVersions = registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[]")
      case "/subjects/orders-value/versions/latest" => (StatusCode.NotFound, "")
      case "/config/orders-value" => (StatusCode.Ok, """{"compatibilityLevel":"FULL"}""")
    }.summary(orders)

    val nonPositiveOnly = registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[0,-1,-2]")
      case "/subjects/orders-value/versions/latest" => (StatusCode.NotFound, "")
    }.summary(orders)

    val duplicatedVersions = registry {
      case "/subjects/orders-value/versions" => (StatusCode.Ok, "[1,2,2,7,7,0]")
      case "/subjects/orders-value/versions/latest" =>
        (StatusCode.Ok, """{"version":7,"id":11,"schema":"\"string\""}""")
    }.summary(orders)

    for {
      empty <- emptyVersions
      nonPos <- nonPositiveOnly
      deduped <- duplicatedVersions
    } yield {
      assertEquals(empty.map(_.map(_.versionCount)), Right(Some(None)))
      assertEquals(nonPos.map(_.map(_.versionCount)), Right(Some(None)))
      assertEquals(deduped.map(_.map(_.versionCount)), Right(Some(Some(3))))
    }
  }

  test(
    "send converts raised, synchronously-thrown, and NonFatal credential failures into typed Left errors"
  ) {
    val okBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust("[]", StatusCode.Ok): sttp.client4.Response[StubBody]))
    val timeoutError = InfrastructureError.Timeout("schema-registry-oauth", 2000L)

    def clientWith(creds: RegistryCredentials[IO]): RegistryHttp[IO] =
      new RegistryHttp[IO](okBackend, base, creds, maxResponseBytes = 64L)

    for {
      fromRaised <- clientWith(_ => IO.raiseError(new IllegalStateException("secret=hunter2"))).subjects
      fromSyncThrow <- clientWith(_ => throw new IllegalStateException("sync-secret=hunter2")).subjects
      fromUpstream <- clientWith(_ => IO.raiseError(UpstreamFailure(timeoutError))).subjects
      fromLimit <- clientWith(_ => IO.raiseError(BoundedResponse.LimitExceeded(64L))).subjects
      fromNonFatalError <- clientWith(_ => IO.raiseError(new AssertionError("non-fatal-error"))).subjects
    } yield {
      assertEquals(fromRaised.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(!fromRaised.left.exists(_.message.contains("hunter2")), fromRaised.toString)

      assertEquals(fromSyncThrow.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(!fromSyncThrow.left.exists(_.message.contains("hunter2")), fromSyncThrow.toString)

      assertEquals(fromUpstream, Left(timeoutError))
      fromLimit match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("64-byte limit"), message)
        case other => fail(s"expected responseTooLarge Remote error, got $other")
      }
      assertEquals(fromNonFatalError.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
    }
  }
}
