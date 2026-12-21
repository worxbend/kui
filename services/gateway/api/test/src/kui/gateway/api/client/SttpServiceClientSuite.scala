package kui.gateway.api.client

import java.nio.charset.StandardCharsets
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.{Duration, DurationInt}

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.decode
import io.circe.{Decoder, Encoder, Json}
import io.opentelemetry.api.trace.SpanKind as OtelSpanKind
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.{KuiTestFailingTracer, Tracer}
import sttp.capabilities.Effect
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{ResponseStub, StreamBackendStub}
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{GenericRequest, Response, StreamBackend}
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody

import kui.alerts.contract.AlertsStreamEndpoint
import kui.cluster.contract.ClusterEndpoints
import kui.config.{SafeUrl, UpstreamServiceConfig, UrlPolicy}
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.gateway.api.client.ServiceClientFixture as Fixture
import kui.http.health.HealthEndpoints
import kui.http.principal.PrincipalVerification
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{BrokerId, ClusterId}
import kui.observability.{Correlation, Telemetry}
import kui.security.{PrincipalClaims, PrincipalCodec, RequestDigests}

/** That a call the gateway makes on another service's behalf carries exactly what ADR-020 and
  * `ARCHITECTURE.md` §5 say it carries, and that every failure comes back as a value.
  *
  * The suite is written against the *real* published endpoint of the cluster service rather than a locally
  * invented one. That is the point of GW-002: a route the gateway calls is a value the owning team wrote, so
  * a test that used its own endpoint definition would be testing a copy and would pass on the day the two
  * drifted apart.
  */
final class SttpServiceClientSuite extends CatsEffectSuite {

  /** One real published endpoint of the cluster service, driven end to end through the client.
    *
    * `getCluster` rather than the list, because it has a path parameter: a client that dropped or mangled one
    * would still pass every assertion made against a parameterless route.
    */
  private val getCluster = ClusterEndpoints.getCluster

  private val cluster = ClusterId.unsafe("prod-eu")

  private val clusterBody: Json = Json.obj(
    "cluster" -> Json.obj(
      "id" -> Json.fromString("prod-eu"),
      "name" -> Json.fromString("Production EU"),
      "readOnly" -> Json.fromBoolean(false),
      "bootstrapServers" -> Json.fromString("broker-1.example.com:9093"),
      "security" -> Json.obj(
        "protocol" -> Json.fromString("PLAINTEXT"),
        "mechanism" -> Json.Null,
        "truststoreConfigured" -> Json.fromBoolean(false),
        "keystoreConfigured" -> Json.fromBoolean(false)
      ),
      "summary" -> Json.obj(
        "status" -> Json.fromString("ok"),
        "data" -> Json.obj(
          "kafkaClusterId" -> Json.Null,
          "version" -> Json.Null,
          "controllerId" -> Json.Null,
          "controllerKind" -> Json.fromString("kraft"),
          "brokerCount" -> Json.fromInt(1),
          "onlinePartitionCount" -> Json.Null,
          "offlinePartitionCount" -> Json.Null,
          "underReplicatedPartitionCount" -> Json.Null,
          "totalDiskUsageBytes" -> Json.Null,
          "features" -> Json.arr(),
          "scrapedAt" -> Json.fromString("2026-09-03T10:11:12.000Z")
        ),
        "fetchedAt" -> Json.fromString("2026-09-03T10:11:12.000Z")
      )
    )
  )

  /** An empty but well-formed log-directories answer, for the case that only cares about the query. */
  private val logDirsBody: Json = Json.obj(
    "logDirs" -> Json.obj(
      "status" -> Json.fromString("ok"),
      "data" -> Json.arr(),
      "fetchedAt" -> Json.fromString("2026-09-03T10:11:12.000Z")
    )
  )

  private def envelope(code: ErrorCode, message: String): Json = Json.obj(
    "code" -> Json.fromString(code.wire),
    "message" -> Json.fromString(message),
    "details" -> Json.arr(),
    "correlationId" -> Json.fromString("upstreamcorrelid"),
    "timestamp" -> Json.fromString("2026-09-03T10:11:12.000Z"),
    "retryable" -> Json.fromBoolean(code.retryable)
  )

  /** Reads the claims back out of the in-process token, which renders them as plain JSON. */
  private def claimsOf(token: String): PrincipalClaims =
    decode[PrincipalClaims](token).fold(failure => fail(s"the token is not claims JSON: $failure"), identity)

  test("theAddressRuleTheCallerHoldsIsTheOneEveryRequestIsCheckedAgainst") {
    // `ResilientBackend` re-applies `UpstreamConfig.urlPolicy` to every request and to every redirect, so
    // this is not a start-up setting that has already done its work — it decides, per call, whether the
    // address may be reached at all. Until wave 6 it was left at the type's strict default here, and a
    // gateway an operator had deliberately relaxed with `KUI_ALLOW_PRIVATE_UPSTREAMS=true` accepted a
    // loopback upstream at start-up and then refused every call to it, with no connection ever attempted.
    //
    // Both directions, because the default is a fail-safe: `Strict` when nobody says otherwise is the whole
    // protection against a configured URL turning the gateway into a reader of the link-local metadata
    // address, and a default that drifted to `Dev` would be silent.
    val upstream = UpstreamServiceConfig(
      url = SafeUrl.unsafe("http://127.0.0.1:8081"),
      timeout = 1.second,
      maxConcurrent = kui.kernel.PositiveInt.unsafe(4)
    )
    val service = kui.kernel.ServiceId.unsafe("cluster")

    assertEquals(SttpServiceClient.upstreamConfig(service, upstream).urlPolicy, UrlPolicy.Strict)
    assertEquals(
      SttpServiceClient.upstreamConfig(service, upstream, UrlPolicy.Dev).urlPolicy,
      UrlPolicy.Dev
    )
    // And the two knobs an operator really does set travel with it, unchanged.
    assertEquals(SttpServiceClient.upstreamConfig(service, upstream).callTimeout, 1.second)
    assertEquals(SttpServiceClient.upstreamConfig(service, upstream).name, "cluster")
  }

  test("sendsTheFourStandardHeaders") {
    // A recording tracer, because `traceparent` is only propagated when there is a real span to
    // propagate; with the no-op tracer the header would be legitimately absent and the assertion would
    // be testing nothing.
    TracesTestkit.inMemory[IO]().use { traces =>
      for {
        stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
        tracer <- traces.tracerProvider.get("kui.test")
        telemetry = Telemetry
          .fromProviders[IO](traces.tracerProvider, org.typelevel.otel4s.metrics.MeterProvider.noop[IO])
        _ <- kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
          SttpServiceClient
            .resource[IO](
              Fixture.Cluster,
              Fixture.config(),
              PrincipalCodec.inProcess[IO],
              telemetry,
              logger,
              stub.backend
            )
            .use(client =>
              tracer
                .span("inbound")
                .surround(
                  client.call(getCluster, cluster)(Fixture.context(Some(ClusterId.unsafe("local"))))
                )
            )
        }
        sent <- stub.sent.map(_.head)
      } yield {
        assert(sent.header("X-Kui-Principal").isDefined, "the signed principal is missing")
        assertEquals(sent.header(Correlation.HeaderName), Some("0123456789abcdef"))
        assertEquals(sent.header(SttpServiceClient.ClusterHeader), Some("local"))
        assert(
          sent.header("traceparent").exists(_.startsWith("00-")),
          s"traceparent is missing or malformed: ${sent.header("traceparent")}"
        )
      }
    }
  }

  test("omitsTheClusterHeaderWhenTheCallIsNotAboutOneCluster") {
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      _ <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
      sent <- stub.sent.map(_.head)
    } yield assertEquals(sent.header(SttpServiceClient.ClusterHeader), None)
  }

  test("signsWithTheTargetServiceAsAudience") {
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      _ <- Fixture
        .client(Fixture.Topic, stub, Fixture.config("http://topic:8082"))
        .use(_.call(getCluster, cluster)(Fixture.context()))
      sent <- stub.sent.map(_.head)
      claims = claimsOf(sent.header("X-Kui-Principal").getOrElse(fail("no principal header")))
    } yield {
      assertEquals(claims.audience.value, "topic")
      assertEquals(claims.subject.value, "ada")
    }
  }

  test("requestDigestCoversMethodPathAndBody") {
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      _ <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
      sent <- stub.sent.map(_.head)
      claims = claimsOf(sent.header("X-Kui-Principal").getOrElse(fail("no principal header")))
    } yield {
      // The three fields KERN-006's `RequestDigest` is made of, taken from the request that actually
      // went out rather than from anything the gateway happened to have lying around. The receiving
      // service recomputes them from the request line it read, so a token minted for `GET
      // /internal/v1/clusters/prod-eu` cannot be replayed against `DELETE /internal/v1/topics/orders`.
      assertEquals(claims.requestDigest.method, "GET")
      assertEquals(claims.requestDigest.path, "/internal/v1/clusters/prod-eu")
      assertEquals(claims.requestDigest.bodySha256, RequestDigests.sha256Hex(Array.emptyByteArray))
      // A different body is a different digest — asserted on the digest function itself, because no
      // endpoint the cluster service publishes has a request body to vary.
      assertNotEquals(
        RequestDigests.of("POST", "/internal/v1/topics", "a".getBytes("UTF-8")),
        RequestDigests.of("POST", "/internal/v1/topics", "b".getBytes("UTF-8"))
      )
    }
  }

  test("theQueryStringIsDeliberatelyOutsideTheDigest") {
    // Recording a real constraint rather than a preference. `RequestDigest` (KERN-006, ADR-020) is
    // method, path and body — the service on the other side recomputes exactly those three — so two
    // calls that differ only in the query string share a digest. What stops a token from being reused
    // across them is its audience and its 30-second lifetime, not the digest. Widening the digest to
    // cover the query would have to be a change on both sides at once, which is why it is written down
    // here rather than fixed locally.
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(logDirsBody))
      _ <- Fixture.client(Fixture.Cluster, stub).use { client =>
        // The same path twice, with and without the broker filter: two calls that differ only in the
        // query string.
        client.call(ClusterEndpoints.logDirs, (cluster, Some(BrokerId.unsafe(1))))(Fixture.context()) >>
          client.call(ClusterEndpoints.logDirs, (cluster, None))(Fixture.context())
      }
      sent <- stub.sent
      first = claimsOf(sent.head.header("X-Kui-Principal").getOrElse(fail("no principal header")))
      second = claimsOf(sent(1).header("X-Kui-Principal").getOrElse(fail("no principal header")))
    } yield {
      assertEquals(first.requestDigest, second.requestDigest)
      assert(sent.head.uri.contains("brokerId=1"), sent.head.uri)
      assert(!sent(1).uri.contains("brokerId"), sent(1).uri)
    }
  }

  test("mapsAnErrorEnvelopeResponseBackToTheOriginalKuiError") {
    for {
      stub <- Fixture.stub(
        ServiceBehaviour.Failure(404, envelope(ErrorCode.TopicNotFound, "topic 'orders' does not exist"))
      )
      result <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
    } yield result match {
      case Left(error: ApplicationError.Remote) =>
        assertEquals(error.code, ErrorCode.TopicNotFound)
        // The message the *service* wrote, not one the gateway re-derived: the user needs to read
        // which topic was missing.
        assertEquals(error.message, "topic 'orders' does not exist")
      case other => fail(s"expected an application error carrying the upstream code, got $other")
    }
  }

  test("doesNotDimACapabilityForABusinessError") {
    // The classification half of ADR-039 §6, asserted at the point where it is decided.
    for {
      stub <- Fixture.stub(
        ServiceBehaviour.Failure(403, envelope(ErrorCode.Forbidden, "not your cluster"))
      )
      result <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
    } yield assert(
      result.left.exists(_.isInstanceOf[ApplicationError]),
      s"a 403 must stay an application error, got $result"
    )
  }

  test("aServiceRefusingTheGatewaysOwnPrincipalIsAnUpstreamAuthFailureAndNotASignOut") {
    // A service answers `401` through `PrincipalInterceptor` with `PrincipalVerification.Unauthenticated`,
    // byte for byte, and only for reasons on the *gateway's* side: an unknown key id after a bad rotation, a
    // clock that drifted, a digest mismatch. Relayed as the `401` it arrived as, every browser read it as "your
    // session is over", signed out and wiped its private state — while the capability stayed green, because
    // an `ApplicationError` never dims anything.
    val refusal = PrincipalVerification.Unauthenticated

    for {
      stub <- Fixture.stub(ServiceBehaviour.Failure(401, envelope(refusal.code, refusal.message)))
      result <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
    } yield result match {
      case Left(error @ InfrastructureError.AuthFailed(upstream)) =>
        assertEquals(upstream, "cluster")
        assertEquals(error.code, ErrorCode.UpstreamAuth)
        // `502`, from the one code-to-status table: the gateway's fault, not the user's.
        assertEquals(ErrorEnvelope.statusOf(error), 502)
      case other => fail(s"expected the principal refusal to become AuthFailed, got $other")
    }
  }

  test("aBusinessUnauthenticatedAnswerStillReachesTheBrowserAsItself") {
    // The other direction: the identity service refusing a password is a `401 KUI-UNAUTHENTICATED` too, and
    // it is exactly what the login form has to show. Only the byte-fixed principal refusal is re-classified.
    val badPassword = "that username and password are not right"

    for {
      stub <- Fixture.stub(ServiceBehaviour.Failure(401, envelope(ErrorCode.Unauthenticated, badPassword)))
      result <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
    } yield result match {
      case Left(error: ApplicationError.Remote) =>
        assertEquals(error.code, ErrorCode.Unauthenticated)
        assertEquals(error.message, badPassword)
        assertEquals(ErrorEnvelope.statusOf(error), 401)
      case other => fail(s"expected the identity refusal to stay an application error, got $other")
    }
  }

  test("onlyTheWholeByteFixedPrincipalRefusalIsRecognised") {
    // Status, code and message together, because each alone also describes an answer that is the caller's
    // business. A `403` carrying the same text, or a `401` with any other code or wording, keeps its meaning.
    val refusal = PrincipalVerification.Unauthenticated
    def wire(code: ErrorCode, message: String): ErrorEnvelope =
      ErrorEnvelope(code.wire, message, Nil, "upstreamcorrelid", java.time.Instant.EPOCH, code.retryable)

    assert(SttpServiceClient.refusedThePrincipal(401, wire(refusal.code, refusal.message)))
    assert(!SttpServiceClient.refusedThePrincipal(403, wire(refusal.code, refusal.message)))
    assert(!SttpServiceClient.refusedThePrincipal(401, wire(ErrorCode.Forbidden, refusal.message)))
    assert(!SttpServiceClient.refusedThePrincipal(401, wire(refusal.code, "unauthenticated")))
    assert(!SttpServiceClient.refusedThePrincipal(401, wire(refusal.code, "sign in to access this resource")))
  }

  test("aStreamRefusedForTheGatewaysPrincipalIsRaisedAsAnUpstreamAuthRejection") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val refusal = PrincipalVerification.Unauthenticated

    for {
      stub <- Fixture.stub(ServiceBehaviour.Failure(401, envelope(refusal.code, refusal.message)))
      result <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
    } yield result match {
      case Left(SttpServiceClient.UpstreamRejection(InfrastructureError.AuthFailed(upstream))) =>
        assertEquals(upstream, "cluster")
      case other => fail(s"expected UpstreamRejection(InfrastructureError.AuthFailed), got $other")
    }
  }

  test("mapsATransportFailureToInfrastructureError") {
    val cases = List(
      "connection refused" -> ServiceBehaviour.Refused,
      "a 500 with no envelope" -> ServiceBehaviour.Failure(500, Json.obj("oops" -> Json.True)),
      "a timeout" -> ServiceBehaviour.Slow(30.seconds, ServiceBehaviour.Ok(clusterBody))
    )

    cases.traverse_ { (name, behaviour) =>
      for {
        stub <- Fixture.stub(behaviour)
        result <- Fixture
          .client(Fixture.Cluster, stub, Fixture.config(timeout = 200.millis))
          .use(_.call(getCluster, cluster)(Fixture.context()))
      } yield assert(
        result.left.exists(_.isInstanceOf[InfrastructureError]),
        s"$name should be an infrastructure error, got $result"
      )
    }
  }

  test("doesNotForwardTheBrowsersHeaders") {
    // Nothing of the inbound request is available to the client by construction — it is handed an
    // endpoint value and a `CallContext`, and neither can carry a cookie — so this asserts the
    // construction held: no `Cookie`, no `Authorization`, and no second principal header.
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      _ <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
      sent <- stub.sent.map(_.head)
    } yield {
      assertEquals(sent.header("Cookie"), None)
      assertEquals(sent.header("Authorization"), None)
      assertEquals(sent.headers.count(_.is("X-Kui-Principal")), 1)
    }
  }

  test("oneSlowServiceDoesNotDelayAnother") {
    // Independent bulkheads, per PLAN §16.4: the topic service saturating its own concurrency limit
    // must not queue a call to the cluster service behind it.
    for {
      slow <- Fixture.stub(ServiceBehaviour.Slow(2.seconds, ServiceBehaviour.Ok(clusterBody)))
      quick <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      outcome <- (
        Fixture.client(Fixture.Topic, slow, Fixture.config("http://topic:8082", maxConcurrent = 1)),
        Fixture.client(Fixture.Cluster, quick)
      ).tupled.use { (slowClient, quickClient) =>
        for {
          blocked <- slowClient.call(getCluster, cluster)(Fixture.context()).start
          fast <- quickClient.call(getCluster, cluster)(Fixture.context()).timeout(500.millis)
          _ <- blocked.cancel
        } yield fast
      }
    } yield assert(outcome.isRight, s"the fast call should have succeeded, got $outcome")
  }

  test("theInProcessClientBoundsACallSoNettyIsNeverTheOneThatAnswers") {
    // The all-in-one deployment builds its client with `over` rather than `resource`, because the service on
    // the far side is an object in this JVM and there is no connection to refuse. What that argument missed
    // is that the object then talks to Kafka, and a `AdminClient` whose broker has vanished takes its own
    // thirty-second budget to give up — while the HTTP server in front gives up after twenty and answers with
    // a bare 503: no body, no error code, no correlation id. Against the running quickstart with the broker
    // stopped, `GET /api/v1/clusters/quickstart/consumer-groups/order-fulfilment` did exactly that, and the
    // screen reported "The server sent something KUI could not read" for a switched-off broker.
    //
    // So `over` takes a call timeout, and a call that overruns it becomes the same `InfrastructureError`
    // the networked shape produces — which is what makes the two deployments answer alike (ADR-005).
    for {
      stub <- Fixture.stub(ServiceBehaviour.Slow(30.seconds, ServiceBehaviour.Ok(clusterBody)))
      client = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        stub.backend,
        callTimeout = 200.millis
      )
      result <- client.call(getCluster, cluster)(Fixture.context())
    } yield assertEquals(
      result.left.map(_.code),
      Left(ErrorCode.Timeout),
      s"expected a timeout error, got $result"
    )
  }

  test("returnsTheDecodedOutputOnSuccess") {
    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      result <- Fixture.client(Fixture.Cluster, stub).use(_.call(getCluster, cluster)(Fixture.context()))
    } yield assertEquals(result.map(_.cluster.name), Right("Production EU"))
  }

  test("transport errors retain no exception-controlled credential text") {
    val canary = "https://user:service-secret@internal.service"

    SttpServiceClient.transportError(new java.net.ConnectException(canary)) match {
      case InfrastructureError.Unreachable(upstream, cause) =>
        assertEquals(upstream, "upstream")
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("service-secret"), cause)
      case other => fail(s"expected an unreachable upstream, got $other")
    }
  }

  test("aClientBuiltThroughResourceWithNoPolicyRefusesALoopbackUpstream") {
    // `resource`'s `policy` parameter defaults to `UrlPolicy.Strict`, and that default is the SSRF guard's
    // fail-safe: a composition root that says nothing gets the safe answer rather than the convenient one.
    // Until this case existed the default could be changed to `UrlPolicy.Dev` with every gateway suite
    // green, because the only caller that exercised it — `ServiceClientFixture.client` — pointed at
    // `http://cluster:8081`, and `SafeUrl` never resolves a host *name*, so `Strict` and `Dev` decide that
    // address identically. A loopback literal is the cheapest address the two policies disagree about.
    //
    // The refusal is asserted through a real call rather than by reading the parameter back, because the
    // parameter is not where the rule bites: it is threaded into `UpstreamConfig.urlPolicy` and re-applied
    // by `ResilientBackend` to every request and every redirect.
    val loopback = Fixture.config(base = "http://127.0.0.1:8081")

    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      // `SttpServiceClient.resource` is called here rather than through `ServiceClientFixture.client`,
      // deliberately. The fixture is the only other caller that omits the policy, and a later edit adding
      // an explicit `UrlPolicy.Strict` there would look harmless and would silently re-open this hole. The
      // argument list below is the assertion: there is no `policy` at the end of it.
      refused <- SttpServiceClient
        .resource[IO](
          Fixture.Cluster,
          loopback,
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          stub.backend
        )
        .use(_.call(getCluster, cluster)(Fixture.context()))
      afterRefusal <- stub.sent
      // The other direction, so that a case which passed because *nothing* can reach the stub would fail:
      // told `Dev` explicitly, the very same address and the very same stub answer.
      allowed <- Fixture
        .clientUnder(Fixture.Cluster, stub, loopback, UrlPolicy.Dev)
        .use(_.call(getCluster, cluster)(Fixture.context()))
      afterAllowed <- stub.sent
    } yield {
      // `message` is the sentence a browser is shown — "cluster could not be reached" — so the reason is
      // read off the typed value's `cause`, which is where `ResilientBackend` puts the violation.
      val cause = refused.left.toOption.collect { case InfrastructureError.Unreachable(_, why) => why }

      assertEquals(refused.left.map(_.code), Left(ErrorCode.UpstreamUnavailable), refused.toString)
      assertEquals(cause, Some("refused by the URL policy"), refused.toString)
      assert(!cause.exists(_.contains("127.0.0.1")), s"refusal cause must not leak target address: $refused")
      // Refused before a connection is attempted: the stub records every request that reaches it, and the
      // policy check runs in front of the transport rather than after a failed dial.
      assertEquals(afterRefusal, Nil, "the refused call still reached the upstream")
      assertEquals(allowed.map(_.cluster.name), Right("Production EU"))
      assertEquals(afterAllowed.size, 1, afterAllowed.toString)
    }
  }

  test("call serializes a JSON request body once and replaces the principal header in place") {
    final case class Payload(name: String)

    val encodes = new AtomicInteger(0)
    given Encoder[Payload] = Encoder.instance { payload =>
      val _ = encodes.incrementAndGet()
      Json.obj("name" -> Json.fromString(payload.name))
    }
    given Decoder[Payload] = Decoder.forProduct1("name")(Payload.apply)
    given Schema[Payload] = Schema.derived[Payload]

    val postEndpoint = KuiEndpoint.internal.post
      .in("internal" / "v1" / "payloads")
      .in(jsonBody[Payload])
      .out(jsonBody[Payload])

    val responseBody = Json.obj("name" -> Json.fromString("echo"))
    val expectedBody = """{"name":"orders"}"""

    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(responseBody))
      result <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.call(postEndpoint, Payload("orders"))(Fixture.context()))
      sent <- stub.sent.map(_.head)
      claims = claimsOf(sent.header(KuiEndpoint.PrincipalHeader).getOrElse(fail("missing principal header")))
    } yield {
      assertEquals(result, Right(Payload("echo")))
      assertEquals(encodes.get(), 1, "request body must be serialized only once per call")
      assertEquals(sent.headers.count(_.is(KuiEndpoint.PrincipalHeader)), 1)
      assertEquals(claims.requestDigest.method, "POST")
      assertEquals(claims.requestDigest.path, "/internal/v1/payloads")
      assertEquals(
        claims.requestDigest.bodySha256,
        RequestDigests.sha256Hex(expectedBody.getBytes(StandardCharsets.UTF_8))
      )
    }
  }

  test("streamBytes returns raw upstream bytes without JSON parsing while stream parses SSE frames") {
    val rawWire =
      "event: alerts\ndata: {  \"cluster\" : \"prod-eu\", \"unseen\" : 3  }\n\n" +
        "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"
    val endpoint = AlertsStreamEndpoint.endpoint[IO]

    for {
      stub <- Fixture.stub(ServiceBehaviour.Events(rawWire))
      rawBytes <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.to(Array))
      parsedEvents <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.stream(endpoint, cluster)(Fixture.context(Some(cluster))).compile.toList)
      sent <- stub.sent
    } yield {
      assertEquals(new String(rawBytes, StandardCharsets.UTF_8), rawWire)
      assertEquals(parsedEvents.map(_.name), List("alerts", "done"))
      assertEquals(sent.size, 2)
      assert(sent.forall(_.headers.count(_.is(KuiEndpoint.PrincipalHeader)) == 1))
    }
  }

  test("streamBytes and stream surface non-2xx ErrorEnvelope as UpstreamRejection") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val failure =
      ServiceBehaviour.Failure(404, envelope(ErrorCode.TopicNotFound, "topic 'orders' does not exist"))

    for {
      stub <- Fixture.stub(failure)
      bytesResult <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
      eventsResult <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.stream(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
    } yield List(bytesResult, eventsResult).foreach {
      case Left(rejection @ SttpServiceClient.UpstreamRejection(error: ApplicationError.Remote)) =>
        assertEquals(error.code, ErrorCode.TopicNotFound)
        assertEquals(error.message, "topic 'orders' does not exist")
        assertEquals(SttpServiceClient.transportError(rejection), error)
      case other =>
        fail(s"expected UpstreamRejection(ApplicationError.Remote), got $other")
    }
  }

  test("streamBytes maps an undecodable 500 body to UpstreamRejection(InfrastructureError.Unreachable)") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]

    for {
      stub <- Fixture.stub(ServiceBehaviour.Failure(500, Json.obj("oops" -> Json.True)))
      result <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
    } yield result match {
      case Left(SttpServiceClient.UpstreamRejection(InfrastructureError.Unreachable(upstream, cause))) =>
        assertEquals(upstream, "cluster")
        assert(cause.contains("the stream could not be opened"), cause)
      case other =>
        fail(s"expected UpstreamRejection(InfrastructureError.Unreachable), got $other")
    }
  }

  test("streamBytes fails on connection refusal") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]

    for {
      stub <- Fixture.stub(ServiceBehaviour.Refused)
      result <- Fixture
        .client(Fixture.Cluster, stub)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
    } yield result match {
      case Left(error) =>
        SttpServiceClient.transportError(error) match {
          case InfrastructureError.Unreachable(upstream, cause) =>
            assertEquals(upstream, "upstream")
            assert(cause.nonEmpty)
          case other => fail(s"expected InfrastructureError.Unreachable, got $other")
        }
      case Right(_) => fail("expected streamBytes to fail when connection is refused")
    }
  }

  test("callPublic sends correlation and optional cluster headers without X-Kui-Principal") {
    val readyBody = Json.obj(
      "ready" -> Json.True,
      "checks" -> Json.arr(),
      "at" -> Json.fromString("2026-09-03T10:11:12.000Z")
    )

    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(readyBody))
      results <- Fixture.client(Fixture.Cluster, stub).use { client =>
        for {
          withCluster <- client.callPublic(HealthEndpoints.ready, ())(Fixture.context(Some(cluster)))
          withoutCluster <- client.callPublic(HealthEndpoints.ready, ())(Fixture.context(None))
        } yield (withCluster, withoutCluster)
      }
      sent <- stub.sent
    } yield {
      assertEquals(results._1.map(_.ready), Right(true))
      assertEquals(results._2.map(_.ready), Right(true))
      assertEquals(sent.size, 2)

      val first = sent.head
      assertEquals(first.header(Correlation.HeaderName), Some("0123456789abcdef"))
      assertEquals(first.header(SttpServiceClient.ClusterHeader), Some("prod-eu"))
      assertEquals(first.header(KuiEndpoint.PrincipalHeader), None)

      val second = sent(1)
      assertEquals(second.header(Correlation.HeaderName), Some("0123456789abcdef"))
      assertEquals(second.header(SttpServiceClient.ClusterHeader), None)
      assertEquals(second.header(KuiEndpoint.PrincipalHeader), None)
    }
  }

  test("callPublic decodes ErrorEnvelope responses and maps transport failures") {
    for {
      envelopeStub <- Fixture.stub(
        ServiceBehaviour.Failure(403, envelope(ErrorCode.Forbidden, "probe denied"))
      )
      envelopeResult <- Fixture
        .client(Fixture.Cluster, envelopeStub)
        .use(_.callPublic(HealthEndpoints.ready, ())(Fixture.context()))
      badBodyStub <- Fixture.stub(ServiceBehaviour.Failure(500, Json.obj("oops" -> Json.True)))
      badBodyResult <- Fixture
        .client(Fixture.Cluster, badBodyStub)
        .use(_.callPublic(HealthEndpoints.ready, ())(Fixture.context()))
      refusedStub <- Fixture.stub(ServiceBehaviour.Refused)
      refusedResult <- Fixture
        .client(Fixture.Cluster, refusedStub)
        .use(_.callPublic(HealthEndpoints.ready, ())(Fixture.context()))
    } yield {
      envelopeResult match {
        case Left(error: ApplicationError.Remote) =>
          assertEquals(error.code, ErrorCode.Forbidden)
          assertEquals(error.message, "probe denied")
        case other => fail(s"expected ApplicationError.Remote, got $other")
      }
      assert(
        badBodyResult.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]),
        s"expected InfrastructureError.Unreachable, got $badBodyResult"
      )
      assert(
        refusedResult.left.exists(_.isInstanceOf[InfrastructureError]),
        s"expected InfrastructureError on connection refusal, got $refusedResult"
      )
    }
  }

  test(
    "streamBytes in resource mode sets readTimeout, times out header open as UpstreamRejection, and maps TimeoutException"
  ) {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val openTimeout = 200.millis

    val program = for {
      capturedTimeout <- Ref.of[IO, Option[Duration]](None)
      slowHeaders = StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          capturedTimeout.set(Some(request.options.readTimeout)) *>
            IO.sleep(10.seconds).as(ResponseStub.adjust(Stream.empty.covary[IO], StatusCode.Ok))
        }
      timedOut <- kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
        SttpServiceClient
          .resource[IO](
            Fixture.Cluster,
            Fixture.config(timeout = openTimeout),
            PrincipalCodec.inProcess[IO],
            Telemetry.noop[IO],
            logger,
            slowHeaders
          )
          .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
      }
      transportTimeout = StreamBackendStub[IO, Fs2Streams[IO]](
        summon[sttp.monad.MonadError[IO]]
      ).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(new TimeoutException("socket read timed out")))
      mapped <- kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
        SttpServiceClient
          .resource[IO](
            Fixture.Cluster,
            Fixture.config(timeout = openTimeout),
            PrincipalCodec.inProcess[IO],
            Telemetry.noop[IO],
            logger,
            transportTimeout
          )
          .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
      }
      seenTimeout <- capturedTimeout.get
    } yield (seenTimeout, timedOut, mapped)

    TestControl.executeEmbed(program).map { case (seenTimeout, timedOut, mapped) =>
      val expected = InfrastructureError.Timeout(Fixture.Cluster.value, openTimeout.toMillis)
      assertEquals(seenTimeout, Some(openTimeout: Duration))
      assertEquals(timedOut, Left(SttpServiceClient.UpstreamRejection(expected)))
      assertEquals(mapped, Left(SttpServiceClient.UpstreamRejection(expected)))
      assertEquals(
        kui.gateway.api.StreamRelay.terminalErrorOf(timedOut.left.toOption, Fixture.Cluster.value),
        expected
      )
    }
  }

  test("streamBytes in over mode enforces callTimeout on response-header acquisition") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val openTimeout = 200.millis

    val program = {
      val slowHeaders =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ =>
            IO.sleep(10.seconds).as(ResponseStub.adjust(Stream.empty.covary[IO], StatusCode.Ok))
          )
      val client = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        slowHeaders,
        callTimeout = openTimeout
      )
      client.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt
    }

    TestControl.executeEmbed(program).map { result =>
      assertEquals(
        result,
        Left(
          SttpServiceClient.UpstreamRejection(
            InfrastructureError.Timeout(Fixture.Cluster.value, openTimeout.toMillis)
          )
        )
      )
    }
  }

  test(
    "streamBytes in both resource and over modes leaves body streaming unbounded past the header timeout"
  ) {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val openTimeout = 200.millis
    val payload = "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"

    val slowBodyBackend =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { _ =>
          // Headers arrive immediately; body takes 5 minutes (far past the 200ms header open timeout).
          val body: Stream[IO, Byte] =
            Stream.sleep[IO](5.minutes) >> Stream.emits(payload.getBytes(StandardCharsets.UTF_8).toList)
          IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
        }

    val program = for {
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      fromResource <- SttpServiceClient
        .resource[IO](
          Fixture.Cluster,
          Fixture.config(timeout = openTimeout),
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          slowBodyBackend
        )
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.to(Array))
      overClient = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        slowBodyBackend,
        callTimeout = openTimeout
      )
      fromOver <- overClient
        .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
        .compile
        .to(Array)
    } yield (
      new String(fromResource, StandardCharsets.UTF_8),
      new String(fromOver, StandardCharsets.UTF_8)
    )

    TestControl.executeEmbed(program).map { case (fromResource, fromOver) =>
      assertEquals(fromResource, payload)
      assertEquals(fromOver, payload)
    }
  }

  test("transportError with ServiceId attributes the service name and strips credentials") {
    val canary = "https://user:service-secret@internal.service"

    SttpServiceClient.transportError(Fixture.Cluster, new java.net.ConnectException(canary)) match {
      case InfrastructureError.Unreachable(upstream, cause) =>
        assertEquals(upstream, "cluster")
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("service-secret"), cause)
      case other => fail(s"expected an unreachable upstream attributed to cluster, got $other")
    }
  }

  test("over mode attributes thrown transport exceptions in Impl.send to the target service") {
    val canary = "https://user:service-secret@internal.service"
    val throwingBackend =
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(new java.net.ConnectException(canary)))

    val client = SttpServiceClient.over[IO](
      Fixture.Topic,
      "http://topic.in-process",
      PrincipalCodec.inProcess[IO],
      throwingBackend,
      callTimeout = 5.seconds
    )

    client.call(getCluster, cluster)(Fixture.context()).map {
      case Left(InfrastructureError.Unreachable(upstream, cause)) =>
        assertEquals(upstream, "topic")
        assertEquals(cause, "ConnectException")
        assert(!cause.contains("service-secret"), cause)
      case other => fail(s"expected Left(InfrastructureError.Unreachable(\"topic\", ...)), got $other")
    }
  }

  test("streamBytes closes an unconsumed streaming body when header open races with timeout") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val openTimeout = 200.millis

    val program = for {
      closed <- Ref.of[IO, Int](0)
      baseBackend =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            val body: Stream[IO, Byte] = Stream.never[IO].onFinalize(closed.update(_ + 1))
            IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
      // Wrap `send` itself in `uncancelable` so the response completes with `Outcome.Succeeded` even after
      // the timeout timer wins the race, exercising the raced-response cleanup path deterministically.
      racingBackend = new DelegateBackend[IO, Fs2Streams[IO]](baseBackend)
        with StreamBackend[IO, Fs2Streams[IO]] {
        override def send[T](request: GenericRequest[T, Fs2Streams[IO] & Effect[IO]]): IO[Response[T]] =
          IO.uncancelable(_ => IO.sleep(openTimeout + 50.millis) *> baseBackend.send(request))
      }
      client = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        racingBackend,
        callTimeout = openTimeout
      )
      outcome <- client.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt
      closeCount <- closed.get
    } yield (outcome, closeCount)

    TestControl.executeEmbed(program).map { case (outcome, closeCount) =>
      assertEquals(
        outcome,
        Left(
          SttpServiceClient.UpstreamRejection(
            InfrastructureError.Timeout(Fixture.Cluster.value, openTimeout.toMillis)
          )
        )
      )
      assertEquals(closeCount, 1, "raced streaming response body must be finalized exactly once")
    }
  }

  test(
    "streamBytes closes an unconsumed body on cancel-before-pull and avoids double-close on normal cancel"
  ) {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]

    val program = for {
      cancelBeforePullClosed <- Ref.of[IO, Int](0)
      sendEntered <- Deferred[IO, Unit]
      baseCancelBackend =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            val body: Stream[IO, Byte] =
              Stream.never[IO].onFinalize(cancelBeforePullClosed.update(_ + 1))
            IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
      cancelBeforePullBackend = new DelegateBackend[IO, Fs2Streams[IO]](baseCancelBackend)
        with StreamBackend[IO, Fs2Streams[IO]] {
        override def send[T](request: GenericRequest[T, Fs2Streams[IO] & Effect[IO]]): IO[Response[T]] =
          IO.uncancelable(_ =>
            sendEntered.complete(()) *> IO.sleep(50.millis) *> baseCancelBackend.send(request)
          )
      }
      client1 = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        cancelBeforePullBackend,
        callTimeout = 5.seconds
      )
      fiber <- client1.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.start
      _ <- sendEntered.get
      _ <- fiber.cancel
      beforePullCount <- cancelBeforePullClosed.get

      normalClosed <- Ref.of[IO, Int](0)
      normalBackend =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            val body: Stream[IO, Byte] =
              (Stream.emit[IO, Byte]('a'.toByte) ++ Stream.never[IO]).onFinalize(normalClosed.update(_ + 1))
            IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
      client2 = SttpServiceClient.over[IO](
        Fixture.Cluster,
        "http://cluster.in-process",
        PrincipalCodec.inProcess[IO],
        normalBackend,
        callTimeout = 5.seconds
      )
      pulled <- client2
        .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
        .take(1)
        .compile
        .toList
      normalCount <- normalClosed.get
    } yield (beforePullCount, pulled, normalCount)

    TestControl.executeEmbed(program).map { case (beforePullCount, pulled, normalCount) =>
      assertEquals(beforePullCount, 1, "unconsumed streaming body must be finalized on cancel-before-pull")
      assertEquals(pulled, List('a'.toByte))
      assertEquals(normalCount, 1, "consumed streaming body must be finalized exactly once")
    }
  }

  test("streamBytes creates a Client span on header open, injects traceparent, and disables redirects") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val rawWire = "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"

    TracesTestkit.inMemory[IO]().use { traces =>
      for {
        capturedFollowRedirects <- Ref.of[IO, Option[Boolean]](None)
        capturedTraceparent <- Ref.of[IO, Option[String]](None)
        bodyRelease <- Deferred[IO, Unit]
        spansWhileBodyOpen <- Ref.of[IO, List[String]](Nil)
        backend = StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { request =>
            val body: Stream[IO, Byte] =
              Stream.eval(bodyRelease.get).drain ++
                Stream.emits(rawWire.getBytes(StandardCharsets.UTF_8).toList)
            capturedFollowRedirects.set(Some(request.options.followRedirects)) *>
              capturedTraceparent.set(request.headers.find(_.is("traceparent")).map(_.value)) *>
              IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
        tracer <- traces.tracerProvider.get("kui.test")
        telemetry = Telemetry
          .fromProviders[IO](traces.tracerProvider, org.typelevel.otel4s.metrics.MeterProvider.noop[IO])
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        bytes <- SttpServiceClient
          .resource[IO](
            Fixture.Cluster,
            Fixture.config(),
            PrincipalCodec.inProcess[IO],
            telemetry,
            logger,
            backend
          )
          .use { client =>
            tracer.span("inbound-stream").surround {
              client
                .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
                .concurrently(
                  Stream.eval(
                    IO.sleep(50.millis) *>
                      traces.finishedSpans.flatMap(spans => spansWhileBodyOpen.set(spans.map(_.getName))) *>
                      bodyRelease.complete(()).void
                  )
                )
                .compile
                .to(Array)
            }
          }
        followRedirects <- capturedFollowRedirects.get
        traceparent <- capturedTraceparent.get
        openSpans <- spansWhileBodyOpen.get
        finished <- traces.finishedSpans
      } yield {
        assertEquals(new String(bytes, StandardCharsets.UTF_8), rawWire)
        assertEquals(followRedirects, Some(false), "streamBytes must disable redirects")
        assert(
          openSpans.contains("GET cluster"),
          s"stream open span must end once headers arrive, before body finishes: $openSpans"
        )
        val clientSpan = finished
          .find(_.getName == "GET cluster")
          .getOrElse(fail(s"expected GET cluster client span, got ${finished.map(_.getName)}"))
        assertEquals(clientSpan.getKind, OtelSpanKind.CLIENT)
        assertEquals(
          traceparent,
          Some(s"00-${clientSpan.getTraceId}-${clientSpan.getSpanId}-01")
        )
      }
    }
  }

  test("streamBytes in resource mode enforces UrlPolicy before calling the transport") {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val loopback = Fixture.config(base = "http://127.0.0.1:8081")
    val rawWire = "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"

    for {
      stub <- Fixture.stub(ServiceBehaviour.Events(rawWire))
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      refused <- SttpServiceClient
        .resource[IO](
          Fixture.Cluster,
          loopback,
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          stub.backend
        )
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
      afterRefusal <- stub.sent
      allowed <- Fixture
        .clientUnder(Fixture.Cluster, stub, loopback, UrlPolicy.Dev)
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.to(Array))
      afterAllowed <- stub.sent
    } yield {
      refused match {
        case Left(
              SttpServiceClient.UpstreamRejection(InfrastructureError.Unreachable(upstream, cause))
            ) =>
          assertEquals(upstream, Fixture.Cluster.value)
          assertEquals(cause, "refused by the URL policy")
          assert(!cause.contains("127.0.0.1"), s"refusal cause must not leak target address: $cause")
        case other =>
          fail(s"expected UpstreamRejection(InfrastructureError.Unreachable) under Strict policy, got $other")
      }
      assertEquals(afterRefusal, Nil, "refused streamBytes must not reach the transport")
      assertEquals(new String(allowed, StandardCharsets.UTF_8), rawWire)
      assertEquals(afterAllowed.size, 1)
    }
  }

  test("finiteResource serves finite calls with UrlPolicy and rejects streaming cleanly as Unsupported") {
    val streamEndpoint = AlertsStreamEndpoint.endpoint[IO]

    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      outcomes <- SttpServiceClient
        .finiteResource[IO](
          Fixture.Cluster,
          Fixture.config(),
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          stub.backend
        )
        .use { client =>
          for {
            finite <- client.call(getCluster, cluster)(Fixture.context())
            streamed <- client
              .streamBytes(streamEndpoint, cluster)(Fixture.context(Some(cluster)))
              .compile
              .drain
              .attempt
          } yield (finite, streamed)
        }
    } yield {
      assertEquals(outcomes._1.map(_.cluster.name), Right("Production EU"))
      outcomes._2 match {
        case Left(SttpServiceClient.UpstreamRejection(error: ApplicationError.Unsupported)) =>
          assertEquals(error.code, ErrorCode.Unsupported)
        case other =>
          fail(s"expected UpstreamRejection(ApplicationError.Unsupported) on finiteResource, got $other")
      }
    }
  }

  test("malformed upstream response bodies never leak canary secrets into Unreachable causes") {
    val canary = "canary-upstream-secret-token-9911"
    val malformedBody = Json.obj("secret" -> Json.fromString(canary))
    val streamEndpoint = AlertsStreamEndpoint.endpoint[IO]

    for {
      callStub <- Fixture.stub(ServiceBehaviour.Ok(malformedBody))
      callResult <- Fixture
        .client(Fixture.Cluster, callStub)
        .use(_.call(getCluster, cluster)(Fixture.context()))
      publicStub <- Fixture.stub(ServiceBehaviour.Ok(malformedBody))
      publicResult <- Fixture
        .client(Fixture.Cluster, publicStub)
        .use(_.callPublic(HealthEndpoints.ready, ())(Fixture.context()))
      streamStub <- Fixture.stub(ServiceBehaviour.Failure(500, malformedBody))
      streamResult <- Fixture
        .client(Fixture.Cluster, streamStub)
        .use(_.streamBytes(streamEndpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)
    } yield {
      callResult match {
        case Left(InfrastructureError.Unreachable(upstream, cause)) =>
          assertEquals(upstream, "cluster")
          assert(cause.startsWith("the response could not be decoded: "), cause)
          assert(!cause.contains(canary), s"call cause leaked response body: $cause")
        case other => fail(s"expected Left(InfrastructureError.Unreachable), got $other")
      }

      publicResult match {
        case Left(InfrastructureError.Unreachable(upstream, cause)) =>
          assertEquals(upstream, "cluster")
          assert(cause.startsWith("the response could not be decoded: "), cause)
          assert(!cause.contains(canary), s"callPublic cause leaked response body: $cause")
        case other => fail(s"expected Left(InfrastructureError.Unreachable), got $other")
      }

      streamResult match {
        case Left(SttpServiceClient.UpstreamRejection(InfrastructureError.Unreachable(upstream, cause))) =>
          assertEquals(upstream, "cluster")
          assert(cause.startsWith("the stream could not be opened: "), cause)
          assert(!cause.contains(canary), s"streamBytes cause leaked response body: $cause")
        case other => fail(s"expected UpstreamRejection(InfrastructureError.Unreachable), got $other")
      }
    }
  }

  test("call and callPublic do not double base-URL path prefixes on service URLs") {
    val basePathConfig = Fixture.config(base = "http://cluster:8081/svc-prefix")
    val readyBody = Json.obj(
      "ready" -> Json.True,
      "checks" -> Json.arr(),
      "at" -> Json.fromString("2026-09-03T10:11:12.000Z")
    )

    for {
      callStub <- Fixture.stub(ServiceBehaviour.Ok(clusterBody))
      callResult <- Fixture
        .client(Fixture.Cluster, callStub, basePathConfig)
        .use(_.call(getCluster, cluster)(Fixture.context()))
      callSent <- callStub.sent.map(_.head)
      callClaims = claimsOf(callSent.header(KuiEndpoint.PrincipalHeader).getOrElse(fail("missing principal")))

      publicStub <- Fixture.stub(ServiceBehaviour.Ok(readyBody))
      publicResult <- Fixture
        .client(Fixture.Cluster, publicStub, basePathConfig)
        .use(_.callPublic(HealthEndpoints.ready, ())(Fixture.context()))
      publicSent <- publicStub.sent.map(_.head)
    } yield {
      assertEquals(callResult.map(_.cluster.name), Right("Production EU"))
      assertEquals(callSent.uri, "http://cluster:8081/svc-prefix/internal/v1/clusters/prod-eu")
      assertEquals(callClaims.requestDigest.path, "/svc-prefix/internal/v1/clusters/prod-eu")

      assertEquals(publicResult.map(_.ready), Right(true))
      assertEquals(publicSent.uri, "http://cluster:8081/svc-prefix/health/ready")
    }
  }

  test("presentQueryKeys strips Tapir-encoded default query params omitted from the original request") {
    val topicsBody = Json.obj(
      "topics" -> Json.obj(
        "status" -> Json.fromString("unavailable"),
        "reason" -> Json.fromString("UPSTREAM_UNAVAILABLE"),
        "detail" -> Json.fromString("down"),
        "fetchedAt" -> Json.fromString("2026-09-03T10:11:12.000Z")
      ),
      "incompleteTopics" -> Json.fromInt(0)
    )
    val defaultParams = kui.topic.contract.TopicListParams.Default

    for {
      stub <- Fixture.stub(ServiceBehaviour.Ok(topicsBody))
      _ <- Fixture
        .client(Fixture.Topic, stub, Fixture.config("http://topic:8082"))
        .use { client =>
          // 1. Empty presentQueryKeys: omits all Tapir-re-encoded defaults (mode, showInternal, page, pageSize).
          client.call(kui.topic.contract.TopicEndpoints.listTopics, (cluster, defaultParams))(
            Fixture.context(Some(cluster)).copy(presentQueryKeys = Some(Set.empty))
          ) >>
            // 2. Partial presentQueryKeys: retains only the explicitly present keys.
            client.call(kui.topic.contract.TopicEndpoints.listTopics, (cluster, defaultParams))(
              Fixture.context(Some(cluster)).copy(presentQueryKeys = Some(Set("mode", "pageSize")))
            ) >>
            // 3. None (internal direct fan-out): preserves all encoded query keys.
            client.call(kui.topic.contract.TopicEndpoints.listTopics, (cluster, defaultParams))(
              Fixture.context(Some(cluster))
            )
        }
      sent <- stub.sent
    } yield {
      assertEquals(sent.size, 3)
      assertEquals(sent.head.uri, "http://topic:8082/internal/v1/clusters/prod-eu/topics")
      assertEquals(
        sent(1).uri,
        "http://topic:8082/internal/v1/clusters/prod-eu/topics?mode=plain&pageSize=25"
      )
      assert(sent(2).uri.contains("mode=plain"), sent(2).uri)
      assert(sent(2).uri.contains("showInternal=false"), sent(2).uri)
      assert(sent(2).uri.contains("page=1"), sent(2).uri)
      assert(sent(2).uri.contains("pageSize=25"), sent(2).uri)
    }
  }

  test(
    "streamBytes translates local transport pool, shutdown, and policy refusals into local UpstreamRejections"
  ) {
    import kui.contracts.capability.{CapabilityKey, CapabilityState}
    import kui.gateway.application.capability.{
      CapabilityRegistry,
      CapabilitySignals,
      ReadinessSignal,
      RegistryConfig
    }
    import kui.gateway.application.client.CapabilityReportingServiceClient
    import kui.http.upstream.HttpTls

    val endpoint = AlertsStreamEndpoint.endpoint[IO]

    def runWith(error: Throwable): IO[(Either[Throwable, Unit], CapabilityState)] = {
      val failingBackend =
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ => IO.raiseError(error))

      (for {
        logger <- cats.effect.kernel.Resource.eval(kui.testkit.fakes.FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        signals <- cats.effect.kernel.Resource.eval(
          CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(Fixture.Cluster))
        )
        _ <- cats.effect.kernel.Resource.eval(
          signals.updateService(Fixture.Cluster)(_.copy(readiness = Some(ReadinessSignal.Ready)))
        )
        raw <- SttpServiceClient.resource[IO](
          Fixture.Cluster,
          Fixture.config(),
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          failingBackend
        )
        wrapped = CapabilityReportingServiceClient.wrap[IO](raw, signals)
      } yield (wrapped, registry)).use { case (client, registry) =>
        for {
          outcome <- client
            .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
            .compile
            .drain
            .attempt
          _ <- IO.sleep(10.millis)
          state <- registry.state(CapabilityKey(Fixture.Cluster, None))
        } yield (outcome, state)
      }
    }

    val program = for {
      cap <- runWith(HttpTls.CapacityExceeded())
      closed <- runWith(HttpTls.TransportClosed())
      addr <- runWith(HttpTls.AddressRejected())
    } yield (cap, closed, addr)

    TestControl.executeEmbed(program).map {
      case ((capOut, capState), (closedOut, closedState), (addrOut, addrState)) =>
        capOut match {
          case Left(
                rej @ SttpServiceClient.UpstreamRejection(err @ InfrastructureError.Timeout(op, afterMs))
              ) =>
            assert(rej.isLocalRefusal, "CapacityExceeded must be marked as a local refusal")
            assertEquals(op, s"${Fixture.Cluster.value} (transport queue full)")
            assertEquals(afterMs, 0L)
            assertEquals(err.code, ErrorCode.Timeout)
            assert(err.code.retryable)
            assertEquals(
              kui.gateway.api.StreamRelay.terminalErrorOf(Some(rej), Fixture.Cluster.value),
              err
            )
          case other => fail(s"expected local UpstreamRejection(Timeout), got $other")
        }
        assertEquals(capState, CapabilityState.Available, "CapacityExceeded must never dim a healthy service")

        closedOut match {
          case Left(
                rej @ SttpServiceClient.UpstreamRejection(InfrastructureError.Unreachable(upstream, cause))
              ) =>
            assert(rej.isLocalRefusal, "TransportClosed must be marked as a local refusal")
            assertEquals(upstream, Fixture.Cluster.value)
            assertEquals(cause, "transport closed")
          case other => fail(s"expected local UpstreamRejection(Unreachable), got $other")
        }
        assertEquals(
          closedState,
          CapabilityState.Available,
          "TransportClosed must never dim a healthy service"
        )

        addrOut match {
          case Left(
                rej @ SttpServiceClient.UpstreamRejection(InfrastructureError.Unreachable(upstream, cause))
              ) =>
            assert(rej.isLocalRefusal, "AddressRejected must be marked as a local refusal")
            assertEquals(upstream, Fixture.Cluster.value)
            assertEquals(cause, "refused by the URL policy")
          case other => fail(s"expected local UpstreamRejection(Unreachable), got $other")
        }
        assertEquals(addrState, CapabilityState.Available, "AddressRejected must never dim a healthy service")
    }
  }

  test(
    "streamBytes fails fast with CircuitOpen when the service circuit breaker is open without calling transport"
  ) {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val rawWire = "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"

    val program = for {
      failCalls <- Ref.of[IO, Boolean](true)
      streamAttempts <- Ref.of[IO, Int](0)
      backend = StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { req =>
          if req.uri.path.contains("stream") then
            streamAttempts.update(_ + 1) *> IO.pure(
              ResponseStub.adjust(
                Stream.emits(rawWire.getBytes(StandardCharsets.UTF_8).toList).covary[IO],
                StatusCode.Ok
              )
            )
          else
            failCalls.get.flatMap {
              case true => IO.raiseError(new java.net.ConnectException("refused"))
              case false => IO.pure(ResponseStub.adjust(clusterBody.noSpaces, StatusCode.Ok))
            }
        }
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      outcome <- SttpServiceClient
        .resource[IO](
          Fixture.Cluster,
          Fixture.config(timeout = 1.second),
          PrincipalCodec.inProcess[IO],
          Telemetry.noop[IO],
          logger,
          backend
        )
        .use { client =>
          for {
            // Trip the default 5-failure circuit breaker via finite calls.
            _ <- client.call(getCluster, cluster)(Fixture.context()).replicateA_(5)
            // While circuit is Open, streamBytes must fail fast with CircuitOpen and never touch transport.
            whileOpen <- client
              .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
              .compile
              .drain
              .attempt
            attemptsWhileOpen <- streamAttempts.get
            // Once resetTimeout (30s default) elapses, streamBytes is admitted again.
            _ <- IO.sleep(31.seconds)
            afterReset <- client
              .streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
              .compile
              .to(Array)
            attemptsAfterReset <- streamAttempts.get
          } yield (
            whileOpen,
            attemptsWhileOpen,
            new String(afterReset, StandardCharsets.UTF_8),
            attemptsAfterReset
          )
        }
    } yield outcome

    TestControl.executeEmbed(program).map {
      case (whileOpen, attemptsWhileOpen, afterReset, attemptsAfterReset) =>
        whileOpen match {
          case Left(SttpServiceClient.UpstreamRejection(InfrastructureError.CircuitOpen(upstream, _))) =>
            assertEquals(upstream, Fixture.Cluster.value)
          case other =>
            fail(s"expected UpstreamRejection(InfrastructureError.CircuitOpen), got $other")
        }
        assertEquals(attemptsWhileOpen, 0, "streamBytes must not call transport while circuit is open")
        assertEquals(afterReset, rawWire)
        assertEquals(attemptsAfterReset, 1)
    }
  }

  private def telemetryWithTracer(t: Tracer[IO]): Telemetry[IO] = new Telemetry[IO] {
    def tracer(name: String): IO[Tracer[IO]] = IO.pure(t)
    def meter(name: String): IO[Meter[IO]] = MeterProvider.noop[IO].get(name)
  }

  test(
    "openStreamResponse isolates failing Tracer/Span lifecycle, prevents body leaks, and preserves primary UpstreamRejection"
  ) {
    val endpoint = AlertsStreamEndpoint.endpoint[IO]
    val rawWire = "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"
    val openTimeout = 200.millis

    def runSuccessWithTelemetry(telemetry: Telemetry[IO]): IO[(String, Int)] =
      for {
        bodyFinalized <- Ref.of[IO, Int](0)
        backend = StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            val body: Stream[IO, Byte] =
              Stream
                .emits(rawWire.getBytes(StandardCharsets.UTF_8).toList)
                .covary[IO]
                .onFinalize(bodyFinalized.update(_ + 1))
            IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        bytes <- SttpServiceClient
          .resource[IO](
            Fixture.Cluster,
            Fixture.config(timeout = openTimeout),
            PrincipalCodec.inProcess[IO],
            telemetry,
            logger,
            backend
          )
          .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.to(Array))
        finalized <- bodyFinalized.get
      } yield (new String(bytes, StandardCharsets.UTF_8), finalized)

    def runUnconsumedLeakCheck(telemetry: Telemetry[IO]): IO[(Either[Throwable, Unit], Int)] =
      for {
        bodyFinalized <- Ref.of[IO, Int](0)
        backend = StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            val body: Stream[IO, Byte] =
              (Stream.emit[IO, Byte]('x'.toByte) ++ Stream.never[IO]).onFinalize(bodyFinalized.update(_ + 1))
            IO.pure(ResponseStub.adjust(body, StatusCode.Ok))
          }
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        outcome <- SttpServiceClient
          .resource[IO](
            Fixture.Cluster,
            Fixture.config(timeout = openTimeout),
            PrincipalCodec.inProcess[IO],
            telemetry,
            logger,
            backend
          )
          .use(
            _.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster)))
              .interruptAfter(50.millis)
              .compile
              .drain
              .attempt
          )
        finalized <- bodyFinalized.get
      } yield (outcome, finalized)

    val program = for {
      attrAttempts <- Ref.of[IO, Int](0)
      releaseAttempts <- Ref.of[IO, Int](0)

      // 1. Span acquisition fails (async IO.raiseError and sync throw).
      asyncAcquireFail = telemetryWithTracer(
        KuiTestFailingTracer.withSpanOps(() =>
          KuiTestFailingTracer.spanOps(() =>
            Resource.eval(IO.raiseError(new RuntimeException("otel acquire failed")))
          )
        )
      )
      syncAcquireFail = telemetryWithTracer(
        KuiTestFailingTracer.withSpanOps(() =>
          throw new RuntimeException("otel spanBuilder threw synchronously")
        )
      )

      // 2. Span addAttributes and release both fail (async and sync) after send succeeds.
      failingAttrAndReleaseTelemetry = telemetryWithTracer(
        KuiTestFailingTracer.withSpanOps(() =>
          KuiTestFailingTracer.spanOps(() =>
            Resource.make(
              IO.pure(
                KuiTestFailingTracer.spanRes(
                  KuiTestFailingTracer.failingSpan(() =>
                    attrAttempts.update(_ + 1) *> IO.raiseError(new RuntimeException("addAttributes failed"))
                  )
                )
              )
            )(_ =>
              releaseAttempts.update(_ + 1) *> IO.raiseError(new RuntimeException("span release failed"))
            )
          )
        )
      )
      syncFailingAttrAndReleaseTelemetry = telemetryWithTracer(
        KuiTestFailingTracer.withSpanOps(() =>
          KuiTestFailingTracer.spanOps(() =>
            Resource.make(
              IO.pure(
                KuiTestFailingTracer.spanRes(
                  KuiTestFailingTracer.failingSpan(() =>
                    throw new RuntimeException("sync addAttributes boom")
                  )
                )
              )
            )(_ => throw new RuntimeException("sync span release boom"))
          )
        )
      )

      resAsyncAcquire <- runSuccessWithTelemetry(asyncAcquireFail)
      resSyncAcquire <- runSuccessWithTelemetry(syncAcquireFail)
      resAsyncAttrRelease <- runSuccessWithTelemetry(failingAttrAndReleaseTelemetry)
      resSyncAttrRelease <- runSuccessWithTelemetry(syncFailingAttrAndReleaseTelemetry)
      leakCheck <- runUnconsumedLeakCheck(failingAttrAndReleaseTelemetry)

      // 3. When sendWithOpenTimeout fails with UpstreamRejection (timeout), failing span addAttributes &
      //    release must NOT mask the primary UpstreamRejection.
      timeoutBackend = StreamBackendStub[IO, Fs2Streams[IO]](
        summon[sttp.monad.MonadError[IO]]
      ).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(new TimeoutException("upstream open timed out")))
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      primaryRejection <- SttpServiceClient
        .resource[IO](
          Fixture.Cluster,
          Fixture.config(timeout = openTimeout),
          PrincipalCodec.inProcess[IO],
          failingAttrAndReleaseTelemetry,
          logger,
          timeoutBackend
        )
        .use(_.streamBytes(endpoint, cluster)(Fixture.context(Some(cluster))).compile.drain.attempt)

      attrsCalled <- attrAttempts.get
      releasesCalled <- releaseAttempts.get
    } yield (
      resAsyncAcquire,
      resSyncAcquire,
      resAsyncAttrRelease,
      resSyncAttrRelease,
      leakCheck,
      primaryRejection,
      attrsCalled,
      releasesCalled
    )

    TestControl.executeEmbed(program).map {
      case (
            resAsyncAcquire,
            resSyncAcquire,
            resAsyncAttrRelease,
            resSyncAttrRelease,
            leakCheck,
            primaryRejection,
            attrsCalled,
            releasesCalled
          ) =>
        assertEquals(resAsyncAcquire, (rawWire, 1))
        assertEquals(resSyncAcquire, (rawWire, 1))
        assertEquals(resAsyncAttrRelease, (rawWire, 1))
        assertEquals(resSyncAttrRelease, (rawWire, 1))
        assertEquals(leakCheck._1, Right(()))
        assertEquals(
          leakCheck._2,
          1,
          "unconsumed streaming body must still be finalized when span addAttributes/release fail"
        )
        assertEquals(
          primaryRejection,
          Left(
            SttpServiceClient.UpstreamRejection(
              InfrastructureError.Timeout(Fixture.Cluster.value, openTimeout.toMillis)
            )
          ),
          "failing telemetry finalizers must never mask the primary UpstreamRejection"
        )
        assert(attrsCalled >= 3, s"expected failing addAttributes to be exercised, got $attrsCalled")
        assert(releasesCalled >= 3, s"expected failing span release to be exercised, got $releasesCalled")
    }
  }

  test("UpstreamRejection satisfies equals, hashCode, copy, unapply, and clean cause invariants") {
    val errA = InfrastructureError.Unreachable("cluster", "refused by the URL policy")
    val errB = InfrastructureError.Timeout("cluster", 200L)

    val upstream = SttpServiceClient.UpstreamRejection(errA)
    val constructed = new SttpServiceClient.UpstreamRejection(errA)
    val local = SttpServiceClient.localRefusal(errA)
    val local2 = SttpServiceClient.localRefusal(errA)

    assertEquals(upstream.isLocalRefusal, false)
    assertEquals(constructed.isLocalRefusal, false)
    assertEquals(local.isLocalRefusal, true)

    // Reflexivity, symmetry, and hashCode consistency across equal instances.
    assertEquals(upstream, constructed)
    assertEquals(upstream.hashCode(), constructed.hashCode())
    assertEquals(local, local2)
    assertEquals(local.hashCode(), local2.hashCode())

    // Substitutability: differing isLocalRefusal must not compare equal.
    assertNotEquals(upstream, local)
    assertNotEquals(local, upstream)

    // copy preserves isLocalRefusal both with default and replaced error.
    val localCopySame = local.copy()
    assertEquals(localCopySame.isLocalRefusal, true)
    assertEquals(localCopySame, local)

    val localCopyNewErr = local.copy(error = errB)
    assertEquals(localCopyNewErr.isLocalRefusal, true)
    assertEquals(localCopyNewErr.error, errB)
    assertEquals(localCopyNewErr, SttpServiceClient.localRefusal(errB))

    val upstreamCopyNewErr = upstream.copy(error = errB)
    assertEquals(upstreamCopyNewErr.isLocalRefusal, false)
    assertEquals(upstreamCopyNewErr, SttpServiceClient.UpstreamRejection(errB))

    // No synthetic Throwable cause leaks into getCause or stack traces.
    assertEquals(Option(upstream.getCause), None)
    assertEquals(Option(local.getCause), None)

    // Extractor & Product compatibility.
    val extractedUpstream = (upstream: Throwable) match {
      case SttpServiceClient.UpstreamRejection(extracted) => extracted
      case other => fail(s"expected UpstreamRejection match, got $other")
    }
    val extractedLocal = (local: Throwable) match {
      case SttpServiceClient.UpstreamRejection(extracted) => extracted
      case other => fail(s"expected local UpstreamRejection match, got $other")
    }
    assertEquals(extractedUpstream, errA)
    assertEquals(extractedLocal, errA)
    assertEquals(local.productPrefix, "UpstreamRejection")
    assertEquals(local.productArity, 2)
    assertEquals(local.productElement(0), errA)
    assertEquals(local.productElement(1), true)
    assertEquals(local.productElementName(0), "error")
    assertEquals(local.productElementName(1), "isLocalRefusal")
    assert(local.toString.contains("isLocalRefusal = true"), local.toString)
    assert(!upstream.toString.contains("isLocalRefusal"), upstream.toString)
  }
}
