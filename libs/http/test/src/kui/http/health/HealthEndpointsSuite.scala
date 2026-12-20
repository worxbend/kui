package kui.http.health

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.testkit.TestControl
import io.circe.parser.decode
import io.circe.syntax.*
import munit.CatsEffectSuite
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub}
import sttp.model.StatusCode
import sttp.tapir.DecodeResult
import sttp.tapir.client.sttp4.SttpClientInterpreter
import sttp.tapir.server.ServerEndpoint

import kui.contracts.ErrorEnvelope.given
import kui.contracts.capability.{ClusterCapability, ServiceCapabilities}
import kui.contracts.health.{CheckResult, LivenessReport, ReadinessReport}
import kui.contracts.{ErrorDetail, ErrorEnvelope}
import kui.http.TestServer
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, ServiceId}
import kui.testkit.fakes.FakeCapabilities

/** That the three endpoints answer the questions they are for, and that a slow or hanging check cannot turn a
  * degraded service into an unreachable one.
  */
final class HealthEndpointsSuite extends CatsEffectSuite {

  private val service = ServiceId.unsafe("schema")
  private val cluster = ClusterId.unsafe("prod-eu")

  private def endpointsFor(
      checks: List[ReadinessCheck[IO]],
      capabilities: IO[ServiceCapabilities]
  ): List[ServerEndpoint[sttp.capabilities.fs2.Fs2Streams[IO], IO]] =
    HealthEndpoints.make[IO](checks, capabilities).map(widen)

  /** An endpoint that needs no streaming still has to be typed as though it could be served alongside one,
    * because that is what the server takes.
    */
  private def widen(
      endpoint: ServerEndpoint[Any, IO]
  ): ServerEndpoint[sttp.capabilities.fs2.Fs2Streams[IO], IO] = endpoint

  private val healthyCapabilities: IO[ServiceCapabilities] =
    IO.pure(
      ServiceCapabilities(
        service,
        Map(cluster -> ClusterCapability(configured = true, List("SCHEMA_REGISTRY"), "available"))
      )
    )

  private val failing = ReadinessCheck[IO](
    "schema-registry",
    IO.pure(CheckResult.failed("schema-registry", "connection refused"))
  )

  private val passing = ReadinessCheck.always[IO]("config")

  // ---------------------------------------------------------------------------------------------
  // Liveness and readiness answer different questions
  // ---------------------------------------------------------------------------------------------

  test("liveIsTwoHundredEvenWhenEveryReadinessCheckFails") {
    // The distinction that keeps a degraded service from being restart-looped. A service whose
    // registry is down is not broken; restarting it will not fix the registry, and restarting it
    // in a loop turns one outage into two.
    TestServer.resource(endpointsFor(List(failing), healthyCapabilities)).use { server =>
      for {
        live <- server.get("/health/live")
        ready <- server.get("/health/ready")
      } yield {
        assertEquals(live.code.code, 200)
        assertEquals(decode[LivenessReport](live.body).map(_.alive), Right(true))
        assertEquals(ready.code.code, 503)
      }
    }
  }

  test("readyIsFiveOhThreeWhenAnyCheckFails, and the body lists exactly the failing checks") {
    TestServer.resource(endpointsFor(List(passing, failing), healthyCapabilities)).use { server =>
      server.get("/health/ready").map { response =>
        assertEquals(response.code.code, 503)

        val report = decode[ReadinessReport](response.body).fold(f => fail(f.toString), identity)
        assertEquals(report.ready, false)
        assertEquals(report.checks.filterNot(_.healthy).map(_.name), List("schema-registry"))
        // Every check is listed, not only the failures: what was tried matters as much as what
        // failed when an operator is deciding whether this is one broken upstream or all of them.
        assertEquals(report.checks.map(_.name).sorted, List("config", "schema-registry"))
      }
    }
  }

  test("with no checks at all, a service is ready") {
    TestServer.resource(endpointsFor(Nil, healthyCapabilities)).use { server =>
      server.get("/health/ready").map { response =>
        assertEquals(response.code.code, 200)
        assertEquals(decode[ReadinessReport](response.body).map(_.ready), Right(true))
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Timing, without waiting for it
  // ---------------------------------------------------------------------------------------------

  test("checksRunInParallelAndRespectTheTotalBudget") {
    // Three checks of a second each finish in about a second, not three. Sequentially they would
    // exceed a two-second probe deadline and the orchestrator would call the service dead.
    val slow = (1 to 3).toList.map { n =>
      ReadinessCheck[IO](s"check-$n", IO.sleep(1.second).as(CheckResult.healthy(s"check-$n")))
    }

    TestControl.executeEmbed(HealthEndpoints.report[IO](slow).timed).map { (elapsed, report) =>
      assertEquals(report.ready, true)
      assertEquals(elapsed, 1.second)
    }
  }

  test("aHangingCheckIsReportedAsTimeoutNotAsAFailedRequest") {
    val hanging = ReadinessCheck[IO]("wedged", IO.never).withTimeout(2.seconds)

    TestControl.executeEmbed(HealthEndpoints.report[IO](List(passing, hanging))).map { report =>
      assertEquals(report.ready, false)
      assertEquals(report.checks.find(_.name == "wedged").flatMap(_.detail), Some("timeout"))
      // The other check still answered. A hanging dependency must not erase what is known.
      assertEquals(report.checks.find(_.name == "config").map(_.healthy), Some(true))
    }
  }

  test("a check that raises is reported as failed with only its exception class name") {
    val exploding = ReadinessCheck[IO]("angry", IO.raiseError(new RuntimeException("no")))

    HealthEndpoints.report[IO](List(exploding)).map { report =>
      assertEquals(report.ready, false)
      assertEquals(report.checks.map(_.detail), List(Some("RuntimeException")))
    }
  }

  test("a throwing readiness check never leaks exception message secrets in /health/ready") {
    val canary = "readiness-secret-canary-98765"
    val exploding = ReadinessCheck[IO](
      "store",
      IO.raiseError(new IllegalStateException(s"postgres://admin:$canary@db.internal:5432/kui"))
    )

    TestServer.resource(endpointsFor(List(exploding), healthyCapabilities)).use { server =>
      server.get("/health/ready").map { response =>
        assertEquals(response.code.code, 503)
        assert(!response.body.contains(canary), s"canary leaked in /health/ready: ${response.body}")
        assert(!response.body.contains("db.internal"), s"host leaked in /health/ready: ${response.body}")
        val report = decode[ReadinessReport](response.body).fold(f => fail(f.toString), identity)
        assertEquals(report.ready, false)
        assertEquals(report.checks.map(_.detail), List(Some("IllegalStateException")))
      }
    }
  }

  test("the total budget is a backstop over the per-check timeouts") {
    // A check configured with an absurd timeout still cannot hold the endpoint open: readiness
    // answers within the total budget or reports every check as timed out.
    val absurd = ReadinessCheck[IO]("absurd", IO.never).withTimeout(1.hour)

    TestControl.executeEmbed(HealthEndpoints.report[IO](List(absurd)).timed).map { (elapsed, report) =>
      assertEquals(elapsed, ReadinessCheck.TotalBudget)
      assertEquals(report.checks.map(_.detail), List(Some("timeout")))
    }
  }

  test("total budget expiration preserves completed passing and failing sibling check results") {
    val absurd = ReadinessCheck[IO]("absurd", IO.never).withTimeout(1.hour)
    val checks = List(passing, failing, absurd)

    TestControl.executeEmbed(HealthEndpoints.report[IO](checks).timed).map { (elapsed, report) =>
      assertEquals(elapsed, ReadinessCheck.TotalBudget)
      assertEquals(report.ready, false)
      assertEquals(
        report.checks,
        List(
          CheckResult.healthy("config"),
          CheckResult.failed("schema-registry", "connection refused"),
          CheckResult.timedOut("absurd")
        )
      )
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Capabilities
  // ---------------------------------------------------------------------------------------------

  test("capabilitiesMatchesTheGoldenDocument") {
    // The bytes of `libs/contracts-core/test/resources/golden/service-capabilities.json`, which
    // `CapabilityDtosSuite` asserts the encoder against on both platforms. Repeated here rather
    // than shared because that constant lives in another module's test sources; what this test
    // adds is that a real endpoint serves exactly it.
    val goldenText =
      """{"service":"schema","clusters":{
        |"prod-eu":{"configured":true,"features":["SCHEMA_REGISTRY"],"status":"available"},
        |"staging":{"configured":false,"features":[],"status":"not_configured"}}}""".stripMargin

    val golden = decode[ServiceCapabilities](goldenText).fold(f => fail(f.toString), identity)

    TestServer.resource(endpointsFor(Nil, IO.pure(golden))).use { server =>
      server.get("/capabilities").map { response =>
        assertEquals(response.code.code, 200)
        assertEquals(decode[ServiceCapabilities](response.body), Right(golden))
      }
    }
  }

  test("the answer is recomputed per request, because the gateway polls it to learn about changes") {
    val program = for {
      fake <- FakeCapabilities.available[IO](service, List(cluster), List("SCHEMA_REGISTRY"))
      result <- TestServer.resource(endpointsFor(Nil, fake.current)).use { server =>
        for {
          first <- server.get("/capabilities")
          _ <- fake.setCluster(cluster, ClusterCapability(configured = false, Nil, "not_configured"))
          second <- server.get("/capabilities")
          calls <- fake.calls
        } yield (first.body, second.body, calls)
      }
    } yield result

    program.map { (first, second, calls) =>
      assert(first.contains("available"), first)
      assert(second.contains("not_configured"), second)
      assertEquals(calls, 2, "the endpoint cached the answer instead of asking again")
    }
  }

  // ---------------------------------------------------------------------------------------------
  // No principal required
  // ---------------------------------------------------------------------------------------------

  test("healthEndpointsRequireNoPrincipalHeader") {
    // A probe has no credentials and cannot be given any. None of the three declares a security
    // input, so no amount of later authentication wiring can start demanding one.
    val endpoints = HealthEndpoints.make[IO](List(passing), healthyCapabilities)

    endpoints.foreach { endpoint =>
      assertEquals(
        endpoint.endpoint.securityInput.show,
        "-",
        clue = s"${endpoint.showShort} declares a security input"
      )
    }

    TestServer.resource(endpointsFor(List(passing), healthyCapabilities)).use { server =>
      for {
        live <- server.get("/health/live")
        ready <- server.get("/health/ready")
        capabilities <- server.get("/capabilities")
      } yield assertEquals(
        List(live.code.code, ready.code.code, capabilities.code.code),
        List(200, 200, 200)
      )
    }
  }

  test("every health endpoint declares an operation id, so its span is named") {
    val missing = kui.observability.KuiInterceptors.missingOperationIds(
      HealthEndpoints.make[IO](Nil, healthyCapabilities).map(_.endpoint)
    )
    assertEquals(missing, Nil)
  }

  test("the paths a server excludes from metrics and logging are the three of them") {
    assertEquals(
      HealthEndpoints.paths,
      Set(HealthEndpoints.LivePath, HealthEndpoints.ReadyPath, HealthEndpoints.CapabilitiesPath)
    )
  }

  // ---------------------------------------------------------------------------------------------
  // SttpClientInterpreter contract fidelity against real 200 and 503 HealthEndpoints.probes
  // ---------------------------------------------------------------------------------------------

  test(
    "HealthEndpoints.ready and readyStatus decode both 200 and 503 responses from real HealthEndpoints.probes"
  ) {
    val interpreter = SttpClientInterpreter()

    val probeProbes = HealthEndpoints.probes[IO](List(passing, failing)).map(widen)
    val healthyProbes = HealthEndpoints.probes[IO](List(passing)).map(widen)

    val unreadyCheck = TestServer.resource(probeProbes).use { server =>
      val readyReq = interpreter.toRequest(HealthEndpoints.ready, Some(server.baseUri)).apply(())
      val statusReq = interpreter.toRequest(HealthEndpoints.readyStatus, Some(server.baseUri)).apply(())
      for {
        readyResp <- readyReq.send(server.backend)
        statusResp <- statusReq.send(server.backend)
      } yield {
        assertEquals(readyResp.code, StatusCode.ServiceUnavailable)
        readyResp.body match {
          case DecodeResult.Value(Left(envelope)) =>
            assertEquals(envelope.code, ErrorCode.UpstreamUnavailable.wire)
            assertEquals(envelope.retryable, true)
            assertEquals(envelope.message, "service is not ready: schema-registry")
            assertEquals(
              envelope.details,
              List(ErrorDetail(Some("schema-registry"), List("connection refused")))
            )
          case other =>
            fail(s"expected decoded ErrorEnvelope from 503 ReadinessReport, got $other")
        }

        assertEquals(statusResp.code, StatusCode.ServiceUnavailable)
        statusResp.body match {
          case DecodeResult.Value(Left(Left(report))) =>
            assertEquals(report.ready, false)
            assertEquals(report.checks.map(_.name).sorted, List("config", "schema-registry"))
            assertEquals(
              report.checks.filterNot(_.healthy),
              List(CheckResult.failed("schema-registry", "connection refused"))
            )
          case other =>
            fail(s"expected Left(Left(ReadinessReport)) from 503 probes, got $other")
        }
      }
    }

    val healthyCheck = TestServer.resource(healthyProbes).use { server =>
      val readyReq = interpreter.toRequest(HealthEndpoints.ready, Some(server.baseUri)).apply(())
      val statusReq = interpreter.toRequest(HealthEndpoints.readyStatus, Some(server.baseUri)).apply(())
      for {
        readyResp <- readyReq.send(server.backend)
        statusResp <- statusReq.send(server.backend)
      } yield {
        assertEquals(readyResp.code, StatusCode.Ok)
        readyResp.body match {
          case DecodeResult.Value(Right(report)) =>
            assertEquals(report.ready, true)
            assertEquals(report.checks, List(CheckResult.healthy("config")))
          case other =>
            fail(s"expected Right(ReadinessReport) from 200 probes, got $other")
        }

        assertEquals(statusResp.code, StatusCode.Ok)
        statusResp.body match {
          case DecodeResult.Value(Right(report)) =>
            assertEquals(report.ready, true)
          case other =>
            fail(s"expected Right(ReadinessReport) from 200 probes, got $other")
        }
      }
    }

    unreadyCheck *> healthyCheck
  }

  test(
    "HealthEndpoints.ready and readyStatus fall back to ErrorEnvelope on 503 proxy errors and decode default errors"
  ) {
    val interpreter = SttpClientInterpreter()
    val baseUri = sttp.model.Uri.unsafeParse("http://service.internal")
    val at = Instant.parse("2026-09-03T10:11:12Z")
    val proxyEnvelope = ErrorEnvelope(
      code = ErrorCode.UpstreamUnavailable.wire,
      message = "reverse proxy could not reach backend",
      details = Nil,
      correlationId = "corr-proxy-503",
      timestamp = at,
      retryable = true
    )
    val internalEnvelope = ErrorEnvelope(
      code = ErrorCode.Internal.wire,
      message = "Internal error",
      details = Nil,
      correlationId = "corr-500",
      timestamp = at,
      retryable = false
    )

    val proxy503Backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(ResponseStub.adjust(proxyEnvelope.asJson.noSpaces, StatusCode.ServiceUnavailable))
    val internal500Backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(ResponseStub.adjust(internalEnvelope.asJson.noSpaces, StatusCode.InternalServerError))

    for {
      ready503 <- interpreter.toRequest(HealthEndpoints.ready, Some(baseUri)).apply(()).send(proxy503Backend)
      status503 <- interpreter
        .toRequest(HealthEndpoints.readyStatus, Some(baseUri))
        .apply(())
        .send(proxy503Backend)
      ready500 <- interpreter
        .toRequest(HealthEndpoints.ready, Some(baseUri))
        .apply(())
        .send(internal500Backend)
      status500 <- interpreter
        .toRequest(HealthEndpoints.readyStatus, Some(baseUri))
        .apply(())
        .send(internal500Backend)
    } yield {
      assertEquals(ready503.body, DecodeResult.Value(Left(proxyEnvelope)))
      assertEquals(status503.body, DecodeResult.Value(Left(Right(proxyEnvelope))))
      assertEquals(ready500.body, DecodeResult.Value(Left(internalEnvelope)))
      assertEquals(status500.body, DecodeResult.Value(Left(Right(internalEnvelope))))
    }
  }
}
