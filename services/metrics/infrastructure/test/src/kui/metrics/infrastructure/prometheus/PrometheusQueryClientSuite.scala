package kui.metrics.infrastructure.prometheus

import java.io.IOException
import java.net.{SocketTimeoutException, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.data.NonEmptyList
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO}
import cats.syntax.all.*
import munit.CatsEffectSuite
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub}
import sttp.client4.{basicRequest, Backend, SttpClientException}
import sttp.model.{StatusCode, Uri}

import kui.config.{MetricsSourceKind, MetricsSourceSettings, SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.http.upstream.{CircuitState, UpstreamClient, UpstreamConfig, UpstreamCredentials, UpstreamFailure}
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, PositiveInt, Secret, ServiceId}
import kui.observability.Telemetry
import kui.testkit.fakes.FakeStructuredLogger

final class PrometheusQueryClientSuite extends CatsEffectSuite {

  private val at = Instant.parse("2026-09-20T12:34:56.123456789Z")
  private val query = compiled("consumer.total-lag.v1", "sum(rate(secret_metric{tenant=\"secret\"}[5m]))")

  /** Every loopback case runs inside a wall-clock call timeout, and the first request on a code path also
    * pays the JVM's one-time cost of loading and compiling it. On a loaded runner that cost alone exceeded
    * two seconds, so the first plain case and the first OAuth case timed out before their requests reached
    * the fixture, and no other case did. Paying it here, once and unasserted, keeps it out of every timed
    * window instead of hiding it behind a larger timeout.
    */
  private val warmedTransport = ResourceSuiteLocalFixture("warmed loopback transport", Resource.eval(warmUp))

  override def munitFixtures = List(warmedTransport)

  private def warmUp: IO[Unit] =
    PrometheusTestServer.resource(PrometheusTestResponse(200, oauthToken())).use { tokenServer =>
      PrometheusTestServer.resource(PrometheusTestResponse(200, successVector())).use { queryServer =>
        def attempt(remaining: Int): IO[Unit] =
          client(oauthSettings(queryServer, tokenServer)).use(_.instant(query, at)).flatMap { result =>
            if result.isRight || remaining <= 1 then IO.unit else attempt(remaining - 1)
          }
        attempt(remaining = 5)
      }
    }

  test("probe is an authenticated bounded form POST below a reverse-proxy prefix") {
    val response = successVector(timestamp = "1789907696.123456789", value = "1")

    PrometheusTestServer.resource(PrometheusTestResponse(200, response)).use { server =>
      val settings = settingsFor(server).copy(
        auth = UpstreamAuthConfig.Basic("kui", Secret("credential-canary"))
      )

      client(settings).use(_.probe(at)).flatMap { result =>
        server.requests.map { requests =>
          assertEquals(result.map(_.sampleCount), Right(1))
          assertEquals(requests.size, 1)
          val request = requests.head
          assertEquals(request.method, "POST")
          assertEquals(request.path, "/prometheus/api/v1/query")
          assertEquals(request.header("Content-Type"), List("application/x-www-form-urlencoded"))
          assert(request.header("Authorization").headOption.exists(_.startsWith("Basic ")))
          assertEquals(
            form(request.body),
            Map(
              "query" -> "vector(1)",
              "time" -> "1789907696.123456789",
              "timeout" -> "1s",
              "limit" -> "1"
            )
          )
        }
      }
    }
  }

  test("instant preserves exact timestamps, finite zero and bounded diagnostics") {
    val response =
      s"""{"status":"success","warnings":["do not expose"],"data":{"resultType":"vector","result":[{"metric":{"topic":"orders"},"value":[1789907696.123456789,"0"]}]}}"""

    PrometheusTestServer.resource(PrometheusTestResponse(200, response)).use { server =>
      val configured = settingsFor(server)
      client(configured).use(_.instant(query, at)).flatMap { result =>
        server.requests.map { requests =>
          val answer = result.fold(error => fail(error.message), identity)
          val sample = answer.result.series.head.sample
          assertEquals(sample.at.instant, at)
          assertEquals(sample.value, SampleValue.finite(0.0).toOption.get)
          assertEquals(answer.diagnostics, QueryDiagnostics(1, 0))
          assertEquals(
            form(requests.head.body),
            Map(
              "query" -> query.expression,
              "time" -> "1789907696.123456789",
              "timeout" -> "1s",
              "limit" -> configured.maxSeriesPerQuery.toString
            )
          )
        }
      }
    }
  }

  test("range validates before I/O and posts exact start/end/step fields") {
    val from = Instant.parse("2026-09-20T12:34:00Z")
    val to = Instant.parse("2026-09-20T12:35:00Z")
    val response = successMatrix("1789907640", "1789907700")

    PrometheusTestServer.resource(PrometheusTestResponse(200, response)).use { server =>
      val configured = settingsFor(server)
      client(configured).use { queries =>
        for {
          invalid <- queries.range(query, from.plusMillis(1), to, 1.minute)
          before <- server.calls
          valid <- queries.range(query, from, to, 1.minute)
          requests <- server.requests
        } yield {
          assertEquals(invalid.left.map(_.code), Left(ErrorCode.Validation))
          assertEquals(before, 0)
          assertEquals(valid.map(_.result.series.head.samples.size), Right(2))
          assertEquals(
            form(requests.head.body),
            Map(
              "query" -> query.expression,
              "start" -> "1789907640",
              "end" -> "1789907700",
              "step" -> "60",
              "timeout" -> "1s",
              "limit" -> configured.maxSeriesPerQuery.toString
            )
          )
        }
      }
    }
  }

  test("redirects are returned as a safe upstream failure and never followed") {
    val redirect = PrometheusTestResponse(
      307,
      "redirect-body-canary",
      headers = Map("Location" -> "/credential-sink")
    )

    PrometheusTestServer.resource(redirect, PrometheusTestResponse(200, successVector())).use { server =>
      val configured = settingsFor(server).copy(
        auth = UpstreamAuthConfig.Basic("kui", Secret("redirect-credential-canary"))
      )
      client(configured).use(_.instant(query, at)).flatMap { result =>
        (server.calls, server.requests).mapN { (calls, requests) =>
          assertEquals(calls, 1)
          assert(requests.head.header("Authorization").headOption.exists(_.startsWith("Basic ")))
          assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnusable))
          assertSafe(
            result,
            "redirect-body-canary",
            "redirect-credential-canary",
            query.expression,
            server.baseUrl()
          )
        }
      }
    }
  }

  test("Prometheus status outcomes map to stable safe categories without retry") {
    val cases = List(
      400 -> ErrorCode.InvalidState,
      401 -> ErrorCode.UpstreamAuth,
      403 -> ErrorCode.UpstreamAuth,
      404 -> ErrorCode.UpstreamUnavailable,
      422 -> ErrorCode.InvalidState,
      429 -> ErrorCode.UpstreamUnusable,
      503 -> ErrorCode.Timeout,
      500 -> ErrorCode.UpstreamUnusable
    )

    cases.foldLeft(IO.unit) { case (tested, (status, expected)) =>
      tested *> PrometheusTestServer
        .resource(PrometheusTestResponse(status, s"response-secret-$status"))
        .use { server =>
          client(settingsFor(server)).use(_.instant(query, at)).flatMap { result =>
            server.calls.map { calls =>
              assertEquals(result.left.map(_.code), Left(expected), s"status $status")
              assertEquals(calls, 1, s"status $status was retried")
              assertSafe(result, s"response-secret-$status", query.expression, server.baseUrl())
            }
          }
        }
    }
  }

  test("2xx error envelopes, malformed results and unsupported result types are safe failures") {
    val cases = List(
      """{"status":"error","errorType":"bad_data","error":"secret-expression"}""" ->
        ErrorCode.InvalidState,
      "<html>proxy secret</html>" -> ErrorCode.UpstreamUnavailable,
      """{"status":"success","data":{"resultType":"scalar","result":[1,"2"]}}""" ->
        ErrorCode.Unsupported
    )

    cases.foldLeft(IO.unit) { case (tested, (body, expected)) =>
      tested *> PrometheusTestServer.resource(PrometheusTestResponse(200, body)).use { server =>
        client(settingsFor(server)).use(_.instant(query, at)).map { result =>
          assertEquals(result.left.map(_.code), Left(expected))
          assertSafe(result, body, query.expression, server.baseUrl())
        }
      }
    }
  }

  test("chunked oversized bodies fail before decode and do not leak their contents") {
    val canary = "oversized-secret-canary"
    val body = canary * 32

    PrometheusTestServer
      .resource(PrometheusTestResponse(200, body, chunked = true))
      .use { server =>
        val configured = settingsFor(server).copy(maxResponseBytes = 64)
        client(configured).use(_.instant(query, at)).map { result =>
          assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
          assertSafe(result, canary, query.expression, server.baseUrl())
        }
      }
  }

  test("socket timeout and connection refusal are typed, safe and attempted once") {
    val timeoutCase = PrometheusTestServer
      .resource(PrometheusTestResponse(200, successVector(), delay = 2.seconds))
      .use { server =>
        client(settingsFor(server, callTimeout = 250.millis)).use(_.instant(query, at)).flatMap { result =>
          server.calls.map { calls =>
            assertEquals(result.left.map(_.code), Left(ErrorCode.Timeout))
            assertEquals(calls, 1)
          }
        }
      }

    val refusedSettings = settingsFor("http://127.0.0.1:1/prometheus", 250.millis)
    timeoutCase *> client(refusedSettings).use(_.instant(query, at)).map { result =>
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertSafe(result, query.expression, refusedSettings.url.value)
    }
  }

  test(
    "resource caches canonical instant keys and records each logical caller but each physical answer once"
  ) {
    val changed = compiled("consumer.total-lag.v1", "sum(other_metric)")
    val body = successVector()
    val program = for {
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(ResponseStub.adjust(body, StatusCode.Ok)))
      configured = settingsFor("http://prometheus.example/base", 2.seconds)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { client =>
        for {
          first <- client.instant(query, at)
          hit <- client.instant(query, at)
          digestMiss <- client.instant(changed, at)
          count <- calls.get
          events <- recorded.events
        } yield (first, hit, digestMiss, count, events)
      }
    } yield observed

    program.map { case (first, hit, digestMiss, calls, events) =>
      assertEquals(first.map(_.result.series.size), Right(1))
      assertEquals(hit.map(_.result.series.size), Right(1))
      assertEquals(digestMiss.map(_.result.series.size), Right(1))
      assertEquals(calls, 2)
      assertEquals(
        events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
        Vector(
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh,
          QueryCacheAccess.Hit -> QueryCacheFreshness.Fresh,
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh
        )
      )
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector.fill(3)(QueryOutcome.Success)
      )
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 2)
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Diagnostics]), 2)
    }
  }

  test("range calls use their independent source-local cache and physical telemetry") {
    val from = Instant.parse("2026-09-20T12:34:00Z")
    val to = Instant.parse("2026-09-20T12:35:00Z")
    val program = for {
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls
          .update(_ + 1)
          .as(
            ResponseStub.adjust(successMatrix("1789907640", "1789907700"), StatusCode.Ok)
          )
      }
      configured = settingsFor("http://prometheus.example/base", 2.seconds)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { client =>
        for {
          first <- client.range(query, from, to, 1.minute)
          hit <- client.range(query, from, to, 1.minute)
          count <- calls.get
          events <- recorded.events
        } yield (first, hit, count, events)
      }
    } yield observed

    program.map { case (first, hit, calls, events) =>
      assertEquals(first.map(_.result.series.headOption.map(_.samples.size)), Right(Some(2)))
      assertEquals(hit.map(_.result.series.headOption.map(_.samples.size)), Right(Some(2)))
      assertEquals(calls, 1)
      assertEquals(
        events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
        Vector(
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh,
          QueryCacheAccess.Hit -> QueryCacheFreshness.Fresh
        )
      )
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector.fill(2)(QueryOutcome.Success)
      )
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 1)
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Diagnostics]), 1)
    }
  }

  test("concurrent callers coalesce one physical answer while retaining one logical outcome each") {
    val program = for {
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls.update(_ + 1) *> started.complete(()).void *>
          release.get.as(ResponseStub.adjust(successVector(), StatusCode.Ok))
      }
      configured = settingsFor("http://prometheus.example/base", 2.seconds)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { client =>
        for {
          owner <- client.instant(query, at).start
          _ <- started.get
          waiter <- client.instant(query, at).start
          _ <- IO.sleep(1.second)
          _ <- release.complete(())
          answers <- (owner.joinWithNever, waiter.joinWithNever).tupled
          count <- calls.get
          events <- recorded.events
        } yield (answers, count, events)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case ((owner, waiter), calls, events) =>
      assertEquals(owner.map(_.result.series.size), Right(1))
      assertEquals(waiter.map(_.result.series.size), Right(1))
      assertEquals(calls, 1)
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector.fill(2)(QueryOutcome.Success)
      )
      assertEquals(
        events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) }.toSet,
        Set(
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh,
          QueryCacheAccess.Coalesced -> QueryCacheFreshness.Fresh
        )
      )
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 1)
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Diagnostics]), 1)
    }
  }

  test("a transient refresh failure serves explicitly stale data and remains a successful logical call") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls.getAndUpdate(_ + 1).map {
          case 0 => ResponseStub.adjust(successVector(), StatusCode.Ok)
          case _ => ResponseStub.adjust("temporary-secret", StatusCode.ServiceUnavailable)
        }
      }
      configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(
        cacheTtl = 1.second,
        staleTtl = 10.seconds
      )
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { client =>
        for {
          first <- client.instant(query, at)
          _ <- IO.sleep(2.seconds)
          fallback <- client.instant(query, at)
          count <- calls.get
          events <- recorded.events
        } yield (first, fallback, count, events)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (first, fallback, calls, events) =>
      assertEquals(first.map(_.result.series.size), Right(1))
      val stale = fallback.fold(error => fail(error.message), identity)
      assert(stale.freshness.isInstanceOf[QueryFreshness.Stale])
      assertEquals(stale.result.series.size, 1)
      assertEquals(calls, 2)
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector.fill(2)(QueryOutcome.Success)
      )
      assertEquals(
        events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
        Vector(
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh,
          QueryCacheAccess.Loaded -> QueryCacheFreshness.Stale
        )
      )
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 1)
    }
  }

  test(
    "OAuth stale fallback allows only transient transport statuses and rejects contract or auth failures"
  ) {
    val cases = List(
      (StatusCode.Ok, "not-json", None, Some(ErrorCode.UpstreamUnavailable), List("not-json")),
      (
        StatusCode.Ok,
        "x" * (UpstreamCredentials.DefaultMaxResponseBytes.toInt + 1),
        None,
        Some(ErrorCode.UpstreamUnavailable),
        Nil
      ),
      (
        StatusCode.BadRequest,
        "oauth-rejection-secret",
        None,
        Some(ErrorCode.UpstreamUnavailable),
        List("oauth-rejection-secret")
      ),
      (
        StatusCode.Unauthorized,
        "oauth-auth-secret",
        None,
        Some(ErrorCode.UpstreamAuth),
        List("oauth-auth-secret")
      ),
      (
        StatusCode.Forbidden,
        "oauth-auth-secret",
        None,
        Some(ErrorCode.UpstreamAuth),
        List("oauth-auth-secret")
      ),
      (
        StatusCode.TooManyRequests,
        "oauth-overloaded-secret",
        Some(()),
        None,
        List("oauth-overloaded-secret")
      ),
      (
        StatusCode.InternalServerError,
        "oauth-unavailable-secret",
        Some(()),
        None,
        List("oauth-unavailable-secret")
      )
    )

    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.from("http://oauth.example/oauth/token", UrlPolicy.Dev).fold(e => fail(e.message), identity),
      "kui",
      Secret("oauth-secret-canary"),
      None
    )

    cases.traverse_ { case (status, failureBody, staleAllowedOpt, expectedCode, canaries) =>
      val staleAllowed = staleAllowedOpt.isDefined
      val program = for {
        tokenCalls <- Ref.of[IO, Int](0)
        queryCalls <- Ref.of[IO, Int](0)
        recorded <- RecordingMetrics.create
        tokenBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
          tokenCalls.getAndUpdate(_ + 1).map {
            case 0 => ResponseStub.adjust(oauthToken(expiresIn = 1), StatusCode.Ok)
            case _ => ResponseStub.adjust(failureBody, status)
          }
        }
        queryBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
          queryCalls.update(_ + 1).as(ResponseStub.adjust(successVector(), StatusCode.Ok))
        }
        configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(
          auth = oauthConfig,
          cacheTtl = 1.millis,
          staleTtl = 10.seconds
        )
        observed <- UpstreamCredentials
          .withBackend[IO](oauthConfig, tokenBackend)
          .flatMap(creds => queryResource(queryBackend, configured, creds, recorded))
          .use { queries =>
            for {
              seeded <- queries.instant(query, at)
              // Past the one-second token's expiry, not just its refresh point: while a token is
              // still valid, a transient token-endpoint failure falls back to it
              // (`UpstreamCredentials`), so only an expired token lets the failure reach the client.
              _ <- IO.sleep(1100.millis)
              second <- queries.instant(query, at)
              events <- recorded.events
              tCalls <- tokenCalls.get
              qCalls <- queryCalls.get
            } yield (seeded, second, events, tCalls, qCalls)
          }
      } yield observed

      TestControl.executeEmbed(program).map { case (seeded, second, events, tCalls, qCalls) =>
        assertEquals(seeded.map(_.result.series.size), Right(1), clue((seeded, tCalls, qCalls)))
        if staleAllowed then {
          val stale = second.fold(error => fail(error.message), identity)
          assert(stale.freshness.isInstanceOf[QueryFreshness.Stale], clue(stale))
          assertEquals(stale.result.series.size, 1)
        } else {
          assertEquals(second.left.map(_.code), Left(expectedCode.get), clue(second))
          assertSafe(second, (canaries ++ List("oauth-secret-canary", query.expression))*)
        }
        assertEquals(tCalls, 2)
        assertEquals(qCalls, 1)
        assertEquals(
          events.collect { case RecordedMetric.Logical(outcome) => outcome },
          Vector(
            QueryOutcome.Success,
            if staleAllowed then QueryOutcome.Success else QueryOutcome.Failure
          )
        )
        assertEquals(
          events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
          Vector(
            QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh,
            QueryCacheAccess.Loaded ->
              (if staleAllowed then QueryCacheFreshness.Stale else QueryCacheFreshness.Fresh)
          )
        )
      }
    }
  }

  test("an OAuth transport failure may serve a seeded answer as explicitly stale") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.from("http://oauth.example/oauth/token", UrlPolicy.Dev).fold(e => fail(e.message), identity),
      "kui",
      Secret("oauth-secret-canary"),
      None
    )

    val program = for {
      tokenCalls <- Ref.of[IO, Int](0)
      queryCalls <- Ref.of[IO, Int](0)
      tokenBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        tokenCalls.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure(ResponseStub.adjust(oauthToken(expiresIn = 1), StatusCode.Ok))
          case _ => IO.raiseError(new IOException("connection refused"))
        }
      }
      queryBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        queryCalls.update(_ + 1).as(ResponseStub.adjust(successVector(), StatusCode.Ok))
      }
      configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(
        auth = oauthConfig,
        cacheTtl = 1.millis,
        staleTtl = 10.seconds
      )
      observed <- UpstreamCredentials
        .withBackend[IO](oauthConfig, tokenBackend)
        .flatMap(creds => queryResource(queryBackend, configured, creds, PrometheusQueryMetrics.noop[IO]))
        .use { queries =>
          for {
            seeded <- queries.instant(query, at)
            _ <- IO.sleep(1100.millis)
            fallback <- queries.instant(query, at)
            tCalls <- tokenCalls.get
            qCalls <- queryCalls.get
          } yield (seeded, fallback, tCalls, qCalls)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (seeded, fallback, tCalls, qCalls) =>
      assertEquals(seeded.map(_.result.series.size), Right(1))
      val stale = fallback.fold(error => fail(error.message), identity)
      assert(stale.freshness.isInstanceOf[QueryFreshness.Stale], clue(stale))
      assertEquals(stale.result.series.size, 1)
      assertEquals(tCalls, 2)
      assertEquals(qCalls, 1)
    }
  }

  test("an OAuth acquisition timeout may serve a seeded answer as explicitly stale") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.from("http://oauth.example/oauth/token", UrlPolicy.Dev).fold(e => fail(e.message), identity),
      "kui",
      Secret("oauth-secret-canary"),
      None
    )

    val program = for {
      tokenCalls <- Ref.of[IO, Int](0)
      queryCalls <- Ref.of[IO, Int](0)
      tokenBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        tokenCalls.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure(ResponseStub.adjust(oauthToken(expiresIn = 1), StatusCode.Ok))
          case _ => IO.sleep(2.seconds).as(ResponseStub.adjust(oauthToken(), StatusCode.Ok))
        }
      }
      queryBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        queryCalls.update(_ + 1).as(ResponseStub.adjust(successVector(), StatusCode.Ok))
      }
      configured = settingsFor("http://prometheus.example/base", 1.second).copy(
        auth = oauthConfig,
        cacheTtl = 1.millis,
        staleTtl = 10.seconds
      )
      observed <- UpstreamCredentials
        .withBackend[IO](oauthConfig, tokenBackend)
        .flatMap(creds => queryResource(queryBackend, configured, creds, PrometheusQueryMetrics.noop[IO]))
        .use { queries =>
          for {
            seeded <- queries.instant(query, at)
            _ <- IO.sleep(600.millis)
            fallback <- queries.instant(query, at)
            tCalls <- tokenCalls.get
            qCalls <- queryCalls.get
          } yield (seeded, fallback, tCalls, qCalls)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (seeded, fallback, tCalls, qCalls) =>
      assertEquals(seeded.map(_.result.series.size), Right(1))
      val stale = fallback.fold(error => fail(error.message), identity)
      assert(stale.freshness.isInstanceOf[QueryFreshness.Stale], clue(stale))
      assertEquals(stale.result.series.size, 1)
      assertEquals(tCalls, 2)
      assertEquals(qCalls, 1)
    }
  }

  test("the response byte limit accepts the exact boundary, rejects one byte over and forbids stale") {
    val limit = 512
    val exact = paddedVector(limit)
    val over = paddedVector(limit + 1)

    PrometheusTestServer
      .resource(
        PrometheusTestResponse(200, exact, chunked = true),
        PrometheusTestResponse(200, over, chunked = true)
      )
      .use { server =>
        val configured = settingsFor(server).copy(
          maxResponseBytes = limit,
          cacheTtl = 1.millis,
          staleTtl = 10.seconds
        )
        for {
          recorded <- RecordingMetrics.create
          observed <- client(configured, recorded).use { queries =>
            for {
              accepted <- queries.instant(query, at)
              _ <- IO.sleep(20.millis)
              rejected <- queries.instant(query, at)
              events <- recorded.events
            } yield (accepted, rejected, events)
          }
          calls <- server.calls
        } yield {
          val (accepted, rejected, events) = observed
          assertEquals(accepted.map(_.result.series.size), Right(1))
          assertEquals(rejected.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
          assertEquals(calls, 2)
          assertEquals(
            events.collect { case RecordedMetric.Limit(value) => value },
            Vector(QueryLimit.ResponseBytes)
          )
          assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 1)
          assertEquals(
            events.collect { case RecordedMetric.Logical(outcome) => outcome },
            Vector(QueryOutcome.Success, QueryOutcome.Failure)
          )
        }
      }
  }

  test("repeated response byte violations stay non-stale and cannot open the transport circuit") {
    val limit = 512
    val program = for {
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure(ResponseStub.adjust(successVector(), StatusCode.Ok))
          case _ => IO.raiseError(new StreamMaxLengthExceededException(limit.toLong))
        }
      }
      configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(
        maxResponseBytes = limit,
        cacheTtl = 1.millis,
        staleTtl = 10.seconds
      )
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { queries =>
        for {
          seeded <- queries.instant(query, at)
          _ <- IO.sleep(20.millis)
          rejected <- queries.instant(query, at).replicateA(6)
          events <- recorded.events
          totalCalls <- calls.get
        } yield (seeded, rejected, events, totalCalls)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (seeded, rejected, events, totalCalls) =>
      assertEquals(seeded.map(_.result.series.size), Right(1))
      assertEquals(
        rejected.map(_.left.map(_.code)),
        List.fill(6)(Left(ErrorCode.UpstreamUnavailable)),
        clue(rejected)
      )
      assertEquals(totalCalls, 7)
      assertEquals(
        events.collect { case RecordedMetric.Limit(value) => value },
        Vector.fill(6)(QueryLimit.ResponseBytes)
      )
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        QueryOutcome.Success +: Vector.fill(6)(QueryOutcome.Failure)
      )
    }
  }

  test("the whole call timeout includes credential acquisition and records one timeout outcome") {
    PrometheusTestServer
      .resource(PrometheusTestResponse(200, oauthToken(), delay = 2.seconds))
      .use { tokenServer =>
        PrometheusTestServer.resource(PrometheusTestResponse(200, successVector())).use { queryServer =>
          val configured = oauthSettings(queryServer, tokenServer).copy(callTimeout = 100.millis)
          for {
            recorded <- RecordingMetrics.create
            result <- client(configured, recorded).use(_.instant(query, at))
            tokenCalls <- tokenServer.calls
            queryCalls <- queryServer.calls
            events <- recorded.events
          } yield {
            assertEquals(result.left.map(_.code), Left(ErrorCode.Timeout))
            assertEquals(tokenCalls, 1)
            assertEquals(queryCalls, 0)
            assertEquals(
              events.collect { case RecordedMetric.Logical(outcome) => outcome },
              Vector(QueryOutcome.Timeout)
            )
            assertEquals(
              events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
              Vector(QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh)
            )
          }
        }
      }
  }

  test("a circuit refusal records exactly one circuit-open logical outcome") {
    val program = for {
      recorded <- RecordingMetrics.create
      failure = InfrastructureError.CircuitOpen(PrometheusQueryClient.UpstreamName, Instant.EPOCH)
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(UpstreamFailure(failure)))
      configured = settingsFor("http://prometheus.example/base", 2.seconds)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- queryResource(backend, configured, credentials, recorded).use { client =>
        for {
          result <- client.instant(query, at)
          events <- recorded.events
        } yield (result, events)
      }
    } yield observed

    program.map { case (result, events) =>
      assert(result.left.exists(_.isInstanceOf[InfrastructureError.CircuitOpen]))
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector(QueryOutcome.CircuitOpen)
      )
      assertEquals(
        events.collect { case RecordedMetric.Cache(access, freshness) => (access, freshness) },
        Vector(QueryCacheAccess.Loaded -> QueryCacheFreshness.Fresh)
      )
    }
  }

  test("resource release cancels an in-flight physical load and closes both cache resources") {
    val program = for {
      started <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      recorded <- RecordingMetrics.create
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        started.complete(()).void *> IO.never.onCancel(cancelled.complete(()).void)
      }
      configured = settingsFor("http://prometheus.example/base", 10.seconds)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      allocated <- queryResource(backend, configured, credentials, recorded).allocated
      (client, release) = allocated
      caller <- client.instant(query, at).start
      _ <- started.get
      _ <- release
      _ <- cancelled.get
      result <- caller.joinWithNever
      afterRelease <- client.instant(query, at)
    } yield (result, afterRelease)

    TestControl.executeEmbed(program).map { case (result, afterRelease) =>
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable), clue(result))
      assertEquals(afterRelease.left.map(_.code), Left(ErrorCode.UpstreamUnavailable), clue(afterRelease))
    }
  }

  test("a raw body-ceiling exception from the physical transport is a non-stale contract failure") {
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(new StreamMaxLengthExceededException(64L)))
    val configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(maxResponseBytes = 64)
    val credentials = UpstreamCredentials.static[IO](configured.auth).get

    for {
      recorded <- RecordingMetrics.create
      physical = PrometheusQueryClient.physical[IO](
        backend,
        configured,
        credentials,
        ClusterId.unsafe("prod"),
        recorded
      )
      result <- physical.instant(query, at)
      events <- recorded.events
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assert(!result.left.exists(_.isInstanceOf[InfrastructureError.Unreachable]), clue(result))
      assert(result.left.exists(_.isInstanceOf[InfrastructureError.Remote]), clue(result))
      assertEquals(
        events.collect { case RecordedMetric.Limit(value) => value },
        Vector(QueryLimit.ResponseBytes)
      )
    }
  }

  test("a wrapped body-ceiling cause is still classified as a response limit") {
    val wrapped = new RuntimeException("transport", new StreamMaxLengthExceededException(64L))
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(wrapped))
    val configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(maxResponseBytes = 64)
    val credentials = UpstreamCredentials.static[IO](configured.auth).get

    for {
      recorded <- RecordingMetrics.create
      physical = PrometheusQueryClient.physical[IO](
        backend,
        configured,
        credentials,
        ClusterId.unsafe("prod"),
        recorded
      )
      result <- physical.instant(query, at)
      events <- recorded.events
    } yield {
      assert(result.left.exists(_.isInstanceOf[InfrastructureError.Remote]), clue(result))
      assertEquals(
        events.collect { case RecordedMetric.Limit(value) => value },
        Vector(QueryLimit.ResponseBytes)
      )
    }
  }

  test("an oversized body from a non-streaming backend is refused before decode") {
    val canary = "non-streaming-secret-canary"
    val body = paddedVector(256).replace("xxxxxxxx", canary)
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondAdjust(body)
    val configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(maxResponseBytes = 128)
    val credentials = UpstreamCredentials.static[IO](configured.auth).get

    for {
      recorded <- RecordingMetrics.create
      physical = PrometheusQueryClient.physical[IO](
        backend,
        configured,
        credentials,
        ClusterId.unsafe("prod"),
        recorded
      )
      result <- physical.instant(query, at)
      events <- recorded.events
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertSafe(result, canary, query.expression)
      assertEquals(
        events.collect { case RecordedMetric.Limit(value) => value },
        Vector(QueryLimit.ResponseBytes)
      )
      assertEquals(events.count(_.isInstanceOf[RecordedMetric.Response]), 0)
    }
  }

  test("a non-streaming body exactly at the byte limit is still accepted") {
    val limit = 512
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondAdjust(paddedVector(limit))
    val configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(maxResponseBytes = limit)
    val credentials = UpstreamCredentials.static[IO](configured.auth).get

    PrometheusQueryClient
      .physical[IO](
        backend,
        configured,
        credentials,
        ClusterId.unsafe("prod"),
        PrometheusQueryMetrics.noop[IO]
      )
      .instant(query, at)
      .map(result => assertEquals(result.map(_.result.series.size), Right(1), clue(result)))
  }

  test("multi-byte UTF-8 body enforces exact UTF-8 byte ceiling and records exact UTF-8 response bytes") {
    // 'é' is 1 UTF-16 char and 2 UTF-8 bytes, so `body.length < limit` while UTF-8 bytes == limit or limit + 1.
    val baseBody =
      """{"status":"success","data":{"resultType":"vector","result":[{"metric":{"k":"ééé"},"value":[1789907696,"1"]}]}}"""
    val exactUtf8Bytes = baseBody.getBytes(StandardCharsets.UTF_8).length
    assert(baseBody.length < exactUtf8Bytes)

    val baseSettings = settingsFor("http://prometheus.example/base", 2.seconds)
    val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondAdjust(baseBody)
    val credentials = UpstreamCredentials.static[IO](baseSettings.auth).get

    for {
      acceptedMetrics <- RecordingMetrics.create
      accepted <- PrometheusQueryClient
        .physical[IO](
          backend,
          baseSettings.copy(maxResponseBytes = exactUtf8Bytes),
          credentials,
          ClusterId.unsafe("prod"),
          acceptedMetrics
        )
        .instant(query, at)
      acceptedEvents <- acceptedMetrics.events
      rejectedMetrics <- RecordingMetrics.create
      rejected <- PrometheusQueryClient
        .physical[IO](
          backend,
          baseSettings.copy(maxResponseBytes = exactUtf8Bytes - 1),
          credentials,
          ClusterId.unsafe("prod"),
          rejectedMetrics
        )
        .instant(query, at)
      rejectedEvents <- rejectedMetrics.events
    } yield {
      assertEquals(accepted.map(_.result.series.size), Right(1), clue(accepted))
      assertEquals(
        acceptedEvents.collect { case RecordedMetric.Response(bytes, _, _) => bytes },
        Vector(exactUtf8Bytes.toLong)
      )
      assertEquals(rejected.left.map(_.code), Left(ErrorCode.UpstreamUnavailable), clue(rejected))
      assertEquals(
        rejectedEvents.collect { case RecordedMetric.Limit(limit) => limit },
        Vector(QueryLimit.ResponseBytes)
      )
    }
  }

  test("wrapped socket and sttp timeout causes are classified as Timeout via UpstreamInstrumentation") {
    val wrappedSocketTimeout = new RuntimeException("transport", new SocketTimeoutException("read timed out"))
    val sttpTimeout = new SttpClientException.TimeoutException(
      basicRequest.get(Uri.unsafeParse("http://prometheus.example/api/v1/query")),
      new SocketTimeoutException("connect timed out")
    )
    val configured = settingsFor("http://prometheus.example/base", 2.seconds)
    val credentials = UpstreamCredentials.static[IO](configured.auth).get

    List(wrappedSocketTimeout, sttpTimeout).traverse_ { failure =>
      val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(failure))
      val physical = PrometheusQueryClient.physical[IO](
        backend,
        configured,
        credentials,
        ClusterId.unsafe("prod"),
        PrometheusQueryMetrics.noop[IO]
      )
      physical.instant(query, at).map { result =>
        assertEquals(result.left.map(_.code), Left(ErrorCode.Timeout), clue = result)
        assert(result.left.exists(_.isInstanceOf[InfrastructureError.Timeout]), clue = result)
      }
    }
  }

  test(
    "response-size overflow through UpstreamClient returns fixed upstreamContractFailure without upstream label"
  ) {
    val upstreamLabel = "prometheus-query-prod"
    val expectedMessage = "Prometheus answered with a query response KUI could not safely use"
    val causes: List[Throwable] = List(
      new StreamMaxLengthExceededException(64L),
      kui.http.upstream.BoundedResponse.LimitExceeded(64L)
    )

    causes.traverse_ { cause =>
      val backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(cause))
      val configured = settingsFor("http://prometheus.example/base", 2.seconds).copy(maxResponseBytes = 64)
      val credentials = UpstreamCredentials.static[IO](configured.auth).get

      for {
        logger <- FakeStructuredLogger[IO]
        recorded <- RecordingMetrics.create
        result <- UpstreamClient
          .resource[IO](
            UpstreamConfig(
              name = upstreamLabel,
              urls = NonEmptyList.one(configured.url),
              callTimeout = configured.callTimeout,
              maxConcurrent = PositiveInt.unsafe(configured.maxConcurrentQueries),
              maxRetries = 0,
              urlPolicy = UrlPolicy.Dev
            ),
            backend,
            Telemetry.noop[IO],
            ServiceId.unsafe("metrics"),
            logger
          )
          .flatMap(resilient =>
            PrometheusQueryClient.resource[IO](
              resilient,
              configured,
              credentials,
              ClusterId.unsafe("prod"),
              recorded
            )
          )
          .use(_.instant(query, at))
        events <- recorded.events
      } yield {
        result match {
          case Left(InfrastructureError.Remote(code, message, Nil)) =>
            assertEquals(code, ErrorCode.UpstreamUnavailable)
            assertEquals(message, expectedMessage)
            assert(!message.contains("prometheus-query-"), message)
          case other =>
            fail(s"expected fixed upstreamContractFailure for $cause, got $other")
        }
        assertEquals(
          events.collect { case RecordedMetric.Limit(value) => value },
          Vector(QueryLimit.ResponseBytes)
        )
      }
    }
  }

  test("consecutive timeouts open the UpstreamClient circuit breaker and short-circuit further calls") {
    val threshold = 3
    val program = for {
      calls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      logger <- FakeStructuredLogger[IO]
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls.update(_ + 1) *> IO.never[sttp.client4.Response[sttp.client4.testing.StubBody]]
      }
      configured = settingsFor("http://prometheus.example/base", 500.millis)
      credentials = UpstreamCredentials.static[IO](configured.auth).get
      observed <- UpstreamClient
        .resource[IO](
          UpstreamConfig(
            name = PrometheusQueryClient.UpstreamName,
            urls = NonEmptyList.one(configured.url),
            callTimeout = configured.callTimeout,
            maxConcurrent = PositiveInt.unsafe(configured.maxConcurrentQueries),
            maxRetries = 0,
            failureThreshold = PositiveInt.unsafe(threshold),
            resetTimeout = 30.seconds,
            urlPolicy = UrlPolicy.Dev
          ),
          backend,
          Telemetry.noop[IO],
          ServiceId.unsafe("metrics"),
          logger
        )
        .flatMap(upstream =>
          PrometheusQueryClient
            .resource[IO](upstream, configured, credentials, ClusterId.unsafe("prod"), recorded)
            .map(queries => (upstream, queries))
        )
        .use { case (upstream, queries) =>
          for {
            first <- queries.instant(query, at)
            second <- queries.instant(query, at.plusSeconds(1))
            third <- queries.instant(query, at.plusSeconds(2))
            stateAfterThree <- upstream.currentState
            fourth <- queries.instant(query, at.plusSeconds(3))
            totalCalls <- calls.get
            events <- recorded.events
          } yield (List(first, second, third), stateAfterThree, fourth, totalCalls, events)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (timedOut, stateAfterThree, fourth, totalCalls, events) =>
      assertEquals(timedOut.map(_.left.map(_.code)), List.fill(threshold)(Left(ErrorCode.Timeout)))
      assertEquals(stateAfterThree, CircuitState.Open)
      assert(fourth.left.exists(_.isInstanceOf[InfrastructureError.CircuitOpen]), clue(fourth))
      assertEquals(totalCalls, threshold)
      assertEquals(
        events.collect { case RecordedMetric.Logical(outcome) => outcome },
        Vector.fill(threshold)(QueryOutcome.Timeout) :+ QueryOutcome.CircuitOpen
      )
    }
  }

  test("when credential acquisition exhausts callTimeout, backend is not called and Timeout is returned") {
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.from("http://oauth.example/oauth/token", UrlPolicy.Dev).fold(e => fail(e.message), identity),
      "kui",
      Secret("oauth-secret-canary"),
      None
    )

    val program = for {
      backendCalls <- Ref.of[IO, Int](0)
      recorded <- RecordingMetrics.create
      tokenBackend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        IO.sleep(500.millis).as(ResponseStub.adjust(oauthToken(), StatusCode.Ok))
      }
      backend = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        backendCalls.update(_ + 1).as(ResponseStub.adjust(successVector(), StatusCode.Ok))
      }
      configured = settingsFor("http://prometheus.example/base", 500.millis).copy(auth = oauthConfig)
      observed <- UpstreamCredentials
        .withBackend[IO](oauthConfig, tokenBackend)
        .flatMap(creds => queryResource(backend, configured, creds, recorded))
        .use { queries =>
          for {
            result <- queries.instant(query, at)
            calls <- backendCalls.get
          } yield (result, calls)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (result, calls) =>
      assertEquals(result.left.map(_.code), Left(ErrorCode.Timeout), clue(result))
      assertEquals(calls, 0)
    }
  }

  private def client(
      settings: MetricsSourceSettings,
      metrics: PrometheusQueryMetrics[IO] = PrometheusQueryMetrics.noop[IO]
  ): Resource[IO, PrometheusQueryClient[IO]] =
    for {
      transport <- HttpClientFs2Backend.resource[IO]()
      logger <- Resource.eval(FakeStructuredLogger[IO])
      resilient <- UpstreamClient.resource[IO](
        UpstreamConfig(
          name = PrometheusQueryClient.UpstreamName,
          urls = NonEmptyList.one(settings.url),
          callTimeout = settings.callTimeout,
          maxConcurrent = PositiveInt.unsafe(settings.maxConcurrentQueries),
          maxRetries = 0,
          urlPolicy = UrlPolicy.Dev
        ),
        transport,
        Telemetry.noop[IO],
        ServiceId.unsafe("metrics"),
        logger
      )
      // Both loopback fixture endpoints require the same explicit development policy.
      credentials <- UpstreamCredentials.resource[IO](settings.auth, policy = UrlPolicy.Dev)
      query <- PrometheusQueryClient.resource[IO](
        resilient,
        settings,
        credentials,
        ClusterId.unsafe("test"),
        metrics
      )
    } yield query

  private def queryResource(
      backend: Backend[IO],
      settings: MetricsSourceSettings,
      credentials: UpstreamCredentials[IO],
      metrics: PrometheusQueryMetrics[IO]
  ): Resource[IO, PrometheusQueryClient[IO]] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      resilient <- UpstreamClient.resource[IO](
        UpstreamConfig(
          name = PrometheusQueryClient.UpstreamName,
          urls = NonEmptyList.one(settings.url),
          callTimeout = settings.callTimeout,
          maxConcurrent = PositiveInt.unsafe(settings.maxConcurrentQueries),
          maxRetries = 0,
          urlPolicy = UrlPolicy.Dev
        ),
        backend,
        Telemetry.noop[IO],
        ServiceId.unsafe("metrics"),
        logger
      )
      query <- PrometheusQueryClient.resource[IO](
        resilient,
        settings,
        credentials,
        ClusterId.unsafe("prod"),
        metrics
      )
    } yield query

  private def settingsFor(
      server: PrometheusTestServer,
      callTimeout: FiniteDuration = 2.seconds
  ): MetricsSourceSettings =
    settingsFor(server.baseUrl(), callTimeout)

  private def settingsFor(raw: String, callTimeout: FiniteDuration): MetricsSourceSettings =
    MetricsSourceSettings(
      url = SafeUrl.from(raw, UrlPolicy.Dev).fold(error => fail(error.message), identity),
      kind = MetricsSourceKind.PrometheusApi,
      callTimeout = callTimeout,
      queryTimeout = 1.second,
      maxConcurrentQueries = 2,
      maxSeriesPerQuery = 7,
      maxPointsPerSeries = 60
    )

  private def oauthSettings(
      queryServer: PrometheusTestServer,
      tokenServer: PrometheusTestServer
  ): MetricsSourceSettings =
    settingsFor(queryServer).copy(
      auth = UpstreamAuthConfig.OAuth(
        SafeUrl
          .from(tokenServer.baseUrl("/oauth/token"), UrlPolicy.Dev)
          .fold(error => fail(error.message), identity),
        "kui",
        Secret("oauth-secret-canary"),
        None
      )
    )

  private def compiled(id: String, expression: String): CompiledPromQuery =
    QueryId
      .from(id)
      .flatMap(CompiledPromQuery.compile(_, expression))
      .fold(problem => fail(problem.toString), identity)

  private def form(body: String): Map[String, String] =
    body
      .split("&")
      .iterator
      .map(_.split("=", 2).toList)
      .collect { case key :: value :: Nil => decode(key) -> decode(value) }
      .toMap

  private def decode(value: String): String =
    URLDecoder.decode(value, StandardCharsets.UTF_8)

  private def successVector(
      labels: String = "{}",
      timestamp: String = "1789907696.123456789",
      value: String = "1"
  ): String =
    s"""{"status":"success","data":{"resultType":"vector","result":[{"metric":$labels,"value":[$timestamp,"$value"]}]}}"""

  private def successMatrix(first: String, second: String): String =
    s"""{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"topic":"orders"},"values":[[$first,"1"],[$second,"2"]]}]}}"""

  private def paddedVector(bytes: Int): String = {
    val empty =
      """{"status":"success","padding":"","data":{"resultType":"vector","result":[{"metric":{},"value":[1789907696.123456789,"1"]}]}}"""
    val padding = bytes - empty.getBytes(StandardCharsets.UTF_8).length
    require(padding >= 0, s"$bytes bytes cannot hold the fixture")
    empty.replace("\"padding\":\"\"", s"\"padding\":\"${"x" * padding}\"")
  }

  private def oauthToken(expiresIn: Int = 3600): String =
    s"""{"access_token":"token-value","expires_in":$expiresIn}"""

  private def assertSafe(result: Either[KuiError, ?], canaries: String*): Unit = {
    val rendered = result.left.toOption.fold("") { error =>
      s"${error.code.wire} ${error.message} ${error.details.mkString} $error"
    }
    canaries.foreach(canary => assert(!rendered.contains(canary), clue(rendered)))
  }

  private enum RecordedMetric {
    case Logical(outcome: QueryOutcome)
    case Response(bytes: Long, series: Long, samples: Long)
    case Cache(access: QueryCacheAccess, freshness: QueryCacheFreshness)
    case Limit(limit: QueryLimit)
    case Diagnostics(value: QueryDiagnostics)
  }

  final private class RecordingMetrics private (state: Ref[IO, Vector[RecordedMetric]])
      extends PrometheusQueryMetrics[IO] {
    def events: IO[Vector[RecordedMetric]] = state.get

    def observe[A](context: PrometheusQueryContext)(fa: IO[A])(classify: A => QueryOutcome): IO[A] =
      fa.flatTap(value => state.update(_ :+ RecordedMetric.Logical(classify(value))))

    def response(
        context: PrometheusQueryContext,
        bytes: Long,
        series: Long,
        samples: Long
    ): IO[Unit] = state.update(_ :+ RecordedMetric.Response(bytes, series, samples))

    def cache(
        context: PrometheusQueryContext,
        access: QueryCacheAccess,
        freshness: QueryCacheFreshness
    ): IO[Unit] = state.update(_ :+ RecordedMetric.Cache(access, freshness))

    def limitRejected(context: PrometheusQueryContext, limit: QueryLimit): IO[Unit] =
      state.update(_ :+ RecordedMetric.Limit(limit))

    def diagnostics(context: PrometheusQueryContext, diagnostics: QueryDiagnostics): IO[Unit] =
      state.update(_ :+ RecordedMetric.Diagnostics(diagnostics))
  }

  private object RecordingMetrics {
    def create: IO[RecordingMetrics] =
      Ref.of[IO, Vector[RecordedMetric]](Vector.empty).map(new RecordingMetrics(_))
  }
}
