package kui.metrics.infrastructure

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref}
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.client4.{Backend, Response}
import sttp.model.{HeaderNames, StatusCode}

import kui.config.{MetricsSourceSettings, SafeUrl, UpstreamAuthConfig}
import kui.http.upstream.{BoundedResponse, UpstreamCredentials}
import kui.kernel.Secret
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.metrics.infrastructure.prometheus.{PrometheusTestResponse, PrometheusTestServer}
import kui.testkit.KuiIOSuite

/** What the scrape does with each answer an address can give.
  *
  * A stub rather than a running exporter: every promise here is a promise about a *response*, and a real
  * exporter is the slowest way to produce one and cannot be made to produce most of them at all — an
  * ingress's HTML error page, a 401, a body from the wrong exporter entirely.
  */
final class PrometheusBrokerScrapeSuite extends KuiIOSuite {

  private val at = Instant.parse("2026-09-06T12:00:00Z")
  private val url: SafeUrl = SafeUrl.unsafe("http://kafka-metrics:5556/metrics")

  private val served =
    """kafka_server_brokertopicmetrics_bytesinpersec_oneminuterate 124800.5
      |kafka_server_brokertopicmetrics_bytesoutpersec_oneminuterate 249600.75
      |kafka_server_brokertopicmetrics_messagesinpersec_oneminuterate 1420.75
      |""".stripMargin

  private def answering(status: StatusCode, body: String): PrometheusBrokerScrape[IO] = {
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, status): Response[StubBody]))

    new PrometheusBrokerScrape[IO](backend, url)
  }

  test("a body the exporter served becomes a sample with both rates") {
    answering(StatusCode.Ok, served).sample(at).map {
      case Left(failure) => fail(s"expected a sample, got $failure")
      case Right(sample) =>
        assertEquals(sample.bytesInPerSecond, Some(124800.5))
        assertEquals(sample.bytesOutPerSecond, Some(249600.75))
        // KUI's clock and not the exporter's: a broker two minutes fast must not file a reading into a
        // bucket that has not happened yet.
        assertEquals(sample.at, at)
    }
  }

  test("the request is built against the root, because failover puts the base path back on") {
    // The defect the schema service already shipped once. `Failover.rebase` replaces a request's scheme
    // and authority and *prefixes the base URL's own path*, so a request built against the full configured
    // URL asks for `/metrics/metrics` and honestly receives a 404.
    var asked: String = ""
    val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        asked = "/" + request.uri.path.mkString("/")
        IO.pure(ResponseStub.adjust(served, StatusCode.Ok): Response[StubBody])
      }

    new PrometheusBrokerScrape[IO](backend, url).sample(at).map(_ => assertEquals(asked, "/"))
  }

  test("a body that cannot be parsed is a Left and no sample") {
    answering(StatusCode.Ok, "<html><body>502 Bad Gateway</body></html>").sample(at).map {
      case Right(sample) => fail(s"expected a refusal, got $sample")
      case Left(failure) =>
        assertEquals(failure.code, ErrorCode.UpstreamUnavailable)
        // The sentence has to say what is wrong with the *answer*, because the address is up and the
        // operator's next move is to look at what it is serving.
        assert(failure.message.contains("could not be understood"), failure.message)
    }
  }

  test("an address that answers 500 is an unusable upstream response and names no URL") {
    answering(StatusCode.InternalServerError, "").sample(at).map {
      case Right(sample) => fail(s"expected a refusal, got $sample")
      case Left(failure) =>
        assertEquals(failure.code, ErrorCode.UpstreamUnusable)
        // ADR-034: a message that carried the address would put a host and a port in front of whoever
        // opened the dashboard.
        assert(!failure.message.contains("kafka-metrics"), failure.message)
    }
  }

  test("a 401 is an authentication failure and not a parse failure") {
    answering(StatusCode.Unauthorized, "no").sample(at).map {
      case Right(sample) => fail(s"expected a refusal, got $sample")
      // Retrying will not help and the configuration has to change first, which is a different sentence
      // from "the exporter is down".
      case Left(failure) => assertEquals(failure.code, ErrorCode.UpstreamAuth)
    }
  }

  test("a real chunked response within the configured byte ceiling is parsed") {
    PrometheusTestServer
      .resource(PrometheusTestResponse(200, served, chunked = true))
      .use { server =>
        HttpClientFs2Backend.resource[IO]().use { backend =>
          val scrape = new PrometheusBrokerScrape[IO](
            backend,
            SafeUrl.unsafe(server.baseUrl("/metrics")),
            served.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong
          )

          scrape.sample(at).map(result => assert(result.isRight, clue(result)))
        }
      }
  }

  test("a chunked response above the configured byte ceiling is rejected before parsing") {
    val limit = 64L

    PrometheusTestServer
      .resource(PrometheusTestResponse(200, "x" * (limit.toInt + 1), chunked = true))
      .use { server =>
        HttpClientFs2Backend.resource[IO]().use { backend =>
          val scrape = new PrometheusBrokerScrape[IO](
            backend,
            SafeUrl.unsafe(server.baseUrl("/metrics")),
            limit
          )

          scrape
            .sample(at)
            .map {
              case Left(InfrastructureError.Remote(code, message, Nil)) =>
                assertEquals(code, ErrorCode.UpstreamUnavailable)
                assert(message.contains("could not be understood"), message)
                assert(message.contains(s"$limit-byte limit"), message)
              case other => fail(s"expected malformed size-limit Remote failure, got $other")
            }
        }
      }
  }

  test("stub responses exceeding the UTF-8 byte ceiling are rejected as malformed and limit is clamped") {
    val limit = 16L
    // 10 Euro signs = 10 UTF-16 code units (<= 16), 30 UTF-8 bytes (> 16).
    val multibyteBody = "#" + ("\u20ac" * 10)
    val stubBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.pure(ResponseStub.adjust(multibyteBody, StatusCode.Ok): Response[StubBody]))

    for {
      seenMax <- Ref.of[IO, Option[Long]](None)
      clampedBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seenMax
            .set(request.options.maxResponseBodyLength)
            .as(ResponseStub.adjust("ab", StatusCode.Ok): Response[StubBody])
        }
      fromMultibyte <- new PrometheusBrokerScrape[IO](stubBackend, url, limit).sample(at)
      fromClamped <- new PrometheusBrokerScrape[IO](clampedBackend, url, 0L).sample(at)
      configuredMax <- seenMax.get
    } yield {
      fromMultibyte match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains(s"$limit-byte limit"), message)
        case other => fail(s"expected malformed Remote failure for UTF-8 overflow, got $other")
      }
      assertEquals(configuredMax, Some(1L))
      fromClamped match {
        case Left(InfrastructureError.Remote(code, message, Nil)) =>
          assertEquals(code, ErrorCode.UpstreamUnavailable)
          assert(message.contains("1-byte limit"), message)
        case other => fail(s"expected malformed Remote failure for clamped limit, got $other")
      }
    }
  }

  test("BoundedResponse.LimitExceeded and StreamMaxLengthExceededException classify as malformed") {
    val limit = 64L

    def failingWith(cause: Throwable): PrometheusBrokerScrape[IO] = {
      val backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(cause))
      new PrometheusBrokerScrape[IO](backend, url, limit)
    }

    for {
      fromBounded <- failingWith(new RuntimeException("outer", BoundedResponse.LimitExceeded(limit)))
        .sample(at)
      fromSttp <- failingWith(new RuntimeException("outer", StreamMaxLengthExceededException(limit)))
        .sample(at)
    } yield List(fromBounded, fromSttp).foreach {
      case Left(InfrastructureError.Remote(code, message, Nil)) =>
        assertEquals(code, ErrorCode.UpstreamUnavailable)
        assert(message.contains("could not be understood"), message)
        assert(message.contains(s"$limit-byte limit"), message)
      case other => fail(s"expected malformed size-limit Remote failure, got $other")
    }
  }

  test("scrape requests disable redirects and attach configured upstream credentials") {
    for {
      seenFollow <- Ref.of[IO, Option[Boolean]](None)
      seenAuth <- Ref.of[IO, Option[String]](None)
      backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { request =>
          seenFollow.set(Some(request.options.followRedirects)) *>
            seenAuth.set(request.header(HeaderNames.Authorization)) *>
            IO.pure(ResponseStub.adjust(served, StatusCode.Ok): Response[StubBody])
        }
      scrape = new PrometheusBrokerScrape[IO](
        backend,
        url,
        MetricsSourceSettings.DefaultMaxResponseBytes.toLong,
        UpstreamCredentials.bearer[IO](Secret("scrape-token-canary"))
      )
      result <- scrape.sample(at)
      follow <- seenFollow.get
      auth <- seenAuth.get
    } yield {
      assert(result.isRight, clue(result))
      assertEquals(follow, Some(false))
      assertEquals(auth, Some("Bearer scrape-token-canary"))
    }
  }

  test("OAuth credential failures translate to safe KuiErrors without leaking URLs or secrets") {
    val exporterBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.raiseError(new AssertionError("backend must not be called when auth fails")))
    val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = SafeUrl.unsafe("https://issuer.internal/oauth/token"),
      clientId = "kui-client",
      clientSecret = Secret("oauth-client-secret-canary"),
      scope = None
    )

    def checkCase(
        tokenBackend: Backend[IO],
        expectedCode: ErrorCode,
        settings: UpstreamCredentials.Settings = UpstreamCredentials.Settings(requestTimeout = 200.millis)
    ): IO[Unit] =
      UpstreamCredentials.withBackend[IO](oauthConfig, tokenBackend, settings).use { creds =>
        new PrometheusBrokerScrape[IO](
          exporterBackend,
          url,
          MetricsSourceSettings.DefaultMaxResponseBytes.toLong,
          creds
        ).sample(at).map {
          case Left(err) =>
            assertEquals(err.code, expectedCode, s"got $err")
            assert(!err.message.contains("kafka-metrics"), err.message)
            assert(!err.message.contains("issuer.internal"), err.message)
            assert(!err.message.contains("oauth-client-secret-canary"), err.message)
          case Right(sample) =>
            fail(s"expected failure ($expectedCode), got $sample")
        }
      }

    def responding(status: StatusCode, body: String): Backend[IO] =
      BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.pure(ResponseStub.adjust(body, status): Response[StubBody]))

    val transportError: Backend[IO] =
      BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => IO.raiseError(new java.io.IOException("connect refused issuer.internal")))

    val slowIssuer: Backend[IO] =
      BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.sleep(1.second).as(ResponseStub.adjust("{}", StatusCode.Ok): Response[StubBody])
        )

    checkCase(transportError, ErrorCode.UpstreamUnavailable) *>
      checkCase(slowIssuer, ErrorCode.Timeout, UpstreamCredentials.Settings(requestTimeout = 50.millis)) *>
      checkCase(responding(StatusCode.Unauthorized, "{}"), ErrorCode.UpstreamAuth) *>
      checkCase(responding(StatusCode.Forbidden, "{}"), ErrorCode.UpstreamAuth) *>
      checkCase(responding(StatusCode.TooManyRequests, "{}"), ErrorCode.UpstreamUnusable) *>
      checkCase(responding(StatusCode.ServiceUnavailable, "{}"), ErrorCode.UpstreamUnusable) *>
      checkCase(responding(StatusCode.BadRequest, "{}"), ErrorCode.UpstreamUnavailable) *>
      checkCase(responding(StatusCode.Ok, "not-json"), ErrorCode.UpstreamUnavailable) *>
      checkCase(
        responding(StatusCode.Ok, "x" * 256),
        ErrorCode.UpstreamUnavailable,
        UpstreamCredentials.Settings(maxResponseBytes = 32)
      )
  }
}
