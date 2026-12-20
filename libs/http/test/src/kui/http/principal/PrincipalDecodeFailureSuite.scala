package kui.http.principal

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.syntax.all.*
import io.circe.parser.parse
import io.opentelemetry.api.common.AttributeKey
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.KuiTestFailingCounter
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.tapir.*
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.ErrorInterceptor
import kui.kernel.error.KuiError
import kui.kernel.{RoleName, ServiceId, UserName}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.*
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Which decode failure `PrincipalInterceptor` converts into a 401, asserted in the module that owns it,
  * including end-to-end verification alongside [[ErrorInterceptor]].
  *
  * What the rule is: a request that carries **no** `X-Kui-Principal` fails while Tapir is still decoding
  * inputs, so it never reaches the endpoint's security logic. Left to the shared decode-failure handler it
  * would answer `400 KUI-VALIDATION` naming the header — which both leaks which half of a forged request to
  * fix and answers a different status from every other authentication failure. Everything that is not that
  * header must still fall through untouched, or a genuinely malformed query parameter starts answering 401.
  */
final class PrincipalDecodeFailureSuite extends CatsEffectSuite {

  private val Service: ServiceId = ServiceId.unsafe("topic")

  private val securedEndpoint: Endpoint[SignedPrincipal, Option[Int], ErrorEnvelope, String, Any] =
    KuiEndpoint.internal.get
      .name("listTopics")
      .in("internal" / "v1" / "topics")
      .in(query[Option[Int]]("limit"))
      .out(stringBody)

  test("thePrincipalHeaderIsTheInputTheInterceptorClaims") {
    assert(PrincipalInterceptor.isPrincipalHeader(header[String](KuiEndpoint.PrincipalHeader)))
  }

  test("everyOtherHeaderIsLeftToTheSharedHandler") {
    // The other direction, and the one that matters more: a `false` for everything would still pass the
    // case above if it were written as an inequality, and an interceptor that claimed every header would
    // turn a malformed `If-Match` or `X-Csrf-Token` into an authentication failure.
    assert(!PrincipalInterceptor.isPrincipalHeader(header[String]("X-Csrf-Token")))
    assert(!PrincipalInterceptor.isPrincipalHeader(header[String]("If-Match")))
    // The input compared is the *endpoint's own declaration*, so the comparison is against the constant
    // KUI declares it with. A differently-spelled declaration is a different input and not this one.
    assert(!PrincipalInterceptor.isPrincipalHeader(header[String](KuiEndpoint.PrincipalHeader.toLowerCase)))
  }

  test("anInputThatIsNotAHeaderAtAllIsNeverClaimed") {
    val notAHeader: EndpointInput[?] = query[String]("pageSize")

    assert(!PrincipalInterceptor.isPrincipalHeader(notAHeader))
  }

  test("missing principal header returns 401 KUI-UNAUTHENTICATED with correlation header, metric, and log") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
          ErrorInterceptor.interceptors[IO](logger)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(
            secured(securedEndpoint)(_ => limit => s"limit=${limit.getOrElse(0)}".asRight[KuiError].pure[IO])
          )
          .backend()
        withCorr <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .header(Correlation.HeaderName, "corr-missing-1")
          .response(asStringAlways)
          .send(backend)
        withoutCorr <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .response(asStringAlways)
          .send(backend)
        metrics <- testkit.collectMetrics
        logs <- logger.entries
      } yield {
        assertEquals(withCorr.code.code, 401)
        assertEquals(withCorr.header(Correlation.HeaderName), Some("corr-missing-1"))
        val env1 = parse(withCorr.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        assertEquals(env1.code, "KUI-UNAUTHENTICATED")
        assertEquals(env1.message, "Unauthenticated")
        assertEquals(env1.correlationId, "corr-missing-1")

        assertEquals(withoutCorr.code.code, 401)
        val env2 = parse(withoutCorr.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        assertEquals(env2.code, "KUI-UNAUTHENTICATED")
        assertEquals(withoutCorr.header(Correlation.HeaderName), Some(env2.correlationId))
        assert(env2.correlationId.nonEmpty)

        val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
        val counts = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
          .toMap
        assertEquals(counts, Map("missing" -> 2L))

        val warns = logs.filter(_.level == "warn")
        assertEquals(warns.size, 2, logs.toString)
        assertEquals(warns.head.context.get(MetricNames.Attr.Reason), Some("missing"))
        assertEquals(warns.head.context.get(ContextKeys.CorrelationId), Some("corr-missing-1"))
        assertEquals(warns(1).context.get(MetricNames.Attr.Reason), Some("missing"))
        assertEquals(warns(1).context.get(ContextKeys.CorrelationId), Some(env2.correlationId))
      }
    }
  }

  test("non-principal decode failure falls through PrincipalInterceptor to ErrorInterceptor as 400") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
          ErrorInterceptor.interceptors[IO](logger)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(
            secured(securedEndpoint)(_ => limit => s"limit=${limit.getOrElse(0)}".asRight[KuiError].pure[IO])
          )
          .backend()
        now <- IO.realTimeInstant
        signed <- PrincipalCodec
          .inProcess[IO]
          .sign(
            PrincipalClaims(
              subject = UserName.unsafe("operator"),
              roles = Set(RoleName.unsafe("Reader")),
              kind = PrincipalKind.Session,
              sessionRef = None,
              issuedAt = now,
              expiresAt = now.plusSeconds(60L),
              audience = Service,
              requestDigest = RequestDigest.ofRequestLine("GET", "/internal/v1/topics")
            )
          )
        response <- basicRequest
          .get(uri"http://topic/internal/v1/topics?limit=not-an-int")
          .header(KuiEndpoint.PrincipalHeader, signed.value)
          .header(Correlation.HeaderName, "corr-bad-query")
          .response(asStringAlways)
          .send(backend)
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(response.code.code, 400)
        assertEquals(response.header(Correlation.HeaderName), Some("corr-bad-query"))
        val env = parse(response.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        assertEquals(env.code, "KUI-VALIDATION")
        assertEquals(env.correlationId, "corr-bad-query")

        val rejectedPoints = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
        assertEquals(rejectedPoints, Nil, "a non-principal 400 must not increment kui.principal.rejected")
      }
    }
  }

  test(
    "serviceInterceptors places PrincipalInterceptor inside KuiInterceptors so missing-principal 401s record server duration, rejection count, and named span with correlation.id"
  ) {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        meter <- telemetry.meter("kui.topic")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        interceptors <- PrincipalInterceptor.serviceInterceptors[IO](telemetry, "kui-topic", counter, logger)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(
            secured(securedEndpoint)(_ => limit => s"limit=${limit.getOrElse(0)}".asRight[KuiError].pure[IO])
          )
          .backend()
        response <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .response(asStringAlways)
          .send(backend)
        metrics <- testkit.collectMetrics
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(response.code.code, 401)
        val env = parse(response.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        assertEquals(env.code, "KUI-UNAUTHENTICATED")
        val corrId = response.header(Correlation.HeaderName).getOrElse(fail("missing correlation header"))
        assertEquals(env.correlationId, corrId)

        val statusKey = AttributeKey.longKey(MetricNames.Attr.Status)
        val serviceKey = AttributeKey.stringKey(MetricNames.Attr.Service)
        val routeKey = AttributeKey.stringKey(MetricNames.Attr.Route)
        val durationPoints = metrics
          .filter(_.getName == MetricNames.HttpServerDuration)
          .flatMap(_.getHistogramData.getPoints.asScala.toList)
        assertEquals(durationPoints.size, 1, s"expected 1 server duration point, got: $durationPoints")
        assertEquals(durationPoints.head.getAttributes.get(statusKey), java.lang.Long.valueOf(401L))
        assertEquals(durationPoints.head.getAttributes.get(serviceKey), "kui-topic")
        assertEquals(durationPoints.head.getAttributes.get(routeKey), "/internal/v1/topics")

        val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
        val rejectionCounts = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
          .toMap
        assertEquals(rejectionCounts, Map("missing" -> 1L))

        val corrKey = AttributeKey.stringKey(ContextKeys.CorrelationId)
        val span = spans
          .find(_.getName == "kui.topic.listTopics")
          .getOrElse(fail(s"expected named span kui.topic.listTopics in: ${spans.map(_.getName)}"))
        assertEquals(span.getAttributes.get(corrKey), corrId)
      }
    }
  }

  test("duplicate X-Kui-Principal headers return 401 KUI-UNAUTHENTICATED and record malformed reason") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
          ErrorInterceptor.interceptors[IO](logger)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(
            secured(securedEndpoint)(_ => limit => s"limit=${limit.getOrElse(0)}".asRight[KuiError].pure[IO])
          )
          .backend()
        now <- IO.realTimeInstant
        validSigned <- PrincipalCodec
          .inProcess[IO]
          .sign(
            PrincipalClaims(
              subject = UserName.unsafe("operator"),
              roles = Set(RoleName.unsafe("Reader")),
              kind = PrincipalKind.Session,
              sessionRef = None,
              issuedAt = now,
              expiresAt = now.plusSeconds(60L),
              audience = Service,
              requestDigest = RequestDigest.ofRequestLine("GET", "/internal/v1/topics")
            )
          )
        response <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, validSigned.value, DuplicateHeaderBehavior.Add)
          .header(KuiEndpoint.PrincipalHeader, validSigned.value, DuplicateHeaderBehavior.Add)
          .header(Correlation.HeaderName, "corr-dup-principal")
          .response(asStringAlways)
          .send(backend)
        metrics <- testkit.collectMetrics
        logs <- logger.entries
      } yield {
        assertEquals(response.code.code, 401)
        assertEquals(response.header(Correlation.HeaderName), Some("corr-dup-principal"))
        val env = parse(response.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        assertEquals(env.code, "KUI-UNAUTHENTICATED")
        assertEquals(env.message, "Unauthenticated")
        assertEquals(env.correlationId, "corr-dup-principal")

        val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
        val counts = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
          .toMap
        assertEquals(counts, Map("malformed" -> 1L))

        val warns = logs.filter(_.level == "warn")
        assertEquals(warns.size, 1, logs.toString)
        assertEquals(warns.head.context.get(MetricNames.Attr.Reason), Some("malformed"))
        assertEquals(warns.head.context.get(ContextKeys.CorrelationId), Some("corr-dup-principal"))
      }
    }
  }

  test("isPrincipalHeader unwraps EndpointInput.Auth and turns missing/malformed auth principal into 401") {
    val authPrincipal = auth.apiKey(header[String](KuiEndpoint.PrincipalHeader))
    val authOtherHeader = auth.apiKey(header[String]("X-Other-Auth"))
    val authQuery = auth.apiKey(query[String]("api_key"))

    assert(PrincipalInterceptor.isPrincipalHeader(authPrincipal))
    assert(!PrincipalInterceptor.isPrincipalHeader(authOtherHeader))
    assert(!PrincipalInterceptor.isPrincipalHeader(authQuery))

    given Codec[String, SignedPrincipal, CodecFormat.TextPlain] =
      Codec.string.mapDecode(raw =>
        SignedPrincipal.from(raw) match {
          case Right(token) => DecodeResult.Value(token)
          case Left(reason) => DecodeResult.Error(raw, new IllegalArgumentException(reason.metricLabel))
        }
      )(_.value)

    val authSecuredEndpoint: Endpoint[SignedPrincipal, Unit, ErrorEnvelope, String, Any] =
      KuiEndpoint.base
        .securityIn(auth.apiKey(header[SignedPrincipal](KuiEndpoint.PrincipalHeader)))
        .get
        .name("authWrapped")
        .in("internal" / "v1" / "auth-wrapped")
        .out(stringBody)

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
          ErrorInterceptor.interceptors[IO](logger)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(
            secured(authSecuredEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO])
          )
          .backend()
        missingResp <- basicRequest
          .get(uri"http://topic/internal/v1/auth-wrapped")
          .header(Correlation.HeaderName, "corr-auth-missing")
          .response(asStringAlways)
          .send(backend)
        blankResp <- basicRequest
          .get(uri"http://topic/internal/v1/auth-wrapped")
          .header(KuiEndpoint.PrincipalHeader, "   ")
          .header(Correlation.HeaderName, "corr-auth-blank")
          .response(asStringAlways)
          .send(backend)
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(missingResp.code.code, 401)
        assertEquals(
          parse(missingResp.body).flatMap(_.as[ErrorEnvelope]).map(_.code),
          Right("KUI-UNAUTHENTICATED")
        )
        assertEquals(blankResp.code.code, 401)
        assertEquals(
          parse(blankResp.body).flatMap(_.as[ErrorEnvelope]).map(_.code),
          Right("KUI-UNAUTHENTICATED")
        )

        val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
        val counts = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
          .toMap
        assertEquals(counts, Map("missing" -> 1L, "malformed" -> 1L))
      }
    }
  }

  test(
    "PrincipalInterceptor still returns uniform 401 KUI-UNAUTHENTICATED when counter or logger fails or throws"
  ) {
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger down"))
    val raisingCounter = KuiTestFailingCounter(IO.raiseError(new IllegalStateException("counter raised")))
    val throwingCounter = KuiTestFailingCounter(throw new IllegalStateException("counter threw"))

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        workingCounter <- PrincipalVerification.rejectionCounter[IO](meter)
        workingLogger <- FakeStructuredLogger[IO]

        // Case 1: failing logger, working counter -> 401 envelope AND counter still incremented.
        secured1 = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, workingCounter, failingLogger)
        backend1 = TapirStubInterpreter(
          PrincipalInterceptor.interceptor[IO](failingLogger, workingCounter) ::
            ErrorInterceptor.interceptors[IO](failingLogger),
          BackendStub[IO](summon)
        ).whenServerEndpointRunLogic(
          secured1(securedEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO])
        ).backend()
        resp1 <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .header(Correlation.HeaderName, "corr-bad-logger")
          .response(asStringAlways)
          .send(backend1)

        // Case 2: raising counter, working logger -> 401 envelope AND warning still logged.
        secured2 = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, raisingCounter, workingLogger)
        backend2 = TapirStubInterpreter(
          PrincipalInterceptor.interceptor[IO](workingLogger, raisingCounter) ::
            ErrorInterceptor.interceptors[IO](workingLogger),
          BackendStub[IO](summon)
        ).whenServerEndpointRunLogic(
          secured2(securedEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO])
        ).backend()
        resp2 <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .header(Correlation.HeaderName, "corr-bad-counter")
          .response(asStringAlways)
          .send(backend2)

        // Case 3: both throwing counter and failing logger -> still uniform 401 envelope.
        secured3 = new SecuredRoutes[IO](
          PrincipalCodec.inProcess[IO],
          Service,
          throwingCounter,
          failingLogger
        )
        backend3 = TapirStubInterpreter(
          PrincipalInterceptor.interceptor[IO](failingLogger, throwingCounter) ::
            ErrorInterceptor.interceptors[IO](failingLogger),
          BackendStub[IO](summon)
        ).whenServerEndpointRunLogic(
          secured3(securedEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO])
        ).backend()
        resp3 <- basicRequest
          .get(uri"http://topic/internal/v1/topics")
          .header(Correlation.HeaderName, "corr-both-bad")
          .response(asStringAlways)
          .send(backend3)

        metrics <- testkit.collectMetrics
        logs <- workingLogger.entries
      } yield {
        List(resp1 -> "corr-bad-logger", resp2 -> "corr-bad-counter", resp3 -> "corr-both-bad").foreach {
          case (resp, expectedCorr) =>
            assertEquals(resp.code.code, 401)
            assertEquals(resp.header(Correlation.HeaderName), Some(expectedCorr))
            val env = parse(resp.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
            assertEquals(env.code, "KUI-UNAUTHENTICATED")
            assertEquals(env.message, "Unauthenticated")
            assertEquals(env.correlationId, expectedCorr)
        }

        val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
        val counts = metrics
          .filter(_.getName == MetricNames.PrincipalRejected)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
          .toMap
        assertEquals(counts, Map("missing" -> 1L))
        assertEquals(logs.count(_.level == "warn"), 1, logs.toString)
      }
    }
  }
}
