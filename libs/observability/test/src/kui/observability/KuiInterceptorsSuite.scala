package kui.observability

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.{Async, Cont, Deferred, Sync}
import cats.effect.{Fiber, IO, Outcome, Poll, Ref, Unique}
import cats.syntax.all.*
import io.opentelemetry.api.common.AttributeKey
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{KuiTestFailingMeter, Meter}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.Tracer
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.metrics.MetricsRequestInterceptor
import sttp.tapir.server.stub4.TapirStubInterpreter
import sttp.tapir.server.tracing.otel4s.Otel4sTracing

import kui.kernel.CorrelationId
import kui.testkit.fakes.FakeStructuredLogger

/** That every endpoint is traced and measured without anyone instrumenting it, and that the three things an
  * incident needs — the span, the log and the response — all carry the same id.
  *
  * The interceptors run through Tapir's stub interpreter rather than a bound port. What is under test here is
  * the interceptor chain itself, and the stub runs exactly that chain; a real socket would add several
  * seconds per case and prove nothing extra.
  */
final class KuiInterceptorsSuite extends CatsEffectSuite {

  private val serviceName = "kui-topic"

  /** An endpoint with a declared operation id, which is the supported case. */
  private val listTopics: ServerEndpoint[Any, IO] =
    endpoint.get
      .in("clusters" / path[String]("clusterId") / "topics")
      .out(stringBody)
      .name("list")
      .serverLogicSuccess[IO](_ => IO.pure("[]"))

  /** Echoes the correlation id the interceptor put on the request, so the suite can see it. */
  private val echoCorrelation: ServerEndpoint[Any, IO] =
    endpoint.get
      .in("correlation")
      .in(header[Option[String]](Correlation.HeaderName))
      .out(stringBody)
      .name("correlation")
      .serverLogicSuccess[IO](id => IO.pure(id.getOrElse("<none>")))

  private val boom: ServerEndpoint[Any, IO] =
    endpoint.get
      .in("boom")
      .out(stringBody)
      .name("boom")
      .serverLogicSuccess[IO](_ => IO.raiseError(new RuntimeException("nope")))

  /** A liveness probe as it is actually served: under a prefix.
    *
    * `BasePath.prefixAll` puts the configured base path in front of every endpoint, and the gateway mounts
    * its probes under `/api/v1`, so the path template Tapir renders for a probe is almost never the bare
    * `/health/live` the endpoint declares.
    */
  private val prefixedLiveness: ServerEndpoint[Any, IO] =
    endpoint.get
      .in("api" / "v1" / "health" / "live")
      .out(stringBody)
      .name("health.live")
      .serverLogicSuccess[IO](_ => IO.pure("alive"))

  private val endpoints = List(listTopics, echoCorrelation, boom, prefixedLiveness)

  private def withStub[A](
      body: (Backend[IO], OtelJavaTestkit[IO]) => IO[A]
  ): IO[A] =
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      KuiInterceptors.serverInterceptors[IO](telemetry, serviceName).flatMap { interceptors =>
        val backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointsRunLogic(endpoints)
          .backend()
        body(backend, testkit)
      }
    }

  // ---------------------------------------------------------------------------------------------
  // Order
  // ---------------------------------------------------------------------------------------------

  test("interceptorOrderIsStable") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      KuiInterceptors.serverInterceptors[IO](telemetry, serviceName).map { interceptors =>
        // Correlation first, so the id exists before anything records it. Tracing outside metrics,
        // so a request that fails is still inside a span and still records its duration — invert
        // these two and the slowest requests become the ones that measure nothing.
        assertEquals(interceptors.size, 3)
        assert(interceptors(1).isInstanceOf[Otel4sTracing[IO]], interceptors(1).toString)
        assert(interceptors(2).isInstanceOf[MetricsRequestInterceptor[IO]], interceptors(2).toString)
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Correlation
  // ---------------------------------------------------------------------------------------------

  test("correlationIdIsGeneratedWhenAbsentAndEchoedWhenPresent") {
    withStub { (backend, _) =>
      for {
        generated <- basicRequest.get(uri"http://x/correlation").response(asStringAlways).send(backend)
        echoed <- basicRequest
          .get(uri"http://x/correlation")
          .header(Correlation.HeaderName, "caller-supplied-1")
          .response(asStringAlways)
          .send(backend)
      } yield {
        assertNotEquals(generated.body, "<none>")
        assertEquals(generated.body.length, 16)
        assertEquals(echoed.body, "caller-supplied-1")
      }
    }
  }

  test("a correlation id that is not safe to echo is replaced rather than passed on") {
    withStub { (backend, _) =>
      basicRequest
        .get(uri"http://x/correlation")
        .header(Correlation.HeaderName, "not a valid id")
        .response(asStringAlways)
        .send(backend)
        .map { response =>
          assertNotEquals(response.body, "not a valid id")
          assertEquals(response.body.length, 16)
        }
    }
  }

  test("duplicate X-Kui-Correlation-Id headers are normalized instead of failing with DecodeResult.Multiple") {
    withStub { (backend, _) =>
      for {
        identical <- basicRequest
          .get(uri"http://x/correlation")
          .header(Correlation.HeaderName, "same-id-1", DuplicateHeaderBehavior.Add)
          .header(Correlation.HeaderName.toLowerCase, "same-id-1", DuplicateHeaderBehavior.Add)
          .response(asStringAlways)
          .send(backend)
        conflicting <- basicRequest
          .get(uri"http://x/correlation")
          .header(Correlation.HeaderName, "first-id-1", DuplicateHeaderBehavior.Add)
          .header(Correlation.HeaderName, "second-id-2", DuplicateHeaderBehavior.Add)
          .response(asStringAlways)
          .send(backend)
        validPlusInvalid <- basicRequest
          .get(uri"http://x/correlation")
          .header(Correlation.HeaderName, "first-valid-1", DuplicateHeaderBehavior.Add)
          .header(Correlation.HeaderName, "invalid header\r\nvalue", DuplicateHeaderBehavior.Add)
          .response(asStringAlways)
          .send(backend)
      } yield {
        assertEquals(identical.code.code, 200)
        assertEquals(identical.body, "same-id-1")

        assertEquals(conflicting.code.code, 200)
        assertNotEquals(conflicting.body, "first-id-1")
        assertNotEquals(conflicting.body, "second-id-2")
        assertEquals(conflicting.body.length, 16)

        assertEquals(validPlusInvalid.code.code, 200)
        assertNotEquals(validPlusInvalid.body, "first-valid-1")
        assert(!validPlusInvalid.body.contains("invalid"), validPlusInvalid.body)
        assertEquals(validPlusInvalid.body.length, 16)
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Tracing
  // ---------------------------------------------------------------------------------------------

  test("everyRequestProducesOneServerSpanNamedByOperationId") {
    withStub { (backend, testkit) =>
      for {
        _ <- basicRequest.get(uri"http://x/clusters/prod-eu/topics").response(asStringAlways).send(backend)
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(spans.size, 1)
        assertEquals(spans.head.getName, "kui.topic.list")
      }
    }
  }

  test("correlationIdAppearsInTheSpanTheLogAndTheResponseHeader") {
    // The three-way join an incident needs: the same correlation id appears on the server span,
    // inside the traced structured log alongside the span's trace_id/span_id, and in the response header.
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val instrumentation = s"kui.${KuiInterceptors.contextOf(serviceName)}"

      for {
        interceptors <- KuiInterceptors.serverInterceptors[IO](telemetry, serviceName)
        tracer <- telemetry.tracer(instrumentation)
        fakeLogger <- FakeStructuredLogger[IO]
        tracedLogger = {
          given org.typelevel.otel4s.trace.Tracer[IO] = tracer
          KuiLogger.spanAware[IO](fakeLogger)
        }
        joiningEndpoint = endpoint.get
          .in("join")
          .in(extractFromRequest(KuiInterceptors.correlationIdOf))
          .out(header[String](Correlation.HeaderName))
          .out(stringBody)
          .name("join")
          .serverLogicSuccess[IO] { maybeId =>
            val id = maybeId.getOrElse("<none>")
            val ctx = LogContext.empty.copy(correlationId = CorrelationId.from(id).toOption)
            KuiLogger.withContext(tracedLogger, ctx).info("handled").as((id, id))
          }
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointRunLogic(joiningEndpoint)
          .backend()
        supplied <- basicRequest
          .get(uri"http://x/join")
          .header(Correlation.HeaderName, "shared-id-1")
          .response(asStringAlways)
          .send(backend)
        generated <- basicRequest
          .get(uri"http://x/join")
          .response(asStringAlways)
          .send(backend)
        spans <- testkit.finishedSpans
        logs <- fakeLogger.entries
      } yield {
        val corrKey = AttributeKey.stringKey(ContextKeys.CorrelationId)
        assertEquals(spans.size, 2)
        assertEquals(logs.size, 2)

        val firstSpan = spans.head
        val firstLog = logs.head
        assertEquals(firstSpan.getName, "kui.topic.join")
        assertEquals(supplied.body, "shared-id-1")
        assertEquals(supplied.header(Correlation.HeaderName), Some("shared-id-1"))
        assertEquals(firstSpan.getAttributes.get(corrKey), "shared-id-1")
        assertEquals(firstLog.context.get(ContextKeys.CorrelationId), Some("shared-id-1"))
        assertEquals(firstLog.context.get(ContextKeys.TraceId), Some(firstSpan.getTraceId))
        assertEquals(firstLog.context.get(ContextKeys.SpanId), Some(firstSpan.getSpanId))

        val secondSpan = spans(1)
        val secondLog = logs(1)
        val generatedId = generated.body
        assertEquals(generatedId.length, 16)
        assertEquals(generated.header(Correlation.HeaderName), Some(generatedId))
        assertEquals(secondSpan.getAttributes.get(corrKey), generatedId)
        assertEquals(secondLog.context.get(ContextKeys.CorrelationId), Some(generatedId))
        assertEquals(secondLog.context.get(ContextKeys.TraceId), Some(secondSpan.getTraceId))
        assertEquals(secondLog.context.get(ContextKeys.SpanId), Some(secondSpan.getSpanId))
      }
    }
  }

  test("spanName: an operation id becomes kui.<context>.<operation>") {
    assertEquals(KuiInterceptors.spanName("kui-topic", listTopics.endpoint), "kui.topic.list")
    assertEquals(KuiInterceptors.contextOf("kui-topic"), "topic")
    assertEquals(KuiInterceptors.contextOf("kui-gateway"), "gateway")
  }

  test("spanName: a fully qualified operation id is used as it stands") {
    val explicit = endpoint.get.in("x").name("kui.cluster.describe")
    assertEquals(KuiInterceptors.spanName("kui-topic", explicit), "kui.cluster.describe")
  }

  test("endpointWithoutAnOperationIdFailsTheSuite") {
    // This is the guard, as a function services call in their own suites: the fallback span name
    // exists so a missing id cannot crash a request, not so it can be relied on.
    val unnamed = endpoint.get.in("clusters" / "unnamed")

    assertEquals(KuiInterceptors.missingOperationIds(endpoints.map(_.endpoint)), Nil)
    assertEquals(KuiInterceptors.missingOperationIds(List(unnamed)), List("GET /clusters/unnamed"))
    assertEquals(KuiInterceptors.spanName("kui-topic", unnamed), "GET /clusters/unnamed")
  }

  // ---------------------------------------------------------------------------------------------
  // Metrics
  // ---------------------------------------------------------------------------------------------

  test("httpServerDurationIsRecordedWithRouteAndStatus, including for a 500") {
    withStub { (backend, testkit) =>
      for {
        _ <- basicRequest.get(uri"http://x/clusters/prod-eu/topics").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/boom").response(asStringAlways).send(backend).attempt
        metrics <- testkit.collectMetrics
      } yield {
        val duration = metrics.find(_.getName == MetricNames.HttpServerDuration)
        assert(duration.isDefined, metrics.map(_.getName).toString)

        val labels: List[Map[String, String]] = duration.toList
          .flatMap(_.getData.getPoints.asScala.toList)
          .map(point =>
            point.getAttributes.asMap.asScala.map((key, value) => key.getKey -> value.toString).toMap
          )

        // The route is the path *template*: a label carrying the actual cluster id would turn one
        // metric into one series per cluster, which is how a metrics backend is taken down.
        assert(
          labels.exists(l =>
            l.get(MetricNames.Attr.Route).contains("/clusters/{clusterId}/topics") &&
              l.get(MetricNames.Attr.Status).contains("200") &&
              l.get(MetricNames.Attr.Service).contains(serviceName)
          ),
          labels.toString
        )

        // Without the exception case the p99 would improve every time the service broke.
        assert(
          labels.exists(l =>
            l.get(MetricNames.Attr.Route).contains("/boom") &&
              l.get(MetricNames.Attr.Status).contains("500")
          ),
          labels.toString
        )
      }
    }
  }

  test("aQueryParameterNeverReachesTheRouteLabel") {
    // Tapir's path template renders query parameters by default, which would put `?message={message}`
    // in the label. That is wrong twice over: the label stops being the path, and it stops matching
    // UnmeasuredRoutes, so an excluded endpoint that grew a query parameter would silently start
    // being measured again.
    val withQuery = endpoint.get.in("internal" / "v1" / "ping").in(query[String]("message"))

    assertEquals(KuiInterceptors.routeLabel(withQuery), "/internal/v1/ping")
    assertEquals(KuiInterceptors.spanName("kui-cluster", withQuery), "GET /internal/v1/ping")
  }

  test("health endpoints are excluded, so a probe every second cannot dominate the histogram") {
    withStub { (backend, testkit) =>
      for {
        _ <- basicRequest.get(uri"http://x/api/v1/health/live").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/boom").response(asStringAlways).send(backend).attempt
        metrics <- testkit.collectMetrics
      } yield {
        val routes = metrics
          .filter(_.getName == MetricNames.HttpServerDuration)
          .flatMap(_.getData.getPoints.asScala.toList)
          .flatMap(point =>
            point.getAttributes.asMap.asScala.collect {
              case (key, value) if key.getKey == MetricNames.Attr.Route => value.toString
            }
          )

        // The failing request proves the histogram exists at all, so an empty result cannot pass
        // this test by accident.
        assert(routes.contains("/boom"), routes.toString)
        assert(!routes.exists(_.contains("health")), routes.toString)
      }
    }
  }

  test("a probe is excluded however it is mounted, and by the name the real endpoint declares") {
    // The exclusion is keyed on the operation id, which is why these are the ids `HealthEndpoints`
    // declares (`libs/http` asserts the other half of that equality, since this module cannot see it).
    assertEquals(KuiInterceptors.UnmeasuredOperations, Set("health.live", "health.ready"))

    val bare = endpoint.get.in("health" / "live").name("health.live")
    val underBasePath = endpoint.get.in("kui" / "health" / "ready").name("health.ready")
    val unnamedProbe = endpoint.get.in("api" / "v1" / "health" / "ready")

    assert(!KuiInterceptors.isMeasured(bare))
    assert(!KuiInterceptors.isMeasured(underBasePath))
    assert(!KuiInterceptors.isMeasured(unnamedProbe))

    // Nothing else is swept up: neither a route that merely ends in a similar word nor a real endpoint.
    assert(
      KuiInterceptors.isMeasured(endpoint.get.in("clusters" / "health" / "livez").name("cluster.health"))
    )
    assert(KuiInterceptors.isMeasured(listTopics.endpoint))
  }

  test("httpServerDuration measures sub-millisecond monotonic time and ignores backward wall-clock steps") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        monotonicNow <- Ref.of[IO, FiniteDuration](100.seconds)
        wallNow <- Ref.of[IO, FiniteDuration](1_700_000_000.seconds)
        given Async[IO] = scriptedClockAsync(Async[IO], monotonicNow, wallNow)
        meter <- testkit.meterProvider.get("kui.topic")
        durationMetric <- KuiInterceptors.httpServerDuration[IO](meter, serviceName)
        interceptor = new MetricsRequestInterceptor[IO](List(durationMetric), Seq.empty)
        scriptedEndpoint = endpoint.get
          .in("clusters" / "fast")
          .out(stringBody)
          .name("fast")
          .serverLogicSuccess[IO](_ =>
            // Advance monotonic clock by 500 microseconds while wall clock jumps backwards by 10s.
            monotonicNow.update(_ + 500.microseconds) *>
              wallNow.update(_ - 10.seconds) *>
              IO.pure("ok")
          )
        backend = TapirStubInterpreter(List(interceptor), BackendStub[IO](summon))
          .whenServerEndpointRunLogic(scriptedEndpoint)
          .backend()
        _ <- basicRequest.get(uri"http://x/clusters/fast").response(asStringAlways).send(backend)
        metrics <- testkit.collectMetrics
      } yield {
        val sum = metrics
          .filter(_.getName == MetricNames.HttpServerDuration)
          .flatMap(_.getHistogramData.getPoints.asScala.toList)
          .map(_.getSum)
          .headOption

        assertEquals(sum, Some(0.0005))
      }
    }
  }

  test(
    "cached endpoint metadata preserves exact span names, route labels, statuses, and exclusions across repeated and bounded-overflow calls"
  ) {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val createdEndpoint = endpoint.post
        .in("clusters" / path[String]("clusterId") / "topics")
        .out(statusCode(sttp.model.StatusCode.Created))
        .out(stringBody)
        .name("create")
        .serverLogicSuccess[IO](_ => IO.pure("created"))
      val qualifiedEndpoint = endpoint.get
        .in("qualified")
        .out(stringBody)
        .name("kui.cluster.describe")
        .serverLogicSuccess[IO](_ => IO.pure("ok"))
      val unnamedEndpoint = endpoint.get
        .in("unnamed" / path[String]("id"))
        .out(stringBody)
        .serverLogicSuccess[IO](_ => IO.pure("ok"))
      val unnamedProbe = endpoint.get
        .in("api" / "v1" / "health" / "ready")
        .out(stringBody)
        .serverLogicSuccess[IO](_ => IO.pure("ready"))

      for {
        interceptors <- KuiInterceptors.serverInterceptors[IO](telemetry, serviceName)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointsRunLogic(
            List(listTopics, createdEndpoint, qualifiedEndpoint, unnamedEndpoint, unnamedProbe)
          )
          .backend()
        // Repeated hits exercise the reference-identity cache and both 200 and non-200 status paths.
        _ <- basicRequest.get(uri"http://x/clusters/c1/topics").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/clusters/c2/topics").response(asStringAlways).send(backend)
        _ <- basicRequest.post(uri"http://x/clusters/c1/topics").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/qualified").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/unnamed/42").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/api/v1/health/ready").response(asStringAlways).send(backend)
        _ <- basicRequest.get(uri"http://x/api/v1/health/ready").response(asStringAlways).send(backend)
        // Exercise bounded cache overflow (> 1024 distinct ephemeral endpoints) through the same interceptors.
        ephemeralResults <- (0 until 1030).toList.traverse { i =>
          val ep = endpoint.get
            .in("ephemeral" / s"p$i")
            .out(stringBody)
            .name(s"op$i")
            .serverLogicSuccess[IO](_ => IO.pure("ok"))
          val epBackend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
            .whenServerEndpointRunLogic(ep)
            .backend()
          basicRequest
            .get(sttp.model.Uri.unsafeParse(s"http://x/ephemeral/p$i"))
            .response(asStringAlways)
            .send(epBackend)
        }
        spans <- testkit.finishedSpans
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(ephemeralResults.size, 1030)
        assertEquals(
          spans.take(7).map(_.getName),
          List(
            "kui.topic.list",
            "kui.topic.list",
            "kui.topic.create",
            "kui.cluster.describe",
            "GET /unnamed/{id}",
            "GET /api/v1/health/ready",
            "GET /api/v1/health/ready"
          )
        )
        assertEquals(spans.size, 7 + 1030)
        assertEquals(spans(7).getName, "kui.topic.op0")
        assertEquals(spans.last.getName, "kui.topic.op1029")

        val points = metrics
          .filter(_.getName == MetricNames.HttpServerDuration)
          .flatMap(_.getHistogramData.getPoints.asScala.toList)
          .map { point =>
            val attrs = point.getAttributes
            (
              attrs.get(AttributeKey.stringKey(MetricNames.Attr.Service)),
              attrs.get(AttributeKey.stringKey(MetricNames.Attr.Route)),
              attrs.get(AttributeKey.longKey(MetricNames.Attr.Status))
            ) -> point.getCount
          }
          .toMap

        assertEquals(points.get((serviceName, "/clusters/{clusterId}/topics", 200L)), Some(2L))
        assertEquals(points.get((serviceName, "/clusters/{clusterId}/topics", 201L)), Some(1L))
        assertEquals(points.get((serviceName, "/qualified", 200L)), Some(1L))
        assertEquals(points.get((serviceName, "/unnamed/{id}", 200L)), Some(1L))
        assertEquals(points.get((serviceName, "/ephemeral/p0", 200L)), Some(1L))
        assertEquals(points.get((serviceName, "/ephemeral/p1029", 200L)), Some(1L))
        assert(!points.keys.exists(_._2.contains("health")), points.toString)
      }
    }
  }

  test("serverInterceptors preserves HTTP responses and endpoint exceptions when histogram recording fails") {
    val failingProviders: List[org.typelevel.otel4s.metrics.MeterProvider[IO]] = List(
      KuiTestFailingMeter.provider(IO.raiseError(new IllegalStateException("histogram raised"))),
      KuiTestFailingMeter.provider(throw new IllegalStateException("histogram threw synchronously"))
    )

    failingProviders.traverse_ { failingMeters =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val telemetry = Telemetry.fromProviders(testkit.tracerProvider, failingMeters)

        for {
          interceptors <- KuiInterceptors.serverInterceptors[IO](telemetry, serviceName)
          backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
            .whenServerEndpointsRunLogic(endpoints)
            .backend()
          okResp <- basicRequest
            .get(uri"http://x/clusters/prod-eu/topics")
            .response(asStringAlways)
            .send(backend)
          boomResult <- basicRequest.get(uri"http://x/boom").response(asStringAlways).send(backend).attempt
        } yield {
          assertEquals(okResp.code.code, 200)
          assertEquals(okResp.body, "[]")
          assertEquals(boomResult.left.toOption.map(_.getMessage), Some("nope"))
        }
      }
    }
  }

  test(
    "serverInterceptors isolates failing or throwing Telemetry.tracer, Telemetry.meter, and histogram.create"
  ) {
    val failingTracerCases: List[OtelJavaTestkit[IO] => Telemetry[IO]] = List(
      testkit =>
        new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = IO.raiseError(new IllegalStateException("tracer failed"))
          def meter(name: String): IO[Meter[IO]] = testkit.meterProvider.get(name)
        },
      testkit =>
        new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = throw new IllegalStateException("tracer threw")
          def meter(name: String): IO[Meter[IO]] = testkit.meterProvider.get(name)
        }
    )

    val failingMeterCases: List[OtelJavaTestkit[IO] => Telemetry[IO]] = List(
      testkit =>
        new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = testkit.tracerProvider.get(name)
          def meter(name: String): IO[Meter[IO]] = IO.raiseError(new IllegalStateException("meter failed"))
        },
      testkit =>
        new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = testkit.tracerProvider.get(name)
          def meter(name: String): IO[Meter[IO]] = throw new IllegalStateException("meter threw")
        },
      testkit =>
        Telemetry.fromProviders(
          testkit.tracerProvider,
          KuiTestFailingMeter.failingHistogramCreateProvider(
            IO.raiseError(new IllegalStateException("create failed"))
          )
        ),
      testkit =>
        Telemetry.fromProviders(
          testkit.tracerProvider,
          KuiTestFailingMeter.failingHistogramCreateProvider(
            throw new IllegalStateException("create threw")
          )
        )
    )

    val checkTracers = failingTracerCases.traverse_ { mkTelemetry =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        for {
          interceptors <- KuiInterceptors.serverInterceptors[IO](mkTelemetry(testkit), serviceName)
          backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
            .whenServerEndpointsRunLogic(endpoints)
            .backend()
          resp <- basicRequest
            .get(uri"http://x/clusters/prod-eu/topics")
            .response(asStringAlways)
            .send(backend)
          metrics <- testkit.collectMetrics
        } yield {
          assertEquals(interceptors.size, 3)
          assertEquals(resp.code.code, 200)
          assertEquals(resp.body, "[]")
          assert(metrics.exists(_.getName == MetricNames.HttpServerDuration), metrics.map(_.getName).toString)
        }
      }
    }

    val checkMeters = failingMeterCases.traverse_ { mkTelemetry =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        for {
          interceptors <- KuiInterceptors.serverInterceptors[IO](mkTelemetry(testkit), serviceName)
          backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
            .whenServerEndpointsRunLogic(endpoints)
            .backend()
          resp <- basicRequest
            .get(uri"http://x/clusters/prod-eu/topics")
            .response(asStringAlways)
            .send(backend)
          spans <- testkit.finishedSpans
        } yield {
          assertEquals(interceptors.size, 3)
          assertEquals(resp.code.code, 200)
          assertEquals(resp.body, "[]")
          assertEquals(spans.map(_.getName), List("kui.topic.list"))
        }
      }
    }

    checkTracers *> checkMeters
  }

  test("server spans strip url.query and query strings from url.full so SQL/filters never leak (SEC-21)") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        interceptors <- KuiInterceptors.serverInterceptors[IO](telemetry, serviceName)
        backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
          .whenServerEndpointsRunLogic(endpoints)
          .backend()
        resp <- basicRequest
          .get(uri"http://x/clusters/prod-eu/topics?statement=SELECT+secret_pii&cursor=signed-token-123")
          .response(asStringAlways)
          .send(backend)
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(resp.code.code, 200)
        assert(spans.nonEmpty)
        spans.foreach { span =>
          val attrs = span.getAttributes.asMap.asScala.map((k, v) => k.getKey -> v.toString).toMap
          assert(!attrs.contains("url.query"), s"url.query leaked into span: $attrs")
          attrs.values.foreach { value =>
            assert(!value.contains("secret_pii"), s"query leaked into span attribute: $attrs")
            assert(!value.contains("signed-token-123"), s"cursor leaked into span attribute: $attrs")
          }
        }
      }
    }
  }

  private def scriptedClockAsync(
      base: Async[IO],
      monotonicNow: Ref[IO, FiniteDuration],
      wallNow: Ref[IO, FiniteDuration]
  ): Async[IO] =
    new Async[IO] {
      def pure[A](x: A): IO[A] = base.pure(x)
      def flatMap[A, B](fa: IO[A])(f: A => IO[B]): IO[B] = base.flatMap(fa)(f)
      def tailRecM[A, B](a: A)(f: A => IO[Either[A, B]]): IO[B] = base.tailRecM(a)(f)
      def raiseError[A](e: Throwable): IO[A] = base.raiseError(e)
      def handleErrorWith[A](fa: IO[A])(f: Throwable => IO[A]): IO[A] = base.handleErrorWith(fa)(f)
      def forceR[A, B](fa: IO[A])(fb: IO[B]): IO[B] = base.forceR(fa)(fb)
      def uncancelable[A](body: Poll[IO] => IO[A]): IO[A] = base.uncancelable(body)
      def canceled: IO[Unit] = base.canceled
      def onCancel[A](fa: IO[A], fin: IO[Unit]): IO[A] = base.onCancel(fa, fin)
      override def unique: IO[Unique.Token] = base.unique
      def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] = base.start(fa)
      def cede: IO[Unit] = base.cede
      override def racePair[A, B](
          fa: IO[A],
          fb: IO[B]
      ): IO[
        Either[
          (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
          (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
        ]
      ] = base.racePair(fa, fb)
      def ref[A](a: A): IO[Ref[IO, A]] = base.ref(a)
      def deferred[A]: IO[Deferred[IO, A]] = base.deferred
      def monotonic: IO[FiniteDuration] = monotonicNow.get
      def realTime: IO[FiniteDuration] = wallNow.get
      def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time)
      def suspend[A](hint: Sync.Type)(thunk: => A): IO[A] = base.suspend(hint)(thunk)
      def evalOn[A](fa: IO[A], ec: ExecutionContext): IO[A] = base.evalOn(fa, ec)
      def executionContext: IO[ExecutionContext] = base.executionContext
      def cont[K, R](body: Cont[IO, K, R]): IO[R] = base.cont(body)
    }
}
