package kui.observability

import java.net.http.HttpTimeoutException
import java.net.{ConnectException, SocketTimeoutException}
import java.util.concurrent.TimeoutException

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.arrow.FunctionK
import cats.effect.{Deferred, IO, Outcome, Ref, Resource}
import cats.syntax.all.*
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.SpanKind as OtelSpanKind
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{KuiTestFailingMeter, Meter}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.{KuiTestFailingTracer, Tracer}
import sttp.capabilities.Effect
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{basicRequest, Backend, GenericRequest, Response, SttpClientException}
import sttp.model.{StatusCode, Uri}

/** Direct unit coverage of [[UpstreamInstrumentation]] inside `libs/observability`.
  *
  * `libs/http/test` exercises `UpstreamInstrumentation` indirectly through `UpstreamClient`; this suite
  * exercises `wrap`, `measureAttempts`, `outcomeOf`, `record`, W3C `traceparent` handling, custom
  * classification, and `Succeeded` / `Errored` / `Canceled` exits directly against `OtelJavaTestkit`.
  */
final class UpstreamInstrumentationSuite extends CatsEffectSuite {

  final private class CustomCircuitOpen extends RuntimeException("circuit open")

  private val serviceName = "kui-schema"
  private val upstream = "schema-registry"
  private val target: Uri = Uri.unsafeParse("http://registry:8081/subjects")

  private val ServiceKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Service)
  private val UpstreamKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Upstream)
  private val OutcomeKey: AttributeKey[String] = AttributeKey.stringKey(MetricNames.Attr.Outcome)

  private def telemetryOf(testkit: OtelJavaTestkit[IO]): Telemetry[IO] =
    Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

  private def recordingBackend(
      seen: Ref[IO, List[GenericRequest[?, ?]]],
      respond: GenericRequest[?, ?] => IO[Response[StubBody]]
  ): Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { request =>
      seen.update(_ :+ request) *> respond(request)
    }

  private def histogramCountsByOutcome(
      metrics: List[io.opentelemetry.sdk.metrics.data.MetricData],
      metricName: String
  ): Map[(String, String, String), Long] =
    metrics
      .filter(_.getName == metricName)
      .flatMap(_.getHistogramData.getPoints.asScala.toList)
      .map { point =>
        val attrs = point.getAttributes
        (attrs.get(ServiceKey), attrs.get(UpstreamKey), attrs.get(OutcomeKey)) -> point.getCount
      }
      .toMap

  // -----------------------------------------------------------------------------------------------
  // outcomeOf
  // -----------------------------------------------------------------------------------------------

  test("outcomeOf maps status classes and exceptions to the six upstream outcomes") {
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(200)), UpstreamOutcome.Success)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(204)), UpstreamOutcome.Success)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(302)), UpstreamOutcome.Success)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(400)), UpstreamOutcome.ClientError)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(404)), UpstreamOutcome.ClientError)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(500)), UpstreamOutcome.ServerError)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(503)), UpstreamOutcome.ServerError)
    assertEquals(
      UpstreamInstrumentation.outcomeOf(Left(new TimeoutException("deadline"))),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      UpstreamInstrumentation.outcomeOf(Left(new ConnectException("refused"))),
      UpstreamOutcome.Unreachable
    )
  }

  test("outcomeOf classifies sttp-wrapped, socket, and HTTP timeouts and guards cyclic/deep causes") {
    val req = basicRequest.get(target)
    assertEquals(
      UpstreamInstrumentation.outcomeOf(
        Left(new SttpClientException.TimeoutException(req, new RuntimeException("timed out")))
      ),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      UpstreamInstrumentation.outcomeOf(
        Left(new SttpClientException.ReadException(req, new SocketTimeoutException("read timed out")))
      ),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      UpstreamInstrumentation.outcomeOf(
        Left(new RuntimeException("outer", new HttpTimeoutException("request timed out")))
      ),
      UpstreamOutcome.Timeout
    )

    val selfCycle = new RuntimeException("self") {
      override def getCause: Throwable = this
    }
    assertEquals(UpstreamInstrumentation.outcomeOf(Left(selfCycle)), UpstreamOutcome.Unreachable)

    val cycleA = new RuntimeException("cycle-a")
    val cycleB = new RuntimeException("cycle-b", cycleA)
    val _ = cycleA.initCause(cycleB)
    assertEquals(UpstreamInstrumentation.outcomeOf(Left(cycleA)), UpstreamOutcome.Unreachable)

    val atLimit = (1 to 16).foldLeft[Throwable](new SocketTimeoutException("deep"))((cause, i) =>
      new RuntimeException(s"wrap-$i", cause)
    )
    val beyondLimit = new RuntimeException("wrap-17", atLimit)
    assertEquals(UpstreamInstrumentation.outcomeOf(Left(atLimit)), UpstreamOutcome.Timeout)
    assertEquals(UpstreamInstrumentation.outcomeOf(Left(beyondLimit)), UpstreamOutcome.Unreachable)
  }

  test("hasCause and isTimeoutCause honor depth limits, non-positive bounds, and cycle guards") {
    val req = basicRequest.get(target)
    val rootTimeout = new TimeoutException("deadline")
    val nested = new RuntimeException("outer", new SocketTimeoutException("read"))

    assert(UpstreamInstrumentation.isTimeoutCause(rootTimeout))
    assert(UpstreamInstrumentation.isTimeoutCause(nested))
    assert(
      UpstreamInstrumentation.isTimeoutCause(
        new SttpClientException.TimeoutException(req, new RuntimeException("timed out"))
      )
    )
    assert(UpstreamInstrumentation.isTimeoutCause(new HttpTimeoutException("http")))
    assert(!UpstreamInstrumentation.isTimeoutCause(new ConnectException("refused")))

    assert(UpstreamInstrumentation.hasCause(rootTimeout, maxDepth = 0)(_.isInstanceOf[TimeoutException]))
    assert(!UpstreamInstrumentation.hasCause(nested, maxDepth = 0)(_.isInstanceOf[SocketTimeoutException]))
    assert(!UpstreamInstrumentation.hasCause(nested, maxDepth = -5)(_.isInstanceOf[SocketTimeoutException]))
    assert(UpstreamInstrumentation.hasCause(nested, maxDepth = 1)(_.isInstanceOf[SocketTimeoutException]))

    val selfCycle = new RuntimeException("self") {
      override def getCause: Throwable = this
    }
    assert(!UpstreamInstrumentation.hasCause(selfCycle)(_.isInstanceOf[TimeoutException]))
  }

  test("elapsedSeconds clamps negative monotonic deltas to zero") {
    assertEquals(UpstreamInstrumentation.elapsedSeconds(10.seconds, 5.seconds), 0.0)
    assertEquals(UpstreamInstrumentation.elapsedSeconds(1.second, 1500.millis), 0.5)
  }

  // -----------------------------------------------------------------------------------------------
  // record
  // -----------------------------------------------------------------------------------------------

  test("record writes duration under service, upstream, and outcome attributes") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("kui.schema.upstream")
        histogram <- meter.histogram[Double](MetricNames.UpstreamDuration).withUnit("s").create
        _ <- UpstreamInstrumentation.record(
          histogram,
          serviceName,
          upstream,
          UpstreamOutcome.CircuitOpen,
          0.025
        )
        metrics <- testkit.collectMetrics
      } yield {
        val points = metrics
          .filter(_.getName == MetricNames.UpstreamDuration)
          .flatMap(_.getHistogramData.getPoints.asScala.toList)

        assertEquals(points.size, 1)
        val point = points.head
        assertEquals(point.getCount, 1L)
        assertEquals(point.getSum, 0.025)
        assertEquals(point.getAttributes.get(ServiceKey), serviceName)
        assertEquals(point.getAttributes.get(UpstreamKey), upstream)
        assertEquals(point.getAttributes.get(OutcomeKey), UpstreamOutcome.CircuitOpen.wire)
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // wrap: spans, metrics, traceparent, custom classify, exit cases
  // -----------------------------------------------------------------------------------------------

  test("wrap creates a Client span, injects traceparent, and records success/client/server outcomes") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        seen <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        statuses <- Ref.of[IO, List[StatusCode]](
          List(StatusCode.Ok, StatusCode.NotFound, StatusCode.ServiceUnavailable)
        )
        delegate = recordingBackend(
          seen,
          _ =>
            statuses
              .modify {
                case head :: tail => (tail, head)
                case Nil => (Nil, StatusCode.Ok)
              }
              .map(code => ResponseStub.adjust("{}", code))
        )
        backend <- UpstreamInstrumentation.wrap[IO](delegate, telemetryOf(testkit), serviceName, upstream)
        _ <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(backend)
        _ <- basicRequest.post(target).response(sttp.client4.asStringAlways).send(backend)
        _ <- basicRequest.delete(target).response(sttp.client4.asStringAlways).send(backend)
        sent <- seen.get
        spans <- testkit.finishedSpans
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(
          spans.map(_.getName),
          List("GET schema-registry", "POST schema-registry", "DELETE schema-registry")
        )
        assertEquals(
          spans.map(_.getKind),
          List(OtelSpanKind.CLIENT, OtelSpanKind.CLIENT, OtelSpanKind.CLIENT)
        )
        assertEquals(spans.map(_.getAttributes.get(UpstreamKey)), List(upstream, upstream, upstream))
        assertEquals(
          spans.map(_.getAttributes.get(OutcomeKey)),
          List(
            UpstreamOutcome.Success.wire,
            UpstreamOutcome.ClientError.wire,
            UpstreamOutcome.ServerError.wire
          )
        )

        sent.zip(spans).foreach { case (req, span) =>
          assertEquals(
            req.header(UpstreamInstrumentation.TraceparentHeader),
            Some(s"00-${span.getTraceId}-${span.getSpanId}-01")
          )
        }

        val counts = histogramCountsByOutcome(metrics, MetricNames.UpstreamDuration)
        assertEquals(
          counts,
          Map(
            (serviceName, upstream, UpstreamOutcome.Success.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.ClientError.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.ServerError.wire) -> 1L
          )
        )
      }
    }
  }

  test("wrap preserves caller-supplied traceparent and omits header under noop telemetry") {
    val supplied = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        seenWithTracer <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        traced <- UpstreamInstrumentation.wrap[IO](
          recordingBackend(seenWithTracer, _ => IO.pure(ResponseStub.adjust("{}", StatusCode.Ok))),
          telemetryOf(testkit),
          serviceName,
          upstream
        )
        _ <- basicRequest
          .get(target)
          .header(UpstreamInstrumentation.TraceparentHeader, supplied)
          .response(sttp.client4.asStringAlways)
          .send(traced)
        sentWithTracer <- seenWithTracer.get

        seenNoop <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        noopBackend <- UpstreamInstrumentation.wrap[IO](
          recordingBackend(seenNoop, _ => IO.pure(ResponseStub.adjust("{}", StatusCode.Ok))),
          Telemetry.noop[IO],
          serviceName,
          upstream
        )
        _ <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(noopBackend)
        sentNoop <- seenNoop.get
      } yield {
        assertEquals(
          sentWithTracer.head.header(UpstreamInstrumentation.TraceparentHeader),
          Some(supplied)
        )
        assertEquals(sentNoop.head.header(UpstreamInstrumentation.TraceparentHeader), None)
      }
    }
  }

  test("wrap uses custom classify on errors and records Canceled exit on fiber cancellation") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val classify: Either[Throwable, Int] => UpstreamOutcome = {
        case Left(_: CustomCircuitOpen) => UpstreamOutcome.CircuitOpen
        case other => UpstreamInstrumentation.outcomeOf(other)
      }

      for {
        entered <- Deferred[IO, Unit]
        mode <- Ref.of[IO, String]("circuit")
        baseStub = BackendStub[IO](summon[sttp.monad.MonadError[IO]])
        delegate = new DelegateBackend[IO, Any](baseStub) with Backend[IO] {
          override def send[T](request: GenericRequest[T, Any & Effect[IO]]): IO[Response[T]] =
            mode.get.flatMap {
              case "circuit" => IO.raiseError(new CustomCircuitOpen)
              case "timeout" => IO.raiseError(new TimeoutException("slow"))
              case _ => entered.complete(()).void *> IO.never[Response[T]]
            }
        }
        backend <- UpstreamInstrumentation.wrap[IO](
          delegate,
          telemetryOf(testkit),
          serviceName,
          upstream,
          classify
        )
        first <- basicRequest.get(target).send(backend).attempt
        _ <- mode.set("timeout")
        second <- basicRequest.get(target).send(backend).attempt
        _ <- mode.set("hang")
        fiber <- basicRequest.get(target).send(backend).start
        _ <- entered.get *> fiber.cancel
        spans <- testkit.finishedSpans
        metrics <- testkit.collectMetrics
      } yield {
        assert(first.isLeft)
        assert(second.isLeft)
        assertEquals(
          spans.map(_.getAttributes.get(OutcomeKey)),
          List(
            UpstreamOutcome.CircuitOpen.wire,
            UpstreamOutcome.Timeout.wire,
            UpstreamOutcome.Canceled.wire
          )
        )

        val counts = histogramCountsByOutcome(metrics, MetricNames.UpstreamDuration)
        assertEquals(
          counts,
          Map(
            (serviceName, upstream, UpstreamOutcome.CircuitOpen.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.Timeout.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.Canceled.wire) -> 1L
          )
        )
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // measureAttempts
  // -----------------------------------------------------------------------------------------------

  test("measureAttempts records Succeeded, Errored, and Canceled exits without creating spans") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        entered <- Deferred[IO, Unit]
        mode <- Ref.of[IO, String]("ok")
        delegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
          mode.get.flatMap {
            case "ok" => IO.pure(ResponseStub.adjust("{}", StatusCode.Ok))
            case "error" => IO.raiseError(new ConnectException("refused"))
            case _ => entered.complete(()).void *> IO.never[Response[StubBody]]
          }
        }
        backend <- UpstreamInstrumentation.measureAttempts[IO](
          delegate,
          telemetryOf(testkit),
          serviceName,
          upstream
        )
        ok <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(backend)
        _ <- mode.set("error")
        err <- basicRequest.get(target).send(backend).attempt
        _ <- mode.set("hang")
        fiber <- basicRequest.get(target).send(backend).start
        _ <- entered.get *> fiber.cancel
        spans <- testkit.finishedSpans
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(ok.code, StatusCode.Ok)
        assert(err.isLeft)
        assertEquals(spans, Nil)

        val counts = histogramCountsByOutcome(metrics, MetricNames.UpstreamAttemptDuration)
        assertEquals(
          counts,
          Map(
            (serviceName, upstream, UpstreamOutcome.Success.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.Unreachable.wire) -> 1L,
            (serviceName, upstream, UpstreamOutcome.Canceled.wire) -> 1L
          )
        )
      }
    }
  }

  test("wrap precomputes standard method span names and handles custom methods with fallback") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val delegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespond(ResponseStub.adjust("{}", StatusCode.Ok))
      val methods = List(
        sttp.model.Method.GET,
        sttp.model.Method.POST,
        sttp.model.Method.PUT,
        sttp.model.Method.PATCH,
        sttp.model.Method.DELETE,
        sttp.model.Method.HEAD,
        sttp.model.Method.OPTIONS,
        sttp.model.Method("PROPFIND")
      )

      for {
        backend <- UpstreamInstrumentation.wrap[IO](delegate, telemetryOf(testkit), serviceName, upstream)
        _ <- methods.traverse_ { method =>
          basicRequest.method(method, target).response(sttp.client4.asStringAlways).send(backend)
        }
        spans <- testkit.finishedSpans
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(spans.map(_.getName), methods.map(m => s"${m.method} $upstream"))
        val counts = histogramCountsByOutcome(metrics, MetricNames.UpstreamDuration)
        assertEquals(
          counts,
          Map((serviceName, upstream, UpstreamOutcome.Success.wire) -> methods.size.toLong)
        )
      }
    }
  }

  test(
    "measureAttempts and wrap preserve HTTP responses, upstream errors, and span attributes when histogram recording fails or throws"
  ) {
    val failingProviders: List[org.typelevel.otel4s.metrics.MeterProvider[IO]] = List(
      KuiTestFailingMeter.provider(IO.raiseError(new IllegalStateException("histogram raised"))),
      KuiTestFailingMeter.provider(throw new IllegalStateException("histogram threw synchronously"))
    )

    failingProviders.traverse_ { failingMeters =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val telemetry = Telemetry.fromProviders(testkit.tracerProvider, failingMeters)
        val okDelegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespond(ResponseStub.adjust("ok-body", StatusCode.Ok))
        val errDelegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenThrow(new ConnectException("upstream refused"))

        for {
          attemptOk <- UpstreamInstrumentation.measureAttempts[IO](
            okDelegate,
            telemetry,
            serviceName,
            upstream
          )
          attemptErr <- UpstreamInstrumentation.measureAttempts[IO](
            errDelegate,
            telemetry,
            serviceName,
            upstream
          )
          wrappedOk <- UpstreamInstrumentation.wrap[IO](okDelegate, telemetry, serviceName, upstream)
          wrappedErr <- UpstreamInstrumentation.wrap[IO](errDelegate, telemetry, serviceName, upstream)

          respAttempt <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(attemptOk)
          failAttempt <- basicRequest.get(target).send(attemptErr).attempt
          respWrapped <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(wrappedOk)
          failWrapped <- basicRequest.get(target).send(wrappedErr).attempt
          spans <- testkit.finishedSpans
        } yield {
          assertEquals(respAttempt.code, StatusCode.Ok)
          assertEquals(respAttempt.body, "ok-body")
          assert(
            failAttempt.left.exists(
              UpstreamInstrumentation
                .hasCause(_)(e => e.isInstanceOf[ConnectException] && e.getMessage == "upstream refused")
            ),
            failAttempt.toString
          )

          assertEquals(respWrapped.code, StatusCode.Ok)
          assertEquals(respWrapped.body, "ok-body")
          assert(
            failWrapped.left.exists(
              UpstreamInstrumentation
                .hasCause(_)(e => e.isInstanceOf[ConnectException] && e.getMessage == "upstream refused")
            ),
            failWrapped.toString
          )

          // Guarding duration.record independently ensures span attributes are still written.
          assertEquals(spans.size, 2)
          assertEquals(spans.map(_.getAttributes.get(UpstreamKey)), List(upstream, upstream))
          assertEquals(
            spans.map(_.getAttributes.get(OutcomeKey)),
            List(UpstreamOutcome.Success.wire, UpstreamOutcome.Unreachable.wire)
          )
        }
      }
    }
  }

  test("withTraceparent formats sampled/unsampled contexts, preserves existing header, and absorbs throws") {
    val req = basicRequest.get(target)
    val sampledSpan = KuiTestFailingTracer.failingSpan(onContext =
      () =>
        KuiTestFailingTracer.customSpanContext(
          "4bf92f3577b34da6a3ce929d0e0e4736",
          "00f067aa0ba902b7",
          sampled = true
        )
    )
    val unsampledSpan = KuiTestFailingTracer.failingSpan(onContext =
      () =>
        KuiTestFailingTracer.customSpanContext(
          "4bf92f3577b34da6a3ce929d0e0e4736",
          "00f067aa0ba902b7",
          sampled = false
        )
    )
    val invalidSpan = KuiTestFailingTracer.failingSpan(onContext =
      () =>
        KuiTestFailingTracer.customSpanContext(
          "4bf92f3577b34da6a3ce929d0e0e4736",
          "00f067aa0ba902b7",
          valid = false
        )
    )
    val throwingSpan =
      KuiTestFailingTracer.failingSpan(onContext = () => throw new IllegalStateException("context threw"))

    assertEquals(
      UpstreamInstrumentation
        .withTraceparent(req, sampledSpan)
        .header(UpstreamInstrumentation.TraceparentHeader),
      Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    )
    assertEquals(
      UpstreamInstrumentation
        .withTraceparent(req, unsampledSpan)
        .header(UpstreamInstrumentation.TraceparentHeader),
      Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
    )
    assertEquals(
      UpstreamInstrumentation
        .withTraceparent(req, invalidSpan)
        .header(UpstreamInstrumentation.TraceparentHeader),
      None
    )
    assertEquals(
      UpstreamInstrumentation
        .withTraceparent(req, throwingSpan)
        .header(UpstreamInstrumentation.TraceparentHeader),
      None
    )
    val existing = "00-11111111111111111111111111111111-2222222222222222-01"
    assertEquals(
      UpstreamInstrumentation
        .withTraceparent(req.header(UpstreamInstrumentation.TraceparentHeader, existing), sampledSpan)
        .header(UpstreamInstrumentation.TraceparentHeader),
      Some(existing)
    )
  }

  test("wrap and traceClientCall isolate non-fatal sync/async failures across every Tracer lifecycle phase") {
    val failingTraceBefore = new FunctionK[IO, IO] {
      def apply[A](fa: IO[A]): IO[A] = IO.raiseError(new IllegalStateException("trace failed before body"))
    }
    val failingTraceAfter = new FunctionK[IO, IO] {
      def apply[A](fa: IO[A]): IO[A] =
        fa *> IO.raiseError(new IllegalStateException("trace failed after body"))
    }
    val throwingTrace = new FunctionK[IO, IO] {
      def apply[A](fa: IO[A]): IO[A] = throw new IllegalStateException("trace threw synchronously")
    }

    val failingTracers: List[(String, Tracer[IO])] = List(
      "spanBuilder sync throw" -> KuiTestFailingTracer.throwingSpanBuilder(() =>
        throw new IllegalStateException("spanBuilder threw")
      ),
      "build sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        throw new IllegalStateException("build threw")
      ),
      "resource acquire async error" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.eval(IO.raiseError(new IllegalStateException("acq error")))
        )
      ),
      "resource acquire sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() => throw new IllegalStateException("resource threw"))
      ),
      "span.context sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(
            KuiTestFailingTracer.spanRes(
              KuiTestFailingTracer.failingSpan(onContext = () => throw new IllegalStateException("ctx threw"))
            )
          )
        )
      ),
      "spanRes.trace sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(KuiTestFailingTracer.spanRes(KuiTestFailingTracer.failingSpan(), throwingTrace))
        )
      ),
      "spanRes.trace async error before body" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(KuiTestFailingTracer.spanRes(KuiTestFailingTracer.failingSpan(), failingTraceBefore))
        )
      ),
      "spanRes.trace async error after body" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(KuiTestFailingTracer.spanRes(KuiTestFailingTracer.failingSpan(), failingTraceAfter))
        )
      ),
      "span.addAttributes async error" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(
            KuiTestFailingTracer.spanRes(
              KuiTestFailingTracer.failingSpan(onAddAttributes =
                () => IO.raiseError(new IllegalStateException("attr error"))
              )
            )
          )
        )
      ),
      "span.addAttributes sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.pure(
            KuiTestFailingTracer.spanRes(
              KuiTestFailingTracer.failingSpan(onAddAttributes =
                () => throw new IllegalStateException("attr threw")
              )
            )
          )
        )
      ),
      "span release async error" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.make(IO.pure(KuiTestFailingTracer.spanRes(KuiTestFailingTracer.failingSpan())))(_ =>
            IO.raiseError(new IllegalStateException("release error"))
          )
        )
      ),
      "span release sync throw" -> KuiTestFailingTracer.withSpanOps(() =>
        KuiTestFailingTracer.spanOps(() =>
          Resource.make(IO.pure(KuiTestFailingTracer.spanRes(KuiTestFailingTracer.failingSpan())))(_ =>
            throw new IllegalStateException("release threw")
          )
        )
      )
    )

    failingTracers.traverse_ { case (label, badTracer) =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val telemetry = new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = IO.pure(badTracer)
          def meter(name: String): IO[Meter[IO]] = testkit.meterProvider.get(name)
        }
        val okDelegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespond(ResponseStub.adjust("ok-body", StatusCode.Ok))
        val errDelegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenThrow(new ConnectException("upstream refused"))

        for {
          wrappedOk <- UpstreamInstrumentation.wrap[IO](okDelegate, telemetry, serviceName, upstream)
          wrappedErr <- UpstreamInstrumentation.wrap[IO](errDelegate, telemetry, serviceName, upstream)
          okResp <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(wrappedOk)
          errRes <- basicRequest.get(target).send(wrappedErr).attempt
          metrics <- testkit.collectMetrics
        } yield {
          assertEquals(okResp.code, StatusCode.Ok, clue = label)
          assertEquals(okResp.body, "ok-body", clue = label)
          assert(
            errRes.left.exists(
              UpstreamInstrumentation
                .hasCause(_)(e => e.isInstanceOf[ConnectException] && e.getMessage == "upstream refused")
            ),
            s"$label: $errRes"
          )

          // Even when tracing fails, duration metrics are still recorded for both outcomes.
          val counts = histogramCountsByOutcome(metrics, MetricNames.UpstreamDuration)
          assertEquals(
            counts,
            Map(
              (serviceName, upstream, UpstreamOutcome.Success.wire) -> 1L,
              (serviceName, upstream, UpstreamOutcome.Unreachable.wire) -> 1L
            ),
            clue = label
          )
        }
      }
    }
  }

  test(
    "traceClientCallWithPoll respects outer poll cancellation, isolates AssertionError, and preserves fatal withTraceparent errors"
  ) {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        tracer <- testkit.tracerProvider.get("kui.schema.upstream")
        entered <- Deferred[IO, Unit]
        exitObserved <- Ref.of[IO, Option[String]](None)
        fiber <- IO.uncancelable { poll =>
          UpstreamInstrumentation.traceClientCallWithPoll[IO, String](
            tracer = tracer,
            spanName = "GET poll-cancel",
            poll = poll,
            onExit = (_, exit) =>
              exit match {
                case Outcome.Canceled() => exitObserved.set(Some("canceled"))
                case Outcome.Succeeded(_) => exitObserved.set(Some("succeeded"))
                case Outcome.Errored(_) => exitObserved.set(Some("errored"))
              }
          )((_, p) => entered.complete(()).void *> p(IO.never[String]))
        }.start
        _ <- entered.get *> fiber.cancel
        observed <- exitObserved.get
        spans <- testkit.finishedSpans
        assertionErrorTracer = KuiTestFailingTracer.withSpanOps(() =>
          KuiTestFailingTracer
            .spanOps(() => Resource.eval(IO.raiseError(new AssertionError("non-fatal assertion error"))))
        )
        recoveredBody <- UpstreamInstrumentation.traceClientCall[IO, String](
          assertionErrorTracer,
          "GET non-fatal-error"
        )(maybeSpan => IO.pure(if maybeSpan.isEmpty then "fallback-ok" else "unexpected"))
        fatalSpan = KuiTestFailingTracer
          .failingSpan(onContext = () => throw new LinkageError("fatal context"))
      } yield {
        assertEquals(observed, Some("canceled"))
        assertEquals(spans.map(_.getName), List("GET poll-cancel"))
        assertEquals(spans.map(_.getKind), List(OtelSpanKind.CLIENT))
        assertEquals(recoveredBody, "fallback-ok")
        val caughtFatal =
          try {
            val _ = UpstreamInstrumentation.withTraceparent(basicRequest.get(target), fatalSpan)
            None
          } catch {
            case err: LinkageError => Some(err)
          }
        assert(caughtFatal.isDefined, "withTraceparent must not swallow fatal errors")
      }
    }
  }

  test("wrap and measureAttempts degrade cleanly when Telemetry.tracer, Telemetry.meter, or create fail") {
    val okDelegate = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(ResponseStub.adjust("ok-body", StatusCode.Ok))

    val failingTracerTelemetry: List[OtelJavaTestkit[IO] => Telemetry[IO]] = List(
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

    val failingMeterTelemetry: List[OtelJavaTestkit[IO] => Telemetry[IO]] = List(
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

    val checkFailingTracers = failingTracerTelemetry.traverse_ { mkTelemetry =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val telemetry = mkTelemetry(testkit)
        for {
          wrapped <- UpstreamInstrumentation.wrap[IO](okDelegate, telemetry, serviceName, upstream)
          resp <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(wrapped)
          metrics <- testkit.collectMetrics
        } yield {
          assertEquals(resp.code, StatusCode.Ok)
          assertEquals(resp.body, "ok-body")
          assertEquals(
            histogramCountsByOutcome(metrics, MetricNames.UpstreamDuration),
            Map((serviceName, upstream, UpstreamOutcome.Success.wire) -> 1L)
          )
        }
      }
    }

    val checkFailingMeters = failingMeterTelemetry.traverse_ { mkTelemetry =>
      OtelJavaTestkit.inMemory[IO]().use { testkit =>
        val telemetry = mkTelemetry(testkit)
        for {
          attempts <- UpstreamInstrumentation
            .measureAttempts[IO](okDelegate, telemetry, serviceName, upstream)
          wrapped <- UpstreamInstrumentation.wrap[IO](okDelegate, telemetry, serviceName, upstream)
          respAttempts <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(attempts)
          respWrapped <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(wrapped)
          spans <- testkit.finishedSpans
        } yield {
          assertEquals(respAttempts.code, StatusCode.Ok)
          assertEquals(respWrapped.code, StatusCode.Ok)
          assertEquals(spans.map(_.getName), List("GET schema-registry"))
        }
      }
    }

    val checkBothFailing = {
      val badTelemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = IO.raiseError(new IllegalStateException("tracer failed"))
        def meter(name: String): IO[Meter[IO]] = IO.raiseError(new IllegalStateException("meter failed"))
      }
      for {
        attempts <- UpstreamInstrumentation
          .measureAttempts[IO](okDelegate, badTelemetry, serviceName, upstream)
        wrapped <- UpstreamInstrumentation.wrap[IO](okDelegate, badTelemetry, serviceName, upstream)
        r1 <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(attempts)
        r2 <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(wrapped)
      } yield {
        assertEquals(r1.code, StatusCode.Ok)
        assertEquals(r2.code, StatusCode.Ok)
      }
    }

    checkFailingTracers *> checkFailingMeters *> checkBothFailing
  }
}
