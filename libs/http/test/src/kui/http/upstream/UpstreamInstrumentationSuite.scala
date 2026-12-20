package kui.http.upstream

import java.util.concurrent.TimeoutException

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.Ref
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO}
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.SpanKind as OtelSpanKind
import io.opentelemetry.sdk.metrics.data.MetricDataType
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.TracerProvider
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.client4.{basicRequest, Backend, GenericRequest, Response}
import sttp.model.{StatusCode, Uri}

import kui.kernel.{PositiveInt, ServiceId}
import kui.observability.{MetricNames, Telemetry, UpstreamInstrumentation, UpstreamOutcome}
import kui.testkit.fakes.FakeStructuredLogger

/** Integration coverage of [[UpstreamInstrumentation]] through [[UpstreamClient]].
  *
  * Direct unit coverage of `UpstreamInstrumentation` (`wrap`, `measureAttempts`, `outcomeOf`, `record`, and
  * W3C `traceparent` handling) lives in `libs/observability/test`. This suite verifies the wiring between
  * `UpstreamClient` and `UpstreamInstrumentation` — logical vs attempt duration histograms, deadline and
  * circuit-open outcomes, logical spans spanning retries and external cancellation,
  * `kui.upstream.circuit.state` gauge transitions, and `traceparent` preservation — using deterministic
  * simulated time (`TestControl`) wherever retries, timeouts, or reset windows are exercised.
  */
final class UpstreamInstrumentationSuite extends CatsEffectSuite {

  private val target: Uri = Uri.unsafeParse("http://registry:8081/subjects")

  /** A backend that answers once and keeps every request it was handed. */
  private def recording(seen: Ref[IO, List[GenericRequest[?, ?]]]): Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(sent => seen.update(_ :+ sent).as(ResponseStub.adjust("{}", StatusCode.Ok)))

  private def wrapped(
      testkit: TracesTestkit[IO],
      seen: Ref[IO, List[GenericRequest[?, ?]]]
  ): IO[Backend[IO]] =
    UpstreamInstrumentation.wrap[IO](
      recording(seen),
      Telemetry.fromProviders(testkit.tracerProvider, MeterProvider.noop[IO]),
      "kui-schema",
      "schema-registry"
    )

  // -----------------------------------------------------------------------------------------------

  test("a call that timed out and a call that was refused are two different outcomes") {
    // The whole argument for `outcome` existing instead of a status code: "a dashboard grouped by HTTP
    // status cannot distinguish 'the upstream refused the connection' from 'we gave up waiting', and
    // those have different causes and different fixes." Collapsing `Timeout` into `Unreachable` left
    // 835 cases over nine `libs` modules green, and an operator's dashboard then says "unreachable"
    // about a system that answered every packet and was merely slow.
    assertEquals(
      UpstreamInstrumentation.outcomeOf(Left(new TimeoutException("no answer in 2s"))),
      UpstreamOutcome.Timeout
    )
    assertEquals(
      UpstreamInstrumentation.outcomeOf(Left(new java.net.ConnectException("refused"))),
      UpstreamOutcome.Unreachable
    )
    // And the three the status decides, so the six values are not two.
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(204)), UpstreamOutcome.Success)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(404)), UpstreamOutcome.ClientError)
    assertEquals(UpstreamInstrumentation.outcomeOf(Right(503)), UpstreamOutcome.ServerError)
  }

  test("a call that leaves the process is a client span, not an internal one") {
    // A trace backend lays a trace out from the kind. Drawn as `Internal`, the call KUI made to another
    // system becomes a step inside KUI's own work, and the picture answers "was it us or them" wrongly —
    // which is the one question this instrumentation exists for.
    TracesTestkit.inMemory[IO]().use { testkit =>
      for {
        seen <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        backend <- wrapped(testkit, seen)
        _ <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(backend)
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(spans.map(_.getName), List("GET schema-registry"))
        assertEquals(spans.map(_.getKind), List(OtelSpanKind.CLIENT))
      }
    }
  }

  test("the outgoing request carries this span's traceparent") {
    TracesTestkit.inMemory[IO]().use { testkit =>
      for {
        seen <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        backend <- wrapped(testkit, seen)
        _ <- basicRequest.get(target).response(sttp.client4.asStringAlways).send(backend)
        sent <- seen.get
        spans <- testkit.finishedSpans
      } yield {
        val header = sent.head.header(UpstreamInstrumentation.TraceparentHeader)
        val span = spans.head
        // W3C: version, trace id, span id, flags — and the two ids are this span's, which is what
        // joins KUI's span to the upstream's own trace.
        assertEquals(
          header,
          Some(s"00-${span.getTraceId}-${span.getSpanId}-01")
        )
      }
    }
  }

  test("logical duration counts once and attempt duration counts each retry separately") {
    val program = MetricsTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(TracerProvider.noop[IO], testkit.meterProvider)
      for {
        stub <- UpstreamFixture.recording(ResponseKind.Refused)
        logger <- FakeStructuredLogger[IO]
        _ <- UpstreamClient
          .resource(
            UpstreamFixture.single().copy(retryBase = 100.milliseconds),
            stub.backend,
            telemetry,
            ServiceId.unsafe("kui-schema"),
            logger
          )
          .use(client => basicRequest.get(target).send(client.backend).attempt)
        metrics <- testkit.collectMetrics
      } yield metrics
    }

    TestControl.executeEmbed(program).map { metrics =>
      val counts = metrics
        .filter(_.getType == MetricDataType.HISTOGRAM)
        .map(m => m.getName -> m.getHistogramData.getPoints.asScala.map(_.getCount).sum)
        .toMap
      assertEquals(counts.get("kui.upstream.duration"), Some(1L))
      assertEquals(counts.get("kui.upstream.attempt.duration"), Some(3L))
    }
  }

  test("logical metrics retain deadline and circuit-open outcomes") {
    val program = MetricsTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(TracerProvider.noop[IO], testkit.meterProvider)
      for {
        stub <- UpstreamFixture.recording(ResponseKind.Never)
        logger <- FakeStructuredLogger[IO]
        config = UpstreamFixture
          .single()
          .copy(callTimeout = 1.second, failureThreshold = PositiveInt.unsafe(1))
        _ <- UpstreamClient
          .resource(config, stub.backend, telemetry, ServiceId.unsafe("kui-schema"), logger)
          .use { client =>
            basicRequest.get(target).send(client.backend).attempt >>
              basicRequest.get(target).send(client.backend).attempt
          }
        metrics <- testkit.collectMetrics
      } yield metrics
    }

    TestControl.executeEmbed(program).map { metrics =>
      val points = metrics
        .filter(_.getName == "kui.upstream.duration")
        .flatMap(_.getHistogramData.getPoints.asScala)
      val key = AttributeKey.stringKey("outcome")
      assertEquals(
        points.map(p => p.getAttributes.get(key) -> p.getCount).toMap,
        Map("timeout" -> 1L, "circuit_open" -> 1L)
      )
    }
  }

  test("one logical span covers retries and records external cancellation") {
    val program = TracesTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, MeterProvider.noop[IO])
      for {
        stub <- UpstreamFixture.recording(ResponseKind.Refused)
        logger <- FakeStructuredLogger[IO]
        _ <- UpstreamClient
          .resource(
            UpstreamFixture.single().copy(retryBase = 100.milliseconds),
            stub.backend,
            telemetry,
            ServiceId.unsafe("kui-schema"),
            logger
          )
          .use(client => basicRequest.get(target).send(client.backend).attempt)
        entered <- Deferred[IO, Unit]
        hung = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
          entered.complete(()).void >> IO.never[Response[StubBody]]
        }
        _ <- UpstreamClient
          .resource(UpstreamFixture.single(), hung, telemetry, ServiceId.unsafe("kui-schema"), logger)
          .use { client =>
            for {
              fiber <- basicRequest.get(target).send(client.backend).start
              _ <- entered.get >> fiber.cancel
            } yield ()
          }
        spans <- testkit.finishedSpans
      } yield spans
    }

    TestControl.executeEmbed(program).map { spans =>
      assertEquals(spans.size, 2)
      val key = AttributeKey.stringKey("outcome")
      assertEquals(spans.map(_.getAttributes.get(key)), List("unreachable", "canceled"))
    }
  }

  test("a traceparent the caller already set is not overwritten") {
    // The caller is the one that knows which trace this call belongs to. Overwriting its header
    // re-parents the upstream's spans under KUI's own, and the two traces then cannot be joined at
    // all — the failure is invisible from inside KUI and only shows up in the other system's backend.
    val supplied = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

    TracesTestkit.inMemory[IO]().use { testkit =>
      for {
        seen <- Ref.of[IO, List[GenericRequest[?, ?]]](Nil)
        backend <- wrapped(testkit, seen)
        _ <- basicRequest
          .get(target)
          .header(UpstreamInstrumentation.TraceparentHeader, supplied)
          .response(sttp.client4.asStringAlways)
          .send(backend)
        sent <- seen.get
      } yield assertEquals(
        sent.head.header(UpstreamInstrumentation.TraceparentHeader),
        Some(supplied)
      )
    }
  }

  test("UpstreamClient.resource records kui.upstream.circuit.state across 0 -> 1 -> 2 -> 0 transitions") {
    val upstreamKey = AttributeKey.stringKey(MetricNames.Attr.Upstream)

    def circuitStateOf(
        testkit: MetricsTestkit[IO],
        upstream: String
    ): IO[Option[Long]] =
      testkit.collectMetrics.map { metrics =>
        metrics
          .filter(_.getName == MetricNames.UpstreamCircuitState)
          .flatMap(_.getLongGaugeData.getPoints.asScala)
          .find(_.getAttributes.get(upstreamKey) == upstream)
          .map(_.getValue)
      }

    val program = MetricsTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(TracerProvider.noop[IO], testkit.meterProvider)
      val config = UpstreamFixture
        .single()
        .copy(
          name = "schema-registry",
          maxRetries = 0,
          failureThreshold = PositiveInt.unsafe(1),
          resetTimeout = 10.seconds
        )

      for {
        logger <- FakeStructuredLogger[IO]
        failNext <- Ref.of[IO, Boolean](true)
        probeEntered <- Deferred[IO, Unit]
        releaseProbe <- Deferred[IO, Unit]
        backend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { _ =>
            failNext.get.flatMap { shouldFail =>
              if shouldFail then
                IO.pure(ResponseStub.adjust("err", StatusCode.ServiceUnavailable): Response[StubBody])
              else
                probeEntered.complete(()).void >>
                  releaseProbe.get.as(ResponseStub.adjust("ok", StatusCode.Ok): Response[StubBody])
            }
          }
        observed <- UpstreamClient
          .resource[IO](config, backend, telemetry, ServiceId.unsafe("kui-schema"), logger)
          .use { client =>
            for {
              initial <- circuitStateOf(testkit, config.name)
              _ <- basicRequest.get(target).send(client.backend).attempt
              _ <- IO.sleep(100.millis)
              afterOpen <- circuitStateOf(testkit, config.name)
              _ <- failNext.set(false)
              _ <- IO.sleep(10.seconds)
              probeFiber <- basicRequest.get(target).send(client.backend).start
              _ <- probeEntered.get
              _ <- IO.sleep(100.millis)
              whileHalfOpen <- circuitStateOf(testkit, config.name)
              _ <- releaseProbe.complete(())
              _ <- probeFiber.joinWithNever
              _ <- IO.sleep(100.millis)
              afterClose <- circuitStateOf(testkit, config.name)
            } yield (initial, afterOpen, whileHalfOpen, afterClose)
          }
      } yield observed
    }

    TestControl.executeEmbed(program).map { case (initial, afterOpen, whileHalfOpen, afterClose) =>
      assertEquals(initial, Some(CircuitState.Closed.code))
      assertEquals(afterOpen, Some(CircuitState.Open.code))
      assertEquals(whileHalfOpen, Some(CircuitState.HalfOpen.code))
      assertEquals(afterClose, Some(CircuitState.Closed.code))
    }
  }
}
