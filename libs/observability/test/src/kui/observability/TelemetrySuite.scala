package kui.observability

import java.net.ServerSocket

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit

import kui.config.{SafeUrl, TelemetryConfig, UrlPolicy}
import kui.kernel.Port
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** That telemetry starts, stops and stays out of the way.
  *
  * The last of those three is the one worth testing hardest: a monitoring outage must never become a KUI
  * outage, so a telemetry failure has to degrade to recording nothing rather than to a process that will not
  * boot.
  */
final class TelemetrySuite extends CatsEffectSuite {

  private def url(raw: String): SafeUrl =
    SafeUrl.from(raw, UrlPolicy.Dev).fold(error => fail(error.message), identity)

  private val serviceName = "kui-test"

  test("resourceStartsAndShutsDownCleanly") {
    val before = nonDaemonThreadNames

    Telemetry
      .resource[IO](serviceName, TelemetryConfig.Default)
      .use(telemetry => telemetry.tracer("kui.test"))
      .map { _ =>
        val leaked = nonDaemonThreadNames.diff(before).filter(name => name.toLowerCase.contains("otel"))
        assertEquals(leaked, Set.empty[String], "the SDK left a non-daemon thread behind")
      }
  }

  test("a process with no collector configured still gets a working Telemetry") {
    Telemetry
      .resource[IO](serviceName, TelemetryConfig.Default)
      .use { telemetry =>
        for {
          tracer <- telemetry.tracer("kui.test")
          meter <- telemetry.meter("kui.test")
          counter <- meter.counter[Long]("kui.test.calls").create
          _ <- counter.inc()
          enabled <- tracer.meta.isEnabled
          spanContext <- tracer.span("kui.test.work").use(span => IO.pure(span.context))
        } yield (enabled, spanContext.isValid, spanContext.traceIdHex.length, spanContext.spanIdHex.length)
      }
      .map { case (enabled, valid, traceLen, spanLen) =>
        assertEquals(enabled, true)
        assertEquals(valid, true)
        assertEquals(traceLen, 32)
        assertEquals(spanLen, 16)
      }
  }

  test("an unreachable collector is not a startup failure") {
    // Nothing connects at startup, and even if the SDK could not be configured at all the resource
    // falls back to the no-op rather than failing. This is the "telemetry is never a startup
    // dependency" rule of OBS-001, asserted rather than assumed.
    val config = TelemetryConfig.Default.copy(otlpEndpoint = Some(url("http://127.0.0.1:1/")))

    Telemetry
      .resource[IO](serviceName, config)
      .use { telemetry =>
        for {
          tracer <- telemetry.tracer("kui.test")
          meter <- telemetry.meter("kui.test")
          counter <- meter.counter[Long]("kui.test.unreachable").create
          _ <- counter.inc()
          recorded <- tracer.span("kui.test.unreachable").use(span => IO.pure(span.context.isValid))
        } yield recorded
      }
      .map(recorded => assert(recorded, "expected telemetry resource to produce a valid span"))
  }

  test("SDK initialization failure falls back to Telemetry.noop rather than crashing startup") {
    val occupiedPort: Resource[IO, Port] =
      Resource
        .fromAutoCloseable(IO.blocking(new ServerSocket(0)))
        .map(socket => Port.unsafe(socket.getLocalPort))

    occupiedPort.use { busyPort =>
      val config = TelemetryConfig.Default.copy(prometheusPort = Some(busyPort))

      Telemetry
        .resource[IO](serviceName, config)
        .use { telemetry =>
          for {
            tracer <- telemetry.tracer("kui.test")
            enabled <- tracer.meta.isEnabled
            valid <- tracer.span("fallback").use(span => IO.pure(span.context.isValid))
          } yield (enabled, valid)
        }
        .map { case (enabled, valid) =>
          assertEquals(enabled, false)
          assertEquals(valid, false)
        }
    }
  }

  test("resource with logger emits a sanitized WARN on Prometheus port conflict and falls back to noop") {
    val occupiedPort: Resource[IO, Port] =
      Resource
        .fromAutoCloseable(IO.blocking(new ServerSocket(0)))
        .map(socket => Port.unsafe(socket.getLocalPort))

    occupiedPort.use { busyPort =>
      val config = TelemetryConfig.Default.copy(prometheusPort = Some(busyPort))

      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- Telemetry
          .resource[IO](serviceName, config, logger)
          .use { telemetry =>
            for {
              tracer <- telemetry.tracer("kui.test")
              enabled <- tracer.meta.isEnabled
              valid <- tracer.span("fallback").use(span => IO.pure(span.context.isValid))
            } yield (enabled, valid)
          }
        entries <- logger.entries
      } yield {
        assertEquals(outcome, (false, false))
        val warns = entries.filter(_.level == "warn")
        assertEquals(warns.size, 1, entries.toString)
        val warn = warns.head
        assertEquals(warn.context.get(ContextKeys.ServiceName), Some(serviceName))
        val errorType = warn.context.getOrElse("error.type", fail(s"missing error.type: ${warn.context}"))
        assert(errorType.nonEmpty, warn.context.toString)
        assert(warn.message.contains("falling back to noop telemetry"), warn.message)
        assert(!warn.message.contains(busyPort.value.toString), warn.message)
        assertEquals(warn.throwable, None)
      }
    }
  }

  test("resource with logger still falls back to noop cleanly when the logger fails or throws") {
    val occupiedPort: Resource[IO, Port] =
      Resource
        .fromAutoCloseable(IO.blocking(new ServerSocket(0)))
        .map(socket => Port.unsafe(socket.getLocalPort))

    val raisingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger down"))
    val throwingLogger = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("logger threw synchronously")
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

    occupiedPort.use { busyPort =>
      val config = TelemetryConfig.Default.copy(prometheusPort = Some(busyPort))

      List(raisingLogger, throwingLogger).traverse_ { badLogger =>
        Telemetry
          .resource[IO](serviceName, config, badLogger)
          .use { telemetry =>
            telemetry.tracer("kui.test").flatMap(_.meta.isEnabled)
          }
          .map(enabled => assertEquals(enabled, false))
      }
    }
  }

  test("noopEmitsNothing") {
    Telemetry
      .noop[IO]
      .tracer("kui.test")
      .flatMap(tracer => tracer.span("ignored").use_ *> tracer.meta.isEnabled)
      .map(enabled => assertEquals(enabled, false))
  }

  test("a span recorded through Telemetry reaches the exporter under the name it was given") {
    TracesTestkit
      .inMemory[IO]()
      .use { testkit =>
        val telemetry =
          Telemetry.fromProviders(testkit.tracerProvider, org.typelevel.otel4s.metrics.MeterProvider.noop[IO])
        for {
          tracer <- telemetry.tracer("kui.test")
          _ <- tracer.span("kui.test.operation").use_
          spans <- testkit.finishedSpans
        } yield assertEquals(spans.map(_.getName), List("kui.test.operation"))
      }
  }

  // `service.name` reaches a span through the SDK's resource, which is configured from this map.
  // Asserting the map is what makes the mapping from `TelemetryConfig` to exporter behaviour
  // visible: it is the whole of the decision, and it is otherwise only observable by running a
  // collector.
  test("spanCarriesServiceName: the service name is configured as otel.service.name") {
    assertEquals(
      Telemetry.properties(serviceName, TelemetryConfig.Default).get("otel.service.name"),
      Some(serviceName)
    )
  }

  test("no collector and no scrape port means no exporter is started") {
    val properties = Telemetry.properties(serviceName, TelemetryConfig.Default)

    assertEquals(properties("otel.traces.exporter"), "none")
    assertEquals(properties("otel.metrics.exporter"), "none")
  }

  test("an OTLP endpoint turns on both exporters and points them at it") {
    val config = TelemetryConfig.Default.copy(otlpEndpoint = Some(url("http://collector:4318")))
    val properties = Telemetry.properties(serviceName, config)

    assertEquals(properties("otel.traces.exporter"), "otlp")
    assertEquals(properties("otel.metrics.exporter"), "otlp")
    assertEquals(properties("otel.exporter.otlp.endpoint"), "http://collector:4318")
  }

  test("a scrape port alone exposes metrics locally and exports no traces") {
    val config = TelemetryConfig.Default.copy(prometheusPort = Some(Port.unsafe(9464)))
    val properties = Telemetry.properties(serviceName, config)

    assertEquals(properties("otel.traces.exporter"), "none")
    assertEquals(properties("otel.metrics.exporter"), "prometheus")
    assertEquals(properties("otel.exporter.prometheus.port"), "9464")
  }

  test("both an OTLP endpoint and a scrape port export traces via OTLP and metrics via both") {
    val config = TelemetryConfig.Default.copy(
      otlpEndpoint = Some(url("http://collector:4318")),
      prometheusPort = Some(Port.unsafe(9464))
    )
    val properties = Telemetry.properties(serviceName, config)

    assertEquals(properties("otel.traces.exporter"), "otlp")
    assertEquals(properties("otel.metrics.exporter"), "otlp,prometheus")
    assertEquals(properties("otel.exporter.otlp.endpoint"), "http://collector:4318")
    assertEquals(properties("otel.exporter.prometheus.port"), "9464")
    assertEquals(properties("otel.service.name"), serviceName)
    assertEquals(properties("otel.logs.exporter"), "none")
  }

  test("logs are never exported through OpenTelemetry, because Logback already ships them") {
    assertEquals(Telemetry.properties(serviceName, TelemetryConfig.Default)("otel.logs.exporter"), "none")
  }

  private def nonDaemonThreadNames: Set[String] =
    Thread.getAllStackTraces.keySet.toArray.toList.collect {
      case thread: Thread if !thread.isDaemon => thread.getName
    }.toSet
}
