package kui.http

import java.util.concurrent.atomic.AtomicInteger

import cats.effect.{IO, Ref}
import cats.mtl.LiftKind
import cats.syntax.all.*
import cats.~>
import munit.CatsEffectSuite
import org.typelevel.log4cats.SelfAwareStructuredLogger
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.Tracer

import kui.observability.{ContextKeys, KuiLogger}
import kui.testkit.fakes.FakeStructuredLogger

final class ProcessLoggerFactorySuite extends CatsEffectSuite {

  test("preserves SelfAwareStructuredLogger level checks, lazy evaluation, and span-lookup short-circuiting") {
    TracesTestkit.inMemory[IO]().use { testkit =>
      for {
        realTracer <- testkit.tracerProvider.get("kui.test")
        spanLookups <- Ref.of[IO, Int](0)
        recorded <- Ref.of[IO, List[(String, Map[String, String], String)]](Nil)
        countingTracer = {
          given LiftKind[IO, IO] = new LiftKind[IO, IO] {
            def applicativeF: cats.Applicative[IO] = summon
            def applicativeG: cats.Applicative[IO] = summon
            def apply[A](fa: IO[A]): IO[A] = spanLookups.update(_ + 1) *> fa
            def limitedMapK[A](ga: IO[A])(scope: IO ~> IO): IO[A] = scope(ga)
          }
          realTracer.liftTo[IO]
        }
        base = toggleSelfAwareLogger(recorded, traceEnabled = false, debugEnabled = false)
        spanAware = {
          given Tracer[IO] = countingTracer
          KuiLogger.spanAware[IO](base)
        }
        factory = ProcessLoggerFactory.of[IO](spanAware)
        fromGet = factory.getLoggerFromName("any.component")
        fromEffect <- factory.fromName("other.component")
        traceEnabled <- fromGet.isTraceEnabled
        debugEnabled <- fromGet.isDebugEnabled
        infoEnabled <- fromGet.isInfoEnabled
        msgEvals = new AtomicInteger(0)
        _ <- realTracer.span("req").use { _ =>
          fromGet.debug(Map("k" -> "v")) {
            val _ = msgEvals.incrementAndGet()
            "expensive-debug"
          } *>
            fromGet.trace {
              val _ = msgEvals.incrementAndGet()
              "expensive-trace"
            }
        }
        lookupsAfterDisabled <- spanLookups.get
        entriesAfterDisabled <- recorded.get
        _ <- realTracer.span("req-info").use { _ =>
          fromEffect.info(Map("k" -> "v"))("enabled-info")
        }
        lookupsAfterInfo <- spanLookups.get
        entriesAfterInfo <- recorded.get
      } yield {
        assert(fromGet eq spanAware, "expected SelfAwareStructuredLogger to be returned unchanged")
        assert(fromEffect eq spanAware, "expected fromName to return the same SelfAwareStructuredLogger")
        assertEquals(traceEnabled, false)
        assertEquals(debugEnabled, false)
        assertEquals(infoEnabled, true)
        assertEquals(msgEvals.get(), 0)
        assertEquals(lookupsAfterDisabled, 0)
        assertEquals(entriesAfterDisabled, Nil)
        assertEquals(lookupsAfterInfo, 1)
        assertEquals(entriesAfterInfo.size, 1)
        assertEquals(entriesAfterInfo.head._3, "enabled-info")
        assert(entriesAfterInfo.head._2.contains(ContextKeys.TraceId), entriesAfterInfo.toString)
        assert(entriesAfterInfo.head._2.contains(ContextKeys.SpanId), entriesAfterInfo.toString)
      }
    }
  }

  test(
    "adapts a plain non-self-aware StructuredLogger with always-enabled checks and forwards all overloads"
  ) {
    val boom = new RuntimeException("boom")
    val ctx = Map("k" -> "v")

    for {
      plain <- FakeStructuredLogger[IO]
      factory = ProcessLoggerFactory.of[IO](plain)
      adapted = factory.getLoggerFromName("plain.component")
      levels <- (
        adapted.isTraceEnabled,
        adapted.isDebugEnabled,
        adapted.isInfoEnabled,
        adapted.isWarnEnabled,
        adapted.isErrorEnabled
      ).tupled
      _ <- adapted.trace("t1")
      _ <- adapted.debug("d1")
      _ <- adapted.info("i1")
      _ <- adapted.warn("w1")
      _ <- adapted.error("e1")
      _ <- adapted.trace(ctx)("t2")
      _ <- adapted.debug(ctx)("d2")
      _ <- adapted.info(ctx)("i2")
      _ <- adapted.warn(ctx)("w2")
      _ <- adapted.error(ctx)("e2")
      _ <- adapted.trace(boom)("t3")
      _ <- adapted.debug(boom)("d3")
      _ <- adapted.info(boom)("i3")
      _ <- adapted.warn(boom)("w3")
      _ <- adapted.error(boom)("e3")
      _ <- adapted.trace(ctx, boom)("t4")
      _ <- adapted.debug(ctx, boom)("d4")
      _ <- adapted.info(ctx, boom)("i4")
      _ <- adapted.warn(ctx, boom)("w4")
      _ <- adapted.error(ctx, boom)("e4")
      entries <- plain.entries
    } yield {
      assertEquals(levels, (true, true, true, true, true))
      assertEquals(entries.size, 20)
      assertEquals(
        entries.map(_.message),
        List(
          "t1",
          "d1",
          "i1",
          "w1",
          "e1",
          "t2",
          "d2",
          "i2",
          "w2",
          "e2",
          "t3",
          "d3",
          "i3",
          "w3",
          "e3",
          "t4",
          "d4",
          "i4",
          "w4",
          "e4"
        )
      )
      assertEquals(entries.count(_.context == ctx), 10)
      assertEquals(entries.count(_.throwable.contains(boom)), 10)
    }
  }

  private def toggleSelfAwareLogger(
      recorded: Ref[IO, List[(String, Map[String, String], String)]],
      traceEnabled: Boolean,
      debugEnabled: Boolean
  ): SelfAwareStructuredLogger[IO] =
    new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(traceEnabled)
      def isDebugEnabled: IO[Boolean] = IO.pure(debugEnabled)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      private def record(level: String, ctx: Map[String, String], msg: String): IO[Unit] =
        recorded.update(_ :+ ((level, ctx, msg)))

      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = record("trace", ctx, msg)
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = record("debug", ctx, msg)
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = record("info", ctx, msg)
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = record("warn", ctx, msg)
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = record("error", ctx, msg)

      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("trace", ctx, msg)
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("debug", ctx, msg)
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("info", ctx, msg)
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("warn", ctx, msg)
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = record("error", ctx, msg)

      def trace(msg: => String): IO[Unit] = record("trace", Map.empty, msg)
      def debug(msg: => String): IO[Unit] = record("debug", Map.empty, msg)
      def info(msg: => String): IO[Unit] = record("info", Map.empty, msg)
      def warn(msg: => String): IO[Unit] = record("warn", Map.empty, msg)
      def error(msg: => String): IO[Unit] = record("error", Map.empty, msg)

      def trace(t: Throwable)(msg: => String): IO[Unit] = record("trace", Map.empty, msg)
      def debug(t: Throwable)(msg: => String): IO[Unit] = record("debug", Map.empty, msg)
      def info(t: Throwable)(msg: => String): IO[Unit] = record("info", Map.empty, msg)
      def warn(t: Throwable)(msg: => String): IO[Unit] = record("warn", Map.empty, msg)
      def error(t: Throwable)(msg: => String): IO[Unit] = record("error", Map.empty, msg)
    }
}
