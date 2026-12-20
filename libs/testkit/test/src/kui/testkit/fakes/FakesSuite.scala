package kui.testkit.fakes

import java.time.Instant
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.IO
import cats.syntax.all.*

import kui.contracts.capability.{ClusterCapability, ServiceCapabilities}
import kui.kernel.{ClusterId, ServiceId}
import kui.testkit.KuiIOSuite

/** Direct unit coverage for the four shared testkit fakes: [[FakeClock]], [[FakeCapabilities]],
  * [[FakeStructuredLogger]], and [[FailingStructuredLogger]].
  */
final class FakesSuite extends KuiIOSuite {

  // -----------------------------------------------------------------------------------------------
  // FakeClock
  // -----------------------------------------------------------------------------------------------

  test("FakeClock preserves sub-millisecond advances and exposes nanosecond-accurate Clock readings") {
    for {
      fake <- FakeClock[IO]()
      startInstant <- fake.now
      startMono <- fake.clock.monotonic
      startReal <- fake.clock.realTime
      _ <- fake.advance(500.microseconds)
      _ <- fake.advance(250.nanoseconds)
      afterForward <- fake.now
      monoForward <- fake.clock.monotonic
      realForward <- fake.clock.realTime
      _ <- fake.advance((-125).nanoseconds)
      afterBackward <- fake.now
      monoBackward <- fake.clock.monotonic
    } yield {
      assertEquals(startInstant, FakeClock.Epoch)
      assertEquals(startMono, startReal)
      assertEquals(afterForward, FakeClock.Epoch.plusNanos(500_250L))
      assertEquals(monoForward - startMono, 500_250.nanoseconds)
      assertEquals(realForward - startReal, 500_250.nanoseconds)
      assertEquals(afterBackward, FakeClock.Epoch.plusNanos(500_125L))
      assertEquals(monoBackward - startMono, 500_125.nanoseconds)
    }
  }

  test("FakeClock supports set, negative jumps across seconds, and boundary nanosecond instants") {
    val boundaryOverflow = Instant.ofEpochSecond(9_223_372_036L, 854_775_808L)
    val custom = Instant.parse("2025-01-15T08:30:00.123456789Z")
    for {
      fake <- FakeClock[IO](custom)
      initialMono <- fake.clock.monotonic
      _ <- fake.advance((-2).seconds)
      jumpedBack <- fake.now
      jumpedMono <- fake.clock.monotonic
      _ <- fake.set(boundaryOverflow)
      fallbackMono <- fake.clock.monotonic
      fallbackReal <- fake.clock.realTime
    } yield {
      assertEquals(jumpedBack, custom.minusSeconds(2L))
      assertEquals(initialMono - jumpedMono, 2.seconds)
      assertEquals(fallbackMono, FiniteDuration(boundaryOverflow.toEpochMilli, TimeUnit.MILLISECONDS))
      assertEquals(fallbackReal, fallbackMono)
    }
  }

  test("FakeClock clamps out-of-range instants safely and preserves exact negative nanosecond boundary") {
    val maxMillis = Long.MaxValue / 1_000_000L
    val expectedMax = FiniteDuration(maxMillis, TimeUnit.MILLISECONDS)
    val expectedMin = FiniteDuration(-maxMillis, TimeUnit.MILLISECONDS)

    val maxExact = Instant.ofEpochSecond(9_223_372_036L, 854_775_807L)
    val minExact = Instant.ofEpochSecond(-9_223_372_037L, 145_224_193L)
    val justBelowMin = Instant.ofEpochSecond(-9_223_372_037L, 145_224_192L)
    val year2300 = Instant.parse("2300-01-01T00:00:00Z")
    val year1600 = Instant.parse("1600-01-01T00:00:00Z")

    for {
      fake <- FakeClock[IO](maxExact)
      atMaxExact <- fake.clock.monotonic
      _ <- fake.set(minExact)
      atMinExact <- fake.clock.monotonic
      _ <- fake.set(justBelowMin)
      atBelowMin <- fake.clock.monotonic
      _ <- fake.set(year2300)
      at2300 <- fake.clock.monotonic
      _ <- fake.set(year1600)
      at1600 <- fake.clock.monotonic
      _ <- fake.set(Instant.MAX)
      atInstantMax <- fake.clock.monotonic
      _ <- fake.set(Instant.MIN)
      atInstantMin <- fake.clock.monotonic
    } yield {
      assertEquals(atMaxExact, FiniteDuration(Long.MaxValue, TimeUnit.NANOSECONDS))
      assertEquals(atMinExact, FiniteDuration(-Long.MaxValue, TimeUnit.NANOSECONDS))
      assertEquals(atBelowMin, expectedMin)
      assertEquals(at2300, expectedMax)
      assertEquals(at1600, expectedMin)
      assertEquals(atInstantMax, expectedMax)
      assertEquals(atInstantMin, expectedMin)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // FakeCapabilities
  // -----------------------------------------------------------------------------------------------

  test(
    "FakeCapabilities tracks calls, updates individual clusters, and resets state and counter atomically"
  ) {
    val service = ServiceId.unsafe("topic")
    val local = ClusterId.unsafe("local")
    val staging = ClusterId.unsafe("staging")
    val degraded = ClusterCapability(configured = true, List("topics"), "degraded")

    for {
      caps <- FakeCapabilities.available[IO](service, List(local, staging), List("topics"))
      initialCount <- caps.calls
      first <- caps.current
      _ <- caps.setCluster(staging, degraded)
      second <- caps.current
      replaced = ServiceCapabilities(service, Map(local -> degraded))
      _ <- caps.set(replaced)
      third <- caps.current
      callsBeforeReset <- caps.calls
      _ <- caps.reset
      callsAfterReset <- caps.calls
      afterReset <- caps.current
      callsFinal <- caps.calls
    } yield {
      assertEquals(initialCount, 0)
      assertEquals(first.clusters.keySet, Set(local, staging))
      assertEquals(first.clusters(staging).status, "available")
      assertEquals(second.clusters(local).status, "available")
      assertEquals(second.clusters(staging), degraded)
      assertEquals(third, replaced)
      assertEquals(callsBeforeReset, 3)
      assertEquals(callsAfterReset, 0)
      assertEquals(afterReset, first)
      assertEquals(callsFinal, 1)
    }
  }

  test("FakeCapabilities concurrent current calls increment the counter without lost updates") {
    val service = ServiceId.unsafe("cluster")
    val local = ClusterId.unsafe("local")

    for {
      caps <- FakeCapabilities.available[IO](service, List(local), List("clusters"))
      _ <- List.fill(64)(caps.current).parSequence
      total <- caps.calls
    } yield assertEquals(total, 64)
  }

  // -----------------------------------------------------------------------------------------------
  // FakeStructuredLogger
  // -----------------------------------------------------------------------------------------------

  test("FakeStructuredLogger records all levels, overloads, context filters, and reset") {
    val err = new RuntimeException("boom")
    val ctx = Map("cluster.id" -> "local")

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- logger.trace("t1")
      _ <- logger.debug("d1")
      _ <- logger.info("i1")
      _ <- logger.warn("w1")
      _ <- logger.error("e1")
      _ <- logger.trace(err)("t2")
      _ <- logger.debug(err)("d2")
      _ <- logger.info(err)("i2")
      _ <- logger.warn(err)("w2")
      _ <- logger.error(err)("e2")
      _ <- logger.trace(ctx)("t3")
      _ <- logger.debug(ctx)("d3")
      _ <- logger.info(ctx)("i3")
      _ <- logger.warn(ctx)("w3")
      _ <- logger.error(ctx)("e3")
      _ <- logger.trace(ctx, err)("t4")
      _ <- logger.debug(ctx, err)("d4")
      _ <- logger.info(ctx, err)("i4")
      _ <- logger.warn(ctx, err)("w4")
      _ <- logger.error(ctx, err)("e4")
      all <- logger.entries
      withCluster <- logger.entriesWith("cluster.id")
      _ <- logger.reset
      afterReset <- logger.entries
    } yield {
      assertEquals(all.size, 20)
      assertEquals(
        all.take(5).map(e => (e.level, e.message, e.context, e.throwable)),
        List(
          ("trace", "t1", Map.empty, None),
          ("debug", "d1", Map.empty, None),
          ("info", "i1", Map.empty, None),
          ("warn", "w1", Map.empty, None),
          ("error", "e1", Map.empty, None)
        )
      )
      assertEquals(all.slice(5, 10).map(_.throwable), List.fill(5)(Some(err)))
      assertEquals(withCluster.size, 10)
      assertEquals(withCluster.drop(5).map(_.throwable), List.fill(5)(Some(err)))
      assertEquals(afterReset, Nil)
    }
  }

  test("FakeStructuredLogger evaluates by-name message lazily and once even under concurrent contention") {
    for {
      logger <- FakeStructuredLogger[IO]
      counter = new AtomicInteger(0)
      deferred = logger.info {
        val n = counter.incrementAndGet()
        s"lazy-$n"
      }
      countBeforeRun <- IO(counter.get())
      _ <- deferred
      countAfterSingle <- IO(counter.get())
      concurrentEvaluations = new AtomicInteger(0)
      _ <- (1 to 64).toList.parTraverse_ { idx =>
        logger.info(Map("idx" -> idx.toString)) {
          val _ = concurrentEvaluations.incrementAndGet()
          s"msg-$idx"
        }
      }
      entries <- logger.entries
    } yield {
      assertEquals(countBeforeRun, 0, "message must not evaluate before the effect runs")
      assertEquals(countAfterSingle, 1)
      assertEquals(concurrentEvaluations.get(), 64, "each concurrent log must evaluate its message once")
      assertEquals(entries.size, 65)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // FailingStructuredLogger
  // -----------------------------------------------------------------------------------------------

  test(
    "FailingStructuredLogger raises the configured error in F across every overload without evaluating message"
  ) {
    val boom = new IllegalStateException("disk full")
    val cause = new RuntimeException("inner")
    val ctx = Map("k" -> "v")
    val evaluations = new AtomicInteger(0)
    def msg: String = {
      val _ = evaluations.incrementAndGet()
      "never evaluated"
    }

    val logger = new FailingStructuredLogger[IO](boom)
    val calls: List[IO[Unit]] = List(
      logger.trace(msg),
      logger.debug(msg),
      logger.info(msg),
      logger.warn(msg),
      logger.error(msg),
      logger.trace(cause)(msg),
      logger.debug(cause)(msg),
      logger.info(cause)(msg),
      logger.warn(cause)(msg),
      logger.error(cause)(msg),
      logger.trace(ctx)(msg),
      logger.debug(ctx)(msg),
      logger.info(ctx)(msg),
      logger.warn(ctx)(msg),
      logger.error(ctx)(msg),
      logger.trace(ctx, cause)(msg),
      logger.debug(ctx, cause)(msg),
      logger.info(ctx, cause)(msg),
      logger.warn(ctx, cause)(msg),
      logger.error(ctx, cause)(msg)
    )

    calls.traverse(_.attempt).map { results =>
      assertEquals(results.size, 20)
      results.foreach(outcome => assertEquals(outcome, Left(boom)))
      assertEquals(evaluations.get(), 0)
    }
  }
}
