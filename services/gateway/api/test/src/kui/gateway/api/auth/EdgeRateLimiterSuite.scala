package kui.gateway.api.auth

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all.*

import kui.testkit.KuiIOSuite

final class EdgeRateLimiterSuite extends KuiIOSuite {

  test("enforces per-key budget within a window and resets once the window expires") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 16)
        first <- List.fill(4)(limiter.tryAcquire("ip:1", maxAttempts = 3, window = 1.minute)).sequence
        _ <- IO.sleep(1.minute)
        afterExpiry <- limiter.tryAcquire("ip:1", maxAttempts = 3, window = 1.minute)
      } yield {
        assertEquals(first, List(true, true, true, false))
        assertEquals(afterExpiry, true)
      }
    }
  }

  test("caps distinct key cardinality by failing closed on unseen keys without evicting live counters") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 3)
        // Exhaust target key and fill remaining capacity with distinct keys.
        targetExhausted <- List
          .fill(3)(limiter.tryAcquire("target", maxAttempts = 2, window = 1.minute))
          .sequence
        other1 <- limiter.tryAcquire("k1", maxAttempts = 2, window = 1.minute)
        other2 <- limiter.tryAcquire("k2", maxAttempts = 2, window = 1.minute)
        // Table is now at maxEntries = 3; distinct-key flood must fail closed and keep size bounded.
        flood <- (1 to 20).toList.traverse(i =>
          limiter.tryAcquire(s"flood-$i", maxAttempts = 2, window = 1.minute)
        )
        trackedSize <- limiter.size
        // The flood must NOT have evicted `target`'s exhausted counter.
        targetStillBlocked <- limiter.tryAcquire("target", maxAttempts = 2, window = 1.minute)
        // Once the window expires, expired entries are pruned and unseen keys can acquire again.
        _ <- IO.sleep(1.minute)
        recovered <- limiter.tryAcquire("after-window", maxAttempts = 2, window = 1.minute)
        sizeAfterRecovery <- limiter.size
      } yield {
        assertEquals(targetExhausted, List(true, true, false))
        assert(other1 && other2)
        assertEquals(flood, List.fill(20)(false))
        assertEquals(trackedSize, 3)
        assertEquals(targetStillBlocked, false)
        assertEquals(recovered, true)
        assertEquals(sizeAfterRecovery, 1)
      }
    }
  }

  test("prunes only expired staggered windows while preserving live entries and identical-expiry keys") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 3)
        // Two keys sharing the exact same expiry instant (30s) and one longer-lived key (2m).
        a1 <- limiter.tryAcquire("short-a", maxAttempts = 1, window = 30.seconds)
        b1 <- limiter.tryAcquire("short-b", maxAttempts = 1, window = 30.seconds)
        long1 <- limiter.tryAcquire("long", maxAttempts = 2, window = 2.minutes)
        fullBlocked <- limiter.tryAcquire("overflow", maxAttempts = 1, window = 30.seconds)
        // Just before 30s, both short keys are still active and exhausted.
        _ <- IO.sleep(29.seconds)
        aStillBlocked <- limiter.tryAcquire("short-a", maxAttempts = 1, window = 30.seconds)
        bStillBlocked <- limiter.tryAcquire("short-b", maxAttempts = 1, window = 30.seconds)
        // At exact 30s boundary, both short keys expire while `long` stays live with count = 1.
        _ <- IO.sleep(1.second)
        newKey <- limiter.tryAcquire("fresh", maxAttempts = 1, window = 30.seconds)
        sizeAfterPartialPrune <- limiter.size
        long2 <- limiter.tryAcquire("long", maxAttempts = 2, window = 2.minutes)
        long3 <- limiter.tryAcquire("long", maxAttempts = 2, window = 2.minutes)
      } yield {
        assert(a1 && b1 && long1)
        assertEquals(fullBlocked, false)
        assertEquals(aStillBlocked, false)
        assertEquals(bStillBlocked, false)
        assertEquals(newKey, true)
        assertEquals(sizeAfterPartialPrune, 2)
        assertEquals(long2, true)
        assertEquals(long3, false)
      }
    }
  }

  test("tryAcquireWithRetryAfter returns exact remaining window expiry and clamps below one second") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 8)
        first <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        immediateDeny <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        _ <- IO.sleep(15.seconds)
        midWindowDeny <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        _ <- IO.sleep(44.seconds + 500.millis)
        clampedDeny <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        _ <- IO.sleep(500.millis)
        afterExpiry <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
      } yield {
        assertEquals(first, None)
        assertEquals(immediateDeny, Some(60.seconds))
        assertEquals(midWindowDeny, Some(45.seconds))
        assertEquals(clampedDeny, Some(1.second))
        assertEquals(afterExpiry, None)
      }
    }
  }

  test("tryAcquireWithRetryAfter reports earliest active expiry when table is at capacity") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 2)
        _ <- limiter.tryAcquireWithRetryAfter("long", maxAttempts = 1, window = 2.minutes)
        _ <- limiter.tryAcquireWithRetryAfter("short", maxAttempts = 1, window = 30.seconds)
        _ <- IO.sleep(10.seconds)
        overflowDeny <- limiter.tryAcquireWithRetryAfter("unseen", maxAttempts = 1, window = 1.minute)
        _ <- IO.sleep(19.seconds + 700.millis)
        nearExpiryDeny <- limiter.tryAcquireWithRetryAfter("unseen", maxAttempts = 1, window = 1.minute)
      } yield {
        assertEquals(overflowDeny, Some(20.seconds))
        assertEquals(nearExpiryDeny, Some(1.second))
        assertEquals(EdgeRateLimiter.retryAfterSeconds(60.seconds), "60")
        assertEquals(EdgeRateLimiter.retryAfterSeconds(59.seconds + 1.milli), "60")
        assertEquals(EdgeRateLimiter.retryAfterSeconds(1.second), "1")
        assertEquals(EdgeRateLimiter.retryAfterSeconds(100.millis), "1")
      }
    }
  }

  test("BrowserOidcState.bindWithRetryAfter reports earliest pending expiry when full") {
    import kui.gateway.application.session.SessionId
    TestControl.executeEmbed {
      for {
        states <- BrowserOidcState.make[IO](maxEntries = 2)
        first <- states.bindWithRetryAfter(SessionId.unsafe("s1"), "st1")
        _ <- IO.sleep(100.seconds)
        second <- states.bindWithRetryAfter(SessionId.unsafe("s2"), "st2")
        _ <- IO.sleep(20.seconds)
        full <- states.bindWithRetryAfter(SessionId.unsafe("s3"), "st3")
      } yield {
        assertEquals(first, None)
        assertEquals(second, None)
        // s1 expires at t = 600s, current t = 120s -> 480s remaining.
        assertEquals(full, Some(480.seconds))
      }
    }
  }

  test("retryAfterIfExhausted inspects exhaustion without spending budget or mutating table size") {
    TestControl.executeEmbed {
      for {
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 4)
        beforeAny <- limiter.retryAfterIfExhausted("all", maxAttempts = 2)
        sizeBefore <- limiter.size
        _ <- limiter.tryAcquireWithRetryAfter("all", maxAttempts = 2, window = 1.minute)
        afterOne <- limiter.retryAfterIfExhausted("all", maxAttempts = 2)
        _ <- limiter.tryAcquireWithRetryAfter("all", maxAttempts = 2, window = 1.minute)
        _ <- IO.sleep(15.seconds)
        whenExhausted <- limiter.retryAfterIfExhausted("all", maxAttempts = 2)
        _ <- IO.sleep(45.seconds)
        afterExpiry <- limiter.retryAfterIfExhausted("all", maxAttempts = 2)
      } yield {
        assertEquals(beforeAny, None)
        assertEquals(sizeBefore, 0)
        assertEquals(afterOne, None)
        assertEquals(whenExhausted, Some(45.seconds))
        assertEquals(afterExpiry, None)
      }
    }
  }

  test("expiry and Retry-After use monotonic time and ignore backward or forward wall-clock jumps") {
    import scala.concurrent.duration.FiniteDuration
    import cats.effect.kernel.{Ref, Sync}

    def wallClockShiftedSync(wallShift: Ref[IO, FiniteDuration]): Sync[IO] =
      new Sync[IO] {
        private val base = IO.asyncForIO
        export base.{
          canceled,
          flatMap,
          forceR,
          handleErrorWith,
          monotonic,
          onCancel,
          pure,
          raiseError,
          rootCancelScope,
          suspend,
          tailRecM,
          uncancelable
        }
        override def realTime: IO[FiniteDuration] =
          (base.realTime, wallShift.get).mapN(_ + _)
      }

    TestControl.executeEmbed {
      for {
        wallShift <- Ref.of[IO, FiniteDuration](0.seconds)
        given Sync[IO] = wallClockShiftedSync(wallShift)
        limiter <- EdgeRateLimiter.make[IO](maxEntries = 8)
        first <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        // Jump wall clock backward by 2 hours: must NOT extend Retry-After past 60s.
        _ <- wallShift.set((-2).hours)
        afterBackwardJump <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        // Jump wall clock forward by 2 hours: must NOT prematurely expire the window.
        _ <- wallShift.set(2.hours)
        _ <- IO.sleep(20.seconds)
        afterForwardJump <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
        // Advance monotonic time to full 60s expiry (even with wall clock jumped backward again).
        _ <- wallShift.set((-5).hours)
        _ <- IO.sleep(40.seconds)
        afterMonotonicExpiry <- limiter.tryAcquireWithRetryAfter("ip:1", maxAttempts = 1, window = 1.minute)
      } yield {
        assertEquals(first, None)
        assertEquals(afterBackwardJump, Some(60.seconds))
        assertEquals(afterForwardJump, Some(40.seconds))
        assertEquals(afterMonotonicExpiry, None)
      }
    }
  }
}
