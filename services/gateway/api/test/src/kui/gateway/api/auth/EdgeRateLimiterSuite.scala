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
}
