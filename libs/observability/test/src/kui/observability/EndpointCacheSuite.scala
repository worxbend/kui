package kui.observability

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import munit.FunSuite
import sttp.tapir.*

final class EndpointCacheSuite extends FunSuite {

  test("memoizes computed values by endpoint reference identity") {
    val calls = new AtomicInteger(0)
    val cache = new EndpointCache[Int]()(_ => calls.incrementAndGet())
    val ep1 = endpoint.get.in("topics").name("list")
    val ep2 = endpoint.get.in("topics").name("list")

    assertEquals(cache.get(ep1), 1)
    assertEquals(cache.get(ep1), 1)
    assertEquals(calls.get(), 1)

    // Structurally equal but distinct reference gets its own cache slot.
    assertEquals(cache.get(ep2), 2)
    assertEquals(cache.get(ep2), 2)
    assertEquals(calls.get(), 2)
  }

  test("caps stored entries at maxEntries while still computing for overflow endpoints") {
    val calls = new AtomicInteger(0)
    val cache = new EndpointCache[String](maxEntries = 2)({ ep =>
      val n = calls.incrementAndGet()
      s"${ep.info.name.getOrElse("unnamed")}:$n"
    })

    val ep1 = endpoint.get.in("a").name("a")
    val ep2 = endpoint.get.in("b").name("b")
    val ep3 = endpoint.get.in("c").name("c")

    assertEquals(cache.get(ep1), "a:1")
    assertEquals(cache.get(ep2), "b:2")
    assertEquals(cache.get(ep1), "a:1")
    assertEquals(cache.get(ep2), "b:2")

    // Third distinct endpoint exceeds maxEntries=2: computed on each call, never cached.
    assertEquals(cache.get(ep3), "c:3")
    assertEquals(cache.get(ep3), "c:4")
    assertEquals(calls.get(), 4)
  }

  test("maxEntries = 0 disables caching and negative maxEntries is rejected") {
    val calls = new AtomicInteger(0)
    val cache = new EndpointCache[Int](maxEntries = 0)(_ => calls.incrementAndGet())
    val ep = endpoint.get.in("x")

    assertEquals(cache.get(ep), 1)
    assertEquals(cache.get(ep), 2)
    assertEquals(cache.size, 0)

    intercept[IllegalArgumentException] {
      val _ = new EndpointCache[Int](maxEntries = -1)(_ => 0)
    }
  }

  test("concurrent cold misses for distinct endpoints never overshoot maxEntries") {
    val maxEntries = 8
    val threads = 24
    val rounds = 20
    val pool = Executors.newFixedThreadPool(threads)
    try {
      (1 to rounds).foreach { _ =>
        val cache = new EndpointCache[AnyRef](maxEntries = maxEntries)(_ => new AnyRef)
        val endpoints = Vector.tabulate(threads)(i => endpoint.get.in(s"ep-$i").name(s"ep-$i"))
        val ready = new CountDownLatch(threads)
        val go = new CountDownLatch(1)
        val futures = endpoints.map { ep =>
          pool.submit { () =>
            ready.countDown()
            val released = go.await(10L, TimeUnit.SECONDS)
            if !released then throw new IllegalStateException("timed out waiting for barrier")
            cache.get(ep)
          }
        }
        val allReady = ready.await(10L, TimeUnit.SECONDS)
        assert(allReady, "workers did not reach barrier")
        go.countDown()
        val _ = futures.map(_.get(10L, TimeUnit.SECONDS))
        assert(
          cache.size <= maxEntries,
          s"cache size ${cache.size} exceeded maxEntries $maxEntries"
        )
        assertEquals(cache.size, maxEntries)
      }
    } finally {
      val _ = pool.shutdownNow()
    }
  }

  test(
    "concurrent cold misses for the same endpoint return the canonical cached instance without leaking slots"
  ) {
    val threads = 16
    val maxEntries = threads + 2
    val rounds = 20
    val pool = Executors.newFixedThreadPool(threads)
    try {
      (1 to rounds).foreach { _ =>
        val cache = new EndpointCache[AnyRef](maxEntries = maxEntries)(_ => new AnyRef)
        val shared = endpoint.get.in("shared").name("shared")
        val ready = new CountDownLatch(threads)
        val go = new CountDownLatch(1)
        val futures = Vector.fill(threads) {
          pool.submit { () =>
            ready.countDown()
            val released = go.await(10L, TimeUnit.SECONDS)
            if !released then throw new IllegalStateException("timed out waiting for barrier")
            cache.get(shared)
          }
        }
        val allReady = ready.await(10L, TimeUnit.SECONDS)
        assert(allReady, "workers did not reach barrier")
        go.countDown()
        val results = futures.map(_.get(10L, TimeUnit.SECONDS))
        val canonical = cache.get(shared)
        assertEquals(cache.size, 1)
        assert(
          results.forall(_ eq canonical),
          "racing cold misses for the same endpoint did not all receive the canonical cached instance"
        )

        // Verify duplicate putIfAbsent calls released their reserved slots so the remaining capacity is usable.
        val others = Vector.tabulate(maxEntries - 1)(i => endpoint.get.in(s"other-$i").name(s"other-$i"))
        others.foreach { ep =>
          val _ = cache.get(ep)
        }
        assertEquals(cache.size, maxEntries)
      }
    } finally {
      val _ = pool.shutdownNow()
    }
  }
}
