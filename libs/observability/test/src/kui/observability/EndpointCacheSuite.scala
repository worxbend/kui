package kui.observability

import java.util.concurrent.atomic.AtomicInteger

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

    intercept[IllegalArgumentException] {
      val _ = new EndpointCache[Int](maxEntries = -1)(_ => 0)
    }
  }
}
