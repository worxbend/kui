package kui.security

import java.time.Instant

import munit.FunSuite

final class RedeemedTokenCacheSuite extends FunSuite {

  private val now: Instant = Instant.parse("2026-09-04T09:00:00Z")
  private val expiry: Instant = now.plusSeconds(300L)

  test("allows first redemption and rejects replay until expiry") {
    val cache = new RedeemedTokenCache()
    assertEquals(cache.tryRedeem("tok-1", expiry, now), true)
    assertEquals(cache.tryRedeem("tok-1", expiry, now.plusSeconds(1L)), false)
    assertEquals(cache.tryRedeem("tok-1", expiry, expiry), false)
    // Once past expiry, a token with the same digest is no longer blocked by the cache (expiry check rejects
    // the old token itself).
    assertEquals(cache.tryRedeem("tok-1", expiry.plusSeconds(60L), expiry.plusMillis(1L)), true)
  }

  test("prunes expired entries and bounds memory at maxEntries") {
    val cache = new RedeemedTokenCache(maxEntries = 3)
    assert(cache.tryRedeem("a", now.plusSeconds(10L), now))
    assert(cache.tryRedeem("b", now.plusSeconds(10L), now))
    assert(cache.tryRedeem("c", now.plusSeconds(300L), now))
    assertEquals(cache.size, 3)

    // After a & b expire, inserting d prunes expired entries before evicting live entry c.
    val later = now.plusSeconds(20L)
    assert(cache.tryRedeem("d", later.plusSeconds(300L), later))
    assertEquals(cache.size, 2)
    assertEquals(cache.tryRedeem("c", now.plusSeconds(300L), later), false)

    // Filling beyond capacity evicts oldest live entries cleanly while keeping size <= maxEntries.
    assert(cache.tryRedeem("e", later.plusSeconds(300L), later))
    assert(cache.tryRedeem("f", later.plusSeconds(300L), later))
    assertEquals(cache.size, 3)
  }
}
