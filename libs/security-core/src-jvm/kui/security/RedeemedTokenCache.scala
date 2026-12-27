package kui.security

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.{HexFormat, LinkedHashMap}

/** Bounded, thread-safe single-use redemption cache for short-lived signed plan tokens (SEC-11).
  *
  * Stores only the SHA-256 hex digest of each redeemed token alongside its expiry epoch millisecond, never
  * the raw token itself. Entries expire once `now > expiresAt` and are pruned lazily before capacity eviction
  * so a flood of tokens cannot grow heap memory unboundedly.
  *
  * Call [[tryRedeem]] only *after* MAC, expiry, target, and principal checks have succeeded so that forged or
  * cross-user attempts cannot burn a legitimate operator's pending confirmation token.
  */
final class RedeemedTokenCache(val maxEntries: Int = RedeemedTokenCache.DefaultMaxEntries) {
  require(maxEntries >= 1, "maxEntries must be at least 1")

  private val redeemed: LinkedHashMap[String, Long] =
    new LinkedHashMap[String, Long](math.min(maxEntries, 256), 0.75f, false)

  /** Atomically marks `token` as redeemed if it has not already been spent before `now`.
    *
    * @return
    *   `true` on the first redemption; `false` if this exact token was already redeemed and has not yet
    *   expired.
    */
  def tryRedeem(token: String, expiresAt: Instant, now: Instant): Boolean = {
    val key = RedeemedTokenCache.digestHex(token)
    val nowMillis = now.toEpochMilli
    val expiryMillis = expiresAt.toEpochMilli

    redeemed.synchronized {
      val existing = Option(redeemed.get(key))
      existing match {
        case Some(recordedExpiry) if recordedExpiry >= nowMillis =>
          false
        case _ =>
          if redeemed.size() >= maxEntries then pruneExpired(nowMillis)
          while redeemed.size() >= maxEntries do {
            val it = redeemed.entrySet().iterator()
            if it.hasNext then {
              val _ = it.next()
              it.remove()
            }
          }
          val _ = redeemed.put(key, expiryMillis)
          true
      }
    }
  }

  /** Current number of tracked digests (including not-yet-pruned expired entries). */
  def size: Int = redeemed.synchronized(redeemed.size())

  private def pruneExpired(nowMillis: Long): Unit = {
    val it = redeemed.entrySet().iterator()
    while it.hasNext do {
      val entry = it.next()
      if entry.getValue < nowMillis then it.remove()
    }
  }
}

object RedeemedTokenCache {

  val DefaultMaxEntries: Int = 10_000

  private val Hex: HexFormat = HexFormat.of()

  private[security] def digestHex(token: String): String =
    Hex.formatHex(MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.UTF_8)))
}
