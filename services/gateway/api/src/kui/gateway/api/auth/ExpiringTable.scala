package kui.gateway.api.auth

import scala.annotation.tailrec
import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

/** Immutable monotonic-clock expiry-indexed table shared by [[EdgeRateLimiter]] and [[BrowserOidcState]].
  *
  * Maintains a `TreeMap[(FiniteDuration, Long), K]` secondary index so pruning expired entries is O(1) when
  * none have expired and O(k log n) for `k` expired entries, while allowing identical expiry instants via a
  * monotonically increasing sequence number.
  */
final private[auth] class ExpiringTable[K, V] private (
    private val entries: Map[K, ExpiringTable.Entry[V]],
    private val byExpiry: TreeMap[(FiniteDuration, Long), K],
    private val nextSeq: Long
) {

  def size: Int = entries.size

  def contains(key: K): Boolean = entries.contains(key)

  def get(key: K): Option[ExpiringTable.Entry[V]] = entries.get(key)

  /** Removes all entries whose expiry is at or before `now`, returning `this` unchanged when none expired. */
  def prune(now: FiniteDuration): ExpiringTable[K, V] = {
    @tailrec
    def loop(
        curEntries: Map[K, ExpiringTable.Entry[V]],
        curExpiry: TreeMap[(FiniteDuration, Long), K],
        changed: Boolean
    ): ExpiringTable[K, V] =
      curExpiry.headOption match {
        case Some((expiryKey @ (expiresAt, _), key)) if now >= expiresAt =>
          loop(curEntries - key, curExpiry - expiryKey, changed = true)
        case _ =>
          if changed then new ExpiringTable(curEntries, curExpiry, nextSeq) else this
      }

    loop(entries, byExpiry, changed = false)
  }

  /** Remaining delay until the earliest tracked entry expires, clamped to at least
    * [[EdgeRateLimiter.MinRetryAfter]].
    */
  def earliestRetryAfter(now: FiniteDuration): FiniteDuration =
    byExpiry.headOption
      .map { case ((earliestExpiry, _), _) => EdgeRateLimiter.remainingDuration(now, earliestExpiry) }
      .getOrElse(EdgeRateLimiter.MinRetryAfter)

  /** Inserts or replaces `key` with `value` and a new `expiresAt`, retiring any previous expiry index entry
    * for `key` so rebinding cannot leave a stale timer behind.
    */
  def upsert(key: K, value: V, expiresAt: FiniteDuration): ExpiringTable[K, V] = {
    val withoutOld = entries.get(key) match {
      case Some(old) => byExpiry - ((old.expiresAt, old.seq))
      case None => byExpiry
    }
    val seq = nextSeq
    new ExpiringTable(
      entries = entries.updated(key, ExpiringTable.Entry(value, expiresAt, seq)),
      byExpiry = withoutOld.updated((expiresAt, seq), key),
      nextSeq = seq + 1L
    )
  }

  /** Updates the stored value for an existing `key` in place without changing its expiry or sequence number.
    */
  def updateValue(key: K, value: V): ExpiringTable[K, V] =
    entries.get(key) match {
      case Some(existing) =>
        new ExpiringTable(entries.updated(key, existing.copy(value = value)), byExpiry, nextSeq)
      case None => this
    }

  /** Removes `key` and its expiry index entry, returning `this` unchanged if `key` is absent. */
  def remove(key: K): ExpiringTable[K, V] =
    entries.get(key) match {
      case Some(existing) =>
        new ExpiringTable(
          entries = entries - key,
          byExpiry = byExpiry - ((existing.expiresAt, existing.seq)),
          nextSeq = nextSeq
        )
      case None => this
    }
}

private[auth] object ExpiringTable {

  final case class Entry[V](value: V, expiresAt: FiniteDuration, seq: Long)

  def empty[K, V]: ExpiringTable[K, V] =
    new ExpiringTable(Map.empty[K, Entry[V]], TreeMap.empty[(FiniteDuration, Long), K], 0L)
}
