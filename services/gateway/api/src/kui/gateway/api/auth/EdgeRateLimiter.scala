package kui.gateway.api.auth

import scala.collection.immutable.TreeMap
import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Clock, Ref, Sync}
import cats.syntax.all.*

/** Bounded in-memory fixed-window rate limiter owned by the gateway composition root (ADR-010).
  *
  * Expired windows are pruned from an expiry-ordered index on each call (O(1) when none have expired, O(k log
  * n) for k expired windows). When the table is at [[maxEntries]], unseen keys fail closed rather than
  * evicting live entries — preventing a distinct-key flood from exhausting heap memory or resetting another
  * caller's active rate-limit counter.
  */
final class EdgeRateLimiter[F[_]: Sync] private (
    state: Ref[F, EdgeRateLimiter.State],
    val maxEntries: Int
) {

  /** Attempts to spend one unit of `key`'s budget in its current window.
    *
    * Returns `None` when allowed, or `Some(retryAfter)` when `key` has exhausted its budget or the table is
    * at capacity for unseen keys. The returned delay is computed from the active window expiry (or the
    * earliest active expiry when at [[maxEntries]]) and clamped to at least 1 second.
    */
  def tryAcquireWithRetryAfter(
      key: String,
      maxAttempts: Int,
      window: FiniteDuration
  ): F[Option[FiniteDuration]] =
    Clock[F].monotonic.flatMap { now =>
      state.modify { current =>
        val live = current.prune(now)
        live.entries.get(key) match {
          case Some(EdgeRateLimiter.Window(count, expiresAt, _)) if count >= maxAttempts =>
            (live, Some(EdgeRateLimiter.remainingDuration(now, expiresAt)))
          case Some(w @ EdgeRateLimiter.Window(count, _, _)) =>
            (live.copy(entries = live.entries.updated(key, w.copy(count = count + 1))), None)
          case None if live.entries.size >= maxEntries =>
            val retryAfter = live.byExpiry.headOption
              .map { case ((earliestExpiry, _), _) =>
                EdgeRateLimiter.remainingDuration(now, earliestExpiry)
              }
              .getOrElse(EdgeRateLimiter.MinRetryAfter)
            (live, Some(retryAfter))
          case None =>
            val expiresAt = now + window
            val seq = live.nextSeq
            val next = EdgeRateLimiter.State(
              entries = live.entries.updated(key, EdgeRateLimiter.Window(1, expiresAt, seq)),
              byExpiry = live.byExpiry.updated((expiresAt, seq), key),
              nextSeq = seq + 1L
            )
            (next, None)
        }
      }
    }

  /** Read-only check for whether `key` has already exhausted `maxAttempts` in its live window, without
    * spending budget or inserting new entries.
    */
  private[auth] def retryAfterIfExhausted(
      key: String,
      maxAttempts: Int
  ): F[Option[FiniteDuration]] =
    Clock[F].monotonic.flatMap { now =>
      state.get.map { current =>
        current.entries.get(key) match {
          case Some(EdgeRateLimiter.Window(count, expiresAt, _)) if now < expiresAt && count >= maxAttempts =>
            Some(EdgeRateLimiter.remainingDuration(now, expiresAt))
          case _ => None
        }
      }
    }

  /** `true` when `key` still had budget left in its current window, which this call then spends one unit of;
    * `false` when it did not or when the table is at capacity for unseen keys.
    */
  def tryAcquire(key: String, maxAttempts: Int, window: FiniteDuration): F[Boolean] =
    tryAcquireWithRetryAfter(key, maxAttempts, window).map(_.isEmpty)

  /** Number of currently tracked keys, for deterministic tests. */
  private[auth] def size: F[Int] = state.get.map(_.entries.size)
}

object EdgeRateLimiter {

  /** Default ceiling on tracked distinct keys within a window. */
  val DefaultMaxEntries: Int = 10_000

  private[auth] val MinRetryAfter: FiniteDuration = 1.second

  private[auth] def remainingDuration(
      now: FiniteDuration,
      expiresAt: FiniteDuration
  ): FiniteDuration = {
    val remaining = expiresAt - now
    if remaining <= MinRetryAfter then MinRetryAfter
    else remaining
  }

  /** Formats a retry delay as RFC 9110 `Retry-After` delta-seconds (ceiling, minimum 1). */
  private[auth] def retryAfterSeconds(delay: FiniteDuration): String = {
    val nanos = delay.toNanos
    val seconds =
      if nanos <= 0L then 1L
      else (nanos + 999_999_999L) / 1_000_000_000L
    math.max(1L, seconds).toString
  }

  final private case class Window(count: Int, expiresAt: FiniteDuration, seq: Long)

  final private case class State(
      entries: Map[String, Window],
      byExpiry: TreeMap[(FiniteDuration, Long), String],
      nextSeq: Long
  ) {
    def prune(now: FiniteDuration): State = {
      @annotation.tailrec
      def loop(
          curEntries: Map[String, Window],
          curExpiry: TreeMap[(FiniteDuration, Long), String],
          changed: Boolean
      ): State =
        curExpiry.headOption match {
          case Some((expiryKey @ (expiresAt, _), key)) if now >= expiresAt =>
            loop(curEntries - key, curExpiry - expiryKey, changed = true)
          case _ =>
            if changed then State(curEntries, curExpiry, nextSeq) else this
        }

      loop(entries, byExpiry, changed = false)
    }
  }

  private object State {
    val Empty: State = State(Map.empty, TreeMap.empty[(FiniteDuration, Long), String], 0L)
  }

  /** Allocates a fresh limiter suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[EdgeRateLimiter[F]] =
    Ref.of[F, State](State.Empty).map(new EdgeRateLimiter[F](_, math.max(1, maxEntries)))

  /** Backwards-compatible escape hatch for pure factory defaults (`AuthRoutes.apply`,
    * `SessionMiddleware.interceptors`, `GatewayApi.routes`). Production wiring uses [[make]].
    */
  private[api] def unsafe[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): EdgeRateLimiter[F] =
    new EdgeRateLimiter[F](Ref.unsafe(State.Empty), math.max(1, maxEntries))
}
