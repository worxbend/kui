package kui.gateway.api.auth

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
    state: Ref[F, ExpiringTable[String, Int]],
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
        live.get(key) match {
          case Some(ExpiringTable.Entry(count, expiresAt, _)) if count >= maxAttempts =>
            (live, Some(EdgeRateLimiter.remainingDuration(now, expiresAt)))
          case Some(ExpiringTable.Entry(count, _, _)) =>
            (live.updateValue(key, count + 1), None)
          case None if live.size >= maxEntries =>
            (live, Some(live.earliestRetryAfter(now)))
          case None =>
            (live.upsert(key, 1, now + window), None)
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
        current.get(key) match {
          case Some(ExpiringTable.Entry(count, expiresAt, _)) if now < expiresAt && count >= maxAttempts =>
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
  private[auth] def size: F[Int] = state.get.map(_.size)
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

  /** Allocates a fresh limiter suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[EdgeRateLimiter[F]] =
    Ref
      .of[F, ExpiringTable[String, Int]](ExpiringTable.empty[String, Int])
      .map(new EdgeRateLimiter[F](_, math.max(1, maxEntries)))

  /** Backwards-compatible escape hatch for pure factory defaults (`AuthRoutes.apply`,
    * `SessionMiddleware.interceptors`, `GatewayApi.routes`). Production wiring uses [[make]].
    */
  private[api] def unsafe[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): EdgeRateLimiter[F] =
    new EdgeRateLimiter[F](Ref.unsafe(ExpiringTable.empty[String, Int]), math.max(1, maxEntries))
}
