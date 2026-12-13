package kui.gateway.api.auth

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Clock, Ref, Sync}
import cats.syntax.all.*

/** Bounded in-memory fixed-window rate limiter owned by the gateway composition root (ADR-010).
  *
  * Expired windows are pruned on each call. When the table is at [[maxEntries]], unseen keys fail closed
  * rather than evicting live entries — preventing a distinct-key flood from exhausting heap memory or
  * resetting another caller's active rate-limit counter.
  */
final class EdgeRateLimiter[F[_]: Sync] private (
    state: Ref[F, Map[String, EdgeRateLimiter.Window]],
    val maxEntries: Int
) {

  /** `true` when `key` still had budget left in its current window, which this call then spends one unit of;
    * `false` when it did not or when the table is at capacity for unseen keys.
    */
  def tryAcquire(key: String, maxAttempts: Int, window: FiniteDuration): F[Boolean] =
    Clock[F].realTimeInstant.flatMap { now =>
      state.modify { attempts =>
        val live = attempts.filterNot { case (_, w) => !now.isBefore(w.expiresAt) }
        live.get(key) match {
          case Some(EdgeRateLimiter.Window(count, _)) if count >= maxAttempts => (live, false)
          case Some(w @ EdgeRateLimiter.Window(count, _)) =>
            (live.updated(key, w.copy(count = count + 1)), true)
          case None if live.size >= maxEntries => (live, false)
          case None =>
            (live.updated(key, EdgeRateLimiter.Window(1, now.plusNanos(window.toNanos))), true)
        }
      }
    }

  /** Number of currently tracked keys, for deterministic tests. */
  private[auth] def size: F[Int] = state.get.map(_.size)
}

object EdgeRateLimiter {

  /** Default ceiling on tracked distinct keys within a window. */
  val DefaultMaxEntries: Int = 10_000

  final private case class Window(count: Int, expiresAt: Instant)

  /** Allocates a fresh limiter suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[EdgeRateLimiter[F]] =
    Ref.of[F, Map[String, Window]](Map.empty).map(new EdgeRateLimiter[F](_, math.max(1, maxEntries)))

  /** Backwards-compatible escape hatch for pure factory defaults (`AuthRoutes.apply`,
    * `SessionMiddleware.interceptors`, `GatewayApi.routes`). Production wiring uses [[make]].
    */
  private[api] def unsafe[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): EdgeRateLimiter[F] =
    new EdgeRateLimiter[F](Ref.unsafe(Map.empty), math.max(1, maxEntries))
}
