package kui.gateway.api.auth

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Clock, Ref, Sync}
import cats.syntax.all.*

import kui.gateway.application.session.SessionId

/** One short-lived login flow per browser session, consumed before code redemption. */
final class BrowserOidcState[F[_]: Sync] private (
    pending: Ref[F, ExpiringTable[SessionId, String]],
    val maxEntries: Int
) {

  /** Compatibility constructor for pure factory defaults and tests; production wiring uses
    * [[BrowserOidcState.make]].
    */
  def this() =
    this(
      Ref.unsafe[F, ExpiringTable[SessionId, String]](ExpiringTable.empty[SessionId, String]),
      BrowserOidcState.DefaultMaxEntries
    )

  /** Attempts to bind `state` to `session`. Returns `None` on success, or `Some(retryAfter)` computed from
    * the earliest pending expiry (clamped to >= 1 second) when the table is at [[maxEntries]].
    */
  private[auth] def bindWithRetryAfter(session: SessionId, state: String): F[Option[FiniteDuration]] =
    Clock[F].monotonic.flatMap { now =>
      pending.modify { current =>
        val live = current.prune(now)
        if live.size >= maxEntries && !live.contains(session) then (live, Some(live.earliestRetryAfter(now)))
        else (live.upsert(session, state, now + BrowserOidcState.Ttl), None)
      }
    }

  def bind(session: SessionId, state: String): F[Boolean] =
    bindWithRetryAfter(session, state).map(_.isEmpty)

  def consume(session: SessionId, state: String): F[Boolean] =
    Clock[F].monotonic.flatMap { now =>
      pending.modify { current =>
        val live = current.prune(now)
        live.get(session) match {
          case Some(entry) if BrowserOidcState.sameState(entry.value, state) =>
            (live.remove(session), true)
          case _ => (live, false)
        }
      }
    }

  /** Drops any pending OIDC login state bound to `session` (called on logout, SEC-14). */
  def clear(session: SessionId): F[Unit] =
    pending.update(_.remove(session))
}

object BrowserOidcState {

  val DefaultMaxEntries: Int = 10_000
  private val Ttl: FiniteDuration = 600.seconds

  /** Whether the `state` a callback carries is the one bound to this browser, compared in constant time.
    *
    * `String.==` stops at the first differing character, so how long it takes says how much of a guess was
    * right. The value is a single-use secret that is all that stands between a forged callback and a session,
    * so its comparison must not answer that question: `MessageDigest.isEqual` takes as long for a guess that
    * is wrong in its last byte as for one wrong in its first.
    */
  private[auth] def sameState(expected: String, presented: String): Boolean =
    MessageDigest.isEqual(
      expected.getBytes(StandardCharsets.UTF_8),
      presented.getBytes(StandardCharsets.UTF_8)
    )

  /** Allocates fresh pending-state storage suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[BrowserOidcState[F]] =
    Ref
      .of[F, ExpiringTable[SessionId, String]](ExpiringTable.empty[SessionId, String])
      .map(new BrowserOidcState[F](_, math.max(1, maxEntries)))
}
