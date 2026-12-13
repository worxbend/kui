package kui.gateway.api.auth

import java.time.Instant

import cats.effect.kernel.{Clock, Ref, Sync}
import cats.syntax.all.*

import kui.gateway.application.session.SessionId

/** One short-lived login flow per browser session, consumed before code redemption. */
final class BrowserOidcState[F[_]: Sync] private (
    pending: Ref[F, Map[SessionId, (String, Instant)]],
    val maxEntries: Int
) {

  /** Compatibility constructor for pure factory defaults and tests; production wiring uses
    * [[BrowserOidcState.make]].
    */
  def this() =
    this(Ref.unsafe[F, Map[SessionId, (String, Instant)]](Map.empty), BrowserOidcState.DefaultMaxEntries)

  def bind(session: SessionId, state: String): F[Boolean] =
    Clock[F].realTimeInstant.flatMap { now =>
      pending.modify { entries =>
        val live = entries.filter((_, entry) => entry._2.isAfter(now))
        if live.size >= maxEntries && !live.contains(session) then (live, false)
        else (live.updated(session, (state, now.plusSeconds(600))), true)
      }
    }

  def consume(session: SessionId, state: String): F[Boolean] =
    Clock[F].realTimeInstant.flatMap { now =>
      pending.modify { entries =>
        val live = entries.filter((_, entry) => entry._2.isAfter(now))
        val matches = live.get(session).exists(_._1 == state)
        (if matches then live - session else live, matches)
      }
    }
}

object BrowserOidcState {

  val DefaultMaxEntries: Int = 10_000

  /** Allocates fresh pending-state storage suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[BrowserOidcState[F]] =
    Ref
      .of[F, Map[SessionId, (String, Instant)]](Map.empty)
      .map(new BrowserOidcState[F](_, math.max(1, maxEntries)))
}
