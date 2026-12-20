package kui.gateway.api.auth

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant

import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Clock, Ref, Sync}
import cats.syntax.all.*

import kui.gateway.application.session.SessionId

/** One short-lived login flow per browser session, consumed before code redemption. */
final class BrowserOidcState[F[_]: Sync] private (
    pending: Ref[F, BrowserOidcState.State],
    val maxEntries: Int
) {

  /** Compatibility constructor for pure factory defaults and tests; production wiring uses
    * [[BrowserOidcState.make]].
    */
  def this() =
    this(
      Ref.unsafe[F, BrowserOidcState.State](BrowserOidcState.State.Empty),
      BrowserOidcState.DefaultMaxEntries
    )

  /** Attempts to bind `state` to `session`. Returns `None` on success, or `Some(retryAfter)` computed from
    * the earliest pending expiry (clamped to >= 1 second) when the table is at [[maxEntries]].
    */
  private[auth] def bindWithRetryAfter(session: SessionId, state: String): F[Option[FiniteDuration]] =
    Clock[F].realTimeInstant.flatMap { now =>
      pending.modify { current =>
        val live = current.prune(now)
        if live.entries.size >= maxEntries && !live.entries.contains(session) then {
          val retryAfter = live.byExpiry.headOption
            .map { case ((earliestExpiry, _), _) =>
              EdgeRateLimiter.remainingDuration(now, earliestExpiry)
            }
            .getOrElse(EdgeRateLimiter.MinRetryAfter)
          (live, Some(retryAfter))
        } else {
          val withoutOld = live.entries.get(session) match {
            case Some(old) => live.byExpiry - ((old.expiresAt, old.seq))
            case None => live.byExpiry
          }
          val expiresAt = now.plusSeconds(BrowserOidcState.TtlSeconds)
          val seq = live.nextSeq
          val next = BrowserOidcState.State(
            entries = live.entries.updated(session, BrowserOidcState.Entry(state, expiresAt, seq)),
            byExpiry = withoutOld.updated((expiresAt, seq), session),
            nextSeq = seq + 1L
          )
          (next, None)
        }
      }
    }

  def bind(session: SessionId, state: String): F[Boolean] =
    bindWithRetryAfter(session, state).map(_.isEmpty)

  def consume(session: SessionId, state: String): F[Boolean] =
    Clock[F].realTimeInstant.flatMap { now =>
      pending.modify { current =>
        val live = current.prune(now)
        live.entries.get(session) match {
          case Some(entry) if BrowserOidcState.sameState(entry.state, state) =>
            val next = live.copy(
              entries = live.entries - session,
              byExpiry = live.byExpiry - ((entry.expiresAt, entry.seq))
            )
            (next, true)
          case _ => (live, false)
        }
      }
    }
}

object BrowserOidcState {

  val DefaultMaxEntries: Int = 10_000
  private val TtlSeconds: Long = 600L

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

  private given Ordering[Instant] = (a: Instant, b: Instant) => a.compareTo(b)

  final private case class Entry(state: String, expiresAt: Instant, seq: Long)

  final private case class State(
      entries: Map[SessionId, Entry],
      byExpiry: TreeMap[(Instant, Long), SessionId],
      nextSeq: Long
  ) {
    def prune(now: Instant): State = {
      @annotation.tailrec
      def loop(
          curEntries: Map[SessionId, Entry],
          curExpiry: TreeMap[(Instant, Long), SessionId],
          changed: Boolean
      ): State =
        curExpiry.headOption match {
          case Some((expiryKey @ (expiresAt, _), session)) if !expiresAt.isAfter(now) =>
            loop(curEntries - session, curExpiry - expiryKey, changed = true)
          case _ =>
            if changed then State(curEntries, curExpiry, nextSeq) else this
        }

      loop(entries, byExpiry, changed = false)
    }
  }

  private object State {
    val Empty: State = State(Map.empty, TreeMap.empty[(Instant, Long), SessionId], 0L)
  }

  /** Allocates fresh pending-state storage suspended in `F`. Preferred in production wiring (ADR-010). */
  def make[F[_]: Sync](maxEntries: Int = DefaultMaxEntries): F[BrowserOidcState[F]] =
    Ref
      .of[F, State](State.Empty)
      .map(new BrowserOidcState[F](_, math.max(1, maxEntries)))
}
