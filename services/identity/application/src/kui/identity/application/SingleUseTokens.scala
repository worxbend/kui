package kui.identity.application

import java.security.SecureRandom
import java.time.Instant
import java.util.Base64

import scala.annotation.tailrec
import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Ref, Sync}
import cats.syntax.all.*

import kui.kernel.Secret

/** Short-lived, single-use tokens with something remembered against them.
  *
  * Two flows in this service need exactly this and nothing more:
  *
  *   - the forced password change issues a challenge when a password is verified and the account may not have
  *     a session yet, and redeems it when the new password arrives. Without it the change endpoint would have
  *     to take a username and the old password a second time, which means a caller could reach it having
  *     never proved anything;
  *   - OpenID Connect issues a `state` before sending the browser to the provider and redeems it when the
  *     browser comes back. That is what makes the callback un-forgeable: a code delivered with a `state` this
  *     process never issued is not a login, it is somebody else's authorization code being replayed at us.
  *
  * ==Three properties, all of them load bearing==
  *
  * **Single use.** [[redeem]] removes the token as it returns it, atomically. An OIDC `state` that could be
  * redeemed twice is a replay; a password challenge that could be is a second password change nobody asked
  * for.
  *
  * **Expiring.** Five minutes is the default, which is the window the OAuth 2 specification's own guidance
  * assumes for an authorization request. An expired token is reported as absent, so that a caller cannot tell
  * "expired" from "never existed" — the same information a guessed token would otherwise leak.
  *
  * **Bounded.** Both flows are reachable without being signed in, so anything that grows per request is a way
  * for an unauthenticated client to exhaust memory. When the store is full the *oldest* entry goes, which is
  * the one closest to expiring anyway.
  *
  * ==Why there is no sweeper fiber==
  *
  * Expired entries are dropped on every [[issue]], which is the only operation that can make the store grow.
  * A background fiber would be a lifetime to supervise, a `Resource` to release and a cancellation path to
  * test, all to reclaim a few hundred bytes marginally sooner than the next login does.
  */
trait SingleUseTokens[F[_], A] {

  /** A fresh token, valid for `ttl`, with `payload` remembered against it. */
  def issue(payload: A, now: Instant): F[Secret[String]]

  /** A fresh token with nothing yet remembered against it, and nothing stored.
    *
    * It exists for the OpenID Connect flow, where the token has to be handed to the adapter that builds the
    * authorization URL *before* the value to remember against it exists — the nonce and the PKCE verifier are
    * the adapter's to choose. The alternative was to store a placeholder and overwrite it, which is two
    * writes and a window in which a redeemed state yields nonsense.
    */
  def mint: F[Secret[String]]

  /** Remembers `payload` against a token [[mint]] produced. Replaces whatever was there. */
  def remember(token: Secret[String], payload: A, now: Instant): F[Unit]

  /** What was remembered against this token, if it is still valid — and it is invalid from then on. */
  def redeem(token: Secret[String], now: Instant): F[Option[A]]
}

object SingleUseTokens {

  /** 32 random bytes, base64url. The same shape and the same reasoning as a session id (ADR-019): whoever
    * holds one can complete somebody else's flow, so nothing about it may be predictable.
    */
  private val TokenBytes: Int = 32

  /** How long a token lives. Five minutes is long enough for a person to type a password twice and short
    * enough that a token left in a browser's history is worthless by the time anyone reads it.
    */
  val DefaultTtl: FiniteDuration = FiniteDuration(5, java.util.concurrent.TimeUnit.MINUTES)

  /** The bound. Deliberately small: these tokens live for five minutes, so ten thousand of them at once is
    * already far more logins per minute than any KUI deployment will see.
    */
  val DefaultCapacity: Int = 10_000

  private given Ordering[Instant] = (a: Instant, b: Instant) => a.compareTo(b)

  final private case class IndexedEntry[A](payload: A, expiresAt: Instant, seq: Long)

  final private case class State[A](
      entries: Map[String, IndexedEntry[A]],
      byExpiry: TreeMap[(Instant, Long), String],
      nextSeq: Long
  ) {
    def remove(token: String): State[A] =
      entries.get(token).fold(this)(remove(token, _))

    def remove(token: String, entry: IndexedEntry[A]): State[A] =
      State(entries - token, byExpiry - ((entry.expiresAt, entry.seq)), nextSeq)

    def prune(now: Instant): State[A] = {
      @tailrec
      def loop(
          curEntries: Map[String, IndexedEntry[A]],
          curExpiry: TreeMap[(Instant, Long), String],
          changed: Boolean
      ): State[A] =
        curExpiry.headOption match {
          case Some((expiryKey @ (expiresAt, _), token)) if !expiresAt.isAfter(now) =>
            loop(curEntries - token, curExpiry - expiryKey, changed = true)
          case _ =>
            if changed then State(curEntries, curExpiry, nextSeq) else this
        }

      loop(entries, byExpiry, changed = false)
    }

    def put(token: String, payload: A, expiry: Instant, now: Instant, capacity: Int): State[A] = {
      val live = prune(now).remove(token)

      @tailrec
      def evictToCapacity(cur: State[A]): State[A] =
        if cur.entries.size < capacity then cur
        else
          cur.byExpiry.headOption match {
            case Some((oldestKey, oldestToken)) =>
              evictToCapacity(State(cur.entries - oldestToken, cur.byExpiry - oldestKey, cur.nextSeq))
            case None => cur
          }

      val bounded = evictToCapacity(live)
      val seq = bounded.nextSeq
      State(
        entries = bounded.entries.updated(token, IndexedEntry(payload, expiry, seq)),
        byExpiry = bounded.byExpiry.updated((expiry, seq), token),
        nextSeq = seq + 1L
      )
    }
  }

  private def emptyState[A]: State[A] =
    State(Map.empty[String, IndexedEntry[A]], TreeMap.empty[(Instant, Long), String], 0L)

  def make[F[_]: Async, A](
      ttl: FiniteDuration = DefaultTtl,
      capacity: Int = DefaultCapacity
  ): F[SingleUseTokens[F, A]] =
    for {
      stateRef <- Ref.of[F, State[A]](emptyState[A])
      random <- Sync[F].delay(new SecureRandom())
    } yield new SingleUseTokens[F, A] {

      def issue(payload: A, now: Instant): F[Secret[String]] =
        mint.flatTap(token => remember(token, payload, now))

      def mint: F[Secret[String]] = randomToken.map(Secret(_))

      def remember(token: Secret[String], payload: A, now: Instant): F[Unit] = {
        val expiry = now.plusMillis(ttl.toMillis)
        // Expired entries go on every write, which is the only operation that can make the store
        // grow; the bound then drops whatever is closest to expiring.
        stateRef.update(_.put(token.value, payload, expiry, now, capacity))
      }

      def redeem(token: Secret[String], now: Instant): F[Option[A]] =
        stateRef.modify { state =>
          state.entries.get(token.value) match {
            case Some(entry) if entry.expiresAt.isAfter(now) =>
              (state.remove(token.value, entry), Some(entry.payload))
            case Some(entry) =>
              // Expired. Removed, and reported as absent: the caller must not be able to tell an
              // expired token from one that never existed.
              (state.remove(token.value, entry), None)
            case None => (state, None)
          }
        }

      private def randomToken: F[String] =
        Sync[F].delay {
          val bytes = new Array[Byte](TokenBytes)
          random.nextBytes(bytes)
          Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
        }
    }
}
