package kui.gateway.application.session

import java.security.SecureRandom
import java.time.Instant
import java.util.Base64

import scala.collection.immutable.TreeMap

import cats.effect.kernel.{Async, Resource, Sync}
import cats.effect.std.AtomicCell
import cats.syntax.all.*

import kui.kernel.Secret
import kui.security.{Principal, PrincipalKind}

/** The M0–M5 [[SessionStore]] adapter: everything lives in one process's heap, guarded by one [[AtomicCell]]
  * (ADR-019).
  *
  * ==Why this is correct only for a single gateway replica==
  *
  * A session created on one replica is invisible to another, so horizontal scaling of the gateway waits for
  * the Kafka-backed adapter TD-003 tracks — a compacted topic every replica consumes gives every replica the
  * same view. Nothing about [[SessionStore]]'s interface changes when that adapter arrives; only which
  * implementation `GatewayWiring` constructs.
  *
  * ==The bound, and why it evicts rather than refuses==
  *
  * Anonymous mode issues a session to every browser that visits (ADR-019 §4), with no login step to make
  * flooding the store expensive. Anonymous and authenticated sessions each have a bounded pool of
  * [[SessionConfig.maxSessions]] entries. Eviction is LRU within the pool; an anonymous request can never
  * evict an authenticated session. The gateway separately limits anonymous creation.
  */
object InMemorySessionStore {

  private val IdBytes: Int = 32

  final private case class Pool(
      sessions: Map[SessionId, (Long, Session)],
      // Ordered by monotonic sequence number ascending, so `order.headOption` is the least-recently-touched
      // entry in O(log n) rather than scanning every session on every create/touch.
      order: TreeMap[Long, SessionId]
  ) {
    def get(id: SessionId): Option[Session] =
      sessions.get(id).map(_._2)

    def remove(id: SessionId): Pool =
      sessions.get(id).fold(this) { case (seq, _) =>
        Pool(sessions - id, order - seq)
      }

    def put(session: Session, seq: Long, maxSessions: Int): Pool = {
      val withoutOld = remove(session.id)
      val bounded =
        if withoutOld.sessions.size >= maxSessions then
          withoutOld.order.headOption.fold(withoutOld) { case (oldestSeq, oldestId) =>
            Pool(withoutOld.sessions - oldestId, withoutOld.order - oldestSeq)
          }
        else withoutOld
      Pool(bounded.sessions + (session.id -> (seq, session)), bounded.order + (seq -> session.id))
    }

    def sweep(now: Instant, idleTimeout: java.time.Duration): (Pool, Int) = {
      val (expired, alive) = sessions.partition { case (_, (_, session)) =>
        session.isExpired(now, idleTimeout)
      }
      if expired.isEmpty then (this, 0)
      else {
        val nextOrder = expired.values.foldLeft(order) { case (acc, (seq, _)) => acc - seq }
        (Pool(alive, nextOrder), expired.size)
      }
    }
  }

  private object Pool {
    val Empty: Pool = Pool(Map.empty, TreeMap.empty)
  }

  private given Ordering[Instant] = (a: Instant, b: Instant) => a.compareTo(b)

  final private case class RetiredPool(
      entries: Map[SessionId, (Instant, Long)],
      // Ordered by `(expiresAt, seq)` ascending so expired tombstones are pruned in O(k log n) and
      // capacity overflow evicts the oldest tombstone in O(log n) while `isRetired` stays O(1).
      byExpiry: TreeMap[(Instant, Long), SessionId]
  ) {
    def isRetired(id: SessionId, now: Instant): Boolean =
      entries.get(id).exists { case (until, _) => now.isBefore(until) }

    def remove(id: SessionId): RetiredPool =
      entries.get(id).fold(this) { case (until, seq) =>
        RetiredPool(entries - id, byExpiry - ((until, seq)))
      }

    def prune(now: Instant): RetiredPool = {
      @annotation.tailrec
      def loop(
          curEntries: Map[SessionId, (Instant, Long)],
          curExpiry: TreeMap[(Instant, Long), SessionId],
          changed: Boolean
      ): RetiredPool =
        curExpiry.headOption match {
          case Some((expiryKey @ (until, _), id)) if !now.isBefore(until) =>
            loop(curEntries - id, curExpiry - expiryKey, changed = true)
          case _ =>
            if changed then RetiredPool(curEntries, curExpiry) else this
        }

      loop(entries, byExpiry, changed = false)
    }

    def retire(id: SessionId, now: Instant, seq: Long, maxSessions: Int): RetiredPool =
      if maxSessions <= 0 then RetiredPool.Empty
      else {
        val cleaned = prune(now).remove(id)

        @annotation.tailrec
        def evictToCapacity(pool: RetiredPool): RetiredPool =
          if pool.entries.size < maxSessions then pool
          else
            pool.byExpiry.headOption match {
              case Some((oldestKey, oldestId)) =>
                evictToCapacity(RetiredPool(pool.entries - oldestId, pool.byExpiry - oldestKey))
              case None => pool
            }

        val bounded = evictToCapacity(cleaned)
        val until = now.plus(RetirementGrace)
        RetiredPool(
          bounded.entries.updated(id, (until, seq)),
          bounded.byExpiry.updated((until, seq), id)
        )
      }
  }

  private object RetiredPool {
    val Empty: RetiredPool = RetiredPool(Map.empty, TreeMap.empty[(Instant, Long), SessionId])
  }

  final private case class State(
      // Separate bounded pools: anonymous churn must never spend authenticated capacity.
      anonymous: Pool,
      authenticated: Pool,
      nextSeq: Long,
      retired: RetiredPool
  ) {
    def find(id: SessionId): Option[Session] =
      authenticated.get(id).orElse(anonymous.get(id))
  }

  private val EmptyState: State = State(Pool.Empty, Pool.Empty, 0L, RetiredPool.Empty)

  // Longer than the gateway's request timeout; bounded separately from both live-session pools.
  private val RetirementGrace: java.time.Duration = java.time.Duration.ofMinutes(5)

  /** Builds the store. A `Resource` rather than a bare constructor because M6's Kafka-backed adapter will
    * need one (a consumer to start, a producer to close), and a port's constructor signature should not
    * change shape the day a second adapter arrives.
    */
  def resource[F[_]: Async](config: SessionConfig): Resource[F, SessionStore[F]] =
    Resource.eval(build[F](config))

  private def build[F[_]: Async](config: SessionConfig): F[SessionStore[F]] =
    for {
      cell <- AtomicCell[F].of(EmptyState)
      random <- Sync[F].delay(new SecureRandom())
    } yield new Impl[F](cell, config, random)

  final private class Impl[F[_]: Async](
      cell: AtomicCell[F, State],
      config: SessionConfig,
      random: SecureRandom
  ) extends SessionStore[F] {

    private val idleTimeout: java.time.Duration =
      java.time.Duration.ofNanos(config.idleTimeout.toNanos)

    def create(principal: Principal, now: Instant): F[Session] =
      for {
        id <- randomToken
        secret <- randomToken
        session = newSession(SessionId.unsafe(id), principal, Secret(secret), now)
        _ <- cell.evalUpdate(state => Sync[F].pure(insert(state, session)))
      } yield session

    def get(id: SessionId, now: Instant): F[Option[Session]] =
      cell.evalModify { state =>
        state.find(id) match {
          case Some(session) if !session.isExpired(now, idleTimeout) =>
            val touched = session.copy(lastSeenAt = now)
            Sync[F].pure((insert(state, touched), Some(touched)))
          case Some(_) =>
            // Expired, but not yet swept. Reported as absent — the caller must not be able to tell "expired"
            // from "never existed", which is the same information a forged id would otherwise leak.
            Sync[F].pure((state, None))
          case None =>
            Sync[F].pure((state, None))
        }
      }

    def rotate(id: SessionId, now: Instant): F[Option[Session]] =
      randomToken.flatMap { newId =>
        cell.evalModify { state =>
          state.find(id) match {
            case Some(existing) if !existing.isExpired(now, idleTimeout) =>
              val rotated = existing.copy(id = SessionId.unsafe(newId), lastSeenAt = now)
              Sync[F].pure((insert(retireState(state, id, now), rotated), Some(rotated)))
            case _ => Sync[F].pure((state, None))
          }
        }
      }

    def delete(id: SessionId): F[Unit] =
      cell.evalUpdate(state => Sync[F].pure(remove(state, id)))

    def retire(id: SessionId, now: Instant): F[Unit] =
      cell.evalUpdate(state => Sync[F].pure(retireState(state, id, now)))

    def isRetired(id: SessionId, now: Instant): F[Boolean] =
      cell.get.map(_.retired.isRetired(id, now))

    def sweep(now: Instant): F[Int] =
      cell.evalModify { state =>
        val (anonPool, anonExpired) = state.anonymous.sweep(now, idleTimeout)
        val (authPool, authExpired) = state.authenticated.sweep(now, idleTimeout)
        val next = state.copy(
          anonymous = anonPool,
          authenticated = authPool,
          retired = state.retired.prune(now)
        )
        Sync[F].pure((next, anonExpired + authExpired))
      }

    // -----------------------------------------------------------------------------------------------------

    private def newSession(
        id: SessionId,
        principal: Principal,
        secret: Secret[String],
        now: Instant
    ): Session =
      Session(
        id = id,
        principal = principal,
        csrfSecret = secret,
        createdAt = now,
        lastSeenAt = now,
        absoluteExpiry = now.plusMillis(config.absoluteTimeout.toMillis)
      )

    /** Adds a session, evicting the least-recently-touched entry first if the store is already at capacity.
      */
    private def insert(state: State, session: Session): State = {
      val seq = state.nextSeq
      if session.principal.kind == PrincipalKind.Anonymous then
        state.copy(
          anonymous = state.anonymous.put(session, seq, config.maxSessions),
          authenticated = state.authenticated.remove(session.id),
          nextSeq = seq + 1L
        )
      else
        state.copy(
          anonymous = state.anonymous.remove(session.id),
          authenticated = state.authenticated.put(session, seq, config.maxSessions),
          nextSeq = seq + 1L
        )
    }

    private def remove(state: State, id: SessionId): State =
      state.copy(
        anonymous = state.anonymous.remove(id),
        authenticated = state.authenticated.remove(id)
      )

    private def retireState(state: State, id: SessionId, now: Instant): State = {
      val seq = state.nextSeq
      remove(state, id).copy(
        retired = state.retired.retire(id, now, seq, config.maxSessions),
        nextSeq = seq + 1L
      )
    }

    /** 32 random bytes, base64url-encoded without padding — the shape ADR-019 specifies for both the session
      * id and the CSRF secret. `SecureRandom` rather than a PRNG: this value is a bearer credential, and
      * anything predictable about it is a session another browser can guess.
      */
    private def randomToken: F[String] =
      Sync[F].delay {
        val bytes = new Array[Byte](IdBytes)
        random.nextBytes(bytes)
        Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
      }
  }
}
