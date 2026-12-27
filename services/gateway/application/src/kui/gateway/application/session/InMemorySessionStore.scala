package kui.gateway.application.session

import java.security.SecureRandom
import java.time.Instant
import java.util.Base64

import scala.collection.immutable.TreeMap

import cats.effect.kernel.{Async, Ref, Resource, Sync}
import cats.syntax.all.*

import kui.kernel.{Secret, UserName}
import kui.security.{AccountName, Principal, PrincipalKind}

/** The M0–M5 [[SessionStore]] adapter: everything lives in one process's heap, guarded by one lock-free
  * [[Ref]] (ADR-019).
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
  private val Base64UrlEncoder: Base64.Encoder = Base64.getUrlEncoder.withoutPadding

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

    def removeByCanonicalUser(canonical: String): Pool = {
      val remainingSessions = Map.newBuilder[SessionId, (Long, Session)]
      val remainingOrder = TreeMap.newBuilder[Long, SessionId]
      var removed = 0
      val iter = sessions.iterator
      while iter.hasNext do {
        val entry = iter.next()
        if AccountName.canonical(entry._2._2.principal.name.value) == canonical then removed += 1
        else {
          remainingSessions += entry
          remainingOrder += (entry._2._1 -> entry._1)
        }
      }
      if removed == 0 then this else Pool(remainingSessions.result(), remainingOrder.result())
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

    def expiredIds(now: Instant, idleTimeout: java.time.Duration): List[SessionId] = {
      val expired = List.newBuilder[SessionId]
      val iter = sessions.iterator
      while iter.hasNext do {
        val entry = iter.next()
        if entry._2._2.isExpired(now, idleTimeout) then expired += entry._1
      }
      expired.result()
    }

    def sweepCandidates(
        candidates: List[SessionId],
        now: Instant,
        idleTimeout: java.time.Duration
    ): (Pool, Int) =
      if candidates.isEmpty then (this, 0)
      else if candidates.size * 2 < sessions.size then {
        // Incremental removal when only a small fraction expired, avoiding a full Map rebuild.
        var nextSessions = sessions
        var nextOrder = order
        var removed = 0
        var rest = candidates
        while rest.nonEmpty do {
          val id = rest.head
          nextSessions.get(id) match {
            case Some((seq, session)) if session.isExpired(now, idleTimeout) =>
              nextSessions = nextSessions - id
              nextOrder = nextOrder - seq
              removed += 1
            case _ => ()
          }
          rest = rest.tail
        }
        if removed == 0 then (this, 0) else (Pool(nextSessions, nextOrder), removed)
      } else {
        // Large fraction expired: rebuild both collections in one pass over surviving entries.
        val aliveSessions = Map.newBuilder[SessionId, (Long, Session)]
        val aliveOrder = TreeMap.newBuilder[Long, SessionId]
        var removed = 0
        val iter = sessions.iterator
        while iter.hasNext do {
          val entry = iter.next()
          if entry._2._2.isExpired(now, idleTimeout) then removed += 1
          else {
            aliveSessions += entry
            aliveOrder += (entry._2._1 -> entry._1)
          }
        }
        if removed == 0 then (this, 0) else (Pool(aliveSessions.result(), aliveOrder.result()), removed)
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

    def hasExpired(now: Instant): Boolean =
      byExpiry.headOption.exists { case ((until, _), _) => !now.isBefore(until) }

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
      ref <- Ref.of[F, State](EmptyState)
      random <- Sync[F].delay(new SecureRandom())
    } yield new Impl[F](ref, config, random)

  final private class Impl[F[_]: Async](
      ref: Ref[F, State],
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
        _ <- ref.update(insert(_, session))
      } yield session

    def get(id: SessionId, now: Instant): F[Option[Session]] =
      ref.modify { state =>
        state.find(id) match {
          case Some(session) if !session.isExpired(now, idleTimeout) =>
            val touched = session.copy(lastSeenAt = now)
            (insert(state, touched), Some(touched))
          case Some(_) =>
            // Expired, but not yet swept. Reported as absent — the caller must not be able to tell "expired"
            // from "never existed", which is the same information a forged id would otherwise leak.
            (state, None)
          case None =>
            (state, None)
        }
      }

    def rotate(id: SessionId, now: Instant): F[Option[Session]] =
      for {
        newId <- randomToken
        newSecret <- randomToken
        result <- ref.modify { state =>
          state.find(id) match {
            case Some(existing) if !existing.isExpired(now, idleTimeout) =>
              val rotated = existing.copy(
                id = SessionId.unsafe(newId),
                csrfSecret = Secret(newSecret),
                lastSeenAt = now
              )
              (insert(retireState(state, id, now), rotated), Some(rotated))
            case _ => (state, None)
          }
        }
      } yield result

    def delete(id: SessionId): F[Unit] =
      ref.update(remove(_, id))

    def deleteByUser(user: UserName): F[Unit] = {
      val canonical = AccountName.canonical(user.value)
      ref.update(state => state.copy(authenticated = state.authenticated.removeByCanonicalUser(canonical)))
    }

    def retire(id: SessionId, now: Instant): F[Unit] =
      ref.update(retireState(_, id, now))

    def isRetired(id: SessionId, now: Instant): F[Boolean] =
      ref.get.map(_.retired.isRetired(id, now))

    def sweep(now: Instant): F[Int] =
      ref.get.flatMap { snapshot =>
        val anonCandidates = snapshot.anonymous.expiredIds(now, idleTimeout)
        val authCandidates = snapshot.authenticated.expiredIds(now, idleTimeout)
        if anonCandidates.isEmpty && authCandidates.isEmpty && !snapshot.retired.hasExpired(now) then
          Sync[F].pure(0)
        else
          ref.modify { state =>
            val anonResult = state.anonymous.sweepCandidates(anonCandidates, now, idleTimeout)
            val authResult = state.authenticated.sweepCandidates(authCandidates, now, idleTimeout)
            val nextRetired = state.retired.prune(now)
            val removed = anonResult._2 + authResult._2
            if removed == 0 && (nextRetired eq state.retired) then (state, 0)
            else
              (
                state.copy(
                  anonymous = anonResult._1,
                  authenticated = authResult._1,
                  retired = nextRetired
                ),
                removed
              )
          }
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
        Base64UrlEncoder.encodeToString(bytes)
      }
  }
}
