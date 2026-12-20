package kui.cluster.infrastructure.store

import scala.concurrent.duration.*

import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.std.Random
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.{ClusterConfigStore, ClusterProfile, ProfileVersion, StoreHealth}
import kui.kernel.ClusterId

/** Turns "the metadata store changed" into "this cluster is now at this version".
  *
  * A cluster registered or edited on one replica has to become visible on every replica without a restart,
  * and the version that the other services subscribe to has to go up so that their Kafka clients are rebuilt
  * (ADR-036). This component is the piece of that which sits between the store and the registry.
  *
  * ==Why it is idempotent rather than filtered==
  *
  * The store's change feed carries this process's *own* writes back to it. That is not a nuisance to filter
  * out — it is the read-your-writes mechanism (ADR-042 §3) and the reason a write can be confirmed at all. So
  * the listener is idempotent instead: a cluster whose id and version it already holds is a no-op, with no
  * reconcile, no version bump and no event.
  *
  * Suppressing self-writes by writer identity instead would break the multi-replica case, which is the case
  * the whole design exists for. Replica B's write looks exactly like a foreign write to replica A and exactly
  * like a self-write to replica B, and only one of those two may be ignored.
  *
  * ==Why versions only ever go up==
  *
  * A store reconnect replays records this process has already seen. If a version could go backwards, every
  * downstream service's version comparison would be wrong in the silent direction: they would conclude
  * nothing had changed and keep talking to the old brokers with the old credentials. The recorded version for
  * a cluster is therefore the larger of what is held and what arrived.
  */
trait ProfileChangeListener[F[_]] {

  /** One element per genuine change, in the order the store delivered them. */
  def changes: Stream[F, ProfileChanged]

  /** The versions this listener currently believes each cluster is at. For tests and diagnostics. */
  def known: F[Map[ClusterId, ProfileVersion]]
}

object ProfileChangeListener {

  /** The backoff for a reconcile that failed: one second, doubling, capped, jittered.
    *
    * Capped because an uncapped doubling reaches half an hour after a dozen failures and the store may have
    * come back thirty minutes earlier. Jittered because every replica sees the same store outage at the same
    * moment, and an unjittered backoff would have all of them retry in the same millisecond for as long as
    * the outage lasts.
    */
  val InitialBackoff: FiniteDuration = 1.second
  val MaxBackoff: FiniteDuration = 30.seconds

  private val MaxSubscriberQueue: Int = 256

  /** Subscribes to the store and publishes what genuinely changed.
    *
    * @param reconcile
    *   what to do with a new full list — in the running service, the registry's reload. It is a function
    *   rather than the registry itself because the registry lives in the application layer, which an adapter
    *   must not see; the composition root supplies it.
    * @param initial
    *   the versions already applied before this listener started — in the running service, the stored
    *   clusters the registry resolved at startup. Unseeded, the first change after startup would announce
    *   every one of them as `Added`, and the deletion of the only stored cluster would diff an empty map
    *   against an empty list, find nothing, and leave the deleted cluster live until the next restart.
    */
  def resource[F[_]: Async](
      store: ClusterConfigStore[F],
      reconcile: List[ClusterProfile] => F[Unit],
      logger: StructuredLogger[F],
      initial: Map[ClusterId, ProfileVersion] = Map.empty
  ): Resource[F, ProfileChangeListener[F]] =
    for {
      // Closing the hub runs last (LIFO), after the worker has stopped publishing, draining any
      // buffered events and waking every subscriber with an end of stream rather than leaving it
      // parked on a hub nobody will publish to again.
      hub <- Resource.make(ChangeHub.create[F](MaxSubscriberQueue))(_.close)
      versions <- Resource.eval(Ref.of[F, Map[ClusterId, ProfileVersion]](initial))
      degraded <- Resource.eval(Ref.of[F, Boolean](false))
      pending <- Resource.eval(Ref.of[F, Pending[F]](Pending.empty[F]))
      random <- Resource.eval(Random.scalaUtilRandom[F])
      listener = new Impl[F](store, reconcile, logger, hub, versions, degraded, pending, random)
      // Single sequential worker fiber owned by this resource: releasing cancels and joins any
      // sleeping backoff retry before the hub closes.
      _ <- listener.runWorker.background
      // Deregistration runs first (LIFO), including on the cancellation path: a handler left
      // registered on a store that outlives this resource would keep enqueueing into a closed owner.
      _ <- Resource.make(store.onChange(listener.enqueue))(deregister => deregister)
    } yield listener

  /** Non-blocking bounded drop-oldest broadcast hub for `ProfileChanged` subscribers.
    *
    * A slow or stalled subscriber must never back-pressure the single sequential reconciliation worker. Each
    * subscriber holds at most `maxQueued` unread events; when full, `publish` drops the oldest unread event
    * and wakes any parked waiter. On `close`, buffered events drain cleanly and every subscriber terminates
    * with EOF.
    */
  final private class ChangeHub[F[_]: Async] private (
      maxQueued: Int,
      state: Ref[F, ChangeHub.HubState[F]]
  ) {

    def publish(event: ProfileChanged): F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed || current.subscribers.isEmpty then (current, Nil)
            else {
              val toWake = List.newBuilder[Deferred[F, Unit]]
              val updatedSubs = current.subscribers.view.mapValues { sub =>
                sub.waiter.foreach { gate =>
                  val _ = toWake += gate
                }
                val nextBuffer =
                  if sub.buffer.size >= maxQueued then sub.buffer.drop(1) :+ event
                  else sub.buffer :+ event
                ChangeHub.Subscriber[F](nextBuffer, None)
              }.toMap
              (current.copy(subscribers = updatedSubs), toWake.result())
            }
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def close: F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, Nil)
            else {
              val waiters = current.subscribers.values.flatMap(_.waiter).toList
              val remaining = current.subscribers.collect {
                case (id, sub) if sub.buffer.nonEmpty =>
                  id -> sub.copy(waiter = none[Deferred[F, Unit]])
              }
              (current.copy(closed = true, subscribers = remaining), waiters)
            }
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def subscribe: Stream[F, ProfileChanged] =
      Stream
        .bracket(register)(unregister)
        .flatMap {
          case None => Stream.empty
          case Some(id) => Stream.repeatEval(nextChunk(id)).unNoneTerminate.flatMap(Stream.chunk)
        }

    private def register: F[Option[Long]] =
      state.modify { current =>
        if current.closed then (current, None)
        else {
          val id = current.nextId
          val next = current.copy(
            nextId = id + 1L,
            subscribers = current.subscribers.updated(id, ChangeHub.Subscriber(Vector.empty, None))
          )
          (next, Some(id))
        }
      }

    private def unregister(id: Option[Long]): F[Unit] =
      id.traverse_(subId => state.update(current => current.copy(subscribers = current.subscribers - subId)))

    private def clearWaiter(id: Long, gate: Deferred[F, Unit]): F[Unit] =
      state.update { current =>
        current.subscribers.get(id) match {
          case Some(sub) if sub.waiter.exists(_ eq gate) =>
            current.copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = None)))
          case _ => current
        }
      }

    private def nextChunk(id: Long): F[Option[Chunk[ProfileChanged]]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { gate =>
          state
            .modify { current =>
              current.subscribers.get(id) match {
                case None => (current, Right(none[Chunk[ProfileChanged]]))
                case Some(sub) if sub.buffer.nonEmpty =>
                  val chunk = Chunk.from(sub.buffer)
                  val nextSubs =
                    if current.closed then current.subscribers - id
                    else current.subscribers.updated(id, ChangeHub.Subscriber(Vector.empty, None))
                  (current.copy(subscribers = nextSubs), Right(Some(chunk)))
                case Some(_) if current.closed =>
                  (current.copy(subscribers = current.subscribers - id), Right(none[Chunk[ProfileChanged]]))
                case Some(sub) =>
                  (
                    current
                      .copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = Some(gate)))),
                    Left(gate)
                  )
              }
            }
            .flatMap {
              case Right(result) => Async[F].pure(result)
              case Left(waiting) =>
                poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
            }
        }
      }
  }

  private object ChangeHub {

    final private[ChangeHub] case class Subscriber[F[_]](
        buffer: Vector[ProfileChanged],
        waiter: Option[Deferred[F, Unit]]
    )

    final private[ChangeHub] case class HubState[F[_]](
        nextId: Long,
        closed: Boolean,
        subscribers: Map[Long, Subscriber[F]]
    )

    def create[F[_]: Async](maxQueued: Int): F[ChangeHub[F]] = {
      val bounded = math.max(1, maxQueued)
      Ref.of[F, HubState[F]](HubState(0L, closed = false, Map.empty)).map(new ChangeHub(bounded, _))
    }
  }

  final private case class Pending[F[_]](
      latest: Option[List[ClusterProfile]],
      waiter: Option[Deferred[F, Unit]]
  )

  private object Pending {
    def empty[F[_]]: Pending[F] = Pending(None, None)
  }

  /** The changes one emitted list implies, given what is already known.
    *
    * Pure, and separate from the effectful part, because this is where every interesting decision is: what
    * counts as new, what counts as a removal, and what a replayed record does. A removal is a cluster that
    * was known and is absent from a *complete* list — which is safe only because the store emits whole lists
    * and never deltas.
    */
  def diff(
      known: Map[ClusterId, ProfileVersion],
      incoming: List[ClusterProfile],
      at: java.time.Instant
  ): (Map[ClusterId, ProfileVersion], List[ProfileChanged]) = {
    val arrived = incoming.map(profile => profile.id -> profile.version).toMap

    val upserts = incoming.flatMap { profile =>
      known.get(profile.id) match {
        case None => Some(ProfileChanged(profile.id, profile.version, ProfileChanged.Kind.Added, at))
        case Some(seen) if profile.version.value > seen.value =>
          Some(ProfileChanged(profile.id, profile.version, ProfileChanged.Kind.Updated, at))
        // Same version, or an older one replayed after a reconnect. Nothing happened.
        case Some(_) => None
      }
    }

    val removals = (known.keySet -- arrived.keySet).toList.sortBy(_.value).map { id =>
      ProfileChanged(id, known.getOrElse(id, ProfileVersion.Static), ProfileChanged.Kind.Removed, at)
    }

    // `max` per cluster, so a replayed older record can never walk a version backwards.
    val merged = (known.keySet ++ arrived.keySet).view
      .filter(arrived.contains)
      .map { id =>
        val seen = known.get(id).map(_.value).getOrElse(0L)
        val now = arrived.get(id).map(_.value).getOrElse(0L)
        id -> ProfileVersion.unsafe(math.max(seen, now))
      }
      .toMap

    (merged, upserts ++ removals)
  }

  /** The larger version per cluster, keyed by what the newer map holds.
    *
    * Used when committing a reconcile that may have been retried for a while: a cluster the newer map has
    * dropped is dropped, and one both hold keeps whichever version is higher.
    */
  def merge(
      current: Map[ClusterId, ProfileVersion],
      merged: Map[ClusterId, ProfileVersion]
  ): Map[ClusterId, ProfileVersion] =
    merged.map { (id, version) =>
      val seen = current.get(id).map(_.value).getOrElse(0L)
      id -> ProfileVersion.unsafe(math.max(seen, version.value))
    }

  final private class Impl[F[_]: Async](
      store: ClusterConfigStore[F],
      reconcile: List[ClusterProfile] => F[Unit],
      logger: StructuredLogger[F],
      hub: ChangeHub[F],
      versions: Ref[F, Map[ClusterId, ProfileVersion]],
      degraded: Ref[F, Boolean],
      pending: Ref[F, Pending[F]],
      random: Random[F]
  ) extends ProfileChangeListener[F] {

    def changes: Stream[F, ProfileChanged] = hub.subscribe

    def known: F[Map[ClusterId, ProfileVersion]] = versions.get

    /** Non-blocking handoff from the store's change feed into the listener's conflating latest-snapshot cell.
      *
      * Returning immediately prevents slow reconciles or backoff sleeps from head-of-line blocking other
      * `ClusterConfigStore.onChange` handlers or stalling the store's change hub.
      */
    def enqueue(profiles: List[ClusterProfile]): F[Unit] =
      pending
        .modify(state => (Pending(latest = Some(profiles), waiter = None), state.waiter))
        .flatMap(_.traverse_(_.complete(()).void))

    /** Sequential worker loop owned by `ProfileChangeListener.resource`.
      *
      * Processes one snapshot at a time in delivery order, conflating any intermediate snapshots that arrive
      * while a reconcile is running or sleeping in backoff.
      */
    def runWorker: F[Unit] =
      takePending.flatMap { profiles =>
        process(profiles, ProfileChangeListener.InitialBackoff).handleErrorWith(failure =>
          logger
            .warn(s"unexpected error while processing cluster profile changes (${failure.getClass.getName})")
            .attempt
            .void
        )
      } >> runWorker

    private def takePending: F[List[ClusterProfile]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { signal =>
          pending
            .modify {
              case Pending(Some(profiles), _) => (Pending(None, None), Right(profiles))
              case Pending(None, _) => (Pending(None, Some(signal)), Left(signal))
            }
            .flatMap {
              case Right(profiles) => profiles.pure[F]
              case Left(waiter) =>
                poll(waiter.get).onCancel(
                  pending.update(state =>
                    if state.waiter.contains(waiter) then state.copy(waiter = None) else state
                  )
                ) >> poll(takePending)
            }
        }
      }

    private def pollPending: F[Option[List[ClusterProfile]]] =
      pending.modify(state => (state.copy(latest = None), state.latest))

    /** Reconcile first, record afterwards.
      *
      * The order matters and it is the opposite of the obvious one. Recording the new versions before the
      * reconcile succeeded would make a failed reconcile permanent: the next identical emission would look
      * like a record already applied, and this replica would keep serving the old profiles for ever with no
      * error after the first line.
      *
      * Retries on failure with capped, jittered exponential backoff; if a newer snapshot arrived while
      * waiting, the next attempt reconciles the newer snapshot rather than retrying stale state.
      */
    private def process(profiles: List[ClusterProfile], delay: FiniteDuration): F[Unit] =
      for {
        now <- Async[F].realTimeInstant
        current <- versions.get
        diffed = ProfileChangeListener.diff(current, profiles, now)
        merged = diffed._1
        events = diffed._2
        _ <- noteHealth.handleErrorWith(failure =>
          logger.warn(s"failed to read metadata store health (${failure.getClass.getName})").attempt.void
        )
        _ <-
          if events.isEmpty then Async[F].unit
          else
            reconcile(profiles).attempt.flatMap {
              case Right(()) =>
                // `max` again at the commit, not a blind overwrite: the retry may have taken long enough
                // for a later emission to have moved a version on, and a plain `set` would walk it back.
                versions.update(existing => ProfileChangeListener.merge(existing, merged)) >>
                  events.traverse_ { event =>
                    logger
                      .info(
                        s"cluster ${event.clusterId.value} ${event.kind.toString.toLowerCase(java.util.Locale.ROOT)} " +
                          s"at profile version ${event.version.value}"
                      )
                      .attempt
                      .void >> hub.publish(event)
                  }
              case Left(failure) =>
                for {
                  _ <- logger
                    .warn(
                      s"reconciling the cluster registry failed (${failure.getClass.getName}); " +
                        s"retrying in ${delay.toSeconds}s"
                    )
                    .attempt
                    .void
                  jitter <- random.betweenLong(0L, delay.toMillis / 2 + 1L).handleError(_ => 0L)
                  _ <- Async[F].sleep(delay + jitter.millis)
                  nextProfiles <- pollPending.map(_.getOrElse(profiles))
                  _ <- process(nextProfiles, (delay * 2).min(ProfileChangeListener.MaxBackoff))
                } yield ()
            }
      } yield ()

    /** Logs the store going away and coming back exactly once in each direction.
      *
      * Once, because this runs on every store change: a line per emission would bury the two transitions an
      * operator is actually looking for.
      */
    private def noteHealth: F[Unit] =
      store.health.flatMap { health =>
        val nowDegraded = health.isDegraded

        degraded.getAndSet(nowDegraded).flatMap {
          case was if was == nowDegraded => Async[F].unit
          case _ =>
            health match {
              case StoreHealth.Degraded(reason, since) =>
                logger.warn(s"the metadata store has been degraded since $since: $reason").attempt.void
              case StoreHealth.Online =>
                logger.info("the metadata store is available again").attempt.void
              case StoreHealth.NotConfigured => Async[F].unit
            }
        }
      }
  }
}
