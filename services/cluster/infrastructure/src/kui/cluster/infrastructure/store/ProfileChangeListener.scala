package kui.cluster.infrastructure.store

import scala.concurrent.duration.*

import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.std.Random
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cache.DropOldestHub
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

  /** Synchronizes this listener's baseline with a catch-up snapshot read after listener registration.
    *
    * Any cluster already reconciled by the live worker keeps its worker-observed state (and monotonically
    * higher version), while untouched clusters adopt the catch-up snapshot so additions, updates, or removals
    * from the startup gap are reflected accurately.
    */
  def syncKnown(versions: Map[ClusterId, ProfileVersion]): F[Unit]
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
      hub <- DropOldestHub.resource[F, ProfileChanged](MaxSubscriberQueue)
      listener <- makeResource(store, reconcile, logger, initial, hub.subscribe, hub.publish)
    } yield listener

  /** Reconcile-only variant of [[resource]] for composition roots that do not subscribe to [[changes]].
    *
    * Skips allocating an unsubscribed [[DropOldestHub]] while preserving identical reconciliation, backoff,
    * health-logging, and [[syncKnown]] semantics.
    */
  def reconcilerResource[F[_]: Async](
      store: ClusterConfigStore[F],
      reconcile: List[ClusterProfile] => F[Unit],
      logger: StructuredLogger[F],
      initial: Map[ClusterId, ProfileVersion] = Map.empty
  ): Resource[F, ProfileChangeListener[F]] =
    makeResource(store, reconcile, logger, initial, Stream.empty, _ => Async[F].unit)

  private def makeResource[F[_]: Async](
      store: ClusterConfigStore[F],
      reconcile: List[ClusterProfile] => F[Unit],
      logger: StructuredLogger[F],
      initial: Map[ClusterId, ProfileVersion],
      changeStream: Stream[F, ProfileChanged],
      publishEvent: ProfileChanged => F[Unit]
  ): Resource[F, ProfileChangeListener[F]] =
    for {
      versions <- Resource.eval(Ref.of[F, VersionState](VersionState(initial, Set.empty)))
      degraded <- Resource.eval(Ref.of[F, Boolean](false))
      pending <- Resource.eval(Ref.of[F, Pending[F]](Pending.empty[F]))
      random <- Resource.eval(Random.scalaUtilRandom[F])
      listener = new Impl[F](
        store,
        reconcile,
        logger,
        changeStream,
        publishEvent,
        versions,
        degraded,
        pending,
        random
      )
      // Single sequential worker fiber owned by this resource: releasing cancels and joins any
      // sleeping backoff retry before any hub closes.
      _ <- listener.runWorker.background
      // Deregistration runs first (LIFO), including on the cancellation path: a handler left
      // registered on a store that outlives this resource would keep enqueueing into a closed owner.
      _ <- Resource.make(store.onChange(listener.enqueue))(deregister => deregister)
    } yield listener

  final private case class VersionState(
      known: Map[ClusterId, ProfileVersion],
      touchedByWorker: Set[ClusterId]
  )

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
      changeStream: Stream[F, ProfileChanged],
      publishEvent: ProfileChanged => F[Unit],
      versions: Ref[F, VersionState],
      degraded: Ref[F, Boolean],
      pending: Ref[F, Pending[F]],
      random: Random[F]
  ) extends ProfileChangeListener[F] {

    def changes: Stream[F, ProfileChanged] = changeStream

    def known: F[Map[ClusterId, ProfileVersion]] = versions.get.map(_.known)

    def syncKnown(synced: Map[ClusterId, ProfileVersion]): F[Unit] =
      versions.update { state =>
        val preservedFromWorker = state.touchedByWorker.toList.flatMap { id =>
          state.known.get(id).map { current =>
            val ceiling = synced.get(id).fold(current.value)(s => math.max(current.value, s.value))
            id -> ProfileVersion.unsafe(ceiling)
          }
        }.toMap
        val adoptedFromCatchUp = synced.view.filterKeys(id => !state.touchedByWorker.contains(id)).toMap
        state.copy(known = adoptedFromCatchUp ++ preservedFromWorker)
      }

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
        current <- versions.get.map(_.known)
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
                val touchedIds = events.iterator.map(_.clusterId).toSet
                versions.update(existing =>
                  VersionState(
                    known = ProfileChangeListener.merge(existing.known, merged),
                    touchedByWorker = existing.touchedByWorker ++ touchedIds
                  )
                ) >>
                  events.traverse_ { event =>
                    logger
                      .info(
                        s"cluster ${event.clusterId.value} ${event.kind.toString.toLowerCase(java.util.Locale.ROOT)} " +
                          s"at profile version ${event.version.value}"
                      )
                      .attempt
                      .void >> publishEvent(event)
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
