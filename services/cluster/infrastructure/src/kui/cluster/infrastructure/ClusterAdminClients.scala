package kui.cluster.infrastructure

import scala.annotation.tailrec
import scala.collection.immutable.Queue
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Deferred, Poll, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.ClusterProfile
import kui.kafka.AdminClientPool
import kui.kernel.ClusterId
import kui.kernel.cluster.ClusterConnection

/** Keeps each cluster's admin client in step with the profile it was built from.
  *
  * The *client* lifecycle — one client per cluster, created on first use under a per-cluster gate, shared by
  * every caller, closed and rebuilt when the connection breaks, and closed for all when the process shuts
  * down — already lives in `libs/kafka`'s `AdminClientPool` (KAFKA-004). Building a second registry here
  * would be two pools racing to open clients against the same brokers, which is precisely the failure the
  * pool's per-cluster gate exists to prevent.
  *
  * What the pool cannot know is the one thing this module does know: that a `ClusterProfile` has a
  * `ProfileVersion`, and that a profile edited in the metadata store is a *different connection* wearing the
  * same cluster id. The pool keys by `ClusterId`, so without this component a cluster whose bootstrap list or
  * credentials changed would keep being served by the client built from the old ones — talking to the old
  * brokers with the old password, silently, until the process restarted.
  *
  * So this is a registry of versions, not of clients: it remembers which `ProfileVersion` each cluster's
  * client was built from and evicts the client when it sees a newer one.
  */
trait ClusterAdminClients[F[_]] {

  /** Resolve/register settings. Admin operations must use `withConnection` to hold the generation through the
    * eventual pool acquisition, rather than retain this returned value.
    */
  def connectionFor(profile: ClusterProfile): F[ClusterConnection]

  /** Hold the profile generation through pool acquisition and use. */
  def withConnection[A](profile: ClusterProfile)(call: ClusterConnection => F[A]): F[A]

  /** Closes and forgets this cluster's client. The next call builds a new one.
    *
    * Called by the adapter after a reconnect-class failure (see `ReconnectPolicy`), and idempotent so that
    * ten calls failing at once on one dead client cost one reconnect rather than ten.
    */
  def invalidate(id: ClusterId): F[Unit]

  /** Removes this cluster from the registry and evicts its admin client from the pool.
    *
    * Unlike [[invalidate]], which discards only the current socket while keeping the cluster registered,
    * `evict` is for a cluster removed from configuration so neither its `ClusterProfile` (including
    * credentials) nor its live Kafka `Admin` client and materialized keystores are retained.
    */
  def evict(id: ClusterId): F[Unit] = invalidate(id)

  /** How many clusters this registry currently vouches for.
    *
    * An upper bound on open clients rather than a count of them: the pool creates a client lazily on the
    * first call, so a cluster can be registered here with nothing open yet. It is exposed for tests and for
    * the readiness endpoint, neither of which needs more precision than that.
    */
  def openClients: F[Int]
}

object ClusterAdminClients {

  /** Registered clusters are evicted from the pool when the resource closes.
    *
    * The pool closes its own clients when *it* closes, so this matters only when the registry is scoped more
    * narrowly than the pool — which is exactly the shape a test has, and the shape a future per-tenant scope
    * would have. Releasing a narrower scope must not leave a client behind in a wider one.
    */
  def resource[F[_]: Async](
      pool: AdminClientPool[F],
      logger: StructuredLogger[F],
      resolve: Option[ClusterId => F[Option[ClusterProfile]]] = None
  ): Resource[F, ClusterAdminClients[F]] =
    Resource.make(
      for {
        known <- Ref.of[F, Map[ClusterId, ClusterProfile]](Map.empty)
        gates <- Ref.of[F, Map[ClusterId, GateState[F]]](Map.empty)
        closed <- Ref.of[F, Boolean](false)
      } yield new Impl[F](pool, logger, known, gates, closed, resolve)
    )(_.releaseAll)

  private enum Waiter[F[_]] {
    case Reader(gate: Deferred[F, Unit])
    case Writer(gate: Deferred[F, Unit])
  }

  final private case class GateState[F[_]](
      readers: Int,
      writerActive: Boolean,
      waiters: Queue[Waiter[F]]
  ) {
    def isIdle: Boolean = readers == 0 && !writerActive && waiters.isEmpty
  }

  private object GateState {
    def empty[F[_]]: GateState[F] = GateState(0, writerActive = false, Queue.empty)
  }

  final private class Impl[F[_]: Async](
      pool: AdminClientPool[F],
      logger: StructuredLogger[F],
      known: Ref[F, Map[ClusterId, ClusterProfile]],
      gates: Ref[F, Map[ClusterId, GateState[F]]],
      closed: Ref[F, Boolean],
      resolve: Option[ClusterId => F[Option[ClusterProfile]]]
  ) extends ClusterAdminClients[F] {

    @tailrec
    private def spanReaders(
        waiters: Queue[Waiter[F]],
        acc: List[Deferred[F, Unit]]
    ): (List[Deferred[F, Unit]], Queue[Waiter[F]]) =
      waiters.dequeueOption match {
        case Some((Waiter.Reader(gate), rest)) => spanReaders(rest, gate :: acc)
        case _ => (acc.reverse, waiters)
      }

    private def dispatch(state: GateState[F]): (GateState[F], F[Unit]) =
      if state.writerActive then (state, Async[F].unit)
      else
        state.waiters.dequeueOption match {
          case None => (state, Async[F].unit)
          case Some((Waiter.Writer(gate), rest)) =>
            if state.readers == 0 then
              (state.copy(writerActive = true, waiters = rest), gate.complete(()).void)
            else (state, Async[F].unit)
          case Some((Waiter.Reader(_), _)) =>
            spanReaders(state.waiters, Nil) match {
              case (readers, rest) =>
                (
                  state.copy(readers = state.readers + readers.size, waiters = rest),
                  readers.traverse_(_.complete(()).void)
                )
            }
        }

    private def updateGate(id: ClusterId)(f: GateState[F] => (GateState[F], F[Unit])): F[Unit] =
      gates.modify { map =>
        val current = map.getOrElse(id, GateState.empty[F])
        f(current) match {
          case (next, effect) =>
            val updated = if next.isIdle then map.removed(id) else map.updated(id, next)
            (updated, effect)
        }
      }.flatten

    private def acquireReadWithPoll(id: ClusterId, poll: Poll[F]): F[Unit] =
      Deferred[F, Unit].flatMap { gate =>
        val waiter = Waiter.Reader(gate)
        gates
          .modify { map =>
            val current = map.getOrElse(id, GateState.empty[F])
            if !current.writerActive && current.waiters.isEmpty then
              (map.updated(id, current.copy(readers = current.readers + 1)), true)
            else (map.updated(id, current.copy(waiters = current.waiters.enqueue(waiter))), false)
          }
          .flatMap { granted =>
            if granted then Async[F].unit
            else poll(gate.get).onCancel(cancelReader(id, waiter))
          }
      }

    private def cancelReader(id: ClusterId, waiter: Waiter[F]): F[Unit] =
      updateGate(id) { current =>
        val remaining = current.waiters.filterNot(_ == waiter)
        if remaining.size < current.waiters.size then dispatch(current.copy(waiters = remaining))
        else dispatch(current.copy(readers = math.max(0, current.readers - 1)))
      }

    private def releaseRead(id: ClusterId): F[Unit] =
      updateGate(id)(current => dispatch(current.copy(readers = math.max(0, current.readers - 1))))

    private def readLease(id: ClusterId): Resource[F, Unit] =
      Resource.makeFull((poll: Poll[F]) => acquireReadWithPoll(id, poll))(_ => releaseRead(id))

    private def acquireWriteWithPoll(id: ClusterId, poll: Poll[F]): F[Unit] =
      Deferred[F, Unit].flatMap { gate =>
        val waiter = Waiter.Writer(gate)
        gates
          .modify { map =>
            val current = map.getOrElse(id, GateState.empty[F])
            if !current.writerActive && current.readers == 0 && current.waiters.isEmpty then
              (map.updated(id, current.copy(writerActive = true)), true)
            else (map.updated(id, current.copy(waiters = current.waiters.enqueue(waiter))), false)
          }
          .flatMap { granted =>
            if granted then Async[F].unit
            else poll(gate.get).onCancel(cancelWriter(id, waiter))
          }
      }

    private def cancelWriter(id: ClusterId, waiter: Waiter[F]): F[Unit] =
      updateGate(id) { current =>
        val remaining = current.waiters.filterNot(_ == waiter)
        if remaining.size < current.waiters.size then dispatch(current.copy(waiters = remaining))
        else dispatch(current.copy(writerActive = false))
      }

    private def releaseWrite(id: ClusterId): F[Unit] =
      updateGate(id)(current => dispatch(current.copy(writerActive = false)))

    private def downgradeWriteToRead(id: ClusterId): F[Unit] =
      updateGate(id)(current => dispatch(current.copy(writerActive = false, readers = current.readers + 1)))

    private def writeLease(id: ClusterId): Resource[F, Unit] =
      Resource.makeFull((poll: Poll[F]) => acquireWriteWithPoll(id, poll))(_ => releaseWrite(id))

    def connectionFor(profile: ClusterProfile): F[ClusterConnection] =
      withConnection(profile)(_.pure[F])

    def withConnection[A](profile: ClusterProfile)(call: ClusterConnection => F[A]): F[A] =
      tryReadFastPath(profile, call).flatMap {
        case Some(result) => result.pure[F]
        case None => writeThenRunAsReader(profile, call)
      }

    private def tryReadFastPath[A](
        profile: ClusterProfile,
        call: ClusterConnection => F[A]
    ): F[Option[A]] =
      readLease(profile.id).use { _ =>
        resolveTarget(profile).flatMap { case (target, authoritative) =>
          known.get.flatMap { current =>
            matched(current, target, authoritative) match {
              case Some(selected) => call(ClusterProfileConnection.of(selected)).map(Some(_))
              case None => none[A].pure[F]
            }
          }
        }
      }

    private def writeThenRunAsReader[A](
        profile: ClusterProfile,
        call: ClusterConnection => F[A]
    ): F[A] =
      Async[F].uncancelable { poll =>
        acquireWriteWithPoll(profile.id, poll).flatMap { _ =>
          selectAndDowngrade(profile.id, profile).flatMap { connection =>
            poll(call(connection)).guarantee(releaseRead(profile.id))
          }
        }
      }

    private def selectAndDowngrade(
        id: ClusterId,
        profile: ClusterProfile
    ): F[ClusterConnection] =
      (for {
        resolved <- resolveTarget(profile)
        connection <- select(resolved._1, resolved._2)
        _ <- downgradeWriteToRead(id)
      } yield connection).onError(_ => releaseWrite(id))

    private def resolveTarget(profile: ClusterProfile): F[(ClusterProfile, Boolean)] =
      closed.get.flatMap {
        case true => Async[F].raiseError(new IllegalStateException("cluster admin clients are closed"))
        case false =>
          resolve match {
            case None => (profile, false).pure[F]
            case Some(current) =>
              current(profile.id).flatMap {
                case Some(latest) => (latest, true).pure[F]
                case None => Async[F].raiseError(new IllegalStateException("cluster profile was removed"))
              }
          }
      }

    private def matched(
        current: Map[ClusterId, ClusterProfile],
        profile: ClusterProfile,
        authoritative: Boolean
    ): Option[ClusterProfile] =
      current.get(profile.id).collect {
        case seen if (!authoritative && seen.version.value > profile.version.value) || seen == profile =>
          seen
      }

    private def safeLog(effect: => F[Unit]): F[Unit] =
      Async[F].defer(effect).recover { case NonFatal(_) => () }

    private def select(profile: ClusterProfile, authoritative: Boolean): F[ClusterConnection] =
      // Held under the exclusive write lease inside an uncancelable region. Evict before publishing
      // the new generation so a failed eviction is retried. The live registry also handles
      // removal/recreation, whose store version can restart rather than being globally monotonic.
      known.get.flatMap { current =>
        val decision = current.get(profile.id) match {
          case Some(seen)
              if (!authoritative && seen.version.value > profile.version.value) || seen == profile =>
            (seen, false)
          case Some(_) => (profile, true)
          case None => (profile, false)
        }
        val selected = decision._1
        val stale = decision._2
        (if stale then
           safeLog(
             logger.info(
               s"cluster ${profile.id.value} moved to profile version ${profile.version.value}; " +
                 "its admin client will be rebuilt"
             )
           ) >> pool.evict(profile.id)
         else Async[F].unit) >> known
          .update(_.updated(profile.id, selected))
          .as(ClusterProfileConnection.of(selected))
      }

    def invalidate(id: ClusterId): F[Unit] =
      Async[F].uncancelable(_ => pool.invalidate(id))

    override def evict(id: ClusterId): F[Unit] =
      writeLease(id).use { _ =>
        Async[F].uncancelable { _ =>
          known.update(_.removed(id)) >> pool.evict(id)
        }
      }

    def openClients: F[Int] = known.get.map(_.size)

    /** Evicts every cluster this registry registered, whether or not the caller was cancelled. */
    def releaseAll: F[Unit] =
      Async[F].uncancelable { _ =>
        for {
          _ <- closed.set(true)
          knownIds <- known.get.map(_.keySet)
          activeIds <- gates.get.map(_.keySet)
          allIds = (knownIds ++ activeIds).toList.sortBy(_.value)
          _ <- allIds.traverse_ { id =>
            writeLease(id).use { _ =>
              known.modify(current => (current.removed(id), current.contains(id))).flatMap { wasKnown =>
                if wasKnown then
                  pool.evict(id).attempt.flatMap {
                    case Right(()) => Async[F].unit
                    case Left(failure) =>
                      safeLog(
                        logger.warn(
                          s"failed to evict admin client for cluster ${id.value} during shutdown " +
                            s"(${failure.getClass.getName})"
                        )
                      )
                  }
                else Async[F].unit
              }
            }
          }
          _ <- known.set(Map.empty)
        } yield ()
      }
  }
}
