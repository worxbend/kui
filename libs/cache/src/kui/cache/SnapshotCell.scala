package kui.cache

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import cats.Functor
import cats.effect.kernel.Outcome
import cats.effect.std.{Mutex, Supervisor}
import cats.effect.syntax.all.*
import cats.effect.{Concurrent, Deferred, Ref, Resource, Temporal}
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import org.typelevel.log4cats.Logger

import kui.kernel.ClusterId
import kui.kernel.error.{InfrastructureError, KuiError}

/** One value, kept fresh in the background, always readable.
  *
  * The contract, in four sentences, because every screen in KUI depends on it:
  *
  *   - `get` never blocks on the upstream and never fails.
  *   - A failed refresh leaves the previous value in place and changes only the status.
  *   - `scrapedAt` advances only on success.
  *   - Replacement is atomic: a reader sees the old value or the new one, never a mixture and never an empty
  *     gap during a refresh.
  *
  * This is the milestone's most visible promise. When a cluster stops answering, the page keeps showing what
  * KUI last saw, greyed out and stamped with the time it was seen, instead of going blank or hanging.
  */
trait SnapshotCell[F[_], A] {

  /** The current snapshot. A pure read of a `Ref`: no I/O, no waiting, no failure. */
  def get: F[Snapshot[A]]

  /** Forces a refresh and returns the snapshot that results.
    *
    * Idempotent under concurrency: a caller arriving while a refresh is in flight joins that refresh instead
    * of starting another, and receives the *new* value rather than the one from before its own call. Five
    * presses of the refresh button are one request to the broker, which is what stops that button from being
    * an outage tool.
    */
  def refresh: F[Snapshot[A]]

  /** Drops the value, returns to `Initializing`, and reloads.
    *
    * For a profile change, where the previous value describes a cluster that is no longer the one configured.
    * Showing it greyed out would be showing another cluster's data.
    */
  def invalidate: F[Snapshot[A]]

  /** Drops the value and returns immediately to `Initializing` without awaiting a reload.
    *
    * For callers that must drop pre-mutation data synchronously inside an uncancelable post-mutation tail
    * while scheduling the replacement refresh asynchronously on a supervisor.
    */
  def clear(using Functor[F]): F[Unit] = invalidate.void

  /** Successful snapshots, for a caller that would rather react than poll.
    *
    * Only successes: a failure is visible through `get`, and publishing failures here would make every
    * subscriber implement the same filter.
    */
  def updates: Stream[F, Snapshot[A]]
}

/** A `KuiError` raised through an effect that can only carry a `Throwable`.
  *
  * `SnapshotStatus.Offline` holds a `KuiError`, and `KuiError` is deliberately not a `Throwable` — it is a
  * value in business code. A `load` that already knows which error it hit wraps it in this and the cell
  * unwraps it; anything else becomes an `InfrastructureError.Upstream`, because a cell that could not
  * represent an arbitrary failure would have to either throw or lose it.
  */
final case class SnapshotLoadFailure(error: KuiError)
    extends RuntimeException(error.message)
    with scala.util.control.NoStackTrace

object SnapshotCell {

  /** Maximum number of unread snapshots retained per `updates` subscriber before the oldest unread snapshot
    * is dropped. Bounds heap retention for stalled subscribers while keeping `publish` non-blocking.
    */
  private[cache] val DefaultMaxQueued: Int = 64

  /** Creates a cell and starts its refresh loop under a `Supervisor`.
    *
    * The supervisor is what makes cancellation correct rather than hopeful: releasing the `Resource` cancels
    * an in-flight refresh instead of leaking a fiber that outlives the component it belonged to — and in this
    * codebase that fiber would be holding a Kafka admin client.
    *
    * @param name
    *   the `cache` metric attribute and the log context: one short stable string per *kind* of snapshot, such
    *   as `cluster.topology`. Never a per-cluster value — the cluster has its own attribute, and a metric
    *   label whose cardinality grows with the number of clusters is how a metrics backend runs out of memory.
    * @param interval
    *   the background cadence: 30 seconds for the cluster snapshot, an hour for capabilities
    *   (`ARCHITECTURE.md` §9). There is no TTL and no expiry. A value older than `interval` is shown and
    *   marked stale, never withheld.
    * @param load
    *   the refresh. A failure is caught, mapped and recorded, and never reaches a reader.
    */
  def resource[F[_]: Temporal, A](
      name: String,
      cluster: ClusterId,
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      log: Option[Logger[F]] = None
  )(load: F[A]): Resource[F, SnapshotCell[F, A]] =
    for {
      state <- Resource.eval(Ref.of[F, Snapshot[A]](Snapshot.initializing[A]))
      inFlight <- Resource.eval(Ref.of[F, Option[Deferred[F, Option[Snapshot[A]]]]](None))
      lock <- Resource.eval(Mutex[F])
      // Acquire `hub` before `supervisor` so LIFO release cancels the refresh loop first and
      // then closes `hub`, delivering clean EOF to every `updates` subscriber.
      hub <- Resource.make(UpdateHub.create[F, A](DefaultMaxQueued))(_.close)
      supervisor <- Supervisor[F]
      cell = new Impl[F, A](
        name,
        cluster,
        state,
        inFlight,
        hub,
        CacheMetrics.bind(metrics, name, cluster),
        log,
        load,
        lock
      )
      // Sleep *after* the refresh, so a cell has data as soon as it can rather than one interval
      // later. Supervised, so the fiber dies with the resource; errors in auxiliary hooks never
      // kill the periodic loop.
      _ <- Resource.eval(
        supervisor.supervise(
          (cell.refresh.void.handleErrorWith(error =>
            log.traverse_(
              _.warn(error)(
                s"$name periodic refresh failed unexpectedly for cluster ${cluster.value}"
              ).attempt.void
            )
          ) >> Temporal[F].sleep(interval)).foreverM
        )
      )
    } yield cell

  /** A cell that never refreshes, for a value that is genuinely constant and for a test that needs a
    * `SnapshotCell` without a background loop.
    */
  def constant[F[_]: Temporal, A](value: A, at: Instant): SnapshotCell[F, A] =
    new SnapshotCell[F, A] {
      private val snapshot = Snapshot.online(value, at)

      def get: F[Snapshot[A]] = snapshot.pure[F]
      def refresh: F[Snapshot[A]] = snapshot.pure[F]
      def invalidate: F[Snapshot[A]] = snapshot.pure[F]
      override def clear(using Functor[F]): F[Unit] = Temporal[F].unit
      def updates: Stream[F, Snapshot[A]] = Stream.emit(snapshot)
    }

  /** Non-blocking bounded drop-oldest broadcast hub for `updates` subscribers.
    *
    * A slow or stalled subscriber must never back-pressure `runLoad`/`refresh`/`invalidate` and must never
    * retain unbounded historical snapshot graphs on the heap. Each subscriber holds at most `maxQueued`
    * snapshots; when full, `publish` drops the oldest unread snapshot and wakes any parked waiter. On
    * `close`, buffered snapshots drain cleanly and every subscriber terminates with EOF.
    */
  final private class UpdateHub[F[_]: Concurrent, A] private (
      maxQueued: Int,
      state: Ref[F, UpdateHub.HubState[F, A]]
  ) {

    def publish(snapshot: Snapshot[A]): F[Unit] =
      Concurrent[F].uncancelable { _ =>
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
                  if sub.buffer.size >= maxQueued then sub.buffer.drop(1) :+ snapshot
                  else sub.buffer :+ snapshot
                UpdateHub.Subscriber[F, A](nextBuffer, None)
              }.toMap
              (current.copy(subscribers = updatedSubs), toWake.result())
            }
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def close: F[Unit] =
      Concurrent[F].uncancelable { _ =>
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

    def subscribe: Stream[F, Snapshot[A]] =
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
            subscribers = current.subscribers.updated(id, UpdateHub.Subscriber(Vector.empty, None))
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

    private def nextChunk(id: Long): F[Option[Chunk[Snapshot[A]]]] =
      Concurrent[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { gate =>
          state
            .modify { current =>
              current.subscribers.get(id) match {
                case None => (current, Right(none[Chunk[Snapshot[A]]]))
                case Some(sub) if sub.buffer.nonEmpty =>
                  val chunk = Chunk.from(sub.buffer)
                  val nextSubs =
                    if current.closed then current.subscribers - id
                    else current.subscribers.updated(id, UpdateHub.Subscriber(Vector.empty, None))
                  (current.copy(subscribers = nextSubs), Right(Some(chunk)))
                case Some(_) if current.closed =>
                  (current.copy(subscribers = current.subscribers - id), Right(none[Chunk[Snapshot[A]]]))
                case Some(sub) =>
                  (
                    current
                      .copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = Some(gate)))),
                    Left(gate)
                  )
              }
            }
            .flatMap {
              case Right(result) => Concurrent[F].pure(result)
              case Left(waiting) =>
                poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
            }
        }
      }
  }

  private object UpdateHub {

    final private[UpdateHub] case class Subscriber[F[_], A](
        buffer: Vector[Snapshot[A]],
        waiter: Option[Deferred[F, Unit]]
    )

    final private[UpdateHub] case class HubState[F[_], A](
        nextId: Long,
        closed: Boolean,
        subscribers: Map[Long, Subscriber[F, A]]
    )

    def create[F[_]: Concurrent, A](maxQueued: Int): F[UpdateHub[F, A]] = {
      val bounded = math.max(1, maxQueued)
      Ref.of[F, HubState[F, A]](HubState(0L, closed = false, Map.empty)).map(new UpdateHub(bounded, _))
    }
  }

  private enum LoadCommit[A] {
    case Succeeded(updated: Snapshot[A], recoveredAfterSeconds: Option[Long])
    case Failed(updated: Snapshot[A], error: KuiError, wasAlreadyOffline: Boolean)
  }

  final private class Impl[F[_]: Temporal, A](
      name: String,
      cluster: ClusterId,
      state: Ref[F, Snapshot[A]],
      inFlight: Ref[F, Option[Deferred[F, Option[Snapshot[A]]]]],
      hub: UpdateHub[F, A],
      metrics: CacheMetrics.Bound[F],
      log: Option[Logger[F]],
      load: F[A],
      lock: Mutex[F]
  ) extends SnapshotCell[F, A] {

    def get: F[Snapshot[A]] =
      state.get.flatTap { snapshot =>
        if snapshot.value.isEmpty then metrics.miss
        else if snapshot.isStale then
          // A stale read is a hit *and* a stale read: it did serve data, and whether the data was
          // old is a separate question an operator asks separately.
          metrics.hit >> metrics.staleRead
        else metrics.hit
      }

    /** One refresh at a time, and everybody waiting gets the result of the refresh that was running when they
      * arrived.
      *
      * The `Deferred` is what makes "forced refresh" honest. Without it a second caller would receive the
      * value that was current *before* its own call, and the refresh button would appear to do nothing when
      * pressed twice.
      */
    def refresh: F[Snapshot[A]] =
      Temporal[F].uncancelable { poll =>
        Deferred[F, Option[Snapshot[A]]].flatMap { gate =>
          lock.lock
            .surround(
              inFlight
                .modify {
                  case Some(running) => (Some(running), Left(running))
                  case None => (Some(gate), Right(gate))
                }
            )
            .flatMap {
              // Somebody else is already loading: wait for *their* result. `poll` makes the wait
              // itself cancellable, so a caller that gives up does not pin its fiber.
              case Left(running) => poll(running.get).flatMap(_.fold(poll(refresh))(_.pure[F]))
              case Right(mine) =>
                poll(runLoad(mine))
                  .guaranteeCase { outcome =>
                    // The slot is released and the waiters are woken on every path, cancellation
                    // included. Without this, a cancelled refresh leaves every later caller blocked
                    // on a `Deferred` nobody will ever complete — a screen that never loads again,
                    // which is the exact failure this type exists to prevent.
                    lock.lock.surround {
                      inFlight.get.flatMap { current =>
                        if current.contains(mine) then
                          inFlight.set(None) >> (outcome match {
                            case Outcome.Succeeded(loaded) => loaded.flatMap(mine.complete).void
                            case Outcome.Errored(_) | Outcome.Canceled() =>
                              state.get.flatMap(snapshot => mine.complete(Some(snapshot))).void
                          })
                        else mine.complete(None).void
                      }
                    }
                  }
                  .flatMap(_ => mine.get.flatMap(_.fold(poll(refresh))(_.pure[F])))
            }
        }
      }

    override def clear(using Functor[F]): F[Unit] = clearState

    def invalidate: F[Snapshot[A]] =
      Temporal[F].uncancelable { poll =>
        clearState >> poll(refresh)
      }

    private def clearState: F[Unit] =
      Temporal[F].uncancelable { _ =>
        lock.lock.surround {
          inFlight.getAndSet(None).flatMap { old =>
            state.set(Snapshot.initializing[A]) >> old.traverse_(_.complete(None).void)
          }
        }
      }

    def updates: Stream[F, Snapshot[A]] = hub.subscribe

    private def runLoad(generation: Deferred[F, Option[Snapshot[A]]]): F[Option[Snapshot[A]]] =
      Temporal[F].uncancelable { poll =>
        poll(load.attempt).flatMap { result =>
          // Hold `lock` across the `inFlight` generation check, atomic `state` update, and
          // non-blocking `UpdateHub.publish` so `state`, `clearState`, and `updates` emissions
          // are strictly linearized. Logging and metrics run outside `lock` so slow or failing
          // hooks never block concurrent `invalidate` or `refresh` callers, and stay inside the
          // uncancelable post-commit region so cancellation after a state commit cannot drop them.
          val commit: F[Option[LoadCommit[A]]] = lock.lock.surround {
            inFlight.get.flatMap { current =>
              if !current.contains(generation) then none[LoadCommit[A]].pure[F]
              else
                result match {
                  case Right(value) => commitSuccess(value).map(_.some)
                  case Left(failure) => commitFailure(failure).map(_.some)
                }
            }
          }

          commit.flatMap {
            case None => none[Snapshot[A]].pure[F]
            case Some(LoadCommit.Succeeded(updated, recoveredAfterSeconds)) =>
              recoveredAfterSeconds
                .traverse_ { offlineSeconds =>
                  logged(
                    _.info(
                      s"$name for cluster ${cluster.value} recovered after ${offlineSeconds}s offline"
                    )
                  ).attempt.void
                }
                .as(updated.some)
            case Some(LoadCommit.Failed(updated, error, wasAlreadyOffline)) =>
              metrics.refreshFailed >>
                (if wasAlreadyOffline then Temporal[F].unit
                 else
                   logged(
                     _.warn(s"$name for cluster ${cluster.value} is offline: ${error.code.wire}")
                   ).attempt.void
                )
                  .as(updated.some)
          }
        }
      }

    private def commitSuccess(value: A): F[LoadCommit[A]] =
      for {
        now <- nowInstant
        // One atomic write, so a reader sees the old snapshot or the new one and never a
        // half-updated pair of value and timestamp.
        updated = Snapshot.online(value, now)
        previous <- state.getAndSet(updated)
        // Publish while still holding `lock` so `state`, `clearState`, and `updates` are
        // strictly linearized; `UpdateHub.publish` is non-blocking and cannot stall on slow
        // subscribers.
        _ <- hub.publish(updated).attempt.void
        recoveredAfter = previous.status match {
          case SnapshotStatus.Offline(_, since) =>
            Some(java.time.Duration.between(since, now).toSeconds)
          // Nothing at all on a success after a success. A per-cluster INFO line every thirty
          // seconds is a log file nobody can read. Slow to complain, quick to say it is better.
          case SnapshotStatus.Online | SnapshotStatus.Initializing => None
        }
      } yield LoadCommit.Succeeded(updated, recoveredAfter)

    private def commitFailure(failure: Throwable): F[LoadCommit[A]] = {
      val error = asKuiError(failure)

      for {
        now <- nowInstant
        commit <- state.modify { previous =>
          val since = previous.status match {
            // Sticky: the question about a greyed-out row is "how long has this been down", and a
            // `since` that resets on every retry answers "thirty seconds" for ever.
            case SnapshotStatus.Offline(_, first) => first
            case SnapshotStatus.Online | SnapshotStatus.Initializing => now
          }

          // The value and its `scrapedAt` are carried over untouched. Advancing the timestamp on a
          // failed refresh would have the UI say "as of just now" about data that did not change.
          val updated = previous.copy(status = SnapshotStatus.Offline(error, since))

          (updated, LoadCommit.Failed(updated, error, previous.status.isOffline))
        }
      } yield commit
    }

    private def nowInstant: F[Instant] =
      Temporal[F].realTime.map(elapsed => Instant.ofEpochMilli(elapsed.toMillis))

    private def asKuiError(failure: Throwable): KuiError = failure match {
      case SnapshotLoadFailure(error) => error
      case _ => InfrastructureError.Upstream("snapshot", 502)
    }

    private def logged(write: Logger[F] => F[Unit]): F[Unit] =
      log.fold(Temporal[F].unit)(write)
  }
}
