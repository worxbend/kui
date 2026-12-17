package kui.config.store

import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

import cats.effect.syntax.all.*
import cats.effect.{Async, Deferred, Ref}
import cats.syntax.all.*

/** Parks a writer until the tail follower has applied a given offset.
  *
  * The store's whole write contract is "produce the record, then wait until it comes back around the log".
  * That is what makes a successful write mean the writer has read its own record from the log rather than
  * hopefully mutated a local map — and it needs one small piece of machinery, which is this.
  *
  * It lives in its own file so that the timing rule is specified rather than hoped for: every case below is
  * tested with `TestControl` and no broker, including the one that would otherwise show up as an intermittent
  * timeout in production once a month.
  */
final class WriteWaiter[F[_]: Async] private (state: Ref[F, WriteWaiter.State[F]]) {

  /** Completes once the follower has applied `offset` or later.
    *
    * The already-past case is checked under the same `modify` that registers the waiter, so the follower
    * cannot advance in the window between the two and leave a writer parked for a record that has already
    * gone by.
    */
  def await(offset: Long, timeout: FiniteDuration): F[Either[StoreError, Unit]] =
    Async[F].uncancelable { poll =>
      Deferred[F, Either[StoreError, Unit]].flatMap { gate =>
        state
          .modify { current =>
            current.failure match {
              case Some(reason) => (current, Left(Left(reason)))
              case None if current.applied >= offset => (current, Left(Right(())))
              case None =>
                val key = (offset, current.nextId)
                (
                  current.copy(
                    nextId = current.nextId + 1L,
                    waiting = current.waiting.updated(key, gate)
                  ),
                  Right(key)
                )
            }
          }
          .flatMap {
            case Left(immediate) => Async[F].pure(immediate)
            case Right(key) =>
              // Normal completion via `advance` or `fail` has already removed `key`, so only timeout and
              // cancellation clean up the map — eliminating redundant CAS churn on every normal write.
              poll(
                gate.get.timeoutTo(
                  timeout,
                  state.update(_.remove(key)).as(Left(StoreError.WriteTimeout(offset, timeout.toMillis)))
                )
              ).onCancel(state.update(_.remove(key)))
          }
      }
    }

  /** Called by the tail follower for every applied record, in order.
    *
    * Monotonic and idempotent: a repeated or out-of-order offset never moves the mark backwards and never
    * resurrects a waiter that has already been completed.
    */
  def advance(offset: Long): F[Unit] =
    Async[F].uncancelable { _ =>
      state
        .modify { current =>
          val reached = math.max(current.applied, offset)
          if current.waiting.isEmpty || current.waiting.firstKey._1 > reached then
            if reached == current.applied then (current, Nil)
            else (current.copy(applied = reached), Nil)
          else if reached == Long.MaxValue then
            (current.copy(applied = reached, waiting = TreeMap.empty), current.waiting.values.toList)
          else {
            val ready = current.waiting.rangeTo((reached, Long.MaxValue))
            val still = current.waiting.rangeFrom((reached + 1L, Long.MinValue))
            (current.copy(applied = reached, waiting = still), ready.values.toList)
          }
        }
        .flatMap {
          case Nil => Async[F].unit
          case gates => gates.traverse_(_.complete(Right(())).void)
        }
    }

  /** Called when the follower dies, so writers fail fast instead of waiting out their timeout.
    *
    * The failure is sticky: a writer arriving after the follower is gone is told immediately rather than
    * parked against a log nobody is reading any more.
    */
  def fail(reason: StoreError): F[Unit] =
    Async[F].uncancelable { _ =>
      state
        .modify { current =>
          (current.copy(failure = Some(reason), waiting = TreeMap.empty), current.waiting.values.toList)
        }
        .flatMap {
          case Nil => Async[F].unit
          case gates => gates.traverse_(_.complete(Left(reason)).void)
        }
    }

  /** Clears a sticky failure once the tail follower has reconnected to the broker. */
  def recover: F[Unit] = state.update(_.copy(failure = None))

  /** How many writers are parked. For tests and for the health surface, never for a decision. */
  def pending: F[Int] = state.get.map(_.waiting.size)
}

object WriteWaiter {

  final private[store] case class State[F[_]](
      applied: Long,
      nextId: Long,
      waiting: TreeMap[(Long, Long), Deferred[F, Either[StoreError, Unit]]],
      failure: Option[StoreError]
  ) {
    def remove(key: (Long, Long)): State[F] =
      if waiting.contains(key) then copy(waiting = waiting - key) else this
  }

  def create[F[_]: Async]: F[WriteWaiter[F]] =
    Ref.of[F, State[F]](State(-1L, 0L, TreeMap.empty, None)).map(new WriteWaiter(_))
}
