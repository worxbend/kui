package kui.cache

import scala.collection.immutable.Queue

import cats.effect.syntax.all.*
import cats.effect.{Concurrent, Deferred, Ref, Resource}
import cats.syntax.all.*
import fs2.{Chunk, Stream}

/** Non-blocking bounded drop-oldest broadcast hub for fan-out streams.
  *
  * A slow or stalled subscriber must never back-pressure publishers or retain unbounded history on the heap.
  * Each subscriber holds at most `maxQueued` unread elements; when full, `publish` drops the oldest unread
  * element, wakes any parked waiter, and — when `onOverflow` is supplied — counts the drop so the
  * subscriber's next pull begins with `onOverflow(missed)` followed by the retained tail. On `close`,
  * buffered elements (and any pending overflow marker) drain cleanly and every subscriber terminates with
  * EOF.
  */
final class DropOldestHub[F[_]: Concurrent, A] private (
    maxQueued: Int,
    onOverflow: Option[Long => A],
    state: Ref[F, DropOldestHub.HubState[F, A]]
) {

  def publish(value: A): F[Unit] =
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
              if sub.bufferedCount >= maxQueued then {
                val nextMissed = if onOverflow.isDefined then sub.missed + 1L else 0L
                DropOldestHub.Subscriber[F, A](
                  sub.buffer.tail.enqueue(value),
                  sub.bufferedCount,
                  nextMissed,
                  None
                )
              } else
                DropOldestHub.Subscriber[F, A](
                  sub.buffer.enqueue(value),
                  sub.bufferedCount + 1,
                  sub.missed,
                  None
                )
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
              case (id, sub) if sub.bufferedCount > 0 || sub.missed > 0L =>
                id -> sub.copy(waiter = none[Deferred[F, Unit]])
            }
            (current.copy(closed = true, subscribers = remaining), waiters)
          }
        }
        .flatMap(_.traverse_(_.complete(()).void))
    }

  def subscribe: Stream[F, A] =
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
          subscribers = current.subscribers.updated(id, DropOldestHub.Subscriber.empty[F, A])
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

  private def drain(
      current: DropOldestHub.HubState[F, A],
      id: Long
  ): (DropOldestHub.HubState[F, A], DropOldestHub.Drain[A]) =
    current.subscribers.get(id) match {
      case None => (current, DropOldestHub.Drain.Closed)
      case Some(sub) if sub.missed > 0L || sub.bufferedCount > 0 =>
        val nextSubs =
          if current.closed then current.subscribers - id
          else current.subscribers.updated(id, DropOldestHub.Subscriber.empty[F, A])
        (current.copy(subscribers = nextSubs), DropOldestHub.Drain.Ready(sub.missed, sub.buffer))
      case Some(_) if current.closed =>
        (current.copy(subscribers = current.subscribers - id), DropOldestHub.Drain.Closed)
      case Some(_) => (current, DropOldestHub.Drain.Empty)
    }

  private def park(
      current: DropOldestHub.HubState[F, A],
      id: Long,
      gate: Deferred[F, Unit]
  ): (DropOldestHub.HubState[F, A], Either[Deferred[F, Unit], Option[(Long, Queue[A])]]) =
    drain(current, id) match {
      case (next, DropOldestHub.Drain.Closed) => (next, Right(None))
      case (next, DropOldestHub.Drain.Ready(missed, buffer)) => (next, Right(Some((missed, buffer))))
      case (_, DropOldestHub.Drain.Empty) =>
        val updatedSubs = current.subscribers.updatedWith(id)(_.map(_.copy(waiter = Some(gate))))
        (current.copy(subscribers = updatedSubs), Left(gate))
    }

  private def buildChunk(missed: Long, buffer: Queue[A]): Chunk[A] =
    onOverflow match {
      case Some(makeOverflow) if missed > 0L =>
        Chunk.singleton(makeOverflow(missed)) ++ Chunk.from(buffer)
      case _ => Chunk.from(buffer)
    }

  private def nextChunk(id: Long): F[Option[Chunk[A]]] =
    Concurrent[F].uncancelable { poll =>
      state
        .modify(drain(_, id))
        .flatMap {
          case DropOldestHub.Drain.Closed => Concurrent[F].pure(none[Chunk[A]])
          case DropOldestHub.Drain.Ready(missed, buffer) =>
            Concurrent[F].pure(Some(buildChunk(missed, buffer)))
          case DropOldestHub.Drain.Empty =>
            Deferred[F, Unit].flatMap { gate =>
              state
                .modify(park(_, id, gate))
                .flatMap {
                  case Right(None) => Concurrent[F].pure(none[Chunk[A]])
                  case Right(Some((missed, buffer))) =>
                    Concurrent[F].pure(Some(buildChunk(missed, buffer)))
                  case Left(waiting) =>
                    poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
                }
            }
        }
    }
}

object DropOldestHub {

  final private[DropOldestHub] case class Subscriber[F[_], A](
      buffer: Queue[A],
      bufferedCount: Int,
      missed: Long,
      waiter: Option[Deferred[F, Unit]]
  )

  private[DropOldestHub] object Subscriber {
    def empty[F[_], A]: Subscriber[F, A] = Subscriber(Queue.empty, 0, 0L, None)
  }

  private[DropOldestHub] enum Drain[+A] {
    case Closed
    case Ready(missed: Long, buffer: Queue[A])
    case Empty
  }

  final private[DropOldestHub] case class HubState[F[_], A](
      nextId: Long,
      closed: Boolean,
      subscribers: Map[Long, Subscriber[F, A]]
  )

  def create[F[_]: Concurrent, A](
      maxQueued: Int,
      onOverflow: Option[Long => A] = None
  ): F[DropOldestHub[F, A]] = {
    val bounded = math.max(1, maxQueued)
    Ref
      .of[F, HubState[F, A]](HubState(0L, closed = false, Map.empty))
      .map(new DropOldestHub(bounded, onOverflow, _))
  }

  def resource[F[_]: Concurrent, A](
      maxQueued: Int,
      onOverflow: Option[Long => A] = None
  ): Resource[F, DropOldestHub[F, A]] =
    Resource.make(create[F, A](maxQueued, onOverflow))(_.close)
}
