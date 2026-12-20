package kui.cache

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
              if sub.buffer.size >= maxQueued then {
                val nextMissed = if onOverflow.isDefined then sub.missed + 1L else 0L
                DropOldestHub.Subscriber[F, A](sub.buffer.drop(1) :+ value, nextMissed, None)
              } else DropOldestHub.Subscriber[F, A](sub.buffer :+ value, sub.missed, None)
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
              case (id, sub) if sub.buffer.nonEmpty || sub.missed > 0L =>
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
          subscribers = current.subscribers.updated(id, DropOldestHub.Subscriber(Vector.empty, 0L, None))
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

  private def nextChunk(id: Long): F[Option[Chunk[A]]] =
    Concurrent[F].uncancelable { poll =>
      Deferred[F, Unit].flatMap { gate =>
        state
          .modify { current =>
            current.subscribers.get(id) match {
              case None => (current, Right(none[(Long, Vector[A])]))
              case Some(sub) if sub.missed > 0L || sub.buffer.nonEmpty =>
                val nextSubs =
                  if current.closed then current.subscribers - id
                  else current.subscribers.updated(id, DropOldestHub.Subscriber(Vector.empty, 0L, None))
                (current.copy(subscribers = nextSubs), Right(Some((sub.missed, sub.buffer))))
              case Some(_) if current.closed =>
                (current.copy(subscribers = current.subscribers - id), Right(none[(Long, Vector[A])]))
              case Some(sub) =>
                (
                  current
                    .copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = Some(gate)))),
                  Left(gate)
                )
            }
          }
          .flatMap {
            case Right(None) => Concurrent[F].pure(none[Chunk[A]])
            case Right(Some((missed, buffer))) =>
              val chunk = onOverflow match {
                case Some(makeOverflow) if missed > 0L => Chunk.from(makeOverflow(missed) +: buffer)
                case _ => Chunk.from(buffer)
              }
              Concurrent[F].pure(Some(chunk))
            case Left(waiting) =>
              poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
          }
      }
    }
}

object DropOldestHub {

  final private[DropOldestHub] case class Subscriber[F[_], A](
      buffer: Vector[A],
      missed: Long,
      waiter: Option[Deferred[F, Unit]]
  )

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
