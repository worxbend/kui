package kui.config.store

import cats.effect.syntax.all.*
import cats.effect.{Async, Deferred, Ref}
import cats.syntax.all.*
import fs2.{Chunk, Stream}

/** Non-blocking bounded broadcast hub for `StoreChange` subscribers.
  *
  * A slow subscriber must never back-pressure the tail follower (which applies state and advances
  * `WriteWaiter`). Each subscriber holds a bounded `Vector` of at most `maxQueued` changes; when full,
  * `publish` drops the oldest entry and increments `missed`. On its next pull the subscriber receives
  * `StoreChange.Desynchronized(missed)` followed by the retained tail, and on `close` every subscriber drains
  * cleanly to EOF.
  */
final private[store] class StoreChangeHub[F[_]: Async] private (
    maxQueued: Int,
    state: Ref[F, StoreChangeHub.HubState[F]]
) {

  def publish(change: StoreChange): F[Unit] =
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
              if sub.buffer.size >= maxQueued then
                StoreChangeHub.Subscriber[F](sub.buffer.drop(1) :+ change, sub.missed + 1L, None)
              else StoreChangeHub.Subscriber[F](sub.buffer :+ change, sub.missed, None)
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
              case (id, sub) if sub.buffer.nonEmpty || sub.missed > 0L =>
                id -> sub.copy(waiter = none[Deferred[F, Unit]])
            }
            (current.copy(closed = true, subscribers = remaining), waiters)
          }
        }
        .flatMap(_.traverse_(_.complete(()).void))
    }

  def subscribe: Stream[F, StoreChange] =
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
          subscribers = current.subscribers.updated(id, StoreChangeHub.Subscriber(Vector.empty, 0L, None))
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

  private def nextChunk(id: Long): F[Option[Chunk[StoreChange]]] =
    Async[F].uncancelable { poll =>
      Deferred[F, Unit].flatMap { gate =>
        state
          .modify { current =>
            current.subscribers.get(id) match {
              case None => (current, Right(none[Chunk[StoreChange]]))
              case Some(sub) if sub.missed > 0L || sub.buffer.nonEmpty =>
                val chunk =
                  if sub.missed > 0L then Chunk.from(StoreChange.Desynchronized(sub.missed) +: sub.buffer)
                  else Chunk.from(sub.buffer)
                val nextSubs =
                  if current.closed then current.subscribers - id
                  else current.subscribers.updated(id, StoreChangeHub.Subscriber(Vector.empty, 0L, None))
                (current.copy(subscribers = nextSubs), Right(Some(chunk)))
              case Some(_) if current.closed =>
                (current.copy(subscribers = current.subscribers - id), Right(none[Chunk[StoreChange]]))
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

private[store] object StoreChangeHub {

  final private[StoreChangeHub] case class Subscriber[F[_]](
      buffer: Vector[StoreChange],
      missed: Long,
      waiter: Option[Deferred[F, Unit]]
  )

  final private[StoreChangeHub] case class HubState[F[_]](
      nextId: Long,
      closed: Boolean,
      subscribers: Map[Long, Subscriber[F]]
  )

  def create[F[_]: Async](maxQueued: Int): F[StoreChangeHub[F]] = {
    val bounded = math.max(1, maxQueued)
    Ref.of[F, HubState[F]](HubState(0L, closed = false, Map.empty)).map(new StoreChangeHub(bounded, _))
  }
}
