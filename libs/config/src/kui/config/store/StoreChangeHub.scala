package kui.config.store

import scala.collection.immutable.Queue

import cats.effect.syntax.all.*
import cats.effect.{Async, Deferred, Ref}
import cats.syntax.all.*
import fs2.{Chunk, Stream}

/** Non-blocking bounded broadcast hub for `StoreChange` subscribers.
  *
  * A slow subscriber must never back-pressure the tail follower (which applies state and advances
  * `WriteWaiter`). Each subscriber holds a bounded `Queue` of at most `maxQueued` changes; when full,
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
              if sub.bufferedCount >= maxQueued then
                StoreChangeHub.Subscriber[F](
                  sub.buffer.tail.enqueue(change),
                  sub.bufferedCount,
                  sub.missed + 1L,
                  None
                )
              else
                StoreChangeHub.Subscriber[F](
                  sub.buffer.enqueue(change),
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
    Async[F].uncancelable { _ =>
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
          subscribers = current.subscribers.updated(id, StoreChangeHub.Subscriber.empty[F])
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
      current: StoreChangeHub.HubState[F],
      id: Long
  ): (StoreChangeHub.HubState[F], StoreChangeHub.Drain) =
    current.subscribers.get(id) match {
      case None => (current, StoreChangeHub.Drain.Closed)
      case Some(sub) if sub.missed > 0L || sub.bufferedCount > 0 =>
        val nextSubs =
          if current.closed then current.subscribers - id
          else current.subscribers.updated(id, StoreChangeHub.Subscriber.empty[F])
        (current.copy(subscribers = nextSubs), StoreChangeHub.Drain.Ready(sub.missed, sub.buffer))
      case Some(_) if current.closed =>
        (current.copy(subscribers = current.subscribers - id), StoreChangeHub.Drain.Closed)
      case Some(_) => (current, StoreChangeHub.Drain.Empty)
    }

  private def park(
      current: StoreChangeHub.HubState[F],
      id: Long,
      gate: Deferred[F, Unit]
  ): (StoreChangeHub.HubState[F], Either[Deferred[F, Unit], Option[(Long, Queue[StoreChange])]]) =
    drain(current, id) match {
      case (next, StoreChangeHub.Drain.Closed) => (next, Right(None))
      case (next, StoreChangeHub.Drain.Ready(missed, buffer)) => (next, Right(Some((missed, buffer))))
      case (_, StoreChangeHub.Drain.Empty) =>
        val updatedSubs = current.subscribers.updatedWith(id)(_.map(_.copy(waiter = Some(gate))))
        (current.copy(subscribers = updatedSubs), Left(gate))
    }

  private def buildChunk(missed: Long, buffer: Queue[StoreChange]): Chunk[StoreChange] =
    if missed > 0L then Chunk.singleton(StoreChange.Desynchronized(missed)) ++ Chunk.from(buffer)
    else Chunk.from(buffer)

  private def nextChunk(id: Long): F[Option[Chunk[StoreChange]]] =
    Async[F].uncancelable { poll =>
      state
        .modify(drain(_, id))
        .flatMap {
          case StoreChangeHub.Drain.Closed => Async[F].pure(none[Chunk[StoreChange]])
          case StoreChangeHub.Drain.Ready(missed, buffer) =>
            Async[F].pure(Some(buildChunk(missed, buffer)))
          case StoreChangeHub.Drain.Empty =>
            Deferred[F, Unit].flatMap { gate =>
              state
                .modify(park(_, id, gate))
                .flatMap {
                  case Right(None) => Async[F].pure(none[Chunk[StoreChange]])
                  case Right(Some((missed, buffer))) =>
                    Async[F].pure(Some(buildChunk(missed, buffer)))
                  case Left(waiting) =>
                    poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
                }
            }
        }
    }
}

private[store] object StoreChangeHub {

  final private[StoreChangeHub] case class Subscriber[F[_]](
      buffer: Queue[StoreChange],
      bufferedCount: Int,
      missed: Long,
      waiter: Option[Deferred[F, Unit]]
  )

  private[StoreChangeHub] object Subscriber {
    def empty[F[_]]: Subscriber[F] = Subscriber(Queue.empty, 0, 0L, None)
  }

  private[StoreChangeHub] enum Drain {
    case Closed
    case Ready(missed: Long, buffer: Queue[StoreChange])
    case Empty
  }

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
