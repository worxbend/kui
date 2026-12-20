package kui.alerts.infrastructure

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Deferred, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import cats.{Functor, Monad}
import fs2.{Chunk, Stream}

import kui.alerts.application.{AlertFeed, AlertStore}
import kui.alerts.domain.*
import kui.cache.{BoundedCache, CacheMetrics}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, KuiError}
import kui.security.Principal
import kui.security.audit.AuditPrincipal

/** The event store, in this process's memory.
  *
  * ==Two bounds, and neither of them is optional==
  *
  * A feed with no upper bound is a slow leak with a calendar. `retention` is the operator's —
  * `kui.alerts.retention`, seven days by default, refused below an hour and above ninety days by the loader —
  * and [[InMemoryAlertStore.MaxEventsPerCluster]] is this implementation's own floor under it, because
  * retention is a promise about *time* and a cluster that opens and clears a thousand events an hour would
  * hold a million of them inside a week. Both are applied on every pass; the ceiling wins when they disagree,
  * and the events it drops are the oldest.
  *
  * ==Fallback semantics==
  *
  * This adapter is selected only when no Kafka metadata store is configured. A restart then loses the open
  * events and read markers, and the next pass re-opens whatever is still true with a fresh `openedAt`. The
  * composition root logs that degradation at startup; a configured store selects [[DurableAlertStore]].
  *
  * ==The read markers are a bounded cache and not a map==
  *
  * One entry per principal per cluster, and the number of principals is not something this process controls.
  * `libs/cache`'s `BoundedCache` is the bound, with no TTL: a marker that expired would make a bell somebody
  * cleared last week light up again, which is worse than forgetting the least recently used one.
  */
final class InMemoryAlertStore[F[_]: Async] private (
    state: Ref[F, Map[ClusterId, AlertProjection]],
    markers: BoundedCache[F, String, Instant],
    updates: InMemoryAlertStore.ChangeHub[F],
    retention: FiniteDuration
) extends AlertStore[F] {

  import InMemoryAlertStore.*

  def feed(
      cluster: ClusterId,
      principal: Principal,
      limit: Int,
      markRead: Option[Instant]
  ): F[AlertFeed] = {
    val key = markerKey(cluster, principal)

    for {
      held <- state.get.map(_.getOrElse(cluster, AlertProjection.empty))
      marker <- markers.get(key)
      _ <- markRead.traverse_(at => markers.put(key, at))
      // `markRead` is a state-changing read whose response becomes the browser's new source of truth. It
      // must describe the state after the write; returning the previous count leaves the bell lit until an
      // unrelated later fetch even though the marker has already moved.
      effectiveMarker = markRead.orElse(marker)
    } yield held.toFeed(limit, effectiveMarker)
  }

  override def openCountResult(
      cluster: ClusterId
  )(using functor: Functor[F]): F[Either[KuiError, Int]] = {
    val _ = functor
    state.get.map(clusters => Right(clusters.get(cluster).fold(0)(_.openCount)))
  }

  def acknowledge(
      cluster: ClusterId,
      event: AlertEventId,
      at: Instant,
      by: String
  ): F[Either[KuiError, AlertEvent]] =
    Async[F].uncancelable { _ =>
      state
        .modify { clusters =>
          val held = clusters.getOrElse(cluster, AlertProjection.empty)
          held.acknowledge(event, at, by) match {
            case Left(error) => (clusters, error.asLeft[AlertEvent])
            case Right((next, closed)) => (clusters.updated(cluster, next), closed.asRight[KuiError])
          }
        }
        .flatTap(_.traverse_(_ => updates.publish(cluster)))
    }

  def record(cluster: ClusterId, evaluation: Evaluation, at: Instant): F[Unit] = {
    val hasChanges =
      evaluation.opened.nonEmpty || evaluation.resolved.nonEmpty || evaluation.refreshed.nonEmpty

    Async[F].uncancelable { _ =>
      state
        .modify { clusters =>
          val held = clusters.getOrElse(cluster, AlertProjection.empty)
          held.applyEvaluation(evaluation, at, retention) match {
            case None => (clusters, false)
            case Some(next) => (clusters.updated(cluster, next), hasChanges)
          }
        }
        .flatTap(publish => updates.publish(cluster).whenA(publish))
        .void
    }
  }

  def ruleState(cluster: ClusterId): F[AlertRuleState] =
    state.get.map(_.get(cluster).fold(AlertRuleState.empty)(_.ruleState))

  override def evaluationSnapshot(cluster: ClusterId)(using
      monad: Monad[F]
  ): F[(List[AlertEvent], AlertRuleState)] = {
    val _ = monad
    state.get.map { clusters =>
      val held = clusters.getOrElse(cluster, AlertProjection.empty)
      (held.events.toList, held.ruleState)
    }
  }

  def changes: Stream[F, ClusterId] = updates.subscribe
}

object InMemoryAlertStore {

  /** The most events one cluster's feed holds, whatever the retention says.
    *
    * Five hundred. The feed's own reading is an open count and this week's rows, and a cluster with five
    * hundred events inside its retention window has a problem no list will help with. It is a floor under a
    * memory bound rather than a product decision, which is why it is not configurable: an operator raising it
    * would be choosing how much of this process's heap the alerts feed may take, with no screen telling them
    * what they had chosen.
    */
  val MaxEventsPerCluster: Int = AlertProjection.MaxEventsPerCluster

  /** How many read markers this process remembers, across every cluster.
    *
    * Two thousand: a marker is an instant and a short key, so two thousand of them are tens of kilobytes, and
    * a deployment with more than two thousand distinct principals watching alert feeds is one where the least
    * recently used marker being forgotten is the smallest of anybody's problems.
    */
  val MaxReadMarkers: Long = 2000L

  /** The cache's `cache` metric attribute. One short stable string per *kind* of cache. */
  val MarkerCacheName: String = "alerts.readMarkers"

  /** The cluster label the marker cache's metrics carry.
    *
    * The cache is keyed by principal *and* cluster and holds every cluster's markers, so there is no single
    * real cluster to name. `CacheMetrics` wants one, and a made-up slug that says what it is beats picking an
    * arbitrary configured cluster and mislabelling every other cluster's hits as belonging to it — the
    * consumer service's assignment cache makes the same choice for the same reason.
    */
  val MarkerCacheScope: ClusterId = ClusterId.unsafe("all-clusters")

  /** Maximum pending change notifications retained per subscriber before dropping the oldest. */
  val MaxQueuedChanges: Int = 256

  def resource[F[_]: Async](
      retention: FiniteDuration,
      metrics: CacheMetrics[F]
  ): Resource[F, InMemoryAlertStore[F]] =
    for {
      state <- Resource.eval(Ref.of[F, Map[ClusterId, AlertProjection]](Map.empty))
      markers <- BoundedCache.make[F, String, Instant](
        MarkerCacheName,
        MarkerCacheScope,
        MaxReadMarkers,
        // No TTL. A marker that expired would relight a bell somebody cleared last week.
        None,
        metrics
      )
      updates <- Resource.make(ChangeHub.create[F](MaxQueuedChanges))(_.close)
    } yield new InMemoryAlertStore[F](state, markers, updates, retention)

  /** Non-blocking bounded drop-oldest broadcast hub for alert change notifications.
    *
    * A slow or stalled SSE subscriber must never back-pressure `record` or `acknowledge` or grow an unbounded
    * queue in memory. Releasing the store closes the hub so active subscribers drain cleanly to EOF.
    */
  final private class ChangeHub[F[_]: Async] private (
      maxQueued: Int,
      state: Ref[F, ChangeHub.HubState[F]]
  ) {

    def publish(cluster: ClusterId): F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed || current.subscribers.isEmpty then (current, Nil)
            else {
              val toWake = List.newBuilder[Deferred[F, Unit]]
              val updatedSubs = current.subscribers.view.mapValues { sub =>
                sub.waiter.foreach(toWake += _)
                val nextBuffer =
                  if sub.buffer.size >= maxQueued then sub.buffer.drop(1) :+ cluster
                  else sub.buffer :+ cluster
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

    def subscribe: Stream[F, ClusterId] =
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

    private def nextChunk(id: Long): F[Option[Chunk[ClusterId]]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { gate =>
          state
            .modify { current =>
              current.subscribers.get(id) match {
                case None => (current, Right(none[Chunk[ClusterId]]))
                case Some(sub) if sub.buffer.nonEmpty =>
                  val chunk = Chunk.from(sub.buffer)
                  val nextSubs =
                    if current.closed then current.subscribers - id
                    else current.subscribers.updated(id, ChangeHub.Subscriber(Vector.empty, None))
                  (current.copy(subscribers = nextSubs), Right(Some(chunk)))
                case Some(_) if current.closed =>
                  (current.copy(subscribers = current.subscribers - id), Right(none[Chunk[ClusterId]]))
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
        buffer: Vector[ClusterId],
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

  /** One principal's marker for one cluster.
    *
    * The principal is rendered the way the audit trail renders one, so that "who cleared the bell" and "who
    * acknowledged the event" are one string, and the kind is part of the key because an anonymous caller and
    * a signed-in account that happens to be called `anonymous` are not the same reader.
    */
  private[infrastructure] def markerKey(cluster: ClusterId, principal: Principal): String =
    s"${cluster.value} ${AuditPrincipal.kindOf(principal)} ${AuditPrincipal.render(principal)}"

  /** Two refusals, one code, and the reason they share it.
    *
    * `ErrorCode` has no `KUI-ALERT-NOT-FOUND` and house rule 3 forbids adding one, so an id naming no event
    * answers the same 409 as an event that is already closed. That is not a workaround: from the caller's
    * side the two are one fact — *the event you are looking at is not open* — and an acknowledgement is a
    * button on a row drawn from a feed the caller has already read. The messages tell them apart, and neither
    * says whether an id ever existed.
    */
  private[infrastructure] def notOpen(event: AlertEventId): KuiError =
    ApplicationError.Conflict(
      s"no open alert event '${event.value}' on this cluster; it may have resolved and aged out of the " +
        "feed's retention window, or the feed may have been re-read since"
    )

  private[infrastructure] def alreadyClosed(event: AlertEventId): KuiError =
    ApplicationError.Conflict(
      s"alert event '${event.value}' is already closed, so there is nothing to acknowledge"
    )
}
