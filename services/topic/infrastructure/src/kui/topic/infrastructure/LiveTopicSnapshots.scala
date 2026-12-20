package kui.topic.infrastructure

import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Clock, Concurrent, Outcome, Ref, Resource, Temporal}
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{CacheMetrics, SnapshotCell, SnapshotLoadFailure}
import kui.kernel.ClusterId
import kui.kernel.error.InfrastructureError
import kui.topic.application.TopicSnapshots
import kui.topic.domain.{TopicAdmin, TopicError, TopicSnapshot}

/** One `SnapshotCell` per configured cluster, each scraping in the background.
  *
  * ==Why the cells are built up front rather than on demand==
  *
  * `TopicSnapshots.of` returns an effect, so a registry that created a cell on first ask would be legal. It
  * would also mean the first person to open the topics screen after a restart waits for a full scrape, and
  * that a cell created inside a request would outlive the request that made it with nothing owning its fiber.
  * Building them all inside the composition root's `Resource` puts every background fiber under one lifetime
  * that ends when the process does, and means the first screen is served from a scrape that already happened
  * — which is the whole promise `SnapshotCell` exists to make.
  *
  * The cost is that a KUI configured with a cluster nobody looks at still scrapes it. That is deliberate: the
  * capability report has to say whether each cluster is reachable *before* anyone asks, or the sidebar cannot
  * grey out the one that is down.
  *
  * ==What `of` returning `None` means==
  *
  * The cluster is not configured. It is a 404 at the edge and never an empty list — an empty topic list reads
  * as "this cluster has no topics", which is a different and much more alarming statement than "KUI has never
  * heard of this cluster".
  */
object LiveTopicSnapshots {

  /** The `cache` metric attribute and the log context for these cells. One short stable string per *kind* of
    * snapshot, never a per-cluster value: the cluster is already its own attribute, and a metric label whose
    * cardinality grows with the number of clusters is how a metrics backend runs out of memory.
    */
  val Name: String = "topic.list"

  /** Upper bound for how long `onTimeout` recovery work may run inside `scrapeWithTimeoutHook` so a stuck
    * invalidation or logger cannot stall a scrape loop or shutdown teardown beyond `DrainTimeout`.
    */
  private[infrastructure] val MaxTimeoutHookBudget: FiniteDuration = 5.seconds

  private[infrastructure] enum RefreshState {
    case Idle
    case Running
    case Pending
  }

  def resource[F[_]: Temporal](
      clusters: List[ClusterId],
      admin: TopicAdmin[F],
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration] = None
  ): Resource[F, TopicSnapshots[F]] =
    resourceWithTimeoutHook[F](
      clusters,
      admin,
      interval,
      metrics,
      logger,
      scrapeTimeout,
      onScrapeTimeout = _ => Temporal[F].unit
    )

  /** Like [[resource]], but invokes `onScrapeTimeout` when a scrape exceeds `scrapeTimeout`, after cancelling
    * the hung scrape and before surfacing `SnapshotLoadFailure(Timeout)`.
    *
    * Because `scrapeTimeout` can fire before Kafka's `default.api.timeout.ms`, fiber cancellation bypasses
    * `AdminClientPool.run`'s `.onError` invalidation path. Callers wire `pool.invalidate` here so a wedged
    * `AdminClient` is torn down and replaced before the next scrape cycle.
    */
  def resourceWithTimeoutHook[F[_]: Temporal](
      clusters: List[ClusterId],
      admin: TopicAdmin[F],
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration],
      onScrapeTimeout: ClusterId => F[Unit]
  ): Resource[F, TopicSnapshots[F]] =
    for {
      cells <- allocateCellsConcurrently(clusters.toVector)(cluster =>
        // One previous-scrape reference per cluster, created with the cell and released with it. It is what
        // the produce rate is differenced against, and it is a `Ref` beside the cell rather than a read of
        // the cell itself because the load runs *inside* the cell's own construction: at the moment the
        // scrape needs the previous value there is no cell to ask. Exactly one pass is kept, which is all a
        // difference needs — the consumer service holds its previous `GroupSnapshot` the same way and for
        // the same reason.
        Resource
          .eval(Ref.of[F, Option[TopicSnapshot]](None))
          .flatMap { previous =>
            val onTimeout: F[Unit] = {
              val logWarn = scrapeTimeout.fold(Temporal[F].unit)(budget =>
                logger
                  .warn(
                    Map(
                      "cache" -> Name,
                      "cluster.id" -> cluster.value,
                      "timeout.ms" -> budget.toMillis.toString
                    )
                  )(
                    s"topic scrape for cluster '${cluster.value}' exceeded ${budget.toMillis}ms; " +
                      "running timeout recovery hook"
                  )
                  .handleError(_ => ())
              )
              val runHook = onScrapeTimeout(cluster).handleErrorWith(err =>
                logger
                  .warn(
                    Map(
                      "cache" -> Name,
                      "cluster.id" -> cluster.value,
                      "error.type" -> err.getClass.getSimpleName
                    )
                  )(s"timeout recovery hook failed for cluster '${cluster.value}'")
                  .handleError(_ => ())
              )
              logWarn >> runHook
            }
            SnapshotCell
              .resource[F, TopicSnapshot](Name, cluster, interval, metrics, Some(logger))(
                scrapeWithTimeoutHook[F](cluster, admin, previous, scrapeTimeout, onTimeout)
              )
              .map(cluster -> _)
          }
      )
      supervisor <- Supervisor[F]
      states <- Resource.eval(Ref.of[F, Map[ClusterId, RefreshState]](Map.empty))
    } yield makeWith[F](cells.toMap, supervisor, states)

  /** Composes per-cluster `SnapshotCell` resources concurrently via `Resource.both` so shutdown tears down
    * every cluster's background cell in parallel rather than serializing `N` teardown waits.
    */
  private def allocateCellsConcurrently[F[_]: Temporal, A](
      items: Vector[ClusterId]
  )(
      allocate: ClusterId => Resource[F, A]
  ): Resource[F, List[A]] =
    items.size match {
      case 0 => Resource.pure[F, List[A]](Nil)
      case 1 => allocate(items.head).map(List(_))
      case n =>
        val split = items.splitAt(n / 2)
        Resource
          .both(
            allocateCellsConcurrently(split._1)(allocate),
            allocateCellsConcurrently(split._2)(allocate)
          )
          .map { case (left, right) => left ++ right }
    }

  /** The registry over cells that already exist, so a test can hand in `SnapshotCell.constant`.
    *
    * @param supervisor
    *   where a forced refresh runs. It belongs to the composition root, so a refresh in flight when the
    *   process shuts down is cancelled rather than left holding a Kafka admin client.
    */
  def make[F[_]: Concurrent](
      cells: Map[ClusterId, SnapshotCell[F, TopicSnapshot]],
      supervisor: Supervisor[F]
  ): TopicSnapshots[F] =
    new TopicSnapshots[F] {
      def of(cluster: ClusterId): F[Option[SnapshotCell[F, TopicSnapshot]]] = cells.get(cluster).pure[F]

      /** Starts a refresh and returns immediately.
        *
        * `refresh` on a cell blocks until the scrape it joined finishes, and this method's whole contract is
        * that it does not — the refresh button must answer at once rather than hanging for as long as an
        * unreachable cluster takes to time out. The refresh therefore has to run somewhere else, and the
        * cell's own `refresh` is idempotent under concurrency, so five presses of the button are one request
        * to the broker no matter how many fibers ask.
        */
      def requestRefresh(cluster: ClusterId): F[Boolean] =
        cells.get(cluster).traverse(cell => supervisor.supervise(cell.refresh.attempt.void)).map(_.isDefined)
    }

  /** Coalescing variant used by [[resource]] (and testable directly with a counting `Supervisor`).
    *
    * At most one supervised refresh fiber runs per cluster at any time:
    *   - `Idle -> Running` starts the single supervised loop;
    *   - `Running -> Pending` and `Pending -> Pending` spawn zero additional fibers and guarantee one
    *     follow-up `cell.refresh` once the current pass finishes, so a mutation committed mid-scrape is not
    *     lost by joining the stale pre-mutation scrape.
    */
  private[infrastructure] def makeWith[F[_]: Concurrent](
      cells: Map[ClusterId, SnapshotCell[F, TopicSnapshot]],
      supervisor: Supervisor[F],
      states: Ref[F, Map[ClusterId, RefreshState]]
  ): TopicSnapshots[F] =
    new TopicSnapshots[F] {
      def of(cluster: ClusterId): F[Option[SnapshotCell[F, TopicSnapshot]]] = cells.get(cluster).pure[F]

      def requestRefresh(cluster: ClusterId): F[Boolean] =
        cells.get(cluster) match {
          case None => false.pure[F]
          case Some(cell) =>
            Concurrent[F].uncancelable { _ =>
              states
                .modify { current =>
                  current.getOrElse(cluster, RefreshState.Idle) match {
                    case RefreshState.Idle =>
                      (current.updated(cluster, RefreshState.Running), true)
                    case RefreshState.Running | RefreshState.Pending =>
                      (current.updated(cluster, RefreshState.Pending), false)
                  }
                }
                .flatMap { shouldStart =>
                  if shouldStart then
                    supervisor
                      .supervise(drainRefresh(cluster, cell, states))
                      .onError(_ => states.update(_ - cluster))
                      .as(true)
                  else true.pure[F]
                }
            }
        }
    }

  private def drainRefresh[F[_]: Concurrent](
      cluster: ClusterId,
      cell: SnapshotCell[F, TopicSnapshot],
      states: Ref[F, Map[ClusterId, RefreshState]]
  ): F[Unit] =
    Concurrent[F].uncancelable { poll =>
      ().tailRecM { _ =>
        poll(cell.refresh.attempt.void)
          .guaranteeCase {
            case Outcome.Succeeded(_) => Concurrent[F].unit
            case Outcome.Errored(_) | Outcome.Canceled() => states.update(_ - cluster)
          }
          .flatMap { _ =>
            states.modify { current =>
              current.getOrElse(cluster, RefreshState.Idle) match {
                case RefreshState.Pending =>
                  (current.updated(cluster, RefreshState.Running), Left(()))
                case RefreshState.Running | RefreshState.Idle =>
                  (current - cluster, Right(()))
              }
            }
          }
      }
    }

  /** One scrape, as the `load` a cell runs.
    *
    * A `TopicError` becomes a `SnapshotLoadFailure`, which is how a cell that can only fail with a
    * `Throwable` keeps the `KuiError` the screen has to show. The cell catches it, keeps the previous
    * snapshot in place, and moves only the status to `Offline` — which is the behaviour a user sees as "the
    * page still shows what KUI last saw, greyed out and stamped with when it was seen".
    *
    * @param previous
    *   the last snapshot this cluster produced, which the new one differences its produce rates against. It
    *   is read before the scrape's result is inspected and written only when a snapshot was built
    */
  def scrape[F[_]: {Temporal, Clock}](
      cluster: ClusterId,
      admin: TopicAdmin[F],
      previous: Ref[F, Option[TopicSnapshot]],
      scrapeTimeout: Option[FiniteDuration] = None
  ): F[TopicSnapshot] =
    scrapeWithTimeoutHook[F](cluster, admin, previous, scrapeTimeout, onTimeout = Temporal[F].unit)

  /** Like [[scrape]], executing `onTimeout` uncancelably, best-effort, and bounded by
    * `budget.min(MaxTimeoutHookBudget)` when `scrapeTimeout` fires before raising
    * `SnapshotLoadFailure(InfrastructureError.Timeout("kafka.scrape", budget.toMillis))`.
    */
  def scrapeWithTimeoutHook[F[_]: {Temporal, Clock}](
      cluster: ClusterId,
      admin: TopicAdmin[F],
      previous: Ref[F, Option[TopicSnapshot]],
      scrapeTimeout: Option[FiniteDuration],
      onTimeout: F[Unit]
  ): F[TopicSnapshot] = {
    val rawScrape = admin.scrape(cluster)
    val boundedScrape = scrapeTimeout.fold(rawScrape) { budget =>
      val hookBudget = budget.min(MaxTimeoutHookBudget)
      Temporal[F].timeoutTo(
        rawScrape,
        budget,
        Temporal[F].uncancelable(_ =>
          Temporal[F].timeoutTo(onTimeout, hookBudget, Temporal[F].unit).attempt.void
        ) >>
          Temporal[F].raiseError(
            SnapshotLoadFailure(InfrastructureError.Timeout("kafka.scrape", budget.toMillis))
          )
      )
    }

    boundedScrape.flatMap {
      case Left(failure) =>
        Temporal[F].raiseError[TopicSnapshot](SnapshotLoadFailure(asKuiError(failure)))
      case Right(scraped) =>
        Clock[F].realTimeInstant.flatMap { now =>
          // Atomically difference against and advance `previous`, ignoring any older concurrent/invalidated
          // scrape that finishes after a newer snapshot has already been recorded. A failed pass never
          // reaches here, so the rate after an outage is still measured across the gap against the last real
          // observation.
          previous.modify { before =>
            val snapshot = TopicSnapshot.of(scraped.topics.toVector, now, scraped.incomplete, before)
            val next =
              if before.forall(prev => !now.isBefore(prev.scrapedAt)) then Some(snapshot)
              else before
            (next, snapshot)
          }
        }
    }
  }

  /** A `TopicError` as the `KuiError` a snapshot's `Offline` status carries.
    *
    * Only the two failure cases can occur here: a scrape is not about one topic, so `NotFound` cannot happen,
    * and the cluster was resolved before the cell was created, so `ClusterNotFound` cannot either. They are
    * still mapped rather than left to a partial match, because a partial match in a background fiber fails
    * silently and the screen would simply stop updating.
    */
  def asKuiError(failure: TopicError): kui.kernel.error.KuiError =
    failure match {
      case TopicError.Forbidden(detail) =>
        kui.kernel.error.ApplicationError.Forbidden(s"KUI is not authorized: $detail")
      case TopicError.Unreachable(detail, true) =>
        InfrastructureError.Timeout(s"kafka: $detail", 0L)
      case TopicError.Unreachable(detail, false) =>
        InfrastructureError.Unreachable("kafka", detail)
      case other: (
            TopicError.NotFound | TopicError.ClusterNotFound | TopicError.AlreadyExists | TopicError.Rejected
          ) =>
        InfrastructureError.Unreachable("kafka", other.message)
    }

  /** An empty snapshot, for a cluster that has been configured and never successfully scraped. */
  def empty(at: Instant): TopicSnapshot = TopicSnapshot.empty(at)
}
