package kui.topic.infrastructure

import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.kernel.{Async, Clock, Concurrent, Outcome, Ref, Resource, Temporal}
import cats.effect.std.{Queue, Semaphore, Supervisor}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{CacheMetrics, SnapshotCell, SnapshotLoadFailure}
import kui.cluster.client.{ClusterProfile, ClusterProfiles}
import kui.kernel.ClusterId
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{InfrastructureError, KuiError}
import kui.topic.application.TopicSnapshots
import kui.topic.domain.{TopicAdmin, TopicError, TopicSnapshot}

/** One `SnapshotCell` per configured cluster, each scraping in the background.
  *
  * Supports both static startup cluster lists ([[resource]] / [[resourceWithTimeoutHook]]) and dynamic live
  * profile reconciliation ([[resourceFromProfiles]]) where cluster additions start cells, removals tear down
  * cells and evict pooled clients, and `ClusterConnection` changes evict and rebuild the affected cluster's
  * cell without disturbing metadata-only (`name`/`readOnly`) updates.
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

  final private case class DynamicEntry[F[_]](
      connection: ClusterConnection,
      cell: SnapshotCell[F, TopicSnapshot],
      release: F[Unit]
  )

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
        cellResource[F](cluster, admin, interval, metrics, logger, scrapeTimeout, onScrapeTimeout)
          .map(cluster -> _)
      )
      supervisor <- Supervisor[F]
      states <- Resource.eval(Ref.of[F, Map[ClusterId, RefreshState]](Map.empty))
    } yield makeWith[F](cells.toMap, supervisor, states)

  /** Dynamic profile-reconciling counterpart to [[resourceWithTimeoutHook]].
    *
    * Matches `GroupSnapshots.resource`'s semaphore-gated `sync` and concurrent teardown:
    *   - new clusters allocate a `SnapshotCell` uncancelably;
    *   - removed clusters drop their cell, release it concurrently, and invoke `onConnectionEvict`;
    *   - `ClusterConnection` updates release the previous cell, invoke `onConnectionEvict`, and allocate a
    *     fresh cell so stale snapshots and pooled clients never leak across connection edits;
    *   - metadata-only updates (`name`, `readOnly`) leave running scrape cells and pools untouched.
    */
  def resourceFromProfiles[F[_]: Async](
      profiles: ClusterProfiles[F],
      admin: TopicAdmin[F],
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration] = None
  ): Resource[F, TopicSnapshots[F]] =
    resourceFromProfiles[F](
      profiles,
      admin,
      interval,
      metrics,
      logger,
      scrapeTimeout,
      onScrapeTimeout = _ => Async[F].unit,
      onConnectionEvict = _ => Async[F].unit
    )

  def resourceFromProfiles[F[_]: Async](
      profiles: ClusterProfiles[F],
      admin: TopicAdmin[F],
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration],
      onScrapeTimeout: ClusterId => F[Unit],
      onConnectionEvict: ClusterId => F[Unit]
  ): Resource[F, TopicSnapshots[F]] =
    resourceFromProfilesWith[F](
      profiles,
      cluster => cellResource[F](cluster, admin, interval, metrics, logger, scrapeTimeout, onScrapeTimeout),
      logger,
      onConnectionEvict
    )

  private[infrastructure] def resourceFromProfilesWith[F[_]: Async](
      profiles: ClusterProfiles[F],
      makeCell: ClusterId => Resource[F, SnapshotCell[F, TopicSnapshot]],
      logger: StructuredLogger[F],
      onConnectionEvict: ClusterId => F[Unit]
  ): Resource[F, TopicSnapshots[F]] =
    for {
      entries <- Resource.eval(Ref.of[F, Map[ClusterId, DynamicEntry[F]]](Map.empty))
      states <- Resource.eval(Ref.of[F, Map[ClusterId, RefreshState]](Map.empty))
      gate <- Resource.eval(Semaphore[F](1L))
      wake <- Resource.eval(Queue.bounded[F, Unit](1))
      // LIFO release order: stop watcher, deregister callback, cancel refreshes, then tear down cells in parallel.
      _ <- Resource.onFinalize(
        gate.permit.use(_ =>
          entries.getAndSet(Map.empty).flatMap { drained =>
            releaseConcurrently(
              drained.toVector.map { case (cluster, entry) =>
                cluster -> entry.release
              },
              logger
            )
          }
        )
      )
      supervisor <- Supervisor[F]
      // Register before reading the initial snapshot so updates arriving during startup wake the loop.
      _ <- Resource.make(profiles.onChange(_ => wake.tryOffer(()).void))(identity)
      sync = (current: Map[ClusterId, ClusterProfile]) =>
        syncEntries[F](current, entries, states, gate, makeCell, onConnectionEvict, logger)
      _ <- Resource.eval(
        profiles.all
          .flatMap(sync)
          .handleErrorWith(err =>
            logger
              .warn(err)("initial topic snapshot reconciliation failed; awaiting next profile update")
              .handleError(_ => ())
          )
      )
      _ <- Stream
        .fromQueueUnterminated(wake)
        .evalMap(_ =>
          profiles.all
            .flatMap(sync)
            .handleErrorWith(err =>
              logger
                .warn(err)("topic snapshot reconciliation failed; retaining current snapshots")
                .handleError(_ => ())
            )
        )
        .compile
        .drain
        .background
    } yield makeDynamic[F](entries, supervisor, states)

  private def cellResource[F[_]: Temporal](
      cluster: ClusterId,
      admin: TopicAdmin[F],
      interval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F],
      scrapeTimeout: Option[FiniteDuration],
      onScrapeTimeout: ClusterId => F[Unit]
  ): Resource[F, SnapshotCell[F, TopicSnapshot]] =
    // One previous-scrape reference per cluster, created with the cell and released with it. It is what the
    // produce rate is differenced against, and it is a `Ref` beside the cell rather than a read of the cell
    // itself because the load runs *inside* the cell's own construction.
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
        SnapshotCell.resource[F, TopicSnapshot](Name, cluster, interval, metrics, Some(logger))(
          scrapeWithTimeoutHook[F](cluster, admin, previous, scrapeTimeout, onTimeout)
        )
      }

  private def syncEntries[F[_]: Async](
      wanted: Map[ClusterId, ClusterProfile],
      entries: Ref[F, Map[ClusterId, DynamicEntry[F]]],
      states: Ref[F, Map[ClusterId, RefreshState]],
      gate: Semaphore[F],
      makeCell: ClusterId => Resource[F, SnapshotCell[F, TopicSnapshot]],
      onConnectionEvict: ClusterId => F[Unit],
      logger: StructuredLogger[F]
  ): F[Unit] =
    gate.permit.use { _ =>
      for {
        held <- entries.get
        removedIds = held.keySet.diff(wanted.keySet)
        changedIds = wanted.collect {
          case (id, profile) if held.get(id).exists(_.connection != profile.connection) => id
        }.toSet
        toTearDownIds = removedIds ++ changedIds
        toTearDown = held.view.filterKeys(toTearDownIds.contains).toVector
        _ <- Async[F].uncancelable { _ =>
          entries.update(_ -- toTearDownIds) >>
            states.update(_ -- toTearDownIds) >>
            releaseConcurrently(
              toTearDown.map { case (cluster, entry) => cluster -> entry.release },
              logger
            ) >>
            toTearDownIds.toList.sortBy(_.value).traverse_(id => evictQuietly(id, onConnectionEvict, logger))
        }
        toStart = wanted.toList
          .collect {
            case (id, profile) if !held.contains(id) || changedIds.contains(id) => id -> profile.connection
          }
          .sortBy(_._1.value)
        _ <- toStart.traverse_ { case (cluster, connection) =>
          startEntry(cluster, connection, entries, makeCell, logger)
        }
      } yield ()
    }

  private def startEntry[F[_]: Async](
      cluster: ClusterId,
      connection: ClusterConnection,
      entries: Ref[F, Map[ClusterId, DynamicEntry[F]]],
      makeCell: ClusterId => Resource[F, SnapshotCell[F, TopicSnapshot]],
      logger: StructuredLogger[F]
  ): F[Unit] =
    Async[F].uncancelable { _ =>
      makeCell(cluster).allocated.flatMap { case (cell, release) =>
        val entry = DynamicEntry(connection, cell, release)
        entries
          .modify { current =>
            current.get(cluster) match {
              case Some(_) => (current, Some(release))
              case None => (current.updated(cluster, entry), None)
            }
          }
          .flatMap(_.traverse_(redundant => releaseQuietly(cluster, redundant, logger)))
          .onError { case _ => releaseQuietly(cluster, release, logger) }
      }
    }

  private def evictQuietly[F[_]: Async](
      cluster: ClusterId,
      onConnectionEvict: ClusterId => F[Unit],
      logger: StructuredLogger[F]
  ): F[Unit] =
    onConnectionEvict(cluster).handleErrorWith(err =>
      logger
        .warn(Map("cluster.id" -> cluster.value), err)(
          s"failed to evict topic admin client for ${cluster.value}"
        )
        .handleError(_ => ())
    )

  private def releaseQuietly[F[_]: Concurrent](
      cluster: ClusterId,
      release: F[Unit],
      logger: StructuredLogger[F]
  ): F[Unit] =
    release.handleErrorWith(err =>
      logger
        .warn(Map("cluster.id" -> cluster.value), err)(
          s"failed to release topic snapshot cell for ${cluster.value}"
        )
        .handleError(_ => ())
    )

  private def releaseConcurrently[F[_]: Concurrent](
      items: Vector[(ClusterId, F[Unit])],
      logger: StructuredLogger[F]
  ): F[Unit] =
    items.size match {
      case 0 => Concurrent[F].unit
      case 1 =>
        val head = items.head
        releaseQuietly(head._1, head._2, logger)
      case n =>
        val split = items.splitAt(n / 2)
        Concurrent[F]
          .both(
            releaseConcurrently(split._1, logger),
            releaseConcurrently(split._2, logger)
          )
          .void
    }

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

      def requestRefresh(cluster: ClusterId): F[Boolean] =
        cells.get(cluster).traverse(cell => supervisor.supervise(cell.refresh.attempt.void)).map(_.isDefined)
    }

  /** Coalescing variant used by [[resource]] (and testable directly with a counting `Supervisor`). */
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
          case Some(cell) => enqueueRefresh(cluster, cell, supervisor, states)
        }
    }

  private def makeDynamic[F[_]: Concurrent](
      entries: Ref[F, Map[ClusterId, DynamicEntry[F]]],
      supervisor: Supervisor[F],
      states: Ref[F, Map[ClusterId, RefreshState]]
  ): TopicSnapshots[F] =
    new TopicSnapshots[F] {
      def of(cluster: ClusterId): F[Option[SnapshotCell[F, TopicSnapshot]]] =
        entries.get.map(_.get(cluster).map(_.cell))

      def requestRefresh(cluster: ClusterId): F[Boolean] =
        entries.get.map(_.get(cluster).map(_.cell)).flatMap {
          case None => false.pure[F]
          case Some(cell) => enqueueRefresh(cluster, cell, supervisor, states)
        }
    }

  private def enqueueRefresh[F[_]: Concurrent](
      cluster: ClusterId,
      cell: SnapshotCell[F, TopicSnapshot],
      supervisor: Supervisor[F],
      states: Ref[F, Map[ClusterId, RefreshState]]
  ): F[Boolean] =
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

  /** One scrape, as the `load` a cell runs. */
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
          val topicVector = scraped.topics.toVector
          previous.get.flatMap { initial =>
            initial.tailRecM { before =>
              val snapshot = TopicSnapshot.of(topicVector, now, scraped.incomplete, before)
              val next =
                if before.forall(prev => !now.isBefore(prev.scrapedAt)) then Some(snapshot)
                else before
              previous.modify { current =>
                if sameSnapshotRef(current, before) then (next, Right(snapshot))
                else (current, Left(current))
              }
            }
          }
        }
    }
  }

  private def sameSnapshotRef(left: Option[TopicSnapshot], right: Option[TopicSnapshot]): Boolean =
    (left eq right) || (left match {
      case Some(a) =>
        right match {
          case Some(b) => a eq b
          case None => false
        }
      case None => false
    })

  /** A `TopicError` as the `KuiError` a snapshot's `Offline` status carries.
    *
    * Delegates `Forbidden` and `Unreachable` to the canonical [[TopicError.toKui]] mapping so scrape-status
    * errors never diverge from route errors, while keeping an explicit unreachable fallback for the
    * scrape-impossible variants (`NotFound`, `ClusterNotFound`, `AlreadyExists`, `Rejected`).
    */
  def asKuiError(failure: TopicError): KuiError =
    failure match {
      case error: (TopicError.Forbidden | TopicError.Unreachable) =>
        error.toKui
      case other: (
            TopicError.NotFound | TopicError.ClusterNotFound | TopicError.AlreadyExists | TopicError.Rejected
          ) =>
        InfrastructureError.Unreachable(TopicError.Upstream, other.message)
    }

  /** An empty snapshot, for a cluster that has been configured and never successfully scraped. */
  def empty(at: Instant): TopicSnapshot = TopicSnapshot.empty(at)
}
