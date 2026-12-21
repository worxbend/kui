package kui.consumer.application

import java.time.Instant

import scala.annotation.tailrec
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import cats.effect.kernel.{Deferred, Fiber, Ref, Resource, Temporal}
import cats.effect.std.{Semaphore, Supervisor}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{CacheMetrics, SnapshotCell, SnapshotLoadFailure}
import kui.consumer.domain.*
import kui.kernel.error.KuiError
import kui.kernel.group.GroupState
import kui.kernel.search.NameIndex
import kui.kernel.{ClusterId, GroupId, TopicName, TopicPartition}

/** One cluster's consumer groups, as of one refresh pass.
  *
  * `version` counts successful passes. It is what the lag delta's token carries, and it is a counter rather
  * than a timestamp for the reason DEVPLAN §10 D9 gives: a clock is not a version, and skew between a browser
  * and a server silently drops or replays updates in a way nobody can see.
  */
final case class GroupSnapshot(
    version: Long,
    summaries: Vector[GroupSummary],
    /** Kept so that the detail page renders immediately and the topic tab is answered without describing
      * again.
      */
    groups: Map[GroupId, ConsumerGroup],
    paceSamples: Map[GroupId, LagMath.PaceSample],
    /** How many coordinators did not answer this pass. The list page says the listing may be incomplete
      * rather than silently showing fewer groups.
      */
    incompleteCoordinators: Int,
    takenAt: Instant
) {

  /** Built once per pass, because the search box queries it on every keystroke and rebuilding a ten-thousand
    * name index per request is the difference between a list that responds and one that does not.
    */
  lazy val index: NameIndex = NameIndex.of(summaries.iterator.map(_.groupId.value).toList)

  /** Built once per pass so filtered lag polls look up requested groups in O(|groups|) instead of scanning
    * the entire snapshot on every poll.
    */
  private[application] lazy val summariesById: Map[GroupId, GroupSummary] =
    summaries.iterator.map(summary => summary.groupId -> summary).toMap

  /** Built once per pass so default `Id`-sorted group-list requests slice in O(pageSize) without re-sorting
    * the full snapshot on every request.
    */
  private[application] lazy val summariesByIdAsc: Vector[GroupSummary] =
    summaries.sortBy(_.groupId.value)

  /** Built once per pass so group-list requests read invariant per-state counts in O(1). */
  private[application] lazy val stateCounts: Map[GroupState, Int] =
    summaries.groupMapReduce(_.state)(_ => 1)(_ + _)

  /** Inverted index of consuming groups per topic, built once lazily on first topic query in ascending group
    * id order.
    */
  private lazy val groupsByTopic: Map[TopicName, List[ConsumerGroup]] = {
    val byTopic = mutable.HashMap.empty[TopicName, mutable.ListBuffer[ConsumerGroup]]
    groups.values.toList.sortBy(_.groupId.value).foreach { group =>
      val seen = mutable.HashSet.empty[TopicName]
      group.subscriptions.foreach { sub =>
        if seen.add(sub.topic) then {
          val _ = byTopic.getOrElseUpdate(sub.topic, mutable.ListBuffer.empty).addOne(group)
        }
      }
    }
    val result = Map.newBuilder[TopicName, List[ConsumerGroup]]
    byTopic.foreach { (topic, list) =>
      val _ = result.addOne(topic -> list.toList)
    }
    result.result()
  }

  /** Inverted index of consuming summaries (in snapshot `summaries` order) and per-topic subscriptions, built
    * once lazily on first topic-overview query.
    */
  private[application] lazy val topicConsumersIndex: Map[TopicName, GroupSnapshot.TopicConsumersEntry] = {
    val subsByTopic =
      mutable.HashMap
        .empty[TopicName, mutable.Builder[(GroupId, TopicSubscription), Map[GroupId, TopicSubscription]]]
    val topicsByGroup = mutable.HashMap.empty[GroupId, mutable.ListBuffer[TopicName]]

    groups.values.foreach { group =>
      val seen = mutable.HashSet.empty[TopicName]
      group.subscriptions.foreach { sub =>
        if seen.add(sub.topic) then {
          val _ = subsByTopic
            .getOrElseUpdate(sub.topic, Map.newBuilder[GroupId, TopicSubscription])
            .addOne(group.groupId -> sub)
          val _ = topicsByGroup
            .getOrElseUpdate(group.groupId, mutable.ListBuffer.empty)
            .addOne(sub.topic)
        }
      }
    }

    val summariesByTopic = mutable.HashMap.empty[TopicName, mutable.ListBuffer[GroupSummary]]
    summaries.foreach { row =>
      topicsByGroup.get(row.groupId).foreach { topics =>
        topics.foreach { topic =>
          val _ = summariesByTopic.getOrElseUpdate(topic, mutable.ListBuffer.empty).addOne(row)
        }
      }
    }

    val result = Map.newBuilder[TopicName, GroupSnapshot.TopicConsumersEntry]
    subsByTopic.foreach { (topic, subsBuilder) =>
      val rows = summariesByTopic.get(topic).fold(List.empty[GroupSummary])(_.toList)
      val _ = result.addOne(topic -> GroupSnapshot.TopicConsumersEntry(rows, subsBuilder.result()))
    }
    result.result()
  }

  def groupsOf(topic: TopicName): List[ConsumerGroup] =
    groupsByTopic.getOrElse(topic, Nil)
}

object GroupSnapshot {

  final private[application] case class TopicConsumersEntry(
      groups: List[GroupSummary],
      subscriptions: Map[GroupId, TopicSubscription]
  )

  private[application] val EmptyTopicConsumers: TopicConsumersEntry =
    TopicConsumersEntry(Nil, Map.empty)

  def empty(at: Instant): GroupSnapshot = GroupSnapshot(0L, Vector.empty, Map.empty, Map.empty, 0, at)
}

/** The per-cluster group snapshot cells, kept in step with the profiles this service is serving. */
trait GroupSnapshots[F[_]] {

  def of(cluster: ClusterId): F[Option[SnapshotCell[F, GroupSnapshot]]]

  def all: F[List[(ClusterId, SnapshotCell[F, GroupSnapshot])]]

  /** The pass before the current one, when there has been one.
    *
    * Exactly one previous pass is kept — one extra reference per cluster, bounded by construction — so that a
    * lag poll whose token is one version old can be answered as a delta. A ring of older versions, to serve a
    * client that has been away for ten minutes, would be a second cache with a staleness contract nobody
    * asked for; such a client is answered in full instead.
    */
  def previousOf(cluster: ClusterId): F[Option[GroupSnapshot]]

  /** Starts a refresh and returns as soon as it has been *requested*.
    *
    * Never awaits completion: a forced refresh against a dead cluster would block for the whole admin
    * timeout, and the button that asked for it would hang — the exact failure the snapshot design exists to
    * avoid. Deduplication is the cell's, so twenty presses are one admin call.
    */
  def requestRefresh(cluster: ClusterId): F[Boolean]

  /** After a reset or a delete the snapshot describes a group that no longer exists in that shape.
    *
    * Invalidating and re-requesting in one step is what stops the next read from serving the pre-mutation
    * state and making an operator think their reset did nothing.
    */
  def invalidate(cluster: ClusterId, reason: String): F[Unit]
}

object GroupSnapshots {

  val CacheName: String = "consumer.groups"

  final private case class SnapshotHistory(
      current: Option[GroupSnapshot],
      previous: Option[GroupSnapshot],
      generation: Long,
      lastVersion: Long = 0L
  )

  private object SnapshotHistory {
    val Empty: SnapshotHistory =
      SnapshotHistory(current = None, previous = None, generation = 0L, lastVersion = 0L)
  }

  final private case class CellHandle[F[_]](
      cell: SnapshotCell[F, GroupSnapshot],
      previous: F[Option[GroupSnapshot]],
      resetHistory: F[Unit]
  )

  def resource[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      admin: ClusterId => GroupAdminPort[F],
      refreshInterval: FiniteDuration,
      metrics: CacheMetrics[F],
      logger: StructuredLogger[F]
  ): Resource[F, GroupSnapshots[F]] =
    resourceWithHandles[F](
      profiles,
      cluster =>
        for {
          history <- Resource.eval(Ref.of[F, SnapshotHistory](SnapshotHistory.Empty))
          cell <- SnapshotCell.resource[F, GroupSnapshot](CacheName, cluster, refreshInterval, metrics)(
            loadOne(admin, logger, cluster, history)
          )
        } yield CellHandle(
          cell = cell,
          previous = history.get.map(_.previous),
          resetHistory = history.update(state =>
            state.copy(current = None, previous = None, generation = state.generation + 1L)
          )
        ),
      Supervisor[F],
      logger
    )

  private[application] def resourceWithCellFactory[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      makeCell: ClusterId => Resource[F, (SnapshotCell[F, GroupSnapshot], Ref[F, Option[GroupSnapshot]])],
      logger: StructuredLogger[F]
  ): Resource[F, GroupSnapshots[F]] =
    resourceWithSupervisor[F](profiles, makeCell, Supervisor[F], logger)

  private[application] def resourceWithSupervisor[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      makeCell: ClusterId => Resource[F, (SnapshotCell[F, GroupSnapshot], Ref[F, Option[GroupSnapshot]])],
      makeSupervisor: Resource[F, Supervisor[F]],
      logger: StructuredLogger[F]
  ): Resource[F, GroupSnapshots[F]] =
    resourceWithHandles[F](
      profiles,
      cluster =>
        makeCell(cluster).map { (cell, previous) =>
          CellHandle(cell = cell, previous = previous.get, resetHistory = previous.set(None))
        },
      makeSupervisor,
      logger
    )

  private def resourceWithHandles[F[_]: Temporal](
      profiles: ClusterProfileSource[F],
      makeCell: ClusterId => Resource[F, CellHandle[F]],
      makeSupervisor: Resource[F, Supervisor[F]],
      logger: StructuredLogger[F]
  ): Resource[F, GroupSnapshots[F]] =
    for {
      cells <- Resource.eval(Ref.of[F, Map[ClusterId, Entry[F]]](Map.empty))
      gate <- Resource.eval(Semaphore[F](1L))
      // Finalizers run in reverse: stop reconciliation, cancel forced refreshes, then drain cells.
      _ <- Resource.onFinalize(
        gate.permit.use(_ =>
          cells.getAndSet(Map.empty).flatMap { drained =>
            drained.toList.traverse_ { (cluster, entry) =>
              closeEntry(cluster, entry, logger)
            }
          }
        )
      )
      supervisor <- makeSupervisor
      impl = new Impl[F](makeCell, logger, supervisor, cells, gate)
      _ <- Resource.eval(profiles.all.flatMap(impl.sync))
      _ <- profiles.changes
        .evalMap(_ =>
          profiles.all
            .flatMap(impl.sync)
            .handleErrorWith(err =>
              safeLog(
                logger.warn(err)(
                  "consumer group snapshot reconciliation failed; retaining current snapshots"
                )
              )
            )
        )
        .handleErrorWith(err =>
          Stream.eval(
            safeLog(
              logger.warn(err)(
                "consumer group profile change stream failed; stopping dynamic reconciliation"
              )
            )
          )
        )
        .compile
        .drain
        .background
    } yield impl

  /** The cell's `load`. It raises rather than returns the failure, because `SnapshotCell` unwraps a
    * `SnapshotLoadFailure` back into the `KuiError` the adapter already classified.
    *
    * Current and previous snapshots are held together with a monotonic invalidation generation in one `Ref`
    * so cancellation cannot tear the pair and an orphaned pre-invalidation load finishing late cannot
    * overwrite post-invalidation history.
    */
  private def loadOne[F[_]: Temporal](
      admin: ClusterId => GroupAdminPort[F],
      logger: StructuredLogger[F],
      cluster: ClusterId,
      history: Ref[F, SnapshotHistory]
  ): F[GroupSnapshot] =
    for {
      before <- history.get
      result <- refreshOne(admin(cluster), before.current, logger, cluster)
      snapshot <- result match {
        case Left(error) => Temporal[F].raiseError[GroupSnapshot](SnapshotLoadFailure(error))
        // The pass that was current becomes the previous one only when a new pass succeeded on the
        // same generation and base snapshot. A failed refresh must not shift the pair along, and an
        // orphaned load finishing after an invalidation must not overwrite post-invalidation state.
        case Right(value) =>
          history.modify { state =>
            if state.generation == before.generation && state.current == before.current then {
              val nextVersion = math.max(state.lastVersion, state.current.fold(0L)(_.version)) + 1L
              val stamped = value.copy(version = nextVersion)
              (
                SnapshotHistory(
                  current = Some(stamped),
                  previous = before.current,
                  generation = state.generation,
                  lastVersion = stamped.version
                ),
                stamped
              )
            } else (state, value)
          }
      }
    } yield snapshot

  private def safeLog[F[_]: Temporal](effect: => F[Unit]): F[Unit] =
    Temporal[F].unit.flatMap { _ =>
      val fa =
        try effect
        catch {
          case NonFatal(_) => Temporal[F].unit
        }
      fa.handleError(_ => ())
    }

  private def releaseQuietly[F[_]: Temporal](
      cluster: ClusterId,
      release: F[Unit],
      logger: StructuredLogger[F]
  ): F[Unit] =
    release.handleErrorWith(err =>
      safeLog(
        logger.warn(Map("cluster.id" -> cluster.value), err)(
          s"failed to release consumer-group snapshot cell for ${cluster.value}"
        )
      )
    )

  /** The refresh pass: the ordered set of port calls that produce one `GroupSnapshot`.
    *
    * **Only the listing is required.** A cluster that lists its groups has something to render, and a list
    * with member counts and no lag is far more useful than an unavailable panel — it is exactly what a
    * cluster where KUI holds `DESCRIBE` on groups but not `READ` on their topics looks like. The describe
    * degrades to a summary built from the listing alone, with `GroupCompleteness` recording what is missing.
    *
    * Optional failures log once at DEBUG, not WARN: on a partly-authorised cluster they fire every thirty
    * seconds for ever, and a warning that always fires teaches an operator to filter the log.
    */
  def refreshOne[F[_]: Temporal](
      port: GroupAdminPort[F],
      previous: Option[GroupSnapshot],
      logger: StructuredLogger[F],
      cluster: ClusterId
  ): F[Either[KuiError, GroupSnapshot]] = {
    val context = Map(
      "service.name" -> ConsumerService.Id.value,
      "cluster.id" -> cluster.value
    )

    port.list(Set.empty).flatMap {
      case Left(error) => error.asLeft[GroupSnapshot].pure[F]
      case Right(listing) =>
        val ids = listing.groups.map(_.groupId)

        port
          .describe(ids)
          .flatMap {
            case Right(described) => described.pure[F]
            case Left(error) =>
              safeLog(
                logger.debug(context ++ Map("error.code" -> error.code.wire))(
                  s"consumer groups on ${cluster.value} could not be described: ${error.message}"
                )
              ).as(Map.empty[GroupId, ConsumerGroup])
          }
          .flatMap { described =>
            Temporal[F].realTimeInstant.map { now =>
              val paceSamples =
                described.iterator.map((id, group) => id -> paceSampleOf(group, now)).toMap
              val previousPaceSamples = previous.map(_.paceSamples)
              val summaries = listing.groups.iterator.map { row =>
                described.get(row.groupId) match {
                  // The described group knows its members, its lag and its topics; the listing row
                  // knows only that the group exists. Falling back to the row rather than dropping
                  // it is what keeps a group KUI may not describe on the screen, with a
                  // completeness record saying which half is missing.
                  case Some(group) =>
                    val sample = paceSamples.getOrElse(row.groupId, paceSampleOf(group, now))
                    group.summary
                      .copy(pace = LagMath.pace(previousPaceSamples.flatMap(_.get(group.groupId)), sample))
                  case None =>
                    row.copy(completeness = row.completeness.withoutMembers.withoutCommittedOffsets)
                }
              }.toVector

              GroupSnapshot(
                version = previous.fold(1L)(_.version + 1L),
                summaries = summaries,
                groups = described,
                paceSamples = paceSamples,
                incompleteCoordinators = listing.incompleteCoordinators,
                takenAt = now
              ).asRight[KuiError]
            }
          }
    }
  }

  /** Where this group's commits were, as one number, for the next pass to compare against. */
  private def paceSampleOf(group: ConsumerGroup, at: Instant): LagMath.PaceSample = {
    val partitions = Set.newBuilder[TopicPartition]

    @tailrec
    def loop(
        topic: TopicName,
        remaining: List[PartitionState],
        sum: Long,
        hasCommitted: Boolean,
        nextSubscriptions: List[TopicSubscription]
    ): LagMath.PaceSample =
      remaining match {
        case state :: tail =>
          val _ = partitions.addOne(TopicPartition(topic, state.partition))
          state.committed match {
            case Some(offset) => loop(topic, tail, sum + offset.value, true, nextSubscriptions)
            case None => loop(topic, tail, sum, hasCommitted, nextSubscriptions)
          }
        case Nil =>
          nextSubscriptions match {
            case sub :: tailSubs => loop(sub.topic, sub.partitions, sum, hasCommitted, tailSubs)
            case Nil =>
              LagMath.PaceSample(
                at = at,
                committedTotal = Option.when(hasCommitted)(sum),
                partitions = partitions.result()
              )
          }
      }

    group.subscriptions match {
      case Nil => LagMath.PaceSample(at = at, committedTotal = None, partitions = Set.empty)
      case first :: rest => loop(first.topic, first.partitions, 0L, false, rest)
    }
  }

  private enum ActiveRefresh[F[_]] {
    case Starting(token: Long, ready: Deferred[F, Option[Fiber[F, Throwable, Unit]]])
    case Running(token: Long, fiber: Fiber[F, Throwable, Unit])
  }

  final private case class RefreshState[F[_]](
      closed: Boolean,
      active: Option[ActiveRefresh[F]],
      nextToken: Long
  )

  private object RefreshState {
    def empty[F[_]]: RefreshState[F] = RefreshState(closed = false, active = None, nextToken = 1L)
  }

  private enum RefreshDecision {
    case Closed
    case AlreadyActive
    case Spawn(token: Long)
  }

  private def closeEntry[F[_]: Temporal](
      cluster: ClusterId,
      entry: Entry[F],
      logger: StructuredLogger[F]
  ): F[Unit] =
    Temporal[F].uncancelable { _ =>
      entry.refreshState
        .modify(state => (state.copy(closed = true, active = None), state.active))
        .flatMap {
          case None => Temporal[F].unit
          case Some(ActiveRefresh.Running(_, fiber)) =>
            fiber.cancel.handleError(_ => ())
          case Some(ActiveRefresh.Starting(_, ready)) =>
            ready.get.flatMap(_.traverse_(fiber => fiber.cancel.handleError(_ => ())))
        } >>
        releaseQuietly(cluster, entry.release, logger)
    }

  final private case class Entry[F[_]](
      cell: SnapshotCell[F, GroupSnapshot],
      previous: F[Option[GroupSnapshot]],
      resetHistory: F[Unit],
      release: F[Unit],
      refreshState: Ref[F, RefreshState[F]]
  )

  final private class Impl[F[_]: Temporal](
      makeCell: ClusterId => Resource[F, CellHandle[F]],
      logger: StructuredLogger[F],
      supervisor: Supervisor[F],
      cells: Ref[F, Map[ClusterId, Entry[F]]],
      gate: Semaphore[F]
  ) extends GroupSnapshots[F] {

    def of(cluster: ClusterId): F[Option[SnapshotCell[F, GroupSnapshot]]] =
      cells.get.map(_.get(cluster).map(_.cell))

    def all: F[List[(ClusterId, SnapshotCell[F, GroupSnapshot])]] =
      cells.get.map(_.toList.sortBy(_._1.value).map((id, entry) => id -> entry.cell))

    def previousOf(cluster: ClusterId): F[Option[GroupSnapshot]] =
      cells.get.flatMap(_.get(cluster).fold(Option.empty[GroupSnapshot].pure[F])(_.previous))

    def requestRefresh(cluster: ClusterId): F[Boolean] =
      cells.get.map(_.get(cluster)).flatMap {
        case None => false.pure[F]
        case Some(entry) =>
          Temporal[F].uncancelable { poll =>
            Deferred[F, Option[Fiber[F, Throwable, Unit]]].flatMap { freshReady =>
              entry.refreshState
                .modify { state =>
                  if state.closed then (state, RefreshDecision.Closed)
                  else if state.active.isDefined then (state, RefreshDecision.AlreadyActive)
                  else {
                    val token = state.nextToken
                    (
                      RefreshState(
                        closed = false,
                        active = Some(ActiveRefresh.Starting(token, freshReady)),
                        nextToken = token + 1L
                      ),
                      RefreshDecision.Spawn(token)
                    )
                  }
                }
                .flatMap {
                  case RefreshDecision.Closed => false.pure[F]
                  case RefreshDecision.AlreadyActive => true.pure[F]
                  case RefreshDecision.Spawn(token) =>
                    val clearSlot: F[Unit] =
                      entry.refreshState.update { state =>
                        state.active match {
                          case Some(ActiveRefresh.Running(t, _)) if t == token => state.copy(active = None)
                          case Some(ActiveRefresh.Starting(t, _)) if t == token => state.copy(active = None)
                          case _ => state
                        }
                      }

                    val task: F[Unit] =
                      entry.cell.refresh.void
                        .handleErrorWith(err =>
                          safeLog(
                            logger.warn(Map("cluster.id" -> cluster.value), err)(
                              s"consumer-group snapshot refresh failed for ${cluster.value}"
                            )
                          )
                        )
                        .guarantee(clearSlot)

                    val spawn: F[Either[Throwable, Fiber[F, Throwable, Unit]]] =
                      Temporal[F].unit.flatMap { _ =>
                        try supervisor.supervise(task)
                        catch {
                          case NonFatal(err) =>
                            Temporal[F].raiseError[Fiber[F, Throwable, Unit]](err)
                        }
                      }.attempt

                    spawn.flatMap {
                      case Left(err) =>
                        clearSlot >>
                          freshReady.complete(None).void >>
                          safeLog(
                            logger.warn(Map("cluster.id" -> cluster.value), err)(
                              s"failed to schedule consumer-group snapshot refresh for ${cluster.value}"
                            )
                          ).as(false)

                      case Right(fiber) =>
                        entry.refreshState
                          .modify { state =>
                            if state.closed then (state.copy(active = None), false)
                            else
                              state.active match {
                                case Some(ActiveRefresh.Starting(t, _)) if t == token =>
                                  (state.copy(active = Some(ActiveRefresh.Running(token, fiber))), true)
                                case _ =>
                                  // The fiber already completed and cleared its slot in `guarantee`.
                                  (state, true)
                              }
                          }
                          .flatMap { kept =>
                            freshReady.complete(Some(fiber)).void >> {
                              if kept then true.pure[F]
                              else poll(fiber.cancel).handleError(_ => ()).as(false)
                            }
                          }
                    }
                }
            }
          }
      }

    def invalidate(cluster: ClusterId, reason: String): F[Unit] =
      cells.get.map(_.get(cluster)).flatMap {
        case None => Temporal[F].unit
        case Some(entry) =>
          safeLog(
            logger.debug(Map("cluster.id" -> cluster.value))(
              s"dropping the consumer-group snapshot for ${cluster.value}: $reason"
            )
          ) >>
            Temporal[F].uncancelable { _ =>
              entry.resetHistory >> entry.cell.clear
            } >>
            requestRefresh(cluster).void
      }

    /** Starts cells for clusters that appeared and cancels cells for clusters that went away. */
    def sync(wanted: List[ClusterProfileView]): F[Unit] =
      gate.permit.use { _ =>
        for {
          held <- cells.get
          uniqueWanted = wanted.distinctBy(_.cluster)
          ids = uniqueWanted.map(_.cluster).toSet
          obsolete = held.view.filterKeys(!ids.contains(_)).toMap
          _ <- Temporal[F].uncancelable(_ =>
            cells.update(_ -- obsolete.keySet) >>
              obsolete.toList.traverse_ { (cluster, entry) =>
                closeEntry(cluster, entry, logger)
              }
          )
          _ <- uniqueWanted
            .filterNot(profile => held.contains(profile.cluster))
            .traverse_(profile => start(profile.cluster))
        } yield ()
      }

    private def start(cluster: ClusterId): F[Unit] =
      // No cancellation gap may exist between allocation and the owning map receiving the finalizer.
      Temporal[F].uncancelable { _ =>
        makeCell(cluster).allocated.flatMap { case (handle, release) =>
          Ref.of[F, RefreshState[F]](RefreshState.empty[F]).flatMap { refreshState =>
            val entry = Entry(handle.cell, handle.previous, handle.resetHistory, release, refreshState)
            cells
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
      }
  }
}
