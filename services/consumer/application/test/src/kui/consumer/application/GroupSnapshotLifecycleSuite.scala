package kui.consumer.application

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.kernel.{Fiber, Resource}
import cats.effect.std.{Queue, Supervisor}
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import fs2.Stream

import kui.cache.{Snapshot, SnapshotCell, SnapshotStatus}
import kui.consumer.domain.*
import kui.kernel.error.KuiError
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId, Offset, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

final class GroupSnapshotLifecycleSuite extends KuiIOSuite {
  test("shutdown joins profile reconciliation before draining refresh resources") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      refreshing <- Deferred[IO, Unit]
      reconciling <- Deferred[IO, Unit]
      reads <- Ref.of[IO, Int](0)
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(ConsumerRig.profileView()))
        def all = reads.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure(List(ConsumerRig.profileView()))
          case _ =>
            (reconciling.complete(()) >> IO.never[List[ClusterProfileView]])
              .onCancel(events.update(_ :+ "reconciliation"))
        }
        def changes = Stream.emit(ConsumerRig.Cluster)
      }
      port = blockedPort(refreshing.complete(()).void, events.update(_ :+ "refresh"))
      _ <- ConsumerRig.snapshots(port, profiles).use(_ => refreshing.get >> reconciling.get)
      released <- events.get
    } yield assertEquals(released, List("reconciliation", "refresh"))
  }

  test("cancelling the owner cancels an in-flight refresh and profile subscription") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      refreshing <- Deferred[IO, Unit]
      subscribed <- Deferred[IO, Unit]
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(ConsumerRig.profileView()))
        def all = IO.pure(List(ConsumerRig.profileView()))
        def changes = (Stream.eval(subscribed.complete(())).drain ++ Stream.never[IO])
          .onFinalize(events.update(_ :+ "subscription"))
      }
      port = blockedPort(refreshing.complete(()).void, events.update(_ :+ "refresh"))
      owner <- ConsumerRig.snapshots(port, profiles).use(_ => IO.never).start
      _ <- refreshing.get >> subscribed.get
      _ <- owner.cancel
      released <- events.get
    } yield assertEquals(released, List("subscription", "refresh"))
  }

  test("transient reconciliation errors do not kill subsequent dynamic profile reconciliation") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val viewB = ClusterProfileView(clusterB, "Cluster B", readOnly = false)

    for {
      logger <- FakeStructuredLogger[IO]
      queue <- Queue.unbounded[IO, Option[ClusterId]]
      reads <- Ref.of[IO, Int](0)
      syncedB <- Deferred[IO, Unit]
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
        def all: IO[List[ClusterProfileView]] =
          reads.getAndUpdate(_ + 1).flatMap {
            case 0 => IO.pure(List(viewA))
            case 1 => IO.raiseError(new RuntimeException("transient profile read failure"))
            case _ => IO.pure(List(viewA, viewB))
          }
        def changes: Stream[IO, ClusterId] = Stream.fromQueueNoneTerminated(queue)
      }
      makeCell = (cluster: ClusterId) =>
        Resource.eval {
          for {
            previous <- Ref.of[IO, Option[GroupSnapshot]](None)
            _ <- if cluster == clusterB then syncedB.complete(()).void else IO.unit
          } yield (
            SnapshotCell.constant[IO, GroupSnapshot](GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At),
            previous
          )
        }
      hasB <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, logger).use { snapshots =>
        for {
          _ <- queue.offer(Some(clusterA))
          _ <- queue.offer(Some(clusterB))
          _ <- syncedB.get
          _ <- waitUntil(snapshots.of(clusterB).map(_.isDefined))
          _ <- queue.offer(None)
          cellB <- snapshots.of(clusterB)
        } yield cellB.isDefined
      }
      entries <- logger.entries
    } yield {
      assert(hasB, "cluster-b was never reconciled after a transient profile error")
      assert(
        entries.exists(entry => entry.level == "warn" && entry.message.contains("reconciliation failed")),
        clue = entries.map(e => s"${e.level}: ${e.message}").mkString("\n")
      )
    }
  }

  test("a failing cell release during sync or shutdown never leaks sibling cells or blocks replacements") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val clusterC = ClusterId.unsafe("cluster-c")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val viewB = ClusterProfileView(clusterB, "Cluster B", readOnly = false)
    val viewC = ClusterProfileView(clusterC, "Cluster C", readOnly = false)

    for {
      logger <- FakeStructuredLogger[IO]
      queue <- Queue.unbounded[IO, Option[ClusterId]]
      currentProfiles <- Ref.of[IO, List[ClusterProfileView]](List(viewA, viewB))
      released <- Ref.of[IO, List[ClusterId]](Nil)
      cStarted <- Deferred[IO, Unit]
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
        def all = currentProfiles.get
        def changes = Stream.fromQueueNoneTerminated(queue)
      }
      makeCell = (cluster: ClusterId) =>
        Resource.make(
          Ref
            .of[IO, Option[GroupSnapshot]](None)
            .flatTap { _ =>
              if cluster == clusterC then cStarted.complete(()).void else IO.unit
            }
            .map(previous =>
              (
                SnapshotCell.constant[IO, GroupSnapshot](GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At),
                previous
              )
            )
        )(_ =>
          if cluster == clusterA then IO.raiseError(new RuntimeException("release failure for cluster-a"))
          else released.update(_ :+ cluster)
        )
      // Step 1: start A and B, then replace them with A (again) + C so sync must release B while A stays,
      // then remove both A and C via sync so failing A release does not prevent releasing B/C, and finally
      // test shutdown with failing A + healthy B.
      _ <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, logger).use { snapshots =>
        for {
          // Remove A and B, add C: failing A release must not prevent B's release or C's start.
          _ <- currentProfiles.set(List(viewC))
          _ <- queue.offer(Some(clusterC))
          _ <- cStarted.get
          _ <- waitUntil(snapshots.of(clusterC).map(_.isDefined))
          afterSyncReleased <- released.get
          hasC <- snapshots.of(clusterC).map(_.isDefined)
          _ = assert(
            afterSyncReleased.contains(clusterB),
            s"sibling cluster-b leaked during sync: $afterSyncReleased"
          )
          _ = assert(hasC, "cluster-c was blocked by failing release of cluster-a")
          // Re-add A alongside C so onFinalize must release both A (failing) and C (healthy).
          aReadded <- Deferred[IO, Unit]
          _ <- currentProfiles.set(List(viewA, viewC))
          _ <- queue.offer(Some(clusterA))
          _ <- waitUntil(snapshots.of(clusterA).map(_.isDefined))
          _ <- queue.offer(None)
          _ <- aReadded.complete(())
        } yield ()
      }
      finalReleased <- released.get
      entries <- logger.entries
    } yield {
      assertEquals(finalReleased, List(clusterB, clusterC))
      assert(
        entries.count(entry =>
          entry.level == "warn" && entry.context.get("cluster.id").contains(clusterA.value)
        ) >= 2,
        clue = entries.map(e => s"${e.level} ${e.context}: ${e.message}").mkString("\n")
      )
    }
  }

  test("duplicate clusters in wanted allocate only one cell and leak zero resources") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)

    for {
      logger <- FakeStructuredLogger[IO]
      allocations <- Ref.of[IO, Int](0)
      releases <- Ref.of[IO, Int](0)
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
        def all = IO.pure(List(viewA, viewA, viewA))
        def changes = Stream.empty
      }
      makeCell = (_: ClusterId) =>
        Resource.make(
          allocations.update(_ + 1) *>
            Ref
              .of[IO, Option[GroupSnapshot]](None)
              .map(previous =>
                (
                  SnapshotCell
                    .constant[IO, GroupSnapshot](GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At),
                  previous
                )
              )
        )(_ => releases.update(_ + 1))
      _ <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, logger).use { snapshots =>
        snapshots.all.map(entries => assertEquals(entries.map(_._1), List(clusterA)))
      }
      totalAllocated <- allocations.get
      totalReleased <- releases.get
    } yield {
      assertEquals(totalAllocated, 1)
      assertEquals(totalReleased, 1)
    }
  }

  test("requestRefresh isolates and logs failing cell.refresh and supervisor.supervise failures") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val refreshError = new RuntimeException("refresh boom")
    val failingCell = new SnapshotCell[IO, GroupSnapshot] {
      private val snap = Snapshot.online(GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At)
      def get: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
      def refresh: IO[Snapshot[GroupSnapshot]] = IO.raiseError(refreshError)
      def invalidate: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
      def updates: Stream[IO, Snapshot[GroupSnapshot]] = Stream.empty
    }
    val profiles = new ClusterProfileSource[IO] {
      def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
      def all = IO.pure(List(viewA))
      def changes = Stream.empty
    }
    val makeCell = (_: ClusterId) =>
      Resource.eval(Ref.of[IO, Option[GroupSnapshot]](None).map(previous => (failingCell, previous)))

    for {
      refreshLogger <- FakeStructuredLogger[IO]
      captured <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, refreshLogger).use {
        snapshots =>
          for {
            accepted <- snapshots.requestRefresh(clusterA)
            _ <- waitUntil(
              refreshLogger.entries.map(_.exists(entry => entry.level == "warn"))
            )
          } yield (accepted, snapshots)
      }
      (acceptedWhileOpen, closedSnapshots) = captured
      acceptedAfterClose <- closedSnapshots.requestRefresh(clusterA)
      refreshEntries <- refreshLogger.entries

      supervisorLogger <- FakeStructuredLogger[IO]
      closedSupervisor <- Supervisor[IO].use(IO.pure)
      acceptedWithClosedSupervisor <- GroupSnapshots
        .resourceWithSupervisor[IO](
          profiles,
          makeCell,
          Resource.pure[IO, Supervisor[IO]](closedSupervisor),
          supervisorLogger
        )
        .use(_.requestRefresh(clusterA))
      supervisorEntries <- supervisorLogger.entries
    } yield {
      assertEquals(acceptedWhileOpen, true)
      assertEquals(acceptedAfterClose, false)
      assert(
        refreshEntries.exists(entry =>
          entry.level == "warn" &&
            entry.context.get("cluster.id").contains(clusterA.value) &&
            entry.throwable.contains(refreshError) &&
            entry.message.contains("refresh failed")
        ),
        clue = refreshEntries.map(e => s"${e.level} ${e.context} ${e.throwable}: ${e.message}").mkString("\n")
      )

      assertEquals(acceptedWithClosedSupervisor, false)
      assert(
        supervisorEntries.exists(entry =>
          entry.level == "warn" &&
            entry.context.get("cluster.id").contains(clusterA.value) &&
            entry.throwable.isDefined &&
            entry.message.contains("failed to schedule")
        ),
        clue =
          supervisorEntries.map(e => s"${e.level} ${e.context} ${e.throwable}: ${e.message}").mkString("\n")
      )
    }
  }

  test("invalidate clears state immediately and runs replacement scrape asynchronously") {
    val initialGroup = ConsumerRig.group("orders", committed = 100L, end = 200L)
    val postMutationGroup = ConsumerRig.group("orders", committed = 200L, end = 200L)

    TestControl.executeEmbed {
      for {
        listCalls <- Ref.of[IO, Int](0)
        secondStarted <- Deferred[IO, Unit]
        releaseSecond <- Deferred[IO, Unit]
        profiles <- ConsumerRig.profiles()
        port = new GroupAdminPort[IO] {
          def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] =
            listCalls.getAndUpdate(_ + 1).flatMap {
              case 0 => IO.pure(Right(ConsumerRig.listingOf(List(initialGroup))))
              case _ =>
                secondStarted.complete(()).void >>
                  releaseSecond.get.as(Right(ConsumerRig.listingOf(List(postMutationGroup))))
            }
          def describe(ids: List[GroupId]): IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
            listCalls.get.map {
              case 1 => Right(Map(initialGroup.groupId -> initialGroup))
              case _ => Right(Map(postMutationGroup.groupId -> postMutationGroup))
            }
          def exists(id: GroupId) = IO.pure(Right(true))
          def offsetWindow(group: GroupId, scope: ResetScope, at: Option[Instant]) =
            IO.pure(Right(OffsetWindow.Empty))
          def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]) = IO.pure(Right(()))
          def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]) = IO.pure(Right(()))
          def deleteGroup(id: GroupId) = IO.pure(Right(()))
        }
        observed <- ConsumerRig.snapshots(port, profiles).use { snapshots =>
          for {
            _ <- IO.sleep(1.second)
            cell <- snapshots.of(ConsumerRig.Cluster).map(_.getOrElse(fail("missing cell")))
            before <- cell.get
            invalidateTimed <- snapshots.invalidate(ConsumerRig.Cluster, "offset reset").timed
            immediatelyAfter <- cell.get
            previousImmediatelyAfter <- snapshots.previousOf(ConsumerRig.Cluster)
            _ <- secondStarted.get
            _ <- releaseSecond.complete(())
            _ <- IO.sleep(1.second)
            afterRefresh <- cell.get
          } yield (before, invalidateTimed._1, immediatelyAfter, previousImmediatelyAfter, afterRefresh)
        }
      } yield observed match {
        case (before, elapsed, immediatelyAfter, previousImmediatelyAfter, afterRefresh) =>
          assertEquals(before.value.map(_.summaries.head.totalLag), Some(Some(100L)))
          assertEquals(elapsed, Duration.Zero)
          assertEquals(immediatelyAfter.value, None)
          assertEquals(immediatelyAfter.status, SnapshotStatus.Initializing)
          assertEquals(previousImmediatelyAfter, None)
          assertEquals(afterRefresh.status, SnapshotStatus.Online)
          assertEquals(afterRefresh.value.map(_.summaries.head.totalLag), Some(Some(0L)))
      }
    }
  }

  test(
    "orphaned pre-invalidation loadOne finishing after post-invalidation refreshes cannot overwrite history"
  ) {
    val g1 = ConsumerRig.group("orders", committed = 100L, end = 600L)
    val gStale = ConsumerRig.group("orders", committed = 200L, end = 600L)
    val gPost1 = ConsumerRig.group("orders", committed = 500L, end = 600L)
    val gPost2 = ConsumerRig.group("orders", committed = 550L, end = 600L)
    val gPost3 = ConsumerRig.group("orders", committed = 580L, end = 600L)

    TestControl.executeEmbed {
      for {
        listCalls <- Ref.of[IO, Int](0)
        orphanedEntered <- Deferred[IO, Unit]
        releaseOrphaned <- Deferred[IO, Unit]
        post1Done <- Deferred[IO, Unit]
        pass5Entered <- Deferred[IO, Unit]
        releasePass5 <- Deferred[IO, Unit]
        profiles <- ConsumerRig.profiles()
        port = new GroupAdminPort[IO] {
          private def groupFor(call: Int): ConsumerGroup = call match {
            case 0 => g1
            case 1 => gStale
            case 2 => gPost1
            case 3 => gPost2
            case _ => gPost3
          }

          def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] =
            listCalls.getAndUpdate(_ + 1).flatMap { call =>
              if call == 1 then
                orphanedEntered.complete(()).void >>
                  releaseOrphaned.get.as(Right(ConsumerRig.listingOf(List(gStale))))
              else if call == 2 then
                post1Done.complete(()).void.as(Right(ConsumerRig.listingOf(List(gPost1))))
              else if call == 4 then
                pass5Entered.complete(()).void >>
                  releasePass5.get.as(Right(ConsumerRig.listingOf(List(gPost3))))
              else IO.pure(Right(ConsumerRig.listingOf(List(groupFor(call)))))
            }

          def describe(ids: List[GroupId]): IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
            listCalls.get.map { count =>
              val group = groupFor(math.max(0, count - 1))
              Right(Map(group.groupId -> group))
            }

          def exists(id: GroupId) = IO.pure(Right(true))
          def offsetWindow(group: GroupId, scope: ResetScope, at: Option[Instant]) =
            IO.pure(Right(OffsetWindow.Empty))
          def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]) = IO.pure(Right(()))
          def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]) = IO.pure(Right(()))
          def deleteGroup(id: GroupId) = IO.pure(Right(()))
        }
        observed <- ConsumerRig.snapshots(port, profiles).use { snapshots =>
          for {
            // Pass 1 populates initial pre-mutation snapshot (version 1).
            _ <- IO.sleep(1.second)
            cell <- snapshots.of(ConsumerRig.Cluster).map(_.getOrElse(fail("missing cell")))
            // Pass 2 starts pre-invalidation refresh and blocks mid-flight.
            orphanedFiber <- cell.refresh.start
            _ <- orphanedEntered.get
            // Invalidate while Pass 2 is in flight; triggers post-invalidation Pass 3 (gPost1).
            _ <- snapshots.invalidate(ConsumerRig.Cluster, "offset reset")
            _ <- post1Done.get
            _ <- IO.sleep(1.second)
            afterPost1 <- cell.get
            prevAfterPost1 <- snapshots.previousOf(ConsumerRig.Cluster)
            // Pass 4 (post-invalidation #2, gPost2): previous becomes gPost1, current becomes gPost2.
            _ <- IO.sleep(1.second)
            afterPost2 <- cell.refresh
            prevAfterPost2 <- snapshots.previousOf(ConsumerRig.Cluster)
            // Let orphaned Pass 2 complete late with stale pre-invalidation data. Once its loadOne
            // finishes, SnapshotCell retries Pass 5 and parks at `pass5Entered`, proving Pass 2's
            // history commit path has already executed without overwriting post-invalidation state.
            _ <- releaseOrphaned.complete(())
            _ <- pass5Entered.get
            afterOrphanedFinished <- cell.get
            prevAfterOrphanedFinished <- snapshots.previousOf(ConsumerRig.Cluster)
            // Unblock Pass 5: it must continue cleanly from post-invalidation history (version 3 -> 4).
            _ <- IO.sleep(1.second)
            _ <- releasePass5.complete(())
            afterPost3 <- orphanedFiber.joinWithNever
            prevAfterPost3 <- snapshots.previousOf(ConsumerRig.Cluster)
          } yield (
            afterPost1,
            prevAfterPost1,
            afterPost2,
            prevAfterPost2,
            afterOrphanedFinished,
            prevAfterOrphanedFinished,
            afterPost3,
            prevAfterPost3
          )
        }
      } yield observed match {
        case (
              afterPost1,
              prevAfterPost1,
              afterPost2,
              prevAfterPost2,
              afterOrphanedFinished,
              prevAfterOrphanedFinished,
              afterPost3,
              prevAfterPost3
            ) =>
          // Versions stay strictly monotonic across invalidation: pre-invalidation Pass 1 was v1,
          // so post-invalidation Pass 3 starts at v2 rather than colliding with v1.
          assertEquals(afterPost1.value.map(_.version), Some(2L))
          assertEquals(prevAfterPost1, None)
          assertEquals(afterPost2.value.map(_.version), Some(3L))
          assertEquals(prevAfterPost2.map(_.version), Some(2L))
          // Neither current nor previous was corrupted by the orphaned pre-invalidation load.
          assertEquals(afterOrphanedFinished.value.map(_.version), Some(3L))
          assertEquals(prevAfterOrphanedFinished.map(_.version), Some(2L))
          assertEquals(prevAfterOrphanedFinished.map(_.summaries.head.totalLag), Some(Some(100L)))
          // Pass 5 advances cleanly from version 3 to version 4 with previous = version 3.
          assertEquals(afterPost3.value.map(_.version), Some(4L))
          assertEquals(prevAfterPost3.map(_.version), Some(3L))
          assertEquals(prevAfterPost3.map(_.summaries.head.totalLag), Some(Some(50L)))
      }
    }
  }

  test(
    "invalidate preserves monotonic snapshot versions so LagPollUseCase returns full resync after reload"
  ) {
    val beforeReset = ConsumerRig.group("orders", committed = 100L, end = 200L)
    val deletedGroup = ConsumerRig.group("ephemeral", committed = 50L, end = 100L)
    val afterReset = ConsumerRig.group("orders", committed = 200L, end = 200L)

    TestControl.executeEmbed {
      for {
        phase <- Ref.of[IO, Int](0)
        profiles <- ConsumerRig.profiles()
        port = new GroupAdminPort[IO] {
          def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] =
            phase.get.map {
              case 0 => Right(ConsumerRig.listingOf(List(beforeReset, deletedGroup)))
              case _ => Right(ConsumerRig.listingOf(List(afterReset)))
            }
          def describe(ids: List[GroupId]): IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
            phase.get.map {
              case 0 => Right(Map(beforeReset.groupId -> beforeReset, deletedGroup.groupId -> deletedGroup))
              case _ => Right(Map(afterReset.groupId -> afterReset))
            }
          def exists(id: GroupId) = IO.pure(Right(true))
          def offsetWindow(group: GroupId, scope: ResetScope, at: Option[Instant]) =
            IO.pure(Right(OffsetWindow.Empty))
          def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]) = IO.pure(Right(()))
          def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]) = IO.pure(Right(()))
          def deleteGroup(id: GroupId) = IO.pure(Right(()))
        }
        observed <- ConsumerRig.snapshots(port, profiles).use { snapshots =>
          val lagPoll = LagPollUseCase.make[IO](snapshots, 30.seconds, IO.pure(None))
          for {
            _ <- IO.sleep(1.second)
            cell <- snapshots.of(ConsumerRig.Cluster).map(_.getOrElse(fail("missing cell")))
            v1 <- cell.get
            initialPoll <- lagPoll.poll(ConsumerRig.Cluster, Set.empty, None)
            _ <- phase.set(1)
            _ <- snapshots.invalidate(ConsumerRig.Cluster, "group deleted and offsets reset")
            _ <- IO.sleep(1.second)
            v2 <- cell.get
            postMutationPoll <- lagPoll.poll(
              ConsumerRig.Cluster,
              Set.empty,
              initialPoll.toOption.map(_.token.value)
            )
          } yield (v1, initialPoll, v2, postMutationPoll)
        }
      } yield observed match {
        case (v1, initialPoll, v2, postMutationPoll) =>
          assertEquals(v1.value.map(_.version), Some(1L))
          assertEquals(initialPoll.map(_.token), Right(LagToken.of(ConsumerRig.Cluster, 1L)))
          assertEquals(v2.value.map(_.version), Some(2L))

          val view = postMutationPoll.getOrElse(fail(s"post-mutation poll failed: $postMutationPoll"))
          assertEquals(view.full, true, "poll with pre-invalidation v1 token must force a full resync")
          assertEquals(view.token, LagToken.of(ConsumerRig.Cluster, 2L))
          assertEquals(view.changed.map(u => (u.groupId.value, u.totalLag)), List(("orders", Some(0L))))
          assertEquals(view.gone, Nil)
      }
    }
  }

  private def waitUntil(check: IO[Boolean]): IO[Unit] =
    check.flatMap {
      case true => IO.unit
      case false => IO.cede >> waitUntil(check)
    }

  private def blockedPort(started: IO[Unit], cancelled: IO[Unit]): GroupAdminPort[IO] =
    new GroupAdminPort[IO] {
      def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] =
        (started >> IO.never[Either[KuiError, GroupListingPage]]).onCancel(cancelled)
      def describe(ids: List[GroupId]) = IO.pure(Right(Map.empty[GroupId, ConsumerGroup]))
      def exists(id: GroupId) = IO.pure(Right(true))
      def offsetWindow(group: GroupId, scope: ResetScope, at: Option[Instant]) =
        IO.pure(Right(OffsetWindow.Empty))
      def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]) = IO.pure(Right(()))
      def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]) = IO.pure(Right(()))
      def deleteGroup(id: GroupId) = IO.pure(Right(()))
    }

  test("failing logger during profile-change error recovery does not terminate dynamic reconciliation") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val viewB = ClusterProfileView(clusterB, "Cluster B", readOnly = false)
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("log sink down"))

    for {
      queue <- Queue.unbounded[IO, Option[ClusterId]]
      reads <- Ref.of[IO, Int](0)
      syncedB <- Deferred[IO, Unit]
      profiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
        def all: IO[List[ClusterProfileView]] =
          reads.getAndUpdate(_ + 1).flatMap {
            case 0 => IO.pure(List(viewA))
            case 1 => IO.raiseError(new RuntimeException("transient profile failure"))
            case _ => IO.pure(List(viewA, viewB))
          }
        def changes: Stream[IO, ClusterId] = Stream.fromQueueNoneTerminated(queue)
      }
      makeCell = (cluster: ClusterId) =>
        Resource.eval {
          for {
            previous <- Ref.of[IO, Option[GroupSnapshot]](None)
            _ <- if cluster == clusterB then syncedB.complete(()).void else IO.unit
          } yield (
            SnapshotCell.constant[IO, GroupSnapshot](GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At),
            previous
          )
        }
      hasB <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, failingLogger).use { snapshots =>
        for {
          _ <- queue.offer(Some(clusterA))
          _ <- queue.offer(Some(clusterB))
          _ <- syncedB.get
          _ <- waitUntil(snapshots.of(clusterB).map(_.isDefined))
          _ <- queue.offer(None)
          cellB <- snapshots.of(clusterB)
        } yield cellB.isDefined
      }
      // Also verify outer stream failure with failing logger shuts down cleanly without crashing teardown.
      failingStreamProfiles = new ClusterProfileSource[IO] {
        def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
        def all: IO[List[ClusterProfileView]] = IO.pure(List(viewA))
        def changes: Stream[IO, ClusterId] = Stream.raiseError[IO](new RuntimeException("change stream died"))
      }
      outerOk <- GroupSnapshots
        .resourceWithCellFactory[IO](failingStreamProfiles, makeCell, failingLogger)
        .use(_.of(clusterA).map(_.isDefined))
    } yield {
      assert(hasB, "cluster-b was never reconciled when logger failed on reconciliation error")
      assert(outerOk, "initial cluster-a should remain available when change stream and logger both fail")
    }
  }

  test(
    "requestRefresh deduplicates concurrent refreshes per cluster and allows a new refresh after completion"
  ) {
    val clusterA = ClusterId.unsafe("cluster-a")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val snap = Snapshot.online(GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At)

    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        superviseCalls <- Ref.of[IO, Int](0)
        refreshCalls <- Ref.of[IO, Int](0)
        firstStarted <- Deferred[IO, Unit]
        releaseFirst <- Deferred[IO, Unit]
        secondStarted <- Deferred[IO, Unit]
        releaseSecond <- Deferred[IO, Unit]
        cell = new SnapshotCell[IO, GroupSnapshot] {
          def get: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
          def refresh: IO[Snapshot[GroupSnapshot]] =
            refreshCalls.getAndUpdate(_ + 1).flatMap {
              case 0 => firstStarted.complete(()) >> releaseFirst.get.as(snap)
              case _ => secondStarted.complete(()) >> releaseSecond.get.as(snap)
            }
          def invalidate: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
          def updates: Stream[IO, Snapshot[GroupSnapshot]] = Stream.empty
        }
        countingSupervisor = Supervisor[IO].map { underlying =>
          new Supervisor[IO] {
            def supervise[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
              superviseCalls.update(_ + 1) >> underlying.supervise(fa)
          }
        }
        profiles = new ClusterProfileSource[IO] {
          def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
          def all = IO.pure(List(viewA))
          def changes = Stream.empty
        }
        makeCell = (_: ClusterId) =>
          Resource.eval(Ref.of[IO, Option[GroupSnapshot]](None).map(prev => (cell, prev)))
        observed <- GroupSnapshots
          .resourceWithSupervisor[IO](profiles, makeCell, countingSupervisor, logger)
          .use { snapshots =>
            for {
              firstBatch <- List.fill(10)(snapshots.requestRefresh(clusterA)).parSequence
              _ <- firstStarted.get
              moreWhileInFlight <- List.fill(5)(snapshots.requestRefresh(clusterA)).sequence
              spawnedDuringFirst <- superviseCalls.get
              _ <- releaseFirst.complete(())
              _ <- IO.sleep(1.milli)
              afterComplete <- snapshots.requestRefresh(clusterA)
              _ <- secondStarted.get
              spawnedDuringSecond <- superviseCalls.get
              _ <- releaseSecond.complete(())
              totalRefreshes <- refreshCalls.get
            } yield (
              firstBatch,
              moreWhileInFlight,
              spawnedDuringFirst,
              afterComplete,
              spawnedDuringSecond,
              totalRefreshes
            )
          }
      } yield observed match {
        case (
              firstBatch,
              moreWhileInFlight,
              spawnedDuringFirst,
              afterComplete,
              spawnedDuringSecond,
              totalRefreshes
            ) =>
          assert(firstBatch.forall(identity), firstBatch.toString)
          assert(moreWhileInFlight.forall(identity), moreWhileInFlight.toString)
          assertEquals(spawnedDuringFirst, 1, "concurrent requestRefresh calls must spawn only one fiber")
          assertEquals(afterComplete, true)
          assertEquals(spawnedDuringSecond, 2, "a new refresh must be allowed once the previous completed")
          assertEquals(totalRefreshes, 2)
      }
    }
  }

  test(
    "removing a cluster in sync cancels and awaits its in-flight forced refresh before release without disturbing siblings"
  ) {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val viewB = ClusterProfileView(clusterB, "Cluster B", readOnly = false)
    val snap = Snapshot.online(GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At)

    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        queue <- Queue.unbounded[IO, Option[ClusterId]]
        currentProfiles <- Ref.of[IO, List[ClusterProfileView]](List(viewA, viewB))
        events <- Ref.of[IO, List[String]](Nil)
        refreshAStarted <- Deferred[IO, Unit]
        refreshBStarted <- Deferred[IO, Unit]
        releaseB <- Deferred[IO, Unit]
        releasedA <- Deferred[IO, Unit]
        refreshBCanceled <- Ref.of[IO, Boolean](false)
        profiles = new ClusterProfileSource[IO] {
          def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
          def all = currentProfiles.get
          def changes = Stream.fromQueueNoneTerminated(queue)
        }
        makeCell = (cluster: ClusterId) =>
          Resource.make(
            Ref.of[IO, Option[GroupSnapshot]](None).map { previous =>
              val cell = new SnapshotCell[IO, GroupSnapshot] {
                def get: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
                def refresh: IO[Snapshot[GroupSnapshot]] =
                  if cluster == clusterA then
                    (refreshAStarted.complete(()) >> IO.never[Snapshot[GroupSnapshot]])
                      .onCancel(events.update(_ :+ "refresh-a-canceled"))
                  else
                    (refreshBStarted.complete(()) >> releaseB.get.as(snap))
                      .onCancel(refreshBCanceled.set(true))
                def invalidate: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
                def updates: Stream[IO, Snapshot[GroupSnapshot]] = Stream.empty
              }
              (cell, previous)
            }
          )(_ =>
            if cluster == clusterA then events.update(_ :+ "release-a") >> releasedA.complete(()).void
            else IO.unit
          )
        observed <- GroupSnapshots.resourceWithCellFactory[IO](profiles, makeCell, logger).use { snapshots =>
          for {
            reqA <- snapshots.requestRefresh(clusterA)
            reqB <- snapshots.requestRefresh(clusterB)
            _ <- refreshAStarted.get
            _ <- refreshBStarted.get
            _ <- currentProfiles.set(List(viewB))
            _ <- queue.offer(Some(clusterA))
            _ <- releasedA.get
            eventsAfterRemoval <- events.get
            bCanceledAfterRemoval <- refreshBCanceled.get
            retryA <- snapshots.requestRefresh(clusterA)
            _ <- releaseB.complete(())
            _ <- queue.offer(None)
          } yield (reqA, reqB, eventsAfterRemoval, bCanceledAfterRemoval, retryA)
        }
      } yield observed match {
        case (reqA, reqB, eventsAfterRemoval, bCanceledAfterRemoval, retryA) =>
          assertEquals(reqA, true)
          assertEquals(reqB, true)
          assertEquals(
            eventsAfterRemoval,
            List("refresh-a-canceled", "release-a"),
            "in-flight forced refresh must be canceled and awaited before releasing the cell"
          )
          assertEquals(bCanceledAfterRemoval, false, "sibling cluster refresh must not be canceled")
          assertEquals(retryA, false, "removed cluster must reject further requestRefresh calls")
      }
    }
  }

  test("concurrent cluster removal while requestRefresh is spawning cancels the fiber before cell release") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val viewA = ClusterProfileView(clusterA, "Cluster A", readOnly = false)
    val snap = Snapshot.online(GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At)

    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        queue <- Queue.unbounded[IO, Option[ClusterId]]
        currentProfiles <- Ref.of[IO, List[ClusterProfileView]](List(viewA))
        events <- Ref.of[IO, List[String]](Nil)
        superviseEntered <- Deferred[IO, Unit]
        allowSupervise <- Deferred[IO, Unit]
        refreshStarted <- Deferred[IO, Unit]
        cell = new SnapshotCell[IO, GroupSnapshot] {
          def get: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
          def refresh: IO[Snapshot[GroupSnapshot]] =
            (refreshStarted.complete(()) >> IO.never[Snapshot[GroupSnapshot]])
              .onCancel(events.update(_ :+ "refresh-canceled"))
          def invalidate: IO[Snapshot[GroupSnapshot]] = IO.pure(snap)
          def updates: Stream[IO, Snapshot[GroupSnapshot]] = Stream.empty
        }
        gatedSupervisor = Supervisor[IO].map { underlying =>
          new Supervisor[IO] {
            def supervise[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
              superviseEntered.complete(()) >> allowSupervise.get >> underlying.supervise(fa)
          }
        }
        profiles = new ClusterProfileSource[IO] {
          def profileOf(cluster: ClusterId) = IO.pure(Right(viewA))
          def all = currentProfiles.get
          def changes = Stream.fromQueueNoneTerminated(queue)
        }
        makeCell = (_: ClusterId) =>
          Resource.make(Ref.of[IO, Option[GroupSnapshot]](None).map(prev => (cell, prev)))(_ =>
            events.update(_ :+ "release")
          )
        observed <- GroupSnapshots
          .resourceWithSupervisor[IO](profiles, makeCell, gatedSupervisor, logger)
          .use { snapshots =>
            for {
              refreshFiber <- snapshots.requestRefresh(clusterA).start
              _ <- superviseEntered.get
              // Trigger cluster removal while requestRefresh is paused in Starting state.
              _ <- currentProfiles.set(Nil)
              _ <- queue.offer(Some(clusterA))
              _ <- waitUntil(snapshots.of(clusterA).map(_.isEmpty))
              // Release must NOT have run yet because closeEntry awaits the in-flight Starting fiber.
              eventsBeforeRelease <- events.get
              _ <- allowSupervise.complete(())
              accepted <- refreshFiber.joinWithNever
              _ <- waitUntil(events.get.map(_.contains("release")))
              finalEvents <- events.get
              _ <- queue.offer(None)
            } yield (eventsBeforeRelease, accepted, finalEvents)
          }
      } yield observed match {
        case (eventsBeforeRelease, accepted, finalEvents) =>
          assertEquals(eventsBeforeRelease, Nil, "entry.release must wait for in-flight spawn to finish")
          assertEquals(accepted, false, "requestRefresh racing with close must return false")
          assert(finalEvents.lastOption.contains("release"), finalEvents.toString)
      }
    }
  }
}
