package kui.consumer.application

import java.time.Instant

import cats.effect.kernel.Resource
import cats.effect.std.{Queue, Supervisor}
import cats.effect.{Deferred, IO, Ref}
import fs2.Stream

import kui.cache.{Snapshot, SnapshotCell}
import kui.consumer.domain.*
import kui.kernel.error.KuiError
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId, Offset, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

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
}
