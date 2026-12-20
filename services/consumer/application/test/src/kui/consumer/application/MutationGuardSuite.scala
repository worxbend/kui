package kui.consumer.application

import java.time.Instant

import scala.concurrent.duration.{Duration, DurationInt}

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{SnapshotCell, SnapshotStatus}
import kui.consumer.domain.*
import kui.kernel.error.KuiError
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId, Offset, TopicPartition}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationKind, MutationOutcome, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The guard's finalization contract, driven directly rather than through a use case.
  *
  * Once `op` has returned, the mutation may have been applied; from that point the audit record and the
  * snapshot invalidation have to happen exactly once whatever happens to the request fiber, and neither the
  * sink nor its fallback logger may replace the mutation's own answer.
  */
final class MutationGuardSuite extends KuiIOSuite {

  import ConsumerRig.*

  private val Resource: String = "payments"

  /** Records invalidations; `failWith` makes every invalidation raise instead. */
  final private class RecordingSnapshots(
      val invalidated: Ref[IO, List[ClusterId]],
      failWith: Option[Throwable]
  ) extends GroupSnapshots[IO] {
    def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] = IO.pure(None)
    def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] = IO.pure(Nil)
    def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
    def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
    def invalidate(cluster: ClusterId, reason: String): IO[Unit] =
      failWith.fold(invalidated.update(_ :+ cluster))(IO.raiseError)
  }

  private def recordingSnapshots(failWith: Option[Throwable] = None): IO[RecordingSnapshots] =
    Ref.of[IO, List[ClusterId]](Nil).map(new RecordingSnapshots(_, failWith))

  test("a cancellation requested while the success record is written still records Succeeded once") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        blocking = new AuditSink[IO] {
          def record(entry: MutationRecord): IO[Unit] =
            auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry)
        }
        source <- profiles()
        snapshots <- recordingSnapshots()
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](source, blocking, snapshots, logger)
        running <- guard
          .guard(Principal.Anonymous, Cluster, MutationKind.DeleteGroup, Resource, Map.empty, Map.empty)(
            IO.pure(().asRight[KuiError])
          )
          .start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        written <- records.get
        invalidated <- snapshots.invalidated.get
      } yield {
        assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
        // The invalidation is part of the same uncancelable tail: the next read must not serve the
        // pre-mutation snapshot just because the caller went away.
        assertEquals(invalidated, List(Cluster))
      }
    }
  }

  test("a cancelled operation is recorded as Unknown and does not invalidate the snapshot") {
    for {
      written <- audit
      source <- profiles()
      snapshots <- recordingSnapshots()
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](source, written, snapshots, logger)
      started <- Deferred[IO, Unit]
      running <- guard
        .guard(Principal.Anonymous, Cluster, MutationKind.ResetOffsets, Resource, Map.empty, Map.empty)(
          started.complete(()) >> IO.never[Either[KuiError, Unit]]
        )
        .start
      _ <- started.get
      _ <- running.cancel
      records <- written.written.get
      invalidated <- snapshots.invalidated.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(invalidated, Nil)
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the mutation's own result") {
    val broken = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }
    val logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    val failure = new RuntimeException("the admin client raised")

    for {
      source <- profiles()
      snapshots <- recordingSnapshots()
      guard = MutationGuard.make[IO](source, broken, snapshots, logger)
      succeeded <- guard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteGroup,
        Resource,
        Map.empty,
        Map.empty
      )(IO.pure(5.asRight[KuiError]))
      raised <- guard
        .guard(Principal.Anonymous, Cluster, MutationKind.DeleteGroup, Resource, Map.empty, Map.empty)(
          IO.raiseError[Either[KuiError, Int]](failure)
        )
        .attempt
    } yield {
      assertEquals(succeeded, Right(5))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a failing snapshot invalidation is logged and does not turn an applied mutation into an error") {
    for {
      written <- audit
      source <- profiles()
      snapshots <- recordingSnapshots(failWith = Some(new IllegalStateException("cell finalized")))
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](source, written, snapshots, logger)
      result <- guard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteOffsets,
        Resource,
        Map.empty,
        Map.empty
      )(IO.pure("done".asRight[KuiError]))
      records <- written.written.get
      entries <- logger.entries
    } yield {
      assertEquals(result, Right("done"))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(
        entries.filter(_.level == "warn").map(_.message),
        List("post-mutation consumer-group snapshot invalidation failed (IllegalStateException)")
      )
    }
  }

  test("a failing snapshot invalidation with a failing logger still returns the mutation's result") {
    for {
      written <- audit
      source <- profiles()
      snapshots <- recordingSnapshots(failWith = Some(new IllegalStateException("cell finalized")))
      guard = MutationGuard.make[IO](
        source,
        written,
        snapshots,
        new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      )
      result <- guard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteOffsets,
        Resource,
        Map.empty,
        Map.empty
      )(IO.pure("done".asRight[KuiError]))
    } yield assertEquals(result, Right("done"))
  }

  test("post-mutation invalidation does not block MutationGuard on a slow Kafka snapshot scrape") {
    val beforeGroup = ConsumerRig.group("orders", committed = 10L, end = 100L)
    val afterGroup = ConsumerRig.group("orders", committed = 100L, end = 100L)

    TestControl.executeEmbed {
      for {
        listCalls <- Ref.of[IO, Int](0)
        postMutationRefreshStarted <- Deferred[IO, Unit]
        releaseRefresh <- Deferred[IO, Unit]
        written <- audit
        source <- profiles()
        logger <- FakeStructuredLogger[IO]
        port = new GroupAdminPort[IO] {
          def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] =
            listCalls.getAndUpdate(_ + 1).flatMap {
              case 0 => IO.pure(Right(ConsumerRig.listingOf(List(beforeGroup))))
              case _ =>
                postMutationRefreshStarted.complete(()).void >>
                  releaseRefresh.get.as(Right(ConsumerRig.listingOf(List(afterGroup))))
            }
          def describe(ids: List[GroupId]): IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
            listCalls.get.map {
              case 1 => Right(Map(beforeGroup.groupId -> beforeGroup))
              case _ => Right(Map(afterGroup.groupId -> afterGroup))
            }
          def exists(id: GroupId) = IO.pure(Right(true))
          def offsetWindow(group: GroupId, scope: ResetScope, at: Option[Instant]) =
            IO.pure(Right(OffsetWindow.Empty))
          def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]) = IO.pure(Right(()))
          def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]) = IO.pure(Right(()))
          def deleteGroup(id: GroupId) = IO.pure(Right(()))
        }
        observed <- ConsumerRig.snapshots(port, source).use { snapshots =>
          val guard = MutationGuard.make[IO](source, written, snapshots, logger)
          for {
            _ <- IO.sleep(1.second)
            cell <- snapshots.of(Cluster).map(_.getOrElse(fail("missing cluster cell")))
            preMutation <- cell.get
            // MutationGuard must return immediately even though the replacement scrape is blocked.
            timedResult <- guard
              .guard(Principal.Anonymous, Cluster, MutationKind.ResetOffsets, Resource, Map.empty, Map.empty)(
                IO.pure("applied".asRight[KuiError])
              )
              .timed
            afterMutation <- cell.get
            _ <- postMutationRefreshStarted.get
            _ <- releaseRefresh.complete(())
            _ <- IO.sleep(1.second)
            afterRefresh <- cell.get
            records <- written.written.get
          } yield (preMutation, timedResult._1, timedResult._2, afterMutation, afterRefresh, records)
        }
      } yield observed match {
        case (preMutation, elapsed, result, afterMutation, afterRefresh, records) =>
          assertEquals(preMutation.status, SnapshotStatus.Online)
          assertEquals(elapsed, Duration.Zero)
          assertEquals(result, Right("applied"))
          assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
          assertEquals(afterMutation.value, None)
          assertEquals(afterMutation.status, SnapshotStatus.Initializing)
          assertEquals(afterRefresh.status, SnapshotStatus.Online)
          assertEquals(afterRefresh.value.map(_.summaries.head.totalLag), Some(Some(0L)))
      }
    }
  }

  test("a failing logger on read-only refusal still records Refused and returns KUI-READ-ONLY") {
    for {
      written <- audit
      source <- profiles(readOnly = true)
      snapshots <- recordingSnapshots()
      guard = MutationGuard.make[IO](
        source,
        written,
        snapshots,
        new FailingStructuredLogger[IO](new RuntimeException("log appender unavailable"))
      )
      answer <- guard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.ResetOffsets,
        Resource,
        Map.empty,
        Map.empty
      )(IO.raiseError[Either[KuiError, Unit]](new AssertionError("operation ran on read-only cluster")))
      records <- written.written.get
      invalidated <- snapshots.invalidated.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(kui.kernel.error.ErrorCode.ReadOnly))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(invalidated, Nil)
    }
  }

  test("MutationGuard sanitizes control characters and caps length in logger MDC and invalidation reason") {
    val injectedResource = "grp\r\nforged\u001b[31m\u0085\u2028\u2029" + ("x" * 600)
    for {
      written <- audit
      readOnlyProfiles <- profiles(readOnly = true)
      writableProfiles <- profiles(readOnly = false)
      logger <- FakeStructuredLogger[IO]
      invalidationReasons <- Ref.of[IO, List[String]](Nil)
      snapshots = new GroupSnapshots[IO] {
        def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] = IO.pure(None)
        def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] = IO.pure(Nil)
        def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
        def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
        def invalidate(cluster: ClusterId, reason: String): IO[Unit] = invalidationReasons.update(_ :+ reason)
      }
      readOnlyGuard = MutationGuard.make[IO](readOnlyProfiles, written, snapshots, logger)
      writableGuard = MutationGuard.make[IO](writableProfiles, written, snapshots, logger)
      _ <- readOnlyGuard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteGroup,
        injectedResource,
        Map.empty,
        Map.empty
      )(IO.pure(().asRight[KuiError]))
      _ <- writableGuard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteGroup,
        injectedResource,
        Map.empty,
        Map.empty
      )(IO.pure(().asRight[KuiError]))
      entries <- logger.entries
      reasons <- invalidationReasons.get
    } yield {
      val loggedResource = entries.head.context.getOrElse("resource", fail("missing resource MDC"))
      assert(loggedResource.endsWith("...(truncated)"), loggedResource)
      assert(loggedResource.contains("grp\\r\\nforged\\u001b[31m\\u0085\\u2028\\u2029"), loggedResource)
      assert(
        !loggedResource.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        loggedResource
      )
      assertEquals(reasons.size, 1)
      assert(reasons.head.endsWith("...(truncated)"), reasons.head)
      assert(
        !reasons.head.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        reasons.head
      )
    }
  }

  test("a synchronously throwing logger never aborts audit fallback, read-only refusal, or invalidation") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new RuntimeException("sync logger boom")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }
    val brokenSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }

    for {
      writable <- profiles(readOnly = false)
      readOnly <- profiles(readOnly = true)
      written <- audit
      failingSnapshots <- recordingSnapshots(failWith = Some(new IllegalStateException("cell closed")))
      sinkFallbackGuard = MutationGuard.make[IO](writable, brokenSink, failingSnapshots, throwingLogger)
      readOnlyGuard = MutationGuard.make[IO](readOnly, written, failingSnapshots, throwingLogger)
      applied <- sinkFallbackGuard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.DeleteGroup,
        Resource,
        Map.empty,
        Map.empty
      )(IO.pure("ok".asRight[KuiError]))
      refused <- readOnlyGuard.guard(
        Principal.Anonymous,
        Cluster,
        MutationKind.ResetOffsets,
        Resource,
        Map.empty,
        Map.empty
      )(IO.raiseError[Either[KuiError, Unit]](new AssertionError("should not run")))
      records <- written.written.get
    } yield {
      assertEquals(applied, Right("ok"))
      assertEquals(refused.left.map(_.code), Left(kui.kernel.error.ErrorCode.ReadOnly))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }
}
