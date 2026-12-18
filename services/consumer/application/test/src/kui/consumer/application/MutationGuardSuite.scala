package kui.consumer.application

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import cats.syntax.all.*

import kui.cache.SnapshotCell
import kui.kernel.ClusterId
import kui.kernel.error.KuiError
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
}
