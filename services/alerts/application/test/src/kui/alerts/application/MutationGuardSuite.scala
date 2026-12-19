package kui.alerts.application

import scala.concurrent.duration.DurationInt

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import munit.CatsEffectSuite

import kui.kernel.error.{ErrorCode, KuiError}
import kui.security.audit.MutationOutcome
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The guard's finalization contract, driven directly.
  *
  * Once the store may have closed the event, the acknowledgement's audit record has to be written exactly
  * once whatever happens to the request fiber, and neither the sink nor its fallback logger may replace the
  * operation's own answer.
  */
final class MutationGuardSuite extends CatsEffectSuite {

  import AlertsRig.*

  private val Resource: String = "disk-usage.broker-1.0"

  final private class BlockingSink(
      val started: Deferred[IO, Unit],
      val release: Deferred[IO, Unit],
      val written: Ref[IO, List[AcknowledgementRecord]]
  ) extends AcknowledgementSink[IO] {
    def record(entry: AcknowledgementRecord): IO[Unit] =
      started.complete(()) >> release.get >> written.update(_ :+ entry)
  }

  private def blockingSink: IO[BlockingSink] =
    for {
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      written <- Ref.of[IO, List[AcknowledgementRecord]](Nil)
    } yield new BlockingSink(started, release, written)

  private def cancelMidWrite(
      sink: BlockingSink,
      attempt: IO[Either[KuiError, Unit]]
  ): IO[List[MutationOutcome]] =
    for {
      running <- attempt.start
      _ <- sink.started.get
      cancelling <- running.cancel.start
      _ <- IO.sleep(1.milli)
      _ <- sink.release.complete(())
      _ <- cancelling.joinWithNever
      written <- sink.written.get
    } yield written.map(_.outcome)

  test("a cancellation requested while the success record is written still records Succeeded once") {
    TestControl.executeEmbed {
      for {
        sink <- blockingSink
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](new Profiles, sink, logger)
        outcomes <- cancelMidWrite(sink, guard.guard(caller, cluster, Resource)(IO.pure(Right(()))))
      } yield assertEquals(outcomes, List(MutationOutcome.Succeeded))
    }
  }

  test("a cancellation requested while a read-only refusal is written still records the refusal") {
    TestControl.executeEmbed {
      for {
        sink <- blockingSink
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](new Profiles, sink, logger)
        outcomes <- cancelMidWrite(
          sink,
          guard.guard(caller, readOnlyCluster, Resource)(
            IO.raiseError[Either[KuiError, Unit]](new AssertionError("the store must not be touched"))
          )
        )
      } yield assertEquals(outcomes, List(MutationOutcome.Refused))
    }
  }

  test("a raised store failure is audited as Failed and the original throwable reaches the caller") {
    val failure = new RuntimeException("the store is closed")
    for {
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      raised <- guard.guard(caller, cluster, Resource)(IO.raiseError[Either[KuiError, Unit]](failure)).attempt
      records <- audit.written.get
    } yield {
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(records.head.detail.get("reason"), Some(s"${ErrorCode.Internal.wire}: RuntimeException"))
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the operation's own result") {
    val broken = new AcknowledgementSink[IO] {
      def record(entry: AcknowledgementRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException("disk full"))
    }
    val guard = MutationGuard.make[IO](
      new Profiles,
      broken,
      new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    )
    val failure = new RuntimeException("the store is closed")

    for {
      succeeded <- guard.guard(caller, cluster, Resource)(IO.pure(Right(4): Either[KuiError, Int]))
      raised <- guard.guard(caller, cluster, Resource)(IO.raiseError[Either[KuiError, Int]](failure)).attempt
    } yield {
      assertEquals(succeeded, Right(4))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a failing pre-audit logger on read-only refusal still returns KUI-READ-ONLY and audits Refused") {
    for {
      audit <- RecordingSink.create
      logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      result <- guard.guard(caller, readOnlyCluster, Resource)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("the store must not be touched"))
      )
      records <- audit.written.get
    } yield {
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.ReadOnly))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }
}
