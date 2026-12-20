package kui.message.application.produce

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.testkit.TestControl

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** What the audit trail is allowed to claim about a produce nobody waited for.
  *
  * `MutationOutcome.Unknown`'s scaladoc in `libs/security-core` states the rule: "Kafka gives no guarantee
  * that it was *not* applied, so a record claiming either would be a lie." This guard's own comment repeated
  * the argument and then wrote `Failed` anyway, which is exactly such a claim — it tells an operator a
  * produce did not happen when it may well have. `services/consumer`'s copy of the same guard has always
  * written `Unknown` and has a case for it; these two never did, and turning this arm into `Succeeded` left
  * `./mill services.message.__.test` at 183/183 green.
  */
final class MutationAuditSuite extends KuiIOSuite {

  private val Caller: Principal = Principal.Anonymous

  /** A sink that signals when a write begins and holds it open until released. */
  final private class BlockingAudit(
      val started: Deferred[IO, Unit],
      val release: Deferred[IO, Unit],
      val entries: Ref[IO, List[MutationRecord]]
  ) extends AuditSink[IO] {
    def record(entry: MutationRecord): IO[Unit] =
      started.complete(()) >> release.get >> entries.update(_ :+ entry)
  }

  private def blockingAudit: IO[BlockingAudit] =
    for {
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      entries <- Ref.of[IO, List[MutationRecord]](Nil)
    } yield new BlockingAudit(started, release, entries)

  /** Runs `attempt` on a fiber, requests its cancellation while the sink is mid-write, then lets the write
    * finish. Under `TestControl` the virtual sleep orders the cancellation request before the release.
    */
  private def cancelMidWrite(
      audit: BlockingAudit,
      attempt: IO[Either[KuiError, Unit]]
  ): IO[List[MutationRecord]] =
    for {
      running <- attempt.start
      _ <- audit.started.get
      cancelling <- running.cancel.start
      _ <- IO.sleep(1.milli)
      _ <- audit.release.complete(())
      _ <- cancelling.joinWithNever
      written <- audit.entries.get
    } yield written

  test("a cancellation requested while the success record is written still records Succeeded once") {
    TestControl.executeEmbed {
      for {
        audit <- blockingAudit
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
        written <- cancelMidWrite(
          audit,
          guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
            IO.pure(Right(()): Either[KuiError, Unit])
          )
        )
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("a cancellation requested while a read-only refusal is written still records the refusal") {
    TestControl.executeEmbed {
      for {
        audit <- blockingAudit
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = true), audit, logger)
        written <- cancelMidWrite(
          audit,
          guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
            IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
          )
        )
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("a cancellation requested while an unknown-cluster failure is written still records it") {
    TestControl.executeEmbed {
      for {
        audit <- blockingAudit
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard
          .make[IO](new ProduceRig.Profiles(readOnly = false, known = false), audit, logger)
        written <- cancelMidWrite(
          audit,
          guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
            IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
          )
        )
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Failed))
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the mutation's own result") {
    val broken = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }
    val guard = MutationGuard.make[IO](
      new ProduceRig.Profiles(readOnly = false),
      broken,
      new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    )
    val failure = new RuntimeException("the producer threw")

    for {
      succeeded <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Right(3): Either[KuiError, Int])
      )
      raised <- guard
        .guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.raiseError[Either[KuiError, Int]](failure)
        )
        .attempt
    } yield {
      assertEquals(succeeded, Right(3))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a cancelled mutation is recorded as unknown, and never as a success or a failure") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      started <- Deferred[IO, Unit]
      running <- guard
        .guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          started.complete(()) >> IO.never[Either[KuiError, Unit]]
        )
        .start
      _ <- started.get
      _ <- running.cancel
      records <- audit.entries.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(
        records.head.detail.get("reason"),
        Some("the operation was cancelled after the request was sent")
      )
    }
  }

  test("a mutation whose client raised is recorded as failed, because KUI knows it did not complete") {
    // The arm beside the cancelled one, so that repairing the classification did not simply flatten the
    // two into one answer: an error is a fact, and a cancellation is the absence of one.
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      result <- guard
        .guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.raiseError[Either[KuiError, Unit]](new RuntimeException("the producer threw"))
        )
        .attempt
      records <- audit.entries.get
    } yield {
      assert(result.isLeft, "an operation that raised must not be reported as an answer")
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(records.head.detail.get("reason"), Some("RuntimeException"))
    }
  }

  test("an uncaught exception carrying secrets does not leak its message into audit detail") {
    val secret = "sasl.jaas.config=super-secret-password-12345"
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      result <- guard
        .guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.raiseError[Either[KuiError, Unit]](new IllegalStateException(s"broker auth failed: $secret"))
        )
        .attempt
      records <- audit.entries.get
    } yield {
      assert(result.isLeft)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(records.head.detail.get("reason"), Some("IllegalStateException"))
      assert(!records.head.detail.values.exists(_.contains(secret)), s"secret leaked: ${records.head.detail}")
    }
  }

  test("an audit sink failure does not leak exception messages into error logs") {
    val secret = "audit-sink-token-xyz-98765"
    val failingAudit = new kui.security.audit.AuditSink[IO] {
      def record(entry: kui.security.audit.MutationRecord): IO[Unit] =
        IO.raiseError(new IllegalArgumentException(s"sink rejected $secret"))
    }
    for {
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), failingAudit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Right(()): Either[KuiError, Unit])
      )
      logged <- logger.entries
    } yield {
      assertEquals(result, Right(()))
      assertEquals(logged.map(_.level), List("error"))
      assert(logged.head.message.contains("IllegalArgumentException"), logged.head.message)
      assert(!logged.head.message.contains(secret), s"secret leaked into log: ${logged.head.message}")
    }
  }

  test("a mutation that succeeded is recorded as succeeded") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Right(()): Either[KuiError, Unit])
      )
      records <- audit.entries.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("a read-only cluster is refused and the refusal is recorded, not the cancellation vocabulary") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = true), audit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
      )
      records <- audit.entries.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("an unknown cluster is refused before anything runs, and recorded as a failure") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false, known = false), audit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
      )
      records <- audit.entries.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
    }
  }

  test("a read-only refusal is recorded once and answered as KUI-READ-ONLY even when the logger fails") {
    // The refusal arm logged first and wrote second, unguarded: a failing logger skipped the audit record
    // and the request answered 500 instead of the refusal it had already decided on.
    for {
      audit <- ProduceRig.RecordingAudit.make
      guard = MutationGuard.make[IO](
        new ProduceRig.Profiles(readOnly = true),
        audit,
        new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      )
      result <- guard
        .guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
        )
        .attempt
      records <- audit.entries.get
    } yield {
      assertEquals(result.map(_.left.map(_.code)), Right(Left(ErrorCode.ReadOnly)))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("the read-only refusal is the shared policy's, word for word, in the answer and in the record") {
    val expected = MutationAuditPolicy.readOnlyRefusal("Quickstart (local)", MutationKind.Resend.operation)

    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = true), audit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Resend, ProduceRig.Topic.value)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation must not run"))
      )
      records <- audit.entries.get
    } yield {
      assertEquals(
        result.left.map(error => (error.code, error.message)),
        Left((expected.code, expected.message))
      )
      assertEquals(records.flatMap(_.detail.get("reason")), List(expected.message))
    }
  }

  test("a mutation that timed out is recorded as unknown, because it may well have been applied") {
    // The shared policy's rule, which this guard's own copy of it did not have: a timeout is reported
    // after the request reached the broker, and nothing says it was not applied.
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      result <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Left(InfrastructureError.Timeout("produce", 30_000L)): Either[KuiError, Unit])
      )
      records <- audit.entries.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.Timeout))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
    }
  }

  test("a typed error is recorded as refused when it is a 4xx and as failed when it is a 5xx") {
    def recorded(error: KuiError): IO[List[MutationOutcome]] =
      for {
        audit <- ProduceRig.RecordingAudit.make
        logger <- FakeStructuredLogger[IO]
        guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
        _ <- guard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.pure(Left(error): Either[KuiError, Unit])
        )
        records <- audit.entries.get
      } yield records.map(_.outcome)

    for {
      refused <- recorded(ApplicationError.Refused(ErrorCode.InvalidState, "the topic is being deleted"))
      failed <- recorded(InfrastructureError.Unreachable("kafka", "connection refused"))
    } yield {
      assertEquals(refused, List(MutationOutcome.Refused))
      assertEquals(failed, List(MutationOutcome.Failed))
    }
  }

  test("guardPrepared does not write an Unknown audit record when cancelled during prepare") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      prepareStarted <- Deferred[IO, Unit]
      dispatched <- Ref.of[IO, Boolean](false)
      running <- guard
        .guardPrepared(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          prepareStarted.complete(()) >> IO.never[Either[KuiError, Int]]
        )(_ => dispatched.set(true).as(Right(()): Either[KuiError, Unit]))
        .start
      _ <- prepareStarted.get
      _ <- running.cancel
      records <- audit.entries.get
      wasDispatched <- dispatched.get
    } yield {
      assertEquals(records, Nil)
      assert(!wasDispatched, "dispatch must not run when prepare was cancelled")
    }
  }

  test("guardPrepared writes Unknown when cancelled during dispatch and audits prepare refusals and errors") {
    val refusal = ApplicationError.Invalid("bad input", Nil)
    val boom = new IllegalStateException("prepare failed")

    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      dispatchStarted <- Deferred[IO, Unit]
      running <- guard
        .guardPrepared(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.pure(Right(42): Either[KuiError, Int])
        )(_ => dispatchStarted.complete(()) >> IO.never[Either[KuiError, Unit]])
        .start
      _ <- dispatchStarted.get
      _ <- running.cancel
      refused <- guard.guardPrepared(
        Caller,
        ProduceRig.Cluster,
        MutationKind.Produce,
        ProduceRig.Topic.value
      )(
        IO.pure(Left(refusal): Either[KuiError, Int])
      )(_ => IO.raiseError[Either[KuiError, Unit]](new AssertionError("dispatch must not run on Left")))
      errored <- guard
        .guardPrepared(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          IO.raiseError[Either[KuiError, Int]](boom)
        )(_ => IO.raiseError[Either[KuiError, Unit]](new AssertionError("dispatch must not run on error")))
        .attempt
      records <- audit.entries.get
    } yield {
      assertEquals(refused, Left(refusal))
      assert(errored.left.exists(_ eq boom))
      assertEquals(
        records.map(_.outcome),
        List(MutationOutcome.Unknown, MutationOutcome.Refused, MutationOutcome.Failed)
      )
    }
  }

  test("guardPreparedResource releases acquired resource without Unknown when cancelled during prepare") {
    for {
      audit <- ProduceRig.RecordingAudit.make
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), audit, logger)
      released <- Ref.of[IO, Boolean](false)
      prepareBlocked <- Deferred[IO, Unit]
      prepareRes = Resource
        .make(IO.unit)(_ => released.set(true))
        .evalMap(_ => prepareBlocked.complete(()) >> IO.never[Either[KuiError, Unit]])
      running <- guard
        .guardPreparedResource(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
          prepareRes
        )(_ => IO.raiseError[Either[KuiError, Unit]](new AssertionError("dispatch must not run")))
        .start
      _ <- prepareBlocked.get
      _ <- running.cancel
      wasReleased <- released.get
      records <- audit.entries.get
    } yield {
      assert(wasReleased, "prepared resource must be released on cancellation")
      assertEquals(records, Nil)
    }
  }

  test("a logger that throws synchronously on read-only refusal or sink failure cannot break the result") {
    val syncThrowingLogger = new org.typelevel.log4cats.StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("sync logger blowup")
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
    }
    val brokenSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("sink down"))
    }

    for {
      audit <- ProduceRig.RecordingAudit.make
      roGuard = MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = true), audit, syncThrowingLogger)
      roResult <- roGuard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Right(()): Either[KuiError, Unit])
      )
      roRecords <- audit.entries.get
      okGuard =
        MutationGuard.make[IO](new ProduceRig.Profiles(readOnly = false), brokenSink, syncThrowingLogger)
      okResult <- okGuard.guard(Caller, ProduceRig.Cluster, MutationKind.Produce, ProduceRig.Topic.value)(
        IO.pure(Right(7): Either[KuiError, Int])
      )
    } yield {
      assertEquals(roResult.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(roRecords.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(okResult, Right(7))
    }
  }
}
