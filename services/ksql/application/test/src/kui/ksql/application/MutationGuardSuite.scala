package kui.ksql.application

import scala.concurrent.duration.DurationInt

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import munit.CatsEffectSuite

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.ksql.domain.KsqlStatement
import kui.security.audit.MutationOutcome
import kui.testkit.fakes.FailingStructuredLogger

/** The only way a statement runs in this service (ADR-047), driven directly.
  *
  * Directly, and not through a route, because two of the rules below are about states a route cannot produce:
  * a cancelled operation, and a read-only refusal in a deployment whose composition root wired
  * `RbacGuard.allowAll` and therefore has no first refusal at all. `KsqlRoutesSuite` drives the wired pair;
  * this drives the guard on its own, which is what makes both of its refusals reachable rather than
  * decorative.
  */
final class MutationGuardSuite extends CatsEffectSuite {

  import KsqlRig.*

  private val statement: KsqlStatement =
    KsqlStatement.parse("DROP STREAM ORDERS DELETE TOPIC;").getOrElse(fail("the fixture did not parse"))

  private def guardWith(sink: KsqlStatementSink[IO]): IO[MutationGuard[IO]] =
    kui.testkit.fakes
      .FakeStructuredLogger[IO]
      .map(logger => MutationGuard.make[IO](new Source(Map.empty), sink, logger))

  private def recording: IO[(MutationGuard[IO], RecordingSink)] =
    for {
      entries <- cats.effect.Ref.of[IO, List[KsqlStatementRecord]](Nil)
      sink = new RecordingSink(entries)
      guard <- guardWith(sink)
    } yield (guard, sink)

  test("a read-only cluster is refused without the operation being run at all") {
    recording.flatMap { (guard, sink) =>
      for {
        ran <- cats.effect.Ref.of[IO, Int](0)
        answer <- guard.guard(alice, readOnly, statement, "ksql.statement")(
          ran.update(_ + 1).as(Right(()): Either[KuiError, Unit])
        )
        count <- ran.get
        entries <- sink.entries.get
      } yield {
        assertEquals(answer.left.toOption.map(_.code), Some(ErrorCode.ReadOnly))
        // The body is a by-name parameter and must not be evaluated: an attempt to change a read-only
        // cluster has to be refused, not attempted and then reported.
        assertEquals(count, 0)
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused))
      }
    }
  }

  test("a cancelled statement is audited as Unknown and never as Failed") {
    // Five services implement this classification and they used to disagree about this one case. A ksqlDB
    // statement is written to the command topic before the HTTP response is composed, so a cancellation
    // that lands in between has very often already created the stream — and a record saying `Failed` would
    // tell an incident review that a topic was never dropped when it may well have been. The topic and
    // message services wrote `Failed` here and W6-A1 repaired both; this is not a third.
    recording.flatMap { (guard, sink) =>
      for {
        started <- Deferred[IO, Unit]
        fiber <- guard
          .guard(alice, cluster, statement, "ksql.statement")(
            started.complete(()) >> IO.never[Either[KuiError, Unit]]
          )
          .start
        _ <- started.get
        _ <- fiber.cancel
        entries <- sink.entries.get
      } yield {
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Unknown))
        assertNotEquals(entries.map(_.outcome), List(MutationOutcome.Failed))
        assert(clue(entries.flatMap(_.detail.values)).exists(_.contains("cancelled")))
      }
    }
  }

  test("a refusal below 500 is Refused and a failure at or above it is Failed") {
    // The split an audit reader depends on: "ksqlDB said no" and "KUI could not reach ksqlDB" are
    // different incidents, and a trail that filed both as failures cannot tell them apart.
    val refusal: Either[KuiError, Unit] = Left(ApplicationError.Invalid("line 1:8: mismatched input", Nil))
    val outage: Either[KuiError, Unit] = Left(InfrastructureError.Unreachable("ksqldb", "refused"))

    recording.flatMap { (guard, sink) =>
      for {
        _ <- guard.guard(alice, cluster, statement, "ksql.statement")(IO.pure(refusal))
        _ <- guard.guard(alice, cluster, statement, "ksql.statement")(IO.pure(outage))
        entries <- sink.entries.get
      } yield assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused, MutationOutcome.Failed))
    }
  }

  test("a thrown failure is audited as Failed and the throw is not swallowed") {
    recording.flatMap { (guard, sink) =>
      for {
        thrown <- guard
          .guard(alice, cluster, statement, "ksql.statement")(
            IO.raiseError[Either[KuiError, Unit]](new RuntimeException("boom"))
          )
          .attempt
        entries <- sink.entries.get
      } yield {
        assertEquals(thrown.left.map(_.getMessage), Left("boom"))
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Failed))
      }
    }
  }

  test("a success is audited once, with the statement and its shape") {
    recording.flatMap { (guard, sink) =>
      for {
        answer <- guard.guard(alice, cluster, statement, "ksql.statement")(
          IO.pure(Right(()): Either[KuiError, Unit])
        )
        entries <- sink.entries.get
      } yield {
        assertEquals(answer, Right(()))
        assertEquals(entries.size, 1)
        assertEquals(entries.map(_.statement), List("DROP STREAM ORDERS DELETE TOPIC;"))
        assert(entries.forall(_.destructive))
        assertEquals(entries.map(_.resource), List(s"ksql/${cluster.value}"))
      }
    }
  }

  test("an audit sink that fails does not fail the statement it is describing") {
    // `LoggingAuditSink`'s rule: a sink that could refuse would make the audit trail an availability
    // dependency of running a statement, and an operator who cannot create a stream because a log disk is
    // full is worse off than one whose bookkeeping is a minute late.
    guardWith(failingSink).flatMap(guard =>
      guard
        .guard(alice, cluster, statement, "ksql.statement")(IO.pure(Right(()): Either[KuiError, Unit]))
        .map(answer => assertEquals(answer, Right(())))
    )
  }

  test("a cluster KUI has never heard of is audited as Failed and refused") {
    recording.flatMap { (guard, sink) =>
      for {
        answer <- guard.guard(alice, kui.kernel.ClusterId.unsafe("nope"), statement, "ksql.statement")(
          IO.pure(Right(()): Either[KuiError, Unit])
        )
        entries <- sink.entries.get
      } yield {
        assertEquals(answer.left.toOption.map(_.code), Some(ErrorCode.ClusterNotFound))
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Failed))
      }
    }
  }

  test("uncaught exception and audit-sink messages never leak into ksql audit records or error logs") {
    val opCanary = "https://user:ksql-op-secret@ksql-internal:8088"
    val sinkCanary = "https://user:ksql-sink-secret@audit-internal"

    val canarySink: KsqlStatementSink[IO] = new KsqlStatementSink[IO] {
      def record(entry: KsqlStatementRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException(sinkCanary))
    }

    for {
      entries <- cats.effect.Ref.of[IO, List[KsqlStatementRecord]](Nil)
      sink = new RecordingSink(entries)
      logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Source(Map.empty), sink, logger)
      thrown <- guard
        .guard(alice, cluster, statement, "ksql.statement")(
          IO.raiseError[Either[KuiError, Unit]](new RuntimeException(opCanary))
        )
        .attempt
      recorded <- entries.get
      sinkGuard = MutationGuard.make[IO](new Source(Map.empty), canarySink, logger)
      _ <- sinkGuard.guard(alice, cluster, statement, "ksql.statement")(IO.pure(Right(())))
      logs <- logger.entries
    } yield {
      assert(thrown.isLeft)
      assertEquals(recorded.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(recorded.head.detail.get("reason"), Some(s"${ErrorCode.Internal.wire}: RuntimeException"))
      assert(!recorded.head.detail.values.exists(_.contains(opCanary)), recorded.head.detail.toString)
      val renderedLogs = logs.map(_.message).mkString("\n")
      assert(renderedLogs.contains("IllegalStateException"), renderedLogs)
      assert(!renderedLogs.contains(sinkCanary), renderedLogs)
    }
  }

  test("a cancellation requested while the success record is written still records it exactly once") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        entries <- Ref.of[IO, List[KsqlStatementRecord]](Nil)
        blocking = new KsqlStatementSink[IO] {
          def record(entry: KsqlStatementRecord): IO[Unit] =
            auditStarted.complete(()) >> releaseAudit.get >> entries.update(_ :+ entry)
        }
        guard <- guardWith(blocking)
        running <- guard
          .guard(alice, cluster, statement, "ksql.statement")(IO.pure(Right(()): Either[KuiError, Unit]))
          .start
        _ <- auditStarted.get
        cancelling <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        written <- entries.get
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the statement's own result") {
    val guard = MutationGuard.make[IO](
      new Source(Map.empty),
      failingSink,
      new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    )
    val failure = new RuntimeException("the client raised")

    for {
      succeeded <- guard.guard(alice, cluster, statement, "ksql.statement")(
        IO.pure(Right(9): Either[KuiError, Int])
      )
      raised <- guard
        .guard(alice, cluster, statement, "ksql.statement")(IO.raiseError[Either[KuiError, Int]](failure))
        .attempt
    } yield {
      assertEquals(succeeded, Right(9))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a failing pre-audit logger on read-only refusal still returns KUI-READ-ONLY and audits Refused") {
    for {
      entries <- Ref.of[IO, List[KsqlStatementRecord]](Nil)
      sink = new RecordingSink(entries)
      logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      guard = MutationGuard.make[IO](new Source(Map.empty), sink, logger)
      result <- guard.guard(alice, readOnly, statement, "ksql.statement")(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("ksql must not be called"))
      )
      recorded <- entries.get
    } yield {
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.ReadOnly))
      assertEquals(recorded.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("guardPrepared cancellation during prepare writes no Unknown audit record and skips dispatch") {
    recording.flatMap { (guard, sink) =>
      for {
        prepareStarted <- Deferred[IO, Unit]
        dispatched <- Ref.of[IO, Int](0)
        fiber <- guard
          .guardPrepared[Unit, Unit](alice, cluster, statement, "ksql.statement")(
            prepareStarted.complete(()) >> IO.never[Either[KuiError, Unit]]
          )(_ => dispatched.update(_ + 1).as(Right(()): Either[KuiError, Unit]))
          .start
        _ <- prepareStarted.get
        _ <- fiber.cancel
        dispatchCount <- dispatched.get
        entries <- sink.entries.get
      } yield {
        assertEquals(dispatchCount, 0)
        assertEquals(entries, Nil)
      }
    }
  }

  test("guardPrepared audits Left refusals and thrown failures from prepare without running dispatch") {
    val refusal: Either[KuiError, Unit] = Left(ApplicationError.Invalid("missing confirmation token", Nil))
    val outage: Either[KuiError, Unit] = Left(InfrastructureError.Unreachable("ksqldb", "refused"))

    recording.flatMap { (guard, sink) =>
      for {
        dispatched <- Ref.of[IO, Int](0)
        refused <- guard.guardPrepared[Unit, Unit](alice, cluster, statement, "ksql.statement")(
          IO.pure(refusal)
        )(_ => dispatched.update(_ + 1).as(Right(())))
        failed <- guard.guardPrepared[Unit, Unit](alice, cluster, statement, "ksql.statement")(
          IO.pure(outage)
        )(_ => dispatched.update(_ + 1).as(Right(())))
        thrown <- guard
          .guardPrepared[Unit, Unit](alice, cluster, statement, "ksql.statement")(
            IO.raiseError[Either[KuiError, Unit]](new RuntimeException("prepare boom"))
          )(_ => dispatched.update(_ + 1).as(Right(())))
          .attempt
        dispatchCount <- dispatched.get
        entries <- sink.entries.get
      } yield {
        assertEquals(refused.left.map(_.code), Left(ErrorCode.Validation))
        assertEquals(failed.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assertEquals(thrown.left.map(_.getMessage), Left("prepare boom"))
        assertEquals(dispatchCount, 0)
        assertEquals(
          entries.map(_.outcome),
          List(MutationOutcome.Refused, MutationOutcome.Failed, MutationOutcome.Failed)
        )
      }
    }
  }

  test("guardPrepared cancellation during dispatch still audits Unknown") {
    recording.flatMap { (guard, sink) =>
      for {
        dispatchStarted <- Deferred[IO, Unit]
        fiber <- guard
          .guardPrepared[String, Unit](alice, cluster, statement, "ksql.statement")(
            IO.pure(Right("prepared"))
          )(_ => dispatchStarted.complete(()) >> IO.never[Either[KuiError, Unit]])
          .start
        _ <- dispatchStarted.get
        _ <- fiber.cancel
        entries <- sink.entries.get
      } yield {
        assertEquals(entries.map(_.outcome), List(MutationOutcome.Unknown))
        assert(clue(entries.flatMap(_.detail.values)).exists(_.contains("cancelled")))
      }
    }
  }
}
