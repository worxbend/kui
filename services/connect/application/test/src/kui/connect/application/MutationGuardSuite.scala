package kui.connect.application

import scala.concurrent.duration.DurationInt

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.connect.domain.ConnectorOperation
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** What the audit trail says about an operation, including the ones that did not finish.
  *
  * The classification is `AuditSink`'s and the disagreement it settles is a real one: three services once
  * wrote `Failed` for a cancelled mutation and W6-A1 repaired two of them. This suite is what stops this
  * service becoming the third.
  */
final class MutationGuardSuite extends KuiIOSuite {

  import ConnectRig.*

  private def guard(sink: ConnectorOperationSink[IO]): IO[MutationGuard[IO]] =
    FakeStructuredLogger[IO].map(logger => MutationGuard.make[IO](new Source(Map.empty), sink, logger))

  test("a cancelled restart is audited as Unknown, because the worker may well have accepted it") {
    // The required case. A cancellation lands between the request going out and the 202 coming back, and
    // Connect applies the operation asynchronously: a record saying `Failed` would tell an incident review
    // that a connector was never restarted when it very likely was.
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      started <- Deferred[IO, Unit]
      fibre <- mutations
        .guard(caller, cluster, payments, elastic, ConnectorOperation.Restart)(
          started.complete(()) *> IO.never[Either[KuiError, Unit]]
        )
        .start
      _ <- started.get
      _ <- fibre.cancel
      written <- sink.written.get
    } yield {
      assertEquals(written.map(_.outcome.label), List("unknown"))
      assertEquals(written.map(_.operation), List(ConnectorOperation.Restart))
      assert(clue(written.head.detail.getOrElse("reason", "")).contains("cancelled"))
    }
  }

  test("a succeeded operation is audited once, with the connector's full name") {
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      _ <- mutations.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(().asRight[KuiError])
      )
      written <- sink.written.get
    } yield {
      assertEquals(written.map(_.outcome.label), List("succeeded"))
      assertEquals(written.map(_.resource), List("payments/elastic-sink"))
      assertEquals(written.head.detail, Map.empty[String, String])
    }
  }

  test("a refusal under 500 is Refused and a failure at or over it is Failed") {
    // The split ADR-047 asks for: a caller who was told no, against a system that broke. `KUI-UNSUPPORTED`
    // is a 501 and is deliberately on the failure side of it.
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      _ <- mutations.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(ApplicationError.Conflict("no such connector").asLeft[Unit])
      )
      _ <- mutations.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(ApplicationError.Unsupported("kafka connect").asLeft[Unit])
      )
      written <- sink.written.get
    } yield assertEquals(written.map(_.outcome.label), List("refused", "failed"))
  }

  test("an operation that threw is audited as Failed and the failure still reaches the caller") {
    val failure = new RuntimeException("the pool is closed")
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      attempt <- mutations
        .guard(caller, cluster, payments, elastic, ConnectorOperation.Resume)(
          IO.raiseError[Either[KuiError, Unit]](failure)
        )
        .attempt
      written <- sink.written.get
    } yield {
      assert(attempt.left.exists(_ eq failure), s"the original throwable was replaced: $attempt")
      assertEquals(written.map(_.outcome.label), List("failed"))
    }
  }

  test("a cancellation requested while the success record is being written still leaves exactly one record") {
    // Once the worker answered, the operation happened. A cancellation that lands while the sink is still
    // writing must neither drop the `Succeeded` record nor add an `Unknown` one beside it.
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        records <- Ref.of[IO, List[ConnectorOperationRecord]](Nil)
        blocking = new ConnectorOperationSink[IO] {
          def record(entry: ConnectorOperationRecord): IO[Unit] =
            auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry)
        }
        mutations <- guard(blocking)
        fibre <- mutations
          .guard(caller, cluster, payments, elastic, ConnectorOperation.Restart)(
            IO.pure(().asRight[KuiError])
          )
          .start
        _ <- auditStarted.get
        cancelling <- fibre.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelling.joinWithNever
        written <- records.get
      } yield assertEquals(written.map(_.outcome.label), List("succeeded"))
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the operation's own result") {
    val broken = new ConnectorOperationSink[IO] {
      def record(entry: ConnectorOperationRecord): IO[Unit] =
        IO.raiseError(new RuntimeException("the log disk is full"))
    }
    val mutations = MutationGuard.make[IO](
      new Source(Map.empty),
      broken,
      new FailingStructuredLogger[IO](new RuntimeException("the logger's disk is full too"))
    )
    val failure = new RuntimeException("the pool is closed")

    for {
      succeeded <- mutations.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(7.asRight[KuiError])
      )
      raised <- mutations
        .guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
          IO.raiseError[Either[KuiError, Int]](failure)
        )
        .attempt
    } yield {
      assertEquals(succeeded, Right(7))
      assert(raised.left.exists(_ eq failure), s"the original throwable was replaced: $raised")
    }
  }

  test("a sink that fails does not fail the operation it is recording") {
    // A sink that could refuse would make the audit trail an availability dependency of restarting a dead
    // connector.
    val broken = new ConnectorOperationSink[IO] {
      def record(entry: ConnectorOperationRecord): IO[Unit] =
        IO.raiseError(new RuntimeException("the log disk is full"))
    }

    guard(broken)
      .flatMap(
        _.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(IO.pure(().asRight[KuiError]))
      )
      .assertEquals(Right(()))
  }

  test("a cluster KUI has never heard of is audited as a failure and never reaches the operation") {
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      answer <- mutations.guard(
        caller,
        kui.kernel.ClusterId.unsafe("nowhere"),
        payments,
        elastic,
        ConnectorOperation.Restart
      )(IO.raiseError[Either[KuiError, Unit]](new AssertionError("the operation ran")))
      written <- sink.written.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(written.map(_.outcome.label), List("failed"))
    }
  }

  test("an uncaught exception carrying secrets does not leak its message into audit detail") {
    val secret = "connect-worker-basic-auth-canary-secret-12345"
    val thrown = new IllegalStateException(s"worker auth failed: $secret")
    for {
      sink <- RecordingSink.create
      mutations <- guard(sink)
      attempt <- mutations
        .guard(caller, cluster, payments, elastic, ConnectorOperation.Restart)(
          IO.raiseError[Either[KuiError, Unit]](thrown)
        )
        .attempt
      written <- sink.written.get
    } yield {
      assert(attempt.left.exists(_ eq thrown), s"the original throwable was replaced: $attempt")
      assertEquals(written.map(_.outcome.label), List("failed"))
      assertEquals(
        written.head.detail.get("reason"),
        Some(s"${ErrorCode.Internal.wire}: IllegalStateException")
      )
      assert(!written.head.detail.values.exists(_.contains(secret)), s"secret leaked: ${written.head.detail}")
    }
  }

  test("an audit sink failure does not leak exception messages into error logs") {
    val secret = "connect-audit-sink-canary-secret-98765"
    val broken = new ConnectorOperationSink[IO] {
      def record(entry: ConnectorOperationRecord): IO[Unit] =
        IO.raiseError(new IllegalArgumentException(s"sink rejected $secret"))
    }
    for {
      logger <- FakeStructuredLogger[IO]
      mutations = MutationGuard.make[IO](new Source(Map.empty), broken, logger)
      result <- mutations.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(().asRight[KuiError])
      )
      logged <- logger.entries
    } yield {
      assertEquals(result, Right(()))
      assertEquals(logged.map(_.level), List("error"))
      assert(logged.head.message.contains("IllegalArgumentException"), logged.head.message)
      assert(!logged.head.message.contains(secret), s"secret leaked into log: ${logged.head.message}")
      assertEquals(logged.head.throwable, None)
    }
  }

  test("a failing logger on read-only refusal still records Refused and returns KUI-READ-ONLY") {
    for {
      sink <- RecordingSink.create
      mutations = MutationGuard.make[IO](
        new Source(Map.empty),
        sink,
        new FailingStructuredLogger[IO](new RuntimeException("log appender unavailable"))
      )
      answer <- mutations.guard(caller, readOnlyCluster, payments, elastic, ConnectorOperation.Pause)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("operation ran on read-only cluster"))
      )
      written <- sink.written.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome.label), List("refused"))
      assertEquals(written.map(_.operation), List(ConnectorOperation.Pause))
    }
  }

  test("MutationGuard sanitizes control characters and caps length of resource in logger MDC") {
    val dirtyConnect = kui.kernel.ConnectName.unsafe("pay\r\nforged\u001b[31m\u0085\u2028")
    val dirtyConnector = kui.kernel.ConnectorName.unsafe("sink\u2029" + ("x" * 240))
    for {
      sink <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      mutations = MutationGuard.make[IO](new Source(Map.empty), sink, logger)
      _ <- mutations.guard(caller, readOnlyCluster, dirtyConnect, dirtyConnector, ConnectorOperation.Pause)(
        IO.pure(().asRight[KuiError])
      )
      logged <- logger.entries
    } yield {
      assertEquals(logged.size, 1)
      val loggedResource = logged.head.context.getOrElse("resource", fail("missing resource MDC"))
      assert(loggedResource.contains("pay\\r\\nforged\\u001b[31m\\u0085\\u2028/sink\\u2029"), loggedResource)
      assert(
        !loggedResource.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        loggedResource
      )
    }
  }

  test("a synchronously throwing logger never aborts audit fallback or read-only refusal") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new RuntimeException("sync logger crash")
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
    val brokenSink = new ConnectorOperationSink[IO] {
      def record(entry: ConnectorOperationRecord): IO[Unit] = IO.raiseError(new RuntimeException("disk full"))
    }

    for {
      sink <- RecordingSink.create
      fallbackGuard = MutationGuard.make[IO](new Source(Map.empty), brokenSink, throwingLogger)
      readOnlyGuard = MutationGuard.make[IO](new Source(Map.empty), sink, throwingLogger)
      applied <- fallbackGuard.guard(caller, cluster, payments, elastic, ConnectorOperation.Pause)(
        IO.pure(9.asRight[KuiError])
      )
      refused <- readOnlyGuard.guard(caller, readOnlyCluster, payments, elastic, ConnectorOperation.Pause)(
        IO.raiseError[Either[KuiError, Unit]](new AssertionError("operation ran on read-only cluster"))
      )
      written <- sink.written.get
    } yield {
      assertEquals(applied, Right(9))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome.label), List("refused"))
    }
  }
}
