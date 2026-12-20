package kui.topic.application

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{Snapshot, SnapshotCell}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, TopicName}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationKind, MutationOutcome, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}
import kui.topic.domain.{ClusterProfiles, ClusterRef, TopicError, TopicMutation, TopicSnapshot}

/** What the audit trail is allowed to claim about a topic delete nobody waited for.
  *
  * `MutationOutcome.Unknown`'s scaladoc in `libs/security-core` states the rule: "Kafka gives no guarantee
  * that it was *not* applied, so a record claiming either would be a lie." This guard's own comment repeated
  * the argument and then wrote `Failed`, which is exactly such a claim — it tells an operator a topic delete
  * did not happen when it may well have, and a `deleteTopics` that reached the controller before the request
  * was abandoned is not undone by KUI losing interest. `services/consumer`'s copy has always written
  * `Unknown`; this one never did, and turning the arm into `Succeeded` left `./mill services.topic.__.test`
  * at 287/287 green.
  */
final class MutationAuditSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val orders: TopicName = TopicName.unsafe("orders.v1")
  private val at: Instant = Instant.parse("2026-09-06T10:00:00Z")

  private val Caller: Principal = Principal.Anonymous

  private def profiles(readOnly: Boolean): ClusterProfiles[IO] =
    new ClusterProfiles[IO] {
      def all: IO[List[ClusterRef]] = IO.pure(List(ClusterRef(cluster, "Local", readOnly)))
      def get(id: ClusterId): IO[Option[ClusterRef]] = all.map(_.find(_.id == id))
      def onChange(handler: Set[ClusterId] => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
    }

  private def snapshots(refreshes: Ref[IO, List[ClusterId]]): TopicSnapshots[IO] =
    new TopicSnapshots[IO] {
      def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] =
        IO.pure(Some(new SnapshotCell[IO, TopicSnapshot] {
          private val snapshot = Snapshot.online(TopicSnapshot.empty(at), at)
          def get: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
          def refresh: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
          def invalidate: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
          def updates: Stream[IO, Snapshot[TopicSnapshot]] = Stream.emit(snapshot)
        }))

      def requestRefresh(id: ClusterId): IO[Boolean] = refreshes.update(_ :+ id).as(true)
    }

  private case class Rig(
      guard: MutationGuard[IO],
      records: Ref[IO, List[MutationRecord]],
      refreshes: Ref[IO, List[ClusterId]],
      logger: FakeStructuredLogger[IO]
  )

  private def rig(
      readOnly: Boolean = false,
      sinkOverride: Option[AuditSink[IO]] = None,
      snapshotsOverride: Option[TopicSnapshots[IO]] = None
  ): IO[Rig] =
    for {
      logger <- FakeStructuredLogger[IO]
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      sink = sinkOverride.getOrElse(new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
      })
      guard = MutationGuard.make[IO](
        profiles(readOnly),
        snapshotsOverride.getOrElse(snapshots(refreshes)),
        sink,
        logger
      )
    } yield Rig(guard, records, refreshes, logger)

  test("a cancelled mutation is recorded as unknown, and never as a success or a failure") {
    for {
      built <- rig()
      started <- Deferred[IO, Unit]
      running <- built.guard
        .guard(Caller, cluster, TopicMutation.Delete, orders.value)(
          started.complete(()) >> IO.never[Either[TopicError, Unit]]
        )
        .start
      _ <- started.get
      _ <- running.cancel
      records <- built.records.get
      refreshed <- built.refreshes.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(
        records.head.detail.get("reason"),
        Some("the operation was cancelled after the request was sent")
      )
      // And the snapshot is not re-scraped: a refresh is the success path's, and asking for one here
      // would claim the same thing the outcome refuses to claim.
      assertEquals(refreshed, Nil)
    }
  }

  test("a mutation whose admin client raised is recorded as failed, because KUI knows it did not complete") {
    for {
      built <- rig()
      result <- built.guard
        .guard(Caller, cluster, TopicMutation.Delete, orders.value)(
          IO.raiseError[Either[TopicError, Unit]](
            new RuntimeException("secret-pass@kafka-1.internal:9093")
          )
        )
        .attempt
      records <- built.records.get
    } yield {
      assert(result.isLeft, "an operation that raised must not be reported as an answer")
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      val reason = records.head.detail.getOrElse("reason", "")
      assertEquals(reason, "KUI-INTERNAL: RuntimeException")
      assert(!reason.contains("secret-pass"), s"raw exception message leaked into audit detail: $reason")
    }
  }

  test("an audit sink failure logs the throwable without leaking raw message or failing the mutation") {
    val sinkFailure = new IllegalStateException("disk full: /var/lib/kui/secret-audit-path")
    val failingSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(sinkFailure)
    }

    for {
      built <- rig(sinkOverride = Some(failingSink))
      result <- built.guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(()): Either[TopicError, Unit])
      )
      entries <- built.logger.entries
    } yield {
      assertEquals(result, Right(()))
      val errors = entries.filter(_.level == "error")
      assertEquals(errors.size, 1)
      assertEquals(
        errors.head.message,
        "the audit record could not be written (IllegalStateException)"
      )
      // The raw throwable is not handed to the logger: its message can carry paths and credentials.
      assertEquals(errors.head.throwable, None)
      assert(!errors.head.message.contains("secret-audit-path"), errors.head.message)
    }
  }

  test("a failing sink and a failing fallback logger cannot replace the mutation's own result") {
    val failingSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }
    val logger = new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
    val opFailure = new RuntimeException("the admin client raised")

    for {
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      guard = MutationGuard
        .make[IO](profiles(readOnly = false), snapshots(refreshes), failingSink, logger)
      succeeded <- guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(42): Either[TopicError, Int])
      )
      raised <- guard
        .guard(Caller, cluster, TopicMutation.Delete, orders.value)(
          IO.raiseError[Either[TopicError, Int]](opFailure)
        )
        .attempt
    } yield {
      assertEquals(succeeded, Right(42))
      assert(raised.left.exists(_ eq opFailure), s"the original throwable was replaced: $raised")
    }
  }

  test("a mutation that succeeded is recorded as succeeded and asks for a re-scrape") {
    for {
      built <- rig()
      result <- built.guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(()): Either[TopicError, Unit])
      )
      records <- built.records.get
      refreshed <- built.refreshes.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(refreshed, List(cluster))
    }
  }

  test("a cluster KUI could not reach is recorded as failed, and a cluster that said no as refused") {
    /*
     * Ungated until now: widening `wire.code.httpStatus < 500` to `< 5000` — so every returned error is
     * recorded as a refusal — left `./mill services.topic.__.test` green. The whole `Left(error)` arm of
     * the guard had no case of its own, and this suite's `toKui` could only produce 4xx codes, so the
     * comparison was never asked about a status on the other side of it.
     *
     * The split is what makes the audit trail worth reading. `Refused` says the cluster was reached and
     * answered no, which is a fact about the request and about the operator who made it. `Failed` says KUI
     * never got an answer — and on a delete that means the mutation may still have been applied. An audit
     * log that calls a 503 a refusal tells an operator investigating a missing topic to stop looking.
     */
    for {
      built <- rig()
      unreachable <- built.guard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.pure(Left(TopicError.Unreachable("no route to the broker", retryable = false)))
      )
      timedOut <- built.guard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.pure(Left(TopicError.Unreachable("request timed out", retryable = true)))
      )
      rejected <- built.guard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.pure(Left(TopicError.Rejected("delete.topic.enable is false")))
      )
      forbidden <- built.guard.guard(Caller, cluster, TopicMutation.AlterConfig, orders.value)(
        IO.pure(Left(TopicError.Forbidden("ALTER_CONFIGS denied")))
      )
      alreadyExists <- built.guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Left(TopicError.AlreadyExists(orders)))
      )
      records <- built.records.get
      refreshed <- built.refreshes.get
    } yield {
      assertEquals(unreachable, Left(InfrastructureError.Unreachable("kafka", "no route to the broker")))
      assertEquals(timedOut, Left(InfrastructureError.Timeout("kafka: request timed out", 0L)))
      assertEquals(
        rejected,
        Left(ApplicationError.Invalid("the cluster refused the change: delete.topic.enable is false", Nil))
      )
      assertEquals(forbidden, Left(ApplicationError.Forbidden("KUI is not authorized: ALTER_CONFIGS denied")))
      assertEquals(
        alreadyExists,
        Left(ApplicationError.Conflict("topic 'orders.v1' already exists on this cluster"))
      )
      assertEquals(
        records.map(_.outcome),
        List(
          MutationOutcome.Failed,
          MutationOutcome.Unknown,
          MutationOutcome.Refused,
          MutationOutcome.Refused,
          MutationOutcome.Refused
        ),
        clue = "unreachable, timed-out, and refused mutations must record distinct audit outcomes"
      )
      // None is a success, so none asks for a re-scrape.
      assertEquals(refreshed, Nil)
    }
  }

  test("a read-only cluster is refused and recorded as refused, without the operation running") {
    for {
      built <- rig(readOnly = true)
      result <- built.guard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.raiseError[Either[TopicError, Unit]](new AssertionError("the operation must not run"))
      )
      records <- built.records.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("cancellation after op completes still writes the Succeeded audit record and requests a refresh") {
    TestControl.executeEmbed {
      for {
        auditStarted <- Deferred[IO, Unit]
        releaseAudit <- Deferred[IO, Unit]
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        blockingSink = new AuditSink[IO] {
          def record(entry: MutationRecord): IO[Unit] =
            auditStarted.complete(()) >> releaseAudit.get >> records.update(_ :+ entry)
        }
        built <- rig(sinkOverride = Some(blockingSink))
        running <- built.guard
          .guard(Caller, cluster, TopicMutation.Create, orders.value)(
            IO.pure(Right(()): Either[TopicError, Unit])
          )
          .start
        _ <- auditStarted.get
        cancelFiber <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseAudit.complete(())
        _ <- cancelFiber.joinWithNever
        recorded <- records.get
        refreshed <- built.refreshes.get
      } yield {
        assertEquals(recorded.map(_.outcome), List(MutationOutcome.Succeeded))
        assertEquals(refreshed, List(cluster))
      }
    }
  }

  test("a failing snapshot refresh logs a warning without leaking raw message or failing the mutation") {
    val refreshFailure = new IllegalStateException("supervisor finalized: secret-pass@kafka-1.internal:9093")
    val failingSnapshots = new TopicSnapshots[IO] {
      def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] = IO.pure(None)
      def requestRefresh(id: ClusterId): IO[Boolean] = IO.raiseError(refreshFailure)
    }

    for {
      built <- rig(snapshotsOverride = Some(failingSnapshots))
      result <- built.guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(()): Either[TopicError, Unit])
      )
      records <- built.records.get
      entries <- built.logger.entries
    } yield {
      assertEquals(result, Right(()))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      val warns = entries.filter(_.level == "warn")
      assertEquals(warns.size, 1)
      assertEquals(
        warns.head.message,
        "post-mutation topic snapshot refresh could not be scheduled (IllegalStateException)"
      )
      assertEquals(warns.head.throwable, None)
      assert(!warns.head.message.contains("secret-pass"), warns.head.message)
    }
  }

  test("a failing snapshot refresh with a failing logger still returns the committed mutation's result") {
    val failingSnapshots = new TopicSnapshots[IO] {
      def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] = IO.pure(None)
      def requestRefresh(id: ClusterId): IO[Boolean] =
        IO.raiseError(new IllegalStateException("supervisor already finalized"))
    }

    for {
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      sink = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
      }
      guard = MutationGuard.make[IO](
        profiles(readOnly = false),
        failingSnapshots,
        sink,
        new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      )
      result <- guard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(7): Either[TopicError, Int])
      )
      written <- records.get
    } yield {
      assertEquals(result, Right(7))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test(
    "a read-only refusal with a failing logger still writes the Refused audit record and returns ReadOnly"
  ) {
    for {
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      sink = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
      }
      guard = MutationGuard.make[IO](
        profiles(readOnly = true),
        snapshots(refreshes),
        sink,
        new FailingStructuredLogger[IO](new IllegalStateException("log disk full"))
      )
      result <- guard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.raiseError[Either[TopicError, Unit]](new AssertionError("the operation must not run"))
      )
      written <- records.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("cancellation during read-only refusal logging still writes the Refused audit record") {
    TestControl.executeEmbed {
      for {
        logStarted <- Deferred[IO, Unit]
        releaseLog <- Deferred[IO, Unit]
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        refreshes <- Ref.of[IO, List[ClusterId]](Nil)
        blockingLogger = new StructuredLogger[IO] {
          def trace(message: => String): IO[Unit] = IO.unit
          def debug(message: => String): IO[Unit] = IO.unit
          def info(message: => String): IO[Unit] = IO.unit
          def warn(message: => String): IO[Unit] = IO.unit
          def error(message: => String): IO[Unit] = IO.unit
          def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
          def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
          def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
          def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
          def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
          def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
          def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
          def info(ctx: Map[String, String])(message: => String): IO[Unit] =
            logStarted.complete(()) >> releaseLog.get
          def warn(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
          def error(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
          def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
          def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
          def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
          def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
          def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        }
        sink = new AuditSink[IO] {
          def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
        }
        guard = MutationGuard.make[IO](
          profiles(readOnly = true),
          snapshots(refreshes),
          sink,
          blockingLogger
        )
        running <- guard
          .guard(Caller, cluster, TopicMutation.Delete, orders.value)(
            IO.raiseError[Either[TopicError, Unit]](new AssertionError("the operation must not run"))
          )
          .start
        _ <- logStarted.get
        cancelFiber <- running.cancel.start
        _ <- IO.sleep(1.milli)
        _ <- releaseLog.complete(())
        _ <- cancelFiber.joinWithNever
        written <- records.get
      } yield assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("checkAndAuditWritable evaluates cluster write access with a single profile lookup") {
    for {
      lookups <- Ref.of[IO, Int](0)
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      logger <- FakeStructuredLogger[IO]
      flippingProfiles = new ClusterProfiles[IO] {
        def all: IO[List[ClusterRef]] = IO.pure(List(ClusterRef(cluster, "Local", readOnly = true)))
        def get(id: ClusterId): IO[Option[ClusterRef]] =
          lookups.getAndUpdate(_ + 1).map {
            case 0 => Some(ClusterRef(cluster, "Local", readOnly = true))
            case _ => Some(ClusterRef(cluster, "Local", readOnly = false))
          }
        def onChange(handler: Set[ClusterId] => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
      }
      sink = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
      }
      guard = MutationGuard.make[IO](flippingProfiles, snapshots(refreshes), sink, logger)
      result <- guard.checkAndAuditWritable(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.raiseError(new AssertionError("fallback must not be called by MutationGuard.make"))
      )
      count <- lookups.get
      written <- records.get
    } yield {
      assertEquals(count, 1)
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("checkWritable distinguishes Writable, ReadOnly, and ClusterNotFound") {
    val missing = ClusterId.unsafe("missing")
    for {
      writable <- MutationGuard.checkWritable(profiles(readOnly = false), cluster, TopicMutation.Create)
      readOnly <- MutationGuard.checkWritable(profiles(readOnly = true), cluster, TopicMutation.Delete)
      notFound <- MutationGuard.checkWritable(profiles(readOnly = false), missing, TopicMutation.AlterConfig)
    } yield {
      assertEquals(writable, Right(()))
      assertEquals(readOnly.left.map(_.code), Left(ErrorCode.ReadOnly))
      assert(readOnly.left.exists(_.message.contains("Local")), readOnly.toString)
      assertEquals(
        notFound,
        Left(ApplicationError.NotFound("cluster", missing.value, ErrorCode.ClusterNotFound))
      )
    }
  }

  test("a missing cluster is audited as Failed via guard and checkAndAuditWritable without running op") {
    val missing = ClusterId.unsafe("missing")
    for {
      built <- rig(readOnly = false)
      guardResult <- built.guard.guard(Caller, missing, TopicMutation.AlterConfig, orders.value)(
        IO.raiseError[Either[TopicError, Unit]](new AssertionError("op must not run for unknown cluster"))
      )
      checkResult <- built.guard.checkAndAuditWritable(
        Caller,
        missing,
        TopicMutation.IncreasePartitions,
        orders.value
      )(
        IO.raiseError(new AssertionError("fallback must not be called by MutationGuard.make"))
      )
      records <- built.records.get
      refreshed <- built.refreshes.get
    } yield {
      val expected = Left(ApplicationError.NotFound("cluster", missing.value, ErrorCode.ClusterNotFound))
      assertEquals(guardResult, expected)
      assertEquals(checkResult, expected)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed, MutationOutcome.Failed))
      assertEquals(records.map(_.kind), List(MutationKind.AlterTopicConfig, MutationKind.IncreasePartitions))
      assert(
        records.forall(_.detail.get("reason").exists(_.contains(ErrorCode.ClusterNotFound.wire))),
        records.toString
      )
      assertEquals(refreshed, Nil)
    }
  }

  test("kindOf maps every TopicMutation exhaustively to its MutationKind") {
    val expected: Map[TopicMutation, MutationKind] = Map(
      TopicMutation.Create -> MutationKind.CreateTopic,
      TopicMutation.AlterConfig -> MutationKind.AlterTopicConfig,
      TopicMutation.IncreasePartitions -> MutationKind.IncreasePartitions,
      TopicMutation.Delete -> MutationKind.DeleteTopic
    )

    assertEquals(expected.keySet, TopicMutation.values.toSet)
    TopicMutation.values.foreach(mutation => assertEquals(MutationGuard.kindOf(mutation), expected(mutation)))
    assertEquals(
      TopicMutation.values.map(MutationGuard.kindOf).distinct.length,
      TopicMutation.values.length
    )
  }

  test(
    "a synchronously throwing logger during audit failure, read-only refusal, or refresh failure never aborts mutations"
  ) {
    val syncBoom = new IllegalStateException("sync logger explosion")
    val throwingLogger = new StructuredLogger[IO] {
      def trace(message: => String): IO[Unit] = throw syncBoom
      def debug(message: => String): IO[Unit] = throw syncBoom
      def info(message: => String): IO[Unit] = throw syncBoom
      def warn(message: => String): IO[Unit] = throw syncBoom
      def error(message: => String): IO[Unit] = throw syncBoom
      def trace(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def debug(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def info(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def warn(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def error(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
    }
    val failingSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = IO.raiseError(new IllegalStateException("disk full"))
    }
    val failingSnapshots = new TopicSnapshots[IO] {
      def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] = IO.pure(None)
      def requestRefresh(id: ClusterId): IO[Boolean] =
        IO.raiseError(new IllegalStateException("supervisor closed"))
    }

    for {
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      okSink = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
      }
      // 1. writeRecord audit failure + refresh failure with synchronously throwing logger.
      failingGuard = MutationGuard.make[IO](
        profiles(readOnly = false),
        failingSnapshots,
        failingSink,
        throwingLogger
      )
      created <- failingGuard.guard(Caller, cluster, TopicMutation.Create, orders.value)(
        IO.pure(Right(99): Either[TopicError, Int])
      )
      // 2. auditNonWritable read-only refusal with synchronously throwing logger still writes Refused record.
      readOnlyGuard = MutationGuard.make[IO](
        profiles(readOnly = true),
        snapshots(refreshes),
        okSink,
        throwingLogger
      )
      refused <- readOnlyGuard.guard(Caller, cluster, TopicMutation.Delete, orders.value)(
        IO.raiseError[Either[TopicError, Unit]](new AssertionError("op must not run"))
      )
      written <- records.get
    } yield {
      assertEquals(created, Right(99))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(written.map(_.outcome), List(MutationOutcome.Refused))
    }
  }
}
