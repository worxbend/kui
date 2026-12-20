package kui.alerts.application

import java.time.Instant

import cats.Functor
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO}
import fs2.Stream
import munit.CatsEffectSuite

import kui.alerts.domain.{AlertEvent, AlertEventId, AlertRule, AlertRuleState, Evaluation}
import kui.kernel.ClusterId
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.security.Principal
import kui.security.audit.{AuditPrincipal, MutationOutcome}
import kui.testkit.fakes.FakeStructuredLogger

/** The write: who may make it, what it records, and what it records when it does not finish. */
final class AcknowledgementSuite extends CatsEffectSuite {

  import AlertsRig.*

  private def rig: IO[(FakeStore, RecordingSink, AlertUseCases[IO])] =
    for {
      store <- FakeStore.create
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
    } yield (store, audit, AlertUseCases.make[IO](new Profiles, store, guard))

  test("an acknowledgement closes the event, names the principal and answers the new open count") {
    val first = event(AlertRule.OfflinePartitions, "")
    val second = event(AlertRule.DiskUsage, "broker-1:/var")

    for {
      (store, audit, alerts) <- rig
      _ <- store.seed(cluster, List(first, second))
      result <- alerts.acknowledge(caller, cluster, first.id)
      records <- audit.written.get
    } yield {
      assertEquals(result.map(_.event.isOpen), Right(false))
      assertEquals(result.map(_.event.resolution.flatMap(_.by)), Right(Some(AuditPrincipal.render(caller))))
      // Read back from the store rather than decremented from the page the caller held.
      assertEquals(result.map(_.openCount), Right(1))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(records.head.resource, first.id.value)
    }
  }

  test("an acknowledgement on a read-only cluster is refused without the store being written") {
    // `Action.AlertsAcknowledge` is altering and `isAlter` answers the read-only question too, so this
    // refusal is the vocabulary's rather than this service's invention (ADR-053 §1). What is asserted
    // here is that it happens *before* the store, which is the half a vocabulary cannot enforce.
    for {
      (store, audit, alerts) <- rig
      _ <- store.seed(readOnlyCluster, List(event(AlertRule.DiskUsage, "broker-1:/var")))
      result <- alerts.acknowledge(caller, readOnlyCluster, event(AlertRule.DiskUsage, "broker-1:/var").id)
      writes <- store.writes.get
      records <- audit.written.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(writes, 0, clue = "the store must not be touched on a read-only cluster")
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("an acknowledgement of an event that is already closed is a 409 and is audited as refused") {
    val open = event(AlertRule.OfflinePartitions, "")

    for {
      (store, audit, alerts) <- rig
      _ <- store.seed(cluster, List(open))
      _ <- alerts.acknowledge(caller, cluster, open.id)
      again <- alerts.acknowledge(caller, cluster, open.id)
      records <- audit.written.get
    } yield {
      assertEquals(again.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(again.left.map(_.code.httpStatus), Left(409))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Refused))
    }
  }

  test("an id that names no event answers the same 409 and never says whether it existed") {
    for {
      (_, _, alerts) <- rig
      result <- alerts.acknowledge(caller, cluster, event(AlertRule.DiskUsage, "nope").id)
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.InvalidState))
      assert(!result.left.exists(_.message.contains("exist")), clue = result)
    }
  }

  test("a cancelled acknowledgement is audited as Unknown and never as a success or a failure") {
    // `MutationOutcome.Unknown`'s own scaladoc is the rule, and it survives the move from a Kafka write to
    // KUI's own store: a cancellation lands between the compare and the swap, and a record saying `Failed`
    // would tell an incident review the bell was still ringing when it may not have been. The topic and
    // message services write `Failed` here; the consumer service is the one this copies.
    for {
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      started <- Deferred[IO, Unit]
      running <- guard
        .guard(caller, cluster, "disk-usage.broker-1.0")(
          started.complete(()) >> IO.never[Either[kui.kernel.error.KuiError, Unit]]
        )
        .start
      _ <- started.get
      _ <- running.cancel
      records <- audit.written.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(
        records.head.detail.get("reason"),
        Some("the operation was cancelled after the store was asked to close the event")
      )
    }
  }

  test("an acknowledgement on a cluster KUI has never heard of is a 404 and writes no store") {
    for {
      (store, _, alerts) <- rig
      result <- alerts.acknowledge(
        caller,
        kui.kernel.ClusterId.unsafe("nowhere"),
        event(AlertRule.DiskUsage, "x").id
      )
      writes <- store.writes.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(writes, 0)
    }
  }

  test("no acknowledgement record carries anything but the event, the principal and the outcome") {
    val open = event(AlertRule.OfflinePartitions, "")

    for {
      (store, audit, alerts) <- rig
      _ <- store.seed(cluster, List(open))
      _ <- alerts.acknowledge(caller, cluster, open.id)
      records <- audit.written.get
    } yield {
      val record = records.head

      assertEquals(record.cluster, cluster)
      assertEquals(record.resource, open.id.value)
      assertEquals(AuditPrincipal.render(record.principal), "anonymous (authentication is not enabled)")
      // A flat set of scalars: there is no field on this record that could hold a connection, a property
      // map or a secret, which is the property `MutationRecord` has and this one had to keep.
      assertEquals(record.detail, Map.empty[String, String])
    }
  }

  test("uncaught exception and audit-sink messages never leak into audit records or error logs") {
    val opCanary = "jdbc:secret-op-canary@internal-store:5432"
    val sinkCanary = "https://user:sink-secret-canary@audit.internal"

    val failingAudit: AcknowledgementSink[IO] = new AcknowledgementSink[IO] {
      def record(entry: AcknowledgementRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException(sinkCanary))
    }

    for {
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      outcome <- guard
        .guard(caller, cluster, "disk-usage.broker-1.0")(
          IO.raiseError[Either[kui.kernel.error.KuiError, Unit]](new RuntimeException(opCanary))
        )
        .attempt
      records <- audit.written.get
      sinkGuard = MutationGuard.make[IO](new Profiles, failingAudit, logger)
      _ <- sinkGuard.guard(caller, cluster, "disk-usage.broker-1.0")(IO.pure(Right(())))
      logEntries <- logger.entries
    } yield {
      assert(outcome.isLeft)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(records.head.detail.get("reason"), Some(s"${ErrorCode.Internal.wire}: RuntimeException"))
      assert(!records.head.detail.values.exists(_.contains(opCanary)), records.head.detail.toString)
      val renderedLogs = logEntries.map(_.message).mkString("\n")
      assert(renderedLogs.contains("IllegalStateException"), renderedLogs)
      assert(!renderedLogs.contains(sinkCanary), renderedLogs)
    }
  }

  private def storeWithOpenCount(
      delegate: FakeStore,
      readOpenCount: IO[Either[KuiError, Int]]
  ): AlertStore[IO] =
    new AlertStore[IO] {
      def feed(
          id: ClusterId,
          principal: Principal,
          limit: Int,
          markRead: Option[Instant]
      ): IO[AlertFeed] = delegate.feed(id, principal, limit, markRead)

      override def openCountResult(id: ClusterId)(using Functor[IO]): IO[Either[KuiError, Int]] =
        readOpenCount

      def acknowledge(
          id: ClusterId,
          event: AlertEventId,
          at: Instant,
          by: String
      ): IO[Either[KuiError, AlertEvent]] = delegate.acknowledge(id, event, at, by)

      def record(id: ClusterId, evaluation: Evaluation, at: Instant): IO[Unit] =
        delegate.record(id, evaluation, at)

      def ruleState(id: ClusterId): IO[AlertRuleState] = delegate.ruleState(id)

      def changes: Stream[IO, ClusterId] = delegate.changes
    }

  test("a typed failure in post-commit openCountResult still records exactly one Succeeded audit record") {
    val open = event(AlertRule.OfflinePartitions, "")
    val readError: KuiError = InfrastructureError.Unreachable("alert-store", "read-back failed")

    for {
      backing <- FakeStore.create
      _ <- backing.seed(cluster, List(open))
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      alerts = AlertUseCases
        .make[IO](new Profiles, storeWithOpenCount(backing, IO.pure(Left(readError))), guard)
      result <- alerts.acknowledge(caller, cluster, open.id)
      records <- audit.written.get
      feedAfter <- backing.feed(cluster, caller, 10, None)
    } yield {
      assertEquals(result, Left(readError))
      assertEquals(feedAfter.openCount, 0)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("a raised error in post-commit openCountResult still records exactly one Succeeded audit record") {
    val open = event(AlertRule.OfflinePartitions, "")
    val boom = new IllegalStateException("projection store read failed")

    for {
      backing <- FakeStore.create
      _ <- backing.seed(cluster, List(open))
      audit <- RecordingSink.create
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](new Profiles, audit, logger)
      alerts = AlertUseCases.make[IO](new Profiles, storeWithOpenCount(backing, IO.raiseError(boom)), guard)
      result <- alerts.acknowledge(caller, cluster, open.id).attempt
      records <- audit.written.get
      feedAfter <- backing.feed(cluster, caller, 10, None)
    } yield {
      assert(result.left.exists(_ eq boom), s"expected original error, got $result")
      assertEquals(feedAfter.openCount, 0)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("cancellation during post-commit openCountResult still records exactly one Succeeded audit record") {
    val open = event(AlertRule.OfflinePartitions, "")

    TestControl.executeEmbed {
      for {
        backing <- FakeStore.create
        _ <- backing.seed(cluster, List(open))
        audit <- RecordingSink.create
        logger <- FakeStructuredLogger[IO]
        readStarted <- Deferred[IO, Unit]
        guard = MutationGuard.make[IO](new Profiles, audit, logger)
        alerts = AlertUseCases.make[IO](
          new Profiles,
          storeWithOpenCount(backing, readStarted.complete(()) >> IO.never),
          guard
        )
        fiber <- alerts.acknowledge(caller, cluster, open.id).start
        _ <- readStarted.get
        _ <- fiber.cancel
        outcome <- fiber.join
        records <- audit.written.get
        feedAfter <- backing.feed(cluster, caller, 10, None)
      } yield {
        assert(outcome.isCanceled, s"expected canceled outcome, got $outcome")
        assertEquals(feedAfter.openCount, 0)
        assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      }
    }
  }
}
