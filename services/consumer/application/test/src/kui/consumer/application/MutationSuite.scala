package kui.consumer.application

import java.time.Instant

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.consumer.domain.*
import kui.consumer.domain.fixtures.GroupFixtures
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.{GroupId, Offset, Secret, TopicPartition}
import kui.security.Principal
import kui.security.audit.{AuditPrincipal, MutationKind, MutationOutcome}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The first destructive operation in the product, and the three substitutes it ships with (ADR-047).
  *
  * Read-only refusal before any Kafka client is touched, an audit record for every attempt including the
  * refused ones, and a plan token that makes "apply" mean "apply exactly what was shown".
  */
final class MutationSuite extends KuiIOSuite {

  private val group: GroupId = GroupId.unsafe("orders-consumer")

  private val emptyGroup: ConsumerGroup =
    GroupFixtures.group(
      id = group.value,
      state = GroupState.Empty,
      partitions = List(GroupFixtures.state(0, Some(40L)))
    )

  private val liveGroup: ConsumerGroup =
    GroupFixtures.group(
      id = group.value,
      state = GroupState.Stable,
      members = List(GroupFixtures.member("m-1", Set(0))),
      partitions = List(GroupFixtures.state(0, Some(40L)))
    )

  private val scope: ResetScope = ResetScope(GroupFixtures.Orders, Set(GroupFixtures.partition(0)))

  private val window: OffsetWindow = OffsetWindow(
    begin = Map(GroupFixtures.partition(0) -> Offset.unsafe(0L)),
    end = Map(GroupFixtures.partition(0) -> Offset.unsafe(100L)),
    committed = Map(GroupFixtures.partition(0) -> Offset.unsafe(40L)),
    atTimestamp = Map.empty,
    leaderless = Set.empty
  )

  private def portState(described: ConsumerGroup): ConsumerRig.PortState =
    ConsumerRig.PortState.Empty.copy(
      listing = Right(ConsumerRig.listingOf(List(described))),
      described = Right(Map(described.groupId -> described)),
      window = Right(window)
    )

  private val tokens: PlanToken[IO] = PlanToken.make[IO](Secret("a-test-key".getBytes("UTF-8")))

  /** The verified principal every mutation in this suite is made by.
    *
    * `Principal.Anonymous` and not an invented name, because that is exactly what a deployment without
    * authentication produces, and the audit assertions below are about what such a deployment records.
    */
  private val Caller: Principal = Principal.Anonymous

  /** A guard over a snapshots component that records the invalidations it was asked for. */
  private def rig(
      described: ConsumerGroup,
      readOnly: Boolean = false
  ): IO[(ConsumerRig.FakePort, ConsumerRig.RecordingAudit, MutationGuard[IO], Ref[IO, List[String]])] =
    for {
      port <- ConsumerRig.port(portState(described))
      profiles <- ConsumerRig.profiles(readOnly)
      audit <- ConsumerRig.audit
      logger <- FakeStructuredLogger[IO]
      invalidations <- Ref.of[IO, List[String]](Nil)
      snapshots = new GroupSnapshots[IO] {
        def of(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def all = IO.pure(Nil)
        def previousOf(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def requestRefresh(cluster: kui.kernel.ClusterId) = IO.pure(false)
        def invalidate(cluster: kui.kernel.ClusterId, reason: String) = invalidations.update(_ :+ reason)
      }
      guard = MutationGuard.make[IO](profiles, audit, snapshots, logger)
    } yield (port, audit, guard, invalidations)

  private def resetUseCase(port: GroupAdminPort[IO], guard: MutationGuard[IO], readOnly: Boolean) =
    for {
      profiles <- ConsumerRig.profiles(readOnly)
      logger <- FakeStructuredLogger[IO]
    } yield OffsetResetUseCase.make[IO](_ => port, guard, profiles, tokens, logger)

  test("reset planning and apply refuse a missing group description") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      token = planned.getOrElse(fail("no plan")).token
      _ <- port.state.update(_.copy(described = Right(Map.empty)))
      refusedPlan <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      refusedApply <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
      state <- port.state.get
    } yield {
      val undescribed: Either[KuiError, Nothing] =
        Left(ApplicationError.InvalidState(s"consumer group ${group.value} could not be described"))
      assertEquals(refusedPlan, undescribed)
      assertEquals(refusedApply, undescribed)
      assertEquals(state.applied, Nil)
    }
  }

  test("delete mutations refuse unknown committed offsets rather than successful empty deletion") {
    for {
      rigged <- rig(emptyGroup.copy(completeness = emptyGroup.completeness.withoutCommittedOffsets))
      (port, _, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      offsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, logger)
      groups = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      deletedOffsets <- offsets.delete(Caller, ConsumerRig.Cluster, group, GroupFixtures.Orders)
      deletedGroup <- groups.delete(Caller, ConsumerRig.Cluster, group)
      state <- port.state.get
    } yield {
      val unknown: Either[KuiError, Nothing] = Left(
        ApplicationError.InvalidState(
          s"consumer group ${group.value} members or committed offsets are unknown"
        )
      )
      assertEquals(deletedOffsets, unknown)
      assertEquals(deletedGroup, unknown)
      assertEquals(state.deletedOffsets, Nil)
      assertEquals(state.deletedGroups, Nil)
    }
  }

  private val notRetained: KuiError = ApplicationError.InvalidState(
    "reset targets are no longer within known retained offsets; preview the reset again"
  )

  List[(String, Either[KuiError, OffsetWindow], KuiError)](
    (
      "retention moved the beginning",
      Right(window.copy(begin = Map(GroupFixtures.partition(0) -> Offset.unsafe(1L)))),
      notRetained
    ),
    ("the partition disappeared", Right(window.copy(begin = Map.empty)), notRetained),
    ("the partition lost its leader", Right(window.copy(leaderless = scope.partitions)), notRetained),
    (
      "the lookup failed",
      Left(ApplicationError.InvalidState("offset lookup failed")),
      ApplicationError.InvalidState("offset lookup failed")
    )
  ).foreach { (reason, fresh, expected) =>
    test(s"reset apply refuses when $reason") {
      for {
        rigged <- rig(emptyGroup)
        (port, _, guard, _) = rigged
        reset <- resetUseCase(port, guard, readOnly = false)
        planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
        token = planned.getOrElse(fail("no plan")).token
        _ <- port.state.update(_.copy(window = fresh))
        result <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
        state <- port.state.get
      } yield {
        assertEquals(result, Left(expected))
        assertEquals(state.applied, Nil)
      }
    }
  }

  test("reset apply rejects a signed target beyond a truncated log end") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToLatest)
      _ <- port.state.update(
        _.copy(window = Right(window.copy(end = Map(GroupFixtures.partition(0) -> Offset.unsafe(90L)))))
      )
      result <- reset.apply(Caller, ConsumerRig.Cluster, group, planned.getOrElse(fail("plan")).token)
      state <- port.state.get
    } yield {
      assertEquals(result, Left(notRetained))
      assertEquals(state.applied, Nil)
    }
  }

  test("a plan resolves the spec against live offsets and returns what would be written") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
    } yield planned match {
      case Right(PlannedReset(plan, token, _)) =>
        assertEquals(plan.partitions.map(_.proposed.value), List(0L))
        assertEquals(plan.partitions.map(_.current.map(_.value)), List(Some(40L)))
        assert(token.nonEmpty)
      case Left(error) => fail(s"planning failed: $error")
    }
  }

  test("a read-only cluster is refused at plan time, so no plan is ever shown that cannot be applied") {
    for {
      rigged <- rig(emptyGroup, readOnly = true)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = true)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
    } yield assertEquals(planned.left.map(_.code), Left(ErrorCode.ReadOnly))
  }

  test("a group that does not exist is a 404, checked by listing rather than by describing") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      _ <- port.state.update(_.copy(listing = Right(GroupListingPage.complete(Nil))))
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
    } yield assertEquals(planned.left.map(_.code), Left(ErrorCode.GroupNotFound))
  }

  test("a group with members is refused with the code that names the remedy") {
    for {
      rigged <- rig(liveGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
    } yield {
      assertEquals(planned.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assert(planned.left.exists(_.message.contains("stop its consumers")))
    }
  }

  test("apply writes exactly the offsets the plan named, and records them") {
    for {
      rigged <- rig(emptyGroup)
      (port, audit, guard, invalidations) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      token = planned.map(_.token).getOrElse(fail("no plan"))
      applied <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
      state <- port.state.get
      records <- audit.written.get
      invalidated <- invalidations.get
    } yield {
      assertEquals(
        applied.map(_.partitions.map(_.proposed.value)),
        Right(List(0L)),
        s"apply failed: $applied"
      )
      assertEquals(
        state.applied.map((id, offsets) => id -> offsets.values.map(_.value).toList),
        List(group -> List(0L))
      )
      assertEquals(records.size, 1)
      assertEquals(records.head.kind, MutationKind.ResetOffsets)
      assertEquals(records.head.outcome, MutationOutcome.Succeeded)
      assertEquals(records.head.before, Some("orders-0=40"))
      assertEquals(records.head.after, Some("orders-0=0"))
      assertEquals(invalidated.size, 1)
    }
  }

  test("the apply receipt says what each partition's offset was, not a dash") {
    // The plan token carries the offsets that will be *written* and nothing else, so a plan read back
    // out of one has no `current` in it. The receipt is the document the wizard renders after the
    // write, and its whole job is to say "partition 0 moved from 40 to 0" — which it cannot do from
    // the token alone. The offsets the apply step already reads for the audit record are what fill it.
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      token = planned.map(_.token).getOrElse(fail("no plan"))
      applied <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
    } yield {
      val partitions = applied.map(_.partitions).getOrElse(fail(s"apply failed: $applied"))
      assertEquals(partitions.map(_.current.map(_.value)), List(Some(40L)))
      assertEquals(partitions.map(_.proposed.value), List(0L))
      assertEquals(partitions.map(_.delta), List(Some(-40L)))
    }
  }

  test("a group that gained a member between planning and applying is refused before the write") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      token = planned.map(_.token).getOrElse(fail("no plan"))
      // The race the two-phase flow widens, and the reason the precondition is checked twice.
      _ <- port.state.update(_.copy(described = Right(Map(group -> liveGroup))))
      applied <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
      state <- port.state.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assertEquals(state.applied, Nil, clue = "offsets were written to a group that had come back to life")
    }
  }

  test("a token for another group does not apply here, and says nothing about why") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      token = planned.map(_.token).getOrElse(fail("no plan"))
      applied <- reset.apply(Caller, ConsumerRig.Cluster, GroupId.unsafe("someone-else"), token)
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.Validation))
      // The message must not say which half was wrong: that is an oracle.
      assert(applied.left.exists(!_.message.toLowerCase.contains("signature")))
    }
  }

  test("an expired token is refused") {
    val plan = ResetPlan(
      group,
      scope,
      ResetSpec.ToEarliest,
      List(PlannedPartition(GroupFixtures.partition(0), None, Offset.unsafe(0L), None)),
      Nil,
      ConsumerRig.At
    )

    for {
      token <- tokens.mint(ConsumerRig.Cluster, plan, Instant.parse("2026-01-01T00:00:00Z"))
      verified <- tokens.verify(ConsumerRig.Cluster, group, token, Instant.parse("2026-01-02T00:00:00Z"))
    } yield assertEquals(verified.left.map(_.code), Left(ErrorCode.Validation))
  }

  test("a token minted for another cluster does not apply to this one") {
    val plan = ResetPlan(
      group,
      scope,
      ResetSpec.ToEarliest,
      List(PlannedPartition(GroupFixtures.partition(0), None, Offset.unsafe(0L), None)),
      Nil,
      ConsumerRig.At
    )

    for {
      token <- tokens.mint(kui.kernel.ClusterId.unsafe("staging"), plan, ConsumerRig.At.plusSeconds(300))
      verified <- tokens.verify(ConsumerRig.Cluster, group, token, ConsumerRig.At)
    } yield assertEquals(verified.left.map(_.code), Left(ErrorCode.Validation))
  }

  test("a cluster whose id only appears inside the binding is not the cluster the token was minted for") {
    // W12-A1. The case above proves the binding exists; it does not prove the binding is a *prefix*.
    // `PlanToken.boundTo`'s `_.startsWith(s"${cluster.value}/")` rewritten to `_.contains(cluster.value)`
    // left all **1,390** tasks of `./mill services.consumer.__.test` SUCCESS, and under it the binding
    // stops being a cluster identity and becomes a substring search over `"<cluster>/<group>"`. A plan
    // computed against `prod`'s `orders-consumer` would then apply to a cluster called `orders` — or to
    // `pro`, or to `d/orders`, whichever a deployment happens to have — which is the exact failure ADR-045
    // binds the token to a cluster to prevent: the offsets on the screen were read from a different
    // cluster's log ends.
    val plan = ResetPlan(
      group,
      scope,
      ResetSpec.ToEarliest,
      List(PlannedPartition(GroupFixtures.partition(0), None, Offset.unsafe(0L), None)),
      Nil,
      ConsumerRig.At
    )
    // `prod` + `orders-consumer` renders the binding `prod/orders-consumer`, which contains `orders`.
    val neighbour = kui.kernel.ClusterId.unsafe("orders")

    for {
      token <- tokens.mint(ConsumerRig.Cluster, plan, ConsumerRig.At.plusSeconds(300))
      verified <- tokens.verify(neighbour, group, token, ConsumerRig.At)
      // The other direction, so a mutation that refuses everything fails here too.
      mine <- tokens.verify(ConsumerRig.Cluster, group, token, ConsumerRig.At)
    } yield {
      assertEquals(
        verified.left.map(_.code),
        Left(ErrorCode.Validation),
        s"a token minted for ${ConsumerRig.Cluster.value} applied on ${neighbour.value}"
      )
      assertEquals(
        mine.map(_.offsets),
        Right(plan.offsets),
        "the cluster the token was minted for was refused its own token"
      )
      assertEquals(mine.map(_.group), Right(group))
    }
  }

  test("a tampered token is refused rather than applied with the offsets somebody edited in") {
    val plan = ResetPlan(
      group,
      scope,
      ResetSpec.ToEarliest,
      List(PlannedPartition(GroupFixtures.partition(0), None, Offset.unsafe(0L), None)),
      Nil,
      ConsumerRig.At
    )

    for {
      token <- tokens.mint(ConsumerRig.Cluster, plan, ConsumerRig.At.plusSeconds(300))
      forged = token.take(4) + "X" + token.drop(5)
      verified <- tokens.verify(ConsumerRig.Cluster, group, forged, ConsumerRig.At)
    } yield assertEquals(verified.left.map(_.code), Left(ErrorCode.Validation))
  }

  test("a refused mutation is audited too, and the Kafka client is never touched") {
    for {
      rigged <- rig(emptyGroup, readOnly = true)
      (port, audit, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      result <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      state <- port.state.get
      records <- audit.written.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(state.deletedGroups, Nil, clue = "a read-only cluster was asked to delete a group")
      assertEquals(records.size, 1)
      assertEquals(records.head.outcome, MutationOutcome.Refused)
    }
  }

  test("deleting a group records where its offsets were, so the record answers what was lost") {
    for {
      rigged <- rig(emptyGroup)
      (port, audit, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      result <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      state <- port.state.get
      records <- audit.written.get
    } yield {
      assertEquals(result, Right(()))
      assertEquals(state.deletedGroups, List(group))
      assertEquals(records.head.before, Some("orders-0=40"))
      assertEquals(records.head.after, None)
    }
  }

  test("deleting offsets uses the group's own commits, not a topic's partition list") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, logger)
      result <- deleteOffsets.delete(Caller, ConsumerRig.Cluster, group, GroupFixtures.Orders)
      state <- port.state.get
    } yield {
      assertEquals(result.map(_.partitions), Right(Set(GroupFixtures.partition(0))))
      assertEquals(
        state.deletedOffsets.map((_, partitions) => partitions),
        List(Set(GroupFixtures.partition(0)))
      )
    }
  }

  test("deleting offsets for a topic the group never committed on changes nothing and is not an error") {
    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, logger)
      result <- deleteOffsets.delete(
        Caller,
        ConsumerRig.Cluster,
        group,
        kui.kernel.TopicName.unsafe("untouched")
      )
      state <- port.state.get
    } yield {
      assertEquals(result.map(_.partitions), Right(Set.empty[TopicPartition]))
      assertEquals(state.deletedOffsets, Nil)
    }
  }

  test("a mutation that fails is audited as a failure rather than silently dropped") {
    for {
      rigged <- rig(emptyGroup)
      (port, audit, guard, _) = rigged
      failing = new GroupAdminPort[IO] {
        def list(states: Set[GroupState]) = port.list(states)
        def describe(ids: List[GroupId]) = port.describe(ids)
        def exists(id: GroupId) = port.exists(id)
        def offsetWindow(g: GroupId, s: ResetScope, at: Option[Instant]) = port.offsetWindow(g, s, at)
        def applyOffsets(g: GroupId, offsets: Map[TopicPartition, Offset]) =
          IO.pure(Left(ApplicationError.Refused(ErrorCode.GroupNotEmpty, "the broker said no"): KuiError))
        def deleteOffsets(g: GroupId, partitions: Set[TopicPartition]) = port.deleteOffsets(g, partitions)
        def deleteGroup(id: GroupId) =
          IO.pure(Left(ApplicationError.Refused(ErrorCode.GroupNotEmpty, "the broker said no"): KuiError))
      }
      logger <- FakeStructuredLogger[IO]
      deleteGroup = DeleteGroupUseCase.make[IO](_ => failing, guard, logger)
      result <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      records <- audit.written.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assertEquals(records.size, 1)
      assertEquals(records.head.outcome, MutationOutcome.Refused)
    }
  }

  test("a cancelled mutation is recorded as unknown, and never as a success or a failure") {
    // `MutationOutcome.Unknown`'s own scaladoc is the rule: Kafka gives no guarantee that a cancelled
    // write was *not* applied, so a record claiming either would be a lie, and `Unknown` is what tells an
    // operator to go and look. Nothing asserted it — turning this branch into `Succeeded` left
    // `./mill libs.__.test + services.*` at 2633/2633, and the operator would then read that an offset
    // reset they aborted had gone through.
    for {
      rigged <- rig(emptyGroup)
      (_, audit, guard, invalidations) = rigged
      started <- Deferred[IO, Unit]
      running <- guard
        .guard(Caller, ConsumerRig.Cluster, MutationKind.ResetOffsets, group.value, Map.empty, Map.empty)(
          started.complete(()) >> IO.never[Either[KuiError, Unit]]
        )
        .start
      _ <- started.get
      _ <- running.cancel
      records <- audit.written.get
      invalidated <- invalidations.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
      assertEquals(
        records.head.detail.get("reason"),
        Some("the operation was cancelled after the request was sent")
      )
      // And the snapshot is not dropped: invalidation is the success path's, and doing it here would
      // claim the same thing the outcome refuses to claim.
      assertEquals(invalidated, Nil)
    }
  }

  test("no audit record carries anything but the group, the offsets and the outcome") {
    for {
      rigged <- rig(emptyGroup)
      (port, audit, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      _ <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      records <- audit.written.get
    } yield {
      val record = records.head
      assertEquals(record.cluster, ConsumerRig.Cluster)
      assertEquals(record.resource, group.value)
      // The one placeholder principal, and the only one: E2 consolidated the two different strings
      // the topic and consumer services used to invent for "nobody was signed in".
      assertEquals(record.principal, Principal.Anonymous)
      assertEquals(AuditPrincipal.render(record.principal), "anonymous (authentication is not enabled)")
      // The record is a flat set of scalars; there is no field on it that could hold a connection, a
      // property map or a secret.
      assertEquals(record.detail, Map.empty[String, String])
    }
  }

  test("an uncaught exception carrying secrets does not leak its message into consumer audit detail") {
    val secret = "sasl.jaas.config=consumer-canary-secret-12345"
    for {
      rigged <- rig(emptyGroup)
      (_, audit, guard, _) = rigged
      result <- guard
        .guard(Caller, ConsumerRig.Cluster, MutationKind.DeleteGroup, group.value, Map.empty, Map.empty)(
          IO.raiseError[Either[KuiError, Unit]](new IllegalStateException(s"broker auth failed: $secret"))
        )
        .attempt
      records <- audit.written.get
    } yield {
      // The guard audits the failure and then re-raises the exception it was handed, unchanged.
      assertEquals(result.left.map(_.getClass.getSimpleName), Left("IllegalStateException"))
      assertEquals(result.left.map(_.getMessage), Left(s"broker auth failed: $secret"))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(
        records.head.detail.get("reason"),
        Some(s"${ErrorCode.Internal.wire}: IllegalStateException")
      )
      assert(!records.head.detail.values.exists(_.contains(secret)), s"secret leaked: ${records.head.detail}")
    }
  }

  test("an audit sink failure does not leak exception messages into consumer error logs") {
    val secret = "consumer-audit-sink-canary-secret-98765"
    val brokenAudit = new kui.security.audit.AuditSink[IO] {
      def record(entry: kui.security.audit.MutationRecord): IO[Unit] =
        IO.raiseError(new IllegalArgumentException(s"sink rejected $secret"))
    }
    for {
      profiles <- ConsumerRig.profiles(readOnly = false)
      logger <- FakeStructuredLogger[IO]
      snapshots = new GroupSnapshots[IO] {
        def of(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def all = IO.pure(Nil)
        def previousOf(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def requestRefresh(cluster: kui.kernel.ClusterId) = IO.pure(false)
        def invalidate(cluster: kui.kernel.ClusterId, reason: String) = IO.unit
      }
      guard = MutationGuard.make[IO](profiles, brokenAudit, snapshots, logger)
      result <- guard.guard(
        Caller,
        ConsumerRig.Cluster,
        MutationKind.DeleteGroup,
        group.value,
        Map.empty,
        Map.empty
      )(
        IO.pure(Right(()): Either[KuiError, Unit])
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

  test(
    "read-only clusters refuse deleteGroup, deleteOffsets (even empty), and reset apply without touching Kafka"
  ) {
    val neverPort: GroupAdminPort[IO] = new GroupAdminPort[IO] {
      private def boom[A](op: String): IO[Either[KuiError, A]] =
        IO.raiseError(new AssertionError(s"Kafka port.$op was called on a read-only cluster"))
      def list(states: Set[GroupState]) = boom("list")
      def describe(ids: List[GroupId]) = boom("describe")
      def exists(id: GroupId) = boom("exists")
      def offsetWindow(g: GroupId, s: ResetScope, at: Option[Instant]) = boom("offsetWindow")
      def applyOffsets(g: GroupId, offsets: Map[TopicPartition, Offset]) = boom("applyOffsets")
      def deleteOffsets(g: GroupId, partitions: Set[TopicPartition]) = boom("deleteOffsets")
      def deleteGroup(id: GroupId) = boom("deleteGroup")
    }

    for {
      rigged <- rig(emptyGroup, readOnly = true)
      (_, audit, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      profiles <- ConsumerRig.profiles(readOnly = true)
      deleteGroup = DeleteGroupUseCase.make[IO](_ => neverPort, guard, logger)
      deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => neverPort, guard, logger)
      reset = OffsetResetUseCase.make[IO](_ => neverPort, guard, profiles, tokens, logger)

      // Mint a valid token directly to simulate a cluster turned read-only between plan and apply.
      plan = ResetPlan(
        group,
        scope,
        ResetSpec.ToEarliest,
        List(
          PlannedPartition(
            GroupFixtures.partition(0),
            Some(Offset.unsafe(40L)),
            Offset.unsafe(0L),
            Some(-40L)
          )
        ),
        Nil,
        ConsumerRig.At
      )
      now <- IO.realTimeInstant
      token <- tokens.mint(ConsumerRig.Cluster, plan, now.plusSeconds(300), Caller.name.value)

      groupRefused <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      offsetsRefused <- deleteOffsets.delete(
        Caller,
        ConsumerRig.Cluster,
        group,
        kui.kernel.TopicName.unsafe("untouched")
      )
      applyRefused <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
      planRefused <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
      records <- audit.written.get
    } yield {
      assertEquals(groupRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(offsetsRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(applyRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(planRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(
        records.map(r => (r.kind, r.outcome)),
        List(
          MutationKind.DeleteGroup -> MutationOutcome.Refused,
          MutationKind.DeleteOffsets -> MutationOutcome.Refused,
          MutationKind.ResetOffsets -> MutationOutcome.Refused
        )
      )
    }
  }

  test("failed Kafka preconditions are audited as Refused for delete and reset apply") {
    for {
      rigged <- rig(liveGroup)
      (port, audit, guard, _) = rigged
      logger <- FakeStructuredLogger[IO]
      profiles <- ConsumerRig.profiles(readOnly = false)
      deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, logger)
      reset = OffsetResetUseCase.make[IO](_ => port, guard, profiles, tokens, logger)

      plan = ResetPlan(
        group,
        scope,
        ResetSpec.ToEarliest,
        List(
          PlannedPartition(
            GroupFixtures.partition(0),
            Some(Offset.unsafe(40L)),
            Offset.unsafe(0L),
            Some(-40L)
          )
        ),
        Nil,
        ConsumerRig.At
      )
      now <- IO.realTimeInstant
      token <- tokens.mint(ConsumerRig.Cluster, plan, now.plusSeconds(300), Caller.name.value)

      groupRefused <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      offsetsRefused <- deleteOffsets.delete(Caller, ConsumerRig.Cluster, group, GroupFixtures.Orders)
      applyRefused <- reset.apply(Caller, ConsumerRig.Cluster, group, token)
      records <- audit.written.get
    } yield {
      assertEquals(groupRefused.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assertEquals(offsetsRefused.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assertEquals(applyRefused.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
      assertEquals(
        records.map(r => (r.kind, r.outcome)),
        List(
          MutationKind.DeleteGroup -> MutationOutcome.Refused,
          MutationKind.DeleteOffsets -> MutationOutcome.Refused,
          MutationKind.ResetOffsets -> MutationOutcome.Refused
        )
      )
    }
  }

  test("reset plan expands an empty partition set from the live described group") {
    val twoPartitionGroup = GroupFixtures.group(
      id = group.value,
      state = GroupState.Empty,
      partitions = List(
        GroupFixtures.state(0, Some(40L)),
        GroupFixtures.state(1, Some(75L))
      )
    )
    val twoPartitionWindow = OffsetWindow(
      begin = Map(
        GroupFixtures.partition(0) -> Offset.unsafe(0L),
        GroupFixtures.partition(1) -> Offset.unsafe(10L)
      ),
      end = Map(
        GroupFixtures.partition(0) -> Offset.unsafe(100L),
        GroupFixtures.partition(1) -> Offset.unsafe(200L)
      ),
      committed = Map(
        GroupFixtures.partition(0) -> Offset.unsafe(40L),
        GroupFixtures.partition(1) -> Offset.unsafe(75L)
      ),
      atTimestamp = Map.empty,
      leaderless = Set.empty
    )

    for {
      rigged <- rig(twoPartitionGroup)
      (port, _, guard, _) = rigged
      _ <- port.state.update(_.copy(window = Right(twoPartitionWindow)))
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(GroupFixtures.Orders, Set.empty),
        ResetSpec.ToEarliest
      )
      unmatched <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(kui.kernel.TopicName.unsafe("unsubscribed"), Set.empty),
        ResetSpec.ToEarliest
      )
    } yield {
      val resolved = planned.getOrElse(fail(s"expected expanded plan, got $planned"))
      assertEquals(
        resolved.plan.scope.partitions,
        Set(GroupFixtures.partition(0), GroupFixtures.partition(1))
      )
      assertEquals(resolved.plan.partitions.map(_.proposed.value), List(0L, 10L))
      assertEquals(unmatched.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("consumer mutation use cases sanitize control characters and cap group IDs in logs") {
    val trickyGroup = GroupId.unsafe("grp\r\nforged\t\u001b[31m\u007f\u0085\u2028\u2029" + ("g" * 600))
    val trickyEmpty = GroupFixtures.group(
      id = trickyGroup.value,
      state = GroupState.Empty,
      partitions = List(GroupFixtures.state(0, Some(40L)))
    )

    for {
      rigged <- rig(trickyEmpty)
      (port, _, guard, _) = rigged
      profiles <- ConsumerRig.profiles(readOnly = false)
      logger <- FakeStructuredLogger[IO]
      deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, logger)
      deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, logger)
      reset = OffsetResetUseCase.make[IO](_ => port, guard, profiles, tokens, logger)
      _ <- deleteGroup.delete(Caller, ConsumerRig.Cluster, trickyGroup)
      _ <- deleteOffsets.delete(Caller, ConsumerRig.Cluster, trickyGroup, GroupFixtures.Orders)
      _ <- reset.plan(ConsumerRig.Cluster, trickyGroup, scope, ResetSpec.ToEarliest)
      entries <- logger.entries
    } yield {
      assertEquals(entries.size, 3)
      entries.foreach { entry =>
        val mdcGroup = entry.context.getOrElse("group.id", fail(s"missing group.id in $entry"))
        assert(mdcGroup.endsWith("...(truncated)"), mdcGroup)
        assert(mdcGroup.contains("grp\\r\\nforged\\t\\u001b[31m\\u007f\\u0085\\u2028\\u2029"), mdcGroup)
        assert(!mdcGroup.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'), mdcGroup)
        assert(
          !entry.message.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
          entry.message
        )
      }
      assert(entries.head.message.endsWith("...(truncated)"), entries.head.message)
      assert(entries(1).message.contains("...(truncated)"), entries(1).message)
    }
  }

  test(
    "reset plan with empty partitions and ToOffsets derives scope from explicit offsets even without commits"
  ) {
    val p0 = GroupFixtures.partition(0)
    val p2 = GroupFixtures.partition(2)
    val uncommittedGroup = GroupFixtures
      .group(
        id = group.value,
        state = GroupState.Empty,
        partitions = Nil
      )
      .copy(completeness = emptyGroup.completeness.withoutCommittedOffsets)
    val twoPartitionWindow = OffsetWindow(
      begin = Map(p0 -> Offset.unsafe(0L), p2 -> Offset.unsafe(10L)),
      end = Map(p0 -> Offset.unsafe(100L), p2 -> Offset.unsafe(300L)),
      committed = Map.empty,
      atTimestamp = Map.empty,
      leaderless = Set.empty
    )

    for {
      rigged <- rig(uncommittedGroup)
      (port, _, guard, _) = rigged
      _ <- port.state.update(_.copy(window = Right(twoPartitionWindow)))
      reset <- resetUseCase(port, guard, readOnly = false)
      planned <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(GroupFixtures.Orders, Set.empty),
        ResetSpec.ToOffsets(Map(p0 -> Offset.unsafe(50L), p2 -> Offset.unsafe(250L)))
      )
    } yield {
      val resolved = planned.getOrElse(fail(s"expected ToOffsets plan, got $planned"))
      assertEquals(resolved.plan.scope.partitions, Set(p0, p2))
      assertEquals(
        resolved.plan.offsets,
        Map(p0 -> Offset.unsafe(50L), p2 -> Offset.unsafe(250L))
      )
    }
  }

  test("reset plan refuses foreign-topic scope and out-of-scope ToOffsets before querying offsetWindow") {
    val foreign =
      TopicPartition(kui.kernel.TopicName.unsafe("payments"), kui.kernel.PartitionId.unsafe(0))
    val p0 = GroupFixtures.partition(0)
    val p1 = GroupFixtures.partition(1)

    for {
      rigged <- rig(emptyGroup)
      (port, _, guard, _) = rigged
      windowCalls <- Ref.of[IO, Int](0)
      spyPort = new GroupAdminPort[IO] {
        def list(states: Set[GroupState]) = port.list(states)
        def describe(ids: List[GroupId]) = port.describe(ids)
        def exists(id: GroupId) = port.exists(id)
        def offsetWindow(g: GroupId, s: ResetScope, at: Option[Instant]) =
          windowCalls.update(_ + 1) *> port.offsetWindow(g, s, at)
        def applyOffsets(g: GroupId, offsets: Map[TopicPartition, Offset]) = port.applyOffsets(g, offsets)
        def deleteOffsets(g: GroupId, partitions: Set[TopicPartition]) = port.deleteOffsets(g, partitions)
        def deleteGroup(id: GroupId) = port.deleteGroup(id)
      }
      reset <- resetUseCase(spyPort, guard, readOnly = false)
      foreignScope <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(GroupFixtures.Orders, Set(p0, foreign)),
        ResetSpec.ToEarliest
      )
      foreignOffsets <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(GroupFixtures.Orders, Set.empty),
        ResetSpec.ToOffsets(Map(p0 -> Offset.unsafe(10L), foreign -> Offset.unsafe(5L)))
      )
      outOfScopeOffsets <- reset.plan(
        ConsumerRig.Cluster,
        group,
        ResetScope(GroupFixtures.Orders, Set(p0)),
        ResetSpec.ToOffsets(Map(p0 -> Offset.unsafe(10L), p1 -> Offset.unsafe(20L)))
      )
      called <- windowCalls.get
    } yield {
      assertEquals(foreignScope.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(foreignOffsets.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(outOfScopeOffsets.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(called, 0, "offsetWindow must not be queried for invalid scopes or out-of-scope targets")
    }
  }

  test(
    "failing or synchronously throwing operational loggers do not abort plan, deleteGroup, or deleteOffsets"
  ) {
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

    val loggers: List[StructuredLogger[IO]] = List(
      new FailingStructuredLogger[IO](new RuntimeException("async logger crash")),
      throwingLogger
    )

    loggers.traverse_ { brokenLogger =>
      for {
        rigged <- rig(emptyGroup)
        (port, _, guard, _) = rigged
        profiles <- ConsumerRig.profiles(readOnly = false)
        reset = OffsetResetUseCase.make[IO](_ => port, guard, profiles, tokens, brokenLogger)
        deleteGroup = DeleteGroupUseCase.make[IO](_ => port, guard, brokenLogger)
        deleteOffsets = DeleteOffsetsUseCase.make[IO](_ => port, guard, brokenLogger)
        planned <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToEarliest)
        deletedOffsets <- deleteOffsets.delete(Caller, ConsumerRig.Cluster, group, GroupFixtures.Orders)
        deletedGroup <- deleteGroup.delete(Caller, ConsumerRig.Cluster, group)
      } yield {
        assert(planned.isRight, s"plan failed with broken logger: $planned")
        assertEquals(deletedOffsets.map(_.partitions), Right(Set(GroupFixtures.partition(0))))
        assertEquals(deletedGroup, Right(()))
      }
    }
  }
}
