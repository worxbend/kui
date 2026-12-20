package kui.consumer.application

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Outcome, Ref}
import cats.syntax.all.*

import kui.cache.{CacheMetrics, SnapshotCell}
import kui.consumer.domain.*
import kui.consumer.domain.fixtures.GroupFixtures
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.group.{GroupProtocol, GroupState}
import kui.kernel.{ClusterId, GroupId, Offset, TopicName, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The detail page: a live describe per (cluster, group), coalesced, and the rebalance rule (DC-H10).
  *
  * The coalescing cases run under `TestControl`, because "every caller has reached the gate" is a statement
  * about all fibers being parked, and virtual time is the one clock that only advances when they are.
  */
final class GroupDetailUseCaseSuite extends KuiIOSuite {

  private val group: GroupId = GroupFixtures.stableGroup.groupId

  private val settled: ConsumerGroup = GroupFixtures.stableGroup

  /** Mid-rebalance: the coordinator has revoked everything and assigned nothing yet. */
  private val rebalancingEmpty: ConsumerGroup =
    GroupFixtures.group(
      id = group.value,
      state = GroupState.PreparingRebalance,
      members = List(GroupFixtures.member("m-2", Set.empty)),
      partitions = List(GroupFixtures.state(0, Some(95L)))
    )

  private val Upstream502: Either[KuiError, GroupDetailView] =
    Left(InfrastructureError.Upstream("kafka", 502))

  /** A snapshots component serving exactly one cluster, through a cell that never refreshes. */
  private val snapshots: GroupSnapshots[IO] = new GroupSnapshots[IO] {
    private val cell: SnapshotCell[IO, GroupSnapshot] =
      SnapshotCell.constant[IO, GroupSnapshot](GroupSnapshot.empty(ConsumerRig.At), ConsumerRig.At)

    def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] =
      IO.pure(Option.when(cluster == ConsumerRig.Cluster)(cell))
    def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] =
      IO.pure(List(ConsumerRig.Cluster -> cell))
    def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
    def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
    def invalidate(cluster: ClusterId, reason: String): IO[Unit] = IO.unit
  }

  /** Last-seen assignments in a `Ref`, counting writes so a suite can prove a rebalance wrote nothing. */
  final private class RecordingLastSeen(
      val held: Ref[IO, Map[(ClusterId, GroupId), (List[GroupMember], Instant)]],
      val puts: Ref[IO, Int]
  ) extends LastSeenAssignments[IO] {
    def put(cluster: ClusterId, group: GroupId, members: List[GroupMember], at: Instant): IO[Unit] =
      puts.update(_ + 1) >> held.update(_.updated((cluster, group), (members, at)))
    def get(cluster: ClusterId, group: GroupId): IO[Option[(List[GroupMember], Instant)]] =
      held.get.map(_.get((cluster, group)))
    def invalidate(cluster: ClusterId, group: GroupId): IO[Unit] =
      held.update(_ - ((cluster, group)))
  }

  private def lastSeen(
      seed: Map[(ClusterId, GroupId), (List[GroupMember], Instant)] = Map.empty
  ): IO[RecordingLastSeen] =
    (Ref.of[IO, Map[(ClusterId, GroupId), (List[GroupMember], Instant)]](seed), Ref.of[IO, Int](0))
      .mapN(new RecordingLastSeen(_, _))

  /** A port whose describe answers per call number, so the first call can be held open or made to fail. */
  final private class ScriptedPort(
      val calls: Ref[IO, Int],
      answer: Int => IO[Either[KuiError, Map[GroupId, ConsumerGroup]]]
  ) extends GroupAdminPort[IO] {
    private val unused = ApplicationError.Unsupported("not exercised by the detail page")

    def describe(ids: List[GroupId]): IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
      calls.updateAndGet(_ + 1).flatMap(answer)
    def list(states: Set[GroupState]): IO[Either[KuiError, GroupListingPage]] = IO.pure(Left(unused))
    def exists(id: GroupId): IO[Either[KuiError, Boolean]] = IO.pure(Left(unused))
    def offsetWindow(
        group: GroupId,
        scope: ResetScope,
        at: Option[Instant]
    ): IO[Either[KuiError, OffsetWindow]] =
      IO.pure(Left(unused))
    def applyOffsets(group: GroupId, offsets: Map[TopicPartition, Offset]): IO[Either[KuiError, Unit]] =
      IO.pure(Left(unused))
    def deleteOffsets(group: GroupId, partitions: Set[TopicPartition]): IO[Either[KuiError, Unit]] =
      IO.pure(Left(unused))
    def deleteGroup(id: GroupId): IO[Either[KuiError, Unit]] = IO.pure(Left(unused))
  }

  private def scripted(answer: Int => IO[Either[KuiError, Map[GroupId, ConsumerGroup]]]): IO[ScriptedPort] =
    Ref.of[IO, Int](0).map(new ScriptedPort(_, answer))

  private val answersSettled: IO[Either[KuiError, Map[GroupId, ConsumerGroup]]] =
    IO.pure(Right(Map(group -> settled)))

  private def useCaseOver(
      port: GroupAdminPort[IO],
      seen: LastSeenAssignments[IO]
  ): IO[GroupDetailUseCase[IO]] =
    FakeStructuredLogger[IO].map(logger => GroupDetailUseCase.make[IO](snapshots, _ => port, seen, logger))

  private def describing(groups: ConsumerGroup*): IO[ConsumerRig.FakePort] =
    ConsumerRig.port(
      ConsumerRig.PortState.Empty.copy(described = Right(groups.map(g => g.groupId -> g).toMap))
    )

  test("concurrent detail calls for the same group share one describe") {
    TestControl.executeEmbed {
      for {
        gate <- Deferred[IO, Unit]
        port <- scripted(_ => gate.get >> answersSettled)
        seen <- lastSeen()
        useCase <- useCaseOver(port, seen)
        callers <- List.fill(5)(useCase.detail(ConsumerRig.Cluster, group)).parSequence.start
        // Virtual time advances only once every caller is parked: the leader on the gate, the rest on it.
        _ <- IO.sleep(1.second)
        whileHeld <- port.calls.get
        _ <- gate.complete(())
        results <- callers.joinWithNever
        afterwards <- useCase.detail(ConsumerRig.Cluster, group)
        total <- port.calls.get
      } yield {
        assertEquals(whileHeld, 1, clue = "a second describe was issued while one was in flight")
        assertEquals(results.map(_.map(_.group.groupId)), List.fill(5)(Right(group)))
        assertEquals(afterwards.map(_.group.groupId), Right(group))
        assertEquals(total, 2, clue = "a settled describe stayed in flight and was joined by a later caller")
      }
    }
  }

  test("different groups are not coalesced with each other") {
    val other = GroupFixtures.emptyGroup

    TestControl.executeEmbed {
      for {
        gate <- Deferred[IO, Unit]
        port <- scripted(_ => gate.get >> IO.pure(Right(Map(group -> settled, other.groupId -> other))))
        seen <- lastSeen()
        useCase <- useCaseOver(port, seen)
        callers <- (
          useCase.detail(ConsumerRig.Cluster, group),
          useCase.detail(ConsumerRig.Cluster, other.groupId)
        ).parTupled.start
        _ <- IO.sleep(1.second)
        whileHeld <- port.calls.get
        _ <- gate.complete(())
        _ <- callers.joinWithNever
      } yield assertEquals(whileHeld, 2)
    }
  }

  test("a cancelled leader lets healthy joiners coalesce onto a fresh describe and clears the slot") {
    TestControl.executeEmbed {
      for {
        retryGate <- Deferred[IO, Unit]
        port <- scripted {
          case 1 => IO.never
          case 2 => retryGate.get >> answersSettled
          case _ => answersSettled
        }
        seen <- lastSeen()
        useCase <- useCaseOver(port, seen)
        leader <- useCase.detail(ConsumerRig.Cluster, group).start
        _ <- IO.sleep(1.second)
        joiners <- List.fill(3)(useCase.detail(ConsumerRig.Cluster, group)).parSequence.start
        _ <- IO.sleep(1.second)
        _ <- leader.cancel
        leaderOutcome <- leader.join
        // All three healthy joiners wake and coalesce onto a single replacement describe.
        _ <- IO.sleep(1.second)
        callsWhileRetrying <- port.calls.get
        _ <- retryGate.complete(())
        joined <- joiners.joinWithNever
        // The slot is gone: the next caller starts its own describe rather than joining a completed one.
        next <- useCase.detail(ConsumerRig.Cluster, group)
        total <- port.calls.get
      } yield {
        assert(leaderOutcome.isCanceled, s"the leader was not cancelled: $leaderOutcome")
        assertEquals(callsWhileRetrying, 2, clue = "joiners did not coalesce onto a single retry describe")
        assertEquals(joined.map(_.map(_.group.groupId)), List.fill(3)(Right(group)))
        assertEquals(next.map(_.group.groupId), Right(group))
        assertEquals(total, 3)
      }
    }
  }

  test(
    "an erroring leader raises its own error, releases joiners with an upstream error, and clears the slot"
  ) {
    val boom = new IllegalStateException("describe blew up")

    TestControl.executeEmbed {
      for {
        gate <- Deferred[IO, Unit]
        port <- scripted(call => if call == 1 then gate.get >> IO.raiseError(boom) else answersSettled)
        seen <- lastSeen()
        useCase <- useCaseOver(port, seen)
        leader <- useCase.detail(ConsumerRig.Cluster, group).start
        _ <- IO.sleep(1.second)
        joiners <- List.fill(3)(useCase.detail(ConsumerRig.Cluster, group)).parSequence.start
        _ <- IO.sleep(1.second)
        _ <- gate.complete(())
        leaderOutcome <- leader.join
        joined <- joiners.joinWithNever
        next <- useCase.detail(ConsumerRig.Cluster, group)
        total <- port.calls.get
      } yield {
        leaderOutcome match {
          case Outcome.Errored(error) => assertEquals(error.getMessage, "describe blew up")
          case other => fail(s"the leader's failure was swallowed: $other")
        }
        assertEquals(joined, List.fill(3)(Upstream502))
        assertEquals(next.map(_.group.groupId), Right(group))
        assertEquals(total, 2)
      }
    }
  }

  test("a describe that answers Left is returned as that Left, not as an upstream error") {
    val refused: KuiError = ApplicationError.Forbidden("no DESCRIBE on groups")

    for {
      port <- scripted(_ => IO.pure(Left(refused)))
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, group)
      puts <- seen.puts.get
    } yield {
      assertEquals(result.left.map(_.code), Left(ErrorCode.Forbidden))
      assertEquals(result.left.map(_.message), Left(refused.message))
      assertEquals(puts, 0)
    }
  }

  test("a cluster this service is not serving is KUI-CLUSTER-NOT-FOUND and the port is never asked") {
    for {
      port <- describing(settled)
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ClusterId.unsafe("staging"), group)
      state <- port.state.get
    } yield {
      assertEquals(
        result,
        Left(ApplicationError.NotFound("cluster", "staging", ErrorCode.ClusterNotFound)): Either[
          KuiError,
          GroupDetailView
        ]
      )
      assertEquals(result.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(state.describes, 0)
    }
  }

  test("a settled group with members is Current and records its assignments as last seen") {
    TestControl.executeEmbed {
      for {
        _ <- IO.sleep(5.seconds)
        port <- describing(settled)
        seen <- lastSeen()
        useCase <- useCaseOver(port, seen)
        result <- useCase.detail(ConsumerRig.Cluster, group)
        held <- seen.held.get
        puts <- seen.puts.get
      } yield {
        val view = result.getOrElse(fail(s"detail failed: $result"))
        assertEquals(view.assignments, AssignmentFreshness.Current)
        assertEquals(view.group, settled)
        assertEquals(view.computedAt, Instant.EPOCH.plusSeconds(5))
        assertEquals(view.freshness, SnapshotFreshness.Fresh(ConsumerRig.At))
        assertEquals(view.total, settled.lagTotal)
        assertEquals(puts, 1)
        assertEquals(held, Map((ConsumerRig.Cluster, group) -> (settled.members, view.computedAt)))
      }
    }
  }

  test("a rebalancing group holding nothing renders the last seen assignments and does not overwrite them") {
    val seenAt = ConsumerRig.At.minusSeconds(60)
    val seed = Map((ConsumerRig.Cluster, group) -> (settled.members, seenAt))

    for {
      port <- describing(rebalancingEmpty)
      seen <- lastSeen(seed)
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, group)
      held <- seen.held.get
      puts <- seen.puts.get
    } yield {
      val view = result.getOrElse(fail(s"detail failed: $result"))
      assertEquals(view.assignments, AssignmentFreshness.LastSeen(seenAt))
      assertEquals(view.group.members, settled.members, clue = "the rebalance blanked the assignments")
      assertEquals(view.group.state, GroupState.PreparingRebalance)
      assertEquals(puts, 0, clue = "a rebalance wrote over the last settled assignments")
      assertEquals(held, seed)
    }
  }

  test("a rebalancing group holding nothing with no record is Unknown and shown as it is") {
    for {
      port <- describing(rebalancingEmpty)
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, group)
      held <- seen.held.get
      puts <- seen.puts.get
    } yield {
      val view = result.getOrElse(fail(s"detail failed: $result"))
      assertEquals(view.assignments, AssignmentFreshness.Unknown)
      assertEquals(view.group, rebalancingEmpty)
      assertEquals(puts, 0)
      assertEquals(held, Map.empty[(ClusterId, GroupId), (List[GroupMember], Instant)])
    }
  }

  test("a group mid-move whose members still hold partitions is Current and writes nothing") {
    val moving = GroupFixtures.rebalancingGroup

    for {
      port <- describing(moving)
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, moving.groupId)
      puts <- seen.puts.get
    } yield {
      val view = result.getOrElse(fail(s"detail failed: $result"))
      assertEquals(view.assignments, AssignmentFreshness.Current)
      assertEquals(view.group.members, moving.members)
      assertEquals(puts, 0)
    }
  }

  test("a settled group without members is Current and writes nothing") {
    for {
      port <- describing(GroupFixtures.emptyGroup)
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, GroupFixtures.emptyGroup.groupId)
      puts <- seen.puts.get
    } yield {
      assertEquals(result.map(_.assignments), Right(AssignmentFreshness.Current))
      assertEquals(puts, 0)
    }
  }

  test("a group the describe did not answer for is a dead, empty group rather than an error") {
    val ghost = GroupId.unsafe("ghost")

    for {
      port <- describing()
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, ghost)
      puts <- seen.puts.get
    } yield {
      val view = result.getOrElse(fail(s"detail failed: $result"))
      assertEquals(view.group.groupId, ghost)
      assertEquals(view.group.state, GroupState.Dead)
      assertEquals(view.group.protocol, GroupProtocol.Unknown)
      assertEquals(view.group.members, Nil)
      assertEquals(view.group.subscriptions, Nil)
      assertEquals(view.group.coordinator, None)
      assertEquals(view.group.completeness, GroupCompleteness.Complete)
      assertEquals(view.group.observedAt, view.computedAt)
      assertEquals(view.topics, Nil)
      assertEquals(view.assignments, AssignmentFreshness.Current)
      assertEquals(puts, 0)
    }
  }

  test("topics are listed in name order whatever order the describe returned them in") {
    val partitions = List(GroupFixtures.state(0, Some(90L)))
    val unordered = settled.copy(
      subscriptions = List(
        TopicSubscription(TopicName.unsafe("zeta"), partitions),
        TopicSubscription(GroupFixtures.Orders, partitions),
        TopicSubscription(TopicName.unsafe("alpha"), partitions)
      )
    )

    for {
      port <- describing(unordered)
      seen <- lastSeen()
      useCase <- useCaseOver(port, seen)
      result <- useCase.detail(ConsumerRig.Cluster, group)
    } yield {
      assertEquals(result.map(_.topics.map(_.topic.value)), Right(List("alpha", "orders", "zeta")))
      assertEquals(result.map(_.total), Right(unordered.lagTotal))
    }
  }

  test("LastSeenAssignments.resource keys by cluster and group, and invalidates") {
    val other = GroupId.unsafe("other")
    val staging = ClusterId.unsafe("staging")

    LastSeenAssignments
      .resource[IO](ConsumerRig.Cluster, maxSize = 16L, ttl = 1.hour, CacheMetrics.noop[IO])
      .use { seen =>
        for {
          before <- seen.get(ConsumerRig.Cluster, group)
          _ <- seen.put(ConsumerRig.Cluster, group, settled.members, ConsumerRig.At)
          stored <- seen.get(ConsumerRig.Cluster, group)
          otherGroup <- seen.get(ConsumerRig.Cluster, other)
          otherCluster <- seen.get(staging, group)
          _ <- seen.invalidate(ConsumerRig.Cluster, group)
          invalidated <- seen.get(ConsumerRig.Cluster, group)
        } yield {
          assertEquals(before, None)
          assertEquals(stored, Some((settled.members, ConsumerRig.At)))
          assertEquals(otherGroup, None)
          assertEquals(otherCluster, None)
          assertEquals(invalidated, None)
        }
      }
  }

  test("LastSeenAssignments.resource forgets an entry once its ttl has passed") {
    TestControl.executeEmbed {
      LastSeenAssignments
        .resource[IO](ConsumerRig.Cluster, maxSize = 16L, ttl = 1.minute, CacheMetrics.noop[IO])
        .use { seen =>
          for {
            _ <- seen.put(ConsumerRig.Cluster, group, settled.members, ConsumerRig.At)
            _ <- IO.sleep(30.seconds)
            within <- seen.get(ConsumerRig.Cluster, group)
            _ <- IO.sleep(31.seconds)
            expired <- seen.get(ConsumerRig.Cluster, group)
          } yield {
            assertEquals(within, Some((settled.members, ConsumerRig.At)))
            assertEquals(expired, None)
          }
        }
    }
  }

  test("GroupDetailUseCase sanitizes control characters and caps group IDs in rebalance debug logs") {
    val trickyGroup = GroupId.unsafe("rebal\r\n\u0085\u2028" + ("r" * 600))
    val trickyRebalancing = GroupFixtures.group(
      id = trickyGroup.value,
      state = GroupState.PreparingRebalance,
      members = List(GroupFixtures.member("m-2", Set.empty)),
      partitions = List(GroupFixtures.state(0, Some(95L)))
    )
    val seenAt = ConsumerRig.At.minusSeconds(60)
    val seed = Map((ConsumerRig.Cluster, trickyGroup) -> (settled.members, seenAt))

    for {
      port <- describing(trickyRebalancing)
      seen <- lastSeen(seed)
      logger <- FakeStructuredLogger[IO]
      useCase = GroupDetailUseCase.make[IO](snapshots, _ => port, seen, logger)
      result <- useCase.detail(ConsumerRig.Cluster, trickyGroup)
      entries <- logger.entries
    } yield {
      assert(result.isRight, result.toString)
      val debugEntry = entries.find(_.level == "debug").getOrElse(fail(s"expected debug log, got $entries"))
      val loggedGroup = debugEntry.context.getOrElse("group.id", fail("missing group.id MDC"))
      assert(loggedGroup.endsWith("...(truncated)"), loggedGroup)
      assert(loggedGroup.contains("rebal\\r\\n\\u0085\\u2028"), loggedGroup)
      assert(
        !loggedGroup.exists(c => Character.isISOControl(c) || c == '\u2028' || c == '\u2029'),
        loggedGroup
      )
    }
  }

  test("a synchronously throwing admin lookup evicts inFlight and never deadlocks subsequent callers") {
    val calls = new java.util.concurrent.atomic.AtomicInteger(0)
    for {
      healthyPort <- describing(settled)
      seen <- lastSeen()
      logger <- FakeStructuredLogger[IO]
      flakyAdmin = (_: ClusterId) =>
        if calls.getAndIncrement() == 0 then throw new IllegalStateException("sync admin lookup boom")
        else healthyPort
      useCase = GroupDetailUseCase.make[IO](snapshots, flakyAdmin, seen, logger)
      first <- useCase.detail(ConsumerRig.Cluster, group).attempt
      second <- useCase.detail(ConsumerRig.Cluster, group)
    } yield {
      assert(
        first.left.exists(err =>
          err.isInstanceOf[IllegalStateException] && err.getMessage == "sync admin lookup boom"
        ),
        s"expected sync boom, got $first"
      )
      assertEquals(second.map(_.group.groupId), Right(group))
    }
  }

  test("a failing logger does not break rebalance last-seen assignment fallback") {
    val seenAt = ConsumerRig.At.minusSeconds(60)
    val seed = Map((ConsumerRig.Cluster, group) -> (settled.members, seenAt))
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger down"))

    for {
      port <- describing(rebalancingEmpty)
      seen <- lastSeen(seed)
      useCase = GroupDetailUseCase.make[IO](snapshots, _ => port, seen, failingLogger)
      result <- useCase.detail(ConsumerRig.Cluster, group)
    } yield {
      val view = result.getOrElse(fail(s"detail failed with failing logger: $result"))
      assertEquals(view.assignments, AssignmentFreshness.LastSeen(seenAt))
      assertEquals(view.group.members, settled.members)
    }
  }
}
