package kui.consumer.infrastructure

import java.time.Instant

import cats.effect.IO
import cats.effect.kernel.Ref

import kui.consumer.domain.{OffsetWindow, ResetScope}
import kui.kafka.admin.*
import kui.kafka.{BatchResult, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.group.{GroupProtocol, GroupState, LagAnomaly}
import kui.kernel.{ClusterId, GroupId, Offset, PartitionId, TopicName, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The seam: `libs/kafka`'s results on one side, the consumer domain on the other.
  *
  * Both sides are unit-tested on their own, which is exactly the condition under which this seam breaks
  * silently. The assertions here are about the composition — that a group's commits and the log ends its lag
  * is measured against come from one pass, that a leaderless partition arrives as `NO_LEADER` and not as a
  * zero, and that a cluster which answers half the calls still produces a page.
  */
final class KafkaGroupAdminPortSuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val orders: GroupId = GroupId.unsafe("orders-consumer")
  private val topic: TopicName = TopicName.unsafe("orders")

  private def partition(n: Int): TopicPartition = TopicPartition(topic, PartitionId.unsafe(n))

  private def member(held: Set[Int]): GroupMember =
    GroupMember.of("m-1", None, "client", "10.0.0.7", MemberAssignment(held.map(partition)), None)

  private def description(
      members: List[GroupMember],
      state: GroupState = GroupState.Stable
  ): GroupDescription =
    GroupDescription(
      groupId = orders,
      isSimple = false,
      state = state,
      protocol = GroupProtocol.Classic,
      partitionAssignor = "range",
      members = members,
      coordinator = Some(GroupCoordinator(kui.kernel.BrokerId.unsafe(1), "broker-1", 9092)),
      authorizedOperations = None
    )

  /** A `GroupAdmin` whose every answer is a field, so a test says what the cluster said. */
  final private class FakeAdmin(
      val listing: Ref[IO, Either[KuiError, GroupListingResult]],
      val described: Ref[IO, Either[KuiError, BatchResult[GroupId, GroupDescription]]],
      val committed: Ref[IO, Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]],
      val altered: Ref[IO, List[(GroupId, Map[TopicPartition, Offset])]],
      deleteSkips: Ref[IO, Map[GroupId, SkipReason]],
      /** Every `requireStable` this fake was asked for, newest last.
        *
        * The flag used to be swallowed, which is why swapping the port's two call sites — `false` on the read
        * path, `true` when a reset is being planned — left `./mill services.consumer.infrastructure.test` at
        * 16/16 green. A fixture that cannot express an argument cannot gate it.
        */
      val stability: Ref[IO, List[Boolean]]
  ) extends GroupAdmin[IO] {

    def listGroups(conn: ClusterConnection, states: Set[GroupState]) = listing.get

    def describeGroups(conn: ClusterConnection, ids: List[GroupId], includeAuthorizedOperations: Boolean) =
      described.get

    def committedOffsets(
        conn: ClusterConnection,
        groups: List[GroupId],
        partitions: Option[Set[TopicPartition]],
        requireStable: Boolean
    ) = stability.update(_ :+ requireStable) *> committed.get

    def alterOffsets(conn: ClusterConnection, group: GroupId, offsets: Map[TopicPartition, Offset]) =
      altered.update(_ :+ (group -> offsets)).as(Right(()))

    def deleteOffsets(conn: ClusterConnection, group: GroupId, partitions: Set[TopicPartition]) =
      IO.pure(Right(()))

    /** What the broker answers a `deleteGroups` with. A skip here is a per-group refusal, which is the shape
      * `BatchResult` exists to carry and the one a caller most easily reads as success.
      */
    val deletions: Ref[IO, Map[GroupId, SkipReason]] = deleteSkips

    def deleteGroups(conn: ClusterConnection, ids: List[GroupId]) =
      deletions.get.map(skips => Right(BatchResult(ids.filterNot(skips.contains).map(_ -> ()).toMap, skips)))
  }

  final private class FakeOffsets(
      ends: Either[KuiError, BatchResult[TopicPartition, Offset]],
      begins: Either[KuiError, BatchResult[TopicPartition, Offset]],
      offline: Set[TopicPartition],
      times: Option[BatchResult[TopicPartition, Option[Offset]]],
      metadataFailure: Option[KuiError],
      val askedTimestamps: Ref[IO, List[Map[TopicPartition, Long]]]
  ) extends OffsetLookup[IO] {
    def endOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) = IO.pure(ends)
    def beginningOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) = IO.pure(begins)
    def offsetsForTimes(conn: ClusterConnection, timestamps: Map[TopicPartition, Long]) =
      askedTimestamps
        .update(_ :+ timestamps)
        .as(
          Right(
            times.getOrElse(BatchResult.complete(timestamps.map((p, _) => p -> Option(Offset.unsafe(7L)))))
          )
        )
    def leaderless(conn: ClusterConnection, partitions: Set[TopicPartition]) =
      IO.pure(metadataFailure.toLeft(offline))
  }

  private def rig(
      described: Either[KuiError, BatchResult[GroupId, GroupDescription]] = Right(
        BatchResult.complete(Map(orders -> description(List(member(Set(0, 1))))))
      ),
      committed: Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]] = Right(
        BatchResult.complete(
          Map(
            orders -> List(
              CommittedOffset(
                TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(0)),
                Offset.unsafe(90L),
                None,
                None
              )
            )
          )
        )
      ),
      ends: Either[KuiError, BatchResult[TopicPartition, Offset]] = Right(
        BatchResult.complete(
          Map(TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(0)) -> Offset.unsafe(100L))
        )
      ),
      endsSkipped: Map[TopicPartition, SkipReason] = Map.empty,
      /** Distinct from `ends` by default, so a test can tell which lookup a bound came from: wiring the log
        * start to `endOffsets` (or the reverse) is otherwise invisible, because both default to one map.
        */
      begins: Either[KuiError, BatchResult[TopicPartition, Offset]] = Right(
        BatchResult.complete(
          Map(TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(0)) -> Offset.unsafe(10L))
        )
      ),
      beginsSkipped: Map[TopicPartition, SkipReason] = Map.empty,
      offline: Set[TopicPartition] = Set.empty,
      times: Option[BatchResult[TopicPartition, Option[Offset]]] = None,
      metadataFailure: Option[KuiError] = None,
      loggerOverride: Option[FakeStructuredLogger[IO]] = None
  ): IO[(kui.consumer.domain.GroupAdminPort[IO], FakeAdmin)] =
    for {
      listing <- Ref.of[IO, Either[KuiError, GroupListingResult]](
        Right(
          GroupListingResult.complete(
            List(GroupListing(orders, isSimple = false, GroupState.Stable, GroupProtocol.Classic))
          )
        )
      )
      describedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, GroupDescription]]](described)
      committedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]](committed)
      altered <- Ref.of[IO, List[(GroupId, Map[TopicPartition, Offset])]](Nil)
      deleteSkips <- Ref.of[IO, Map[GroupId, SkipReason]](Map.empty)
      stability <- Ref.of[IO, List[Boolean]](Nil)
      askedTimestamps <- Ref.of[IO, List[Map[TopicPartition, Long]]](Nil)
      admin = new FakeAdmin(listing, describedRef, committedRef, altered, deleteSkips, stability)
      lookup = new FakeOffsets(
        ends.map(batch => BatchResult(batch.values, endsSkipped)),
        begins.map(batch => BatchResult(batch.values, beginsSkipped)),
        offline,
        times,
        metadataFailure,
        askedTimestamps
      )
      logger <- loggerOverride.fold(FakeStructuredLogger[IO])(IO.pure)
    } yield (KafkaGroupAdminPort.make[IO](admin, lookup, connection, logger), admin)

  test("a skipped commit lookup is unknown on reads and refused for reset windows") {
    for {
      rigged <- rig(committed =
        Right(BatchResult(Map.empty, Map(orders -> SkipReason.NotAuthorized("commit denied"))))
      )
      (port, _) = rigged
      described <- port.describe(List(orders))
      window <- port.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield {
      assert(!described.getOrElse(fail("describe"))(orders).completeness.committedOffsetsKnown)
      assertEquals(window.left.toOption.map(_.message), Some("commit denied"))
    }
  }

  test("a skipped group description retains its failure rather than disappearing") {
    for {
      rigged <- rig(described =
        Right(BatchResult(Map.empty, Map(orders -> SkipReason.NotAuthorized("describe denied"))))
      )
      (port, _) = rigged
      result <- port.describe(List(orders))
    } yield assertEquals(result.left.toOption.map(_.message), Some("describe denied"))
  }

  test("failed timestamp lookups are not absent timestamps; explicit absence remains valid") {
    for {
      failed <- rig(times =
        Some(BatchResult(Map.empty, Map(partition(0) -> SkipReason.NotAuthorized("timestamp denied"))))
      )
      refused <- failed._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), Some(Instant.EPOCH))
      absent <- rig(times = Some(BatchResult.complete(Map(partition(0) -> None))))
      accepted <- absent._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), Some(Instant.EPOCH))
      missing <- rig(times = Some(BatchResult.empty))
      incomplete <- missing._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), Some(Instant.EPOCH))
    } yield {
      assertEquals(refused.left.toOption.map(_.message), Some("timestamp denied"))
      assertEquals(accepted.map(_.atTimestamp), Right(Map(partition(0) -> None)))
      // A partition the lookup did not answer for is a failed topic-partition lookup, named as such.
      assertEquals(incomplete.left.map(_.code), Left(ErrorCode.TopicNotFound))
      assert(
        incomplete.left.exists(_.message.contains("was not part of this request")),
        s"the missing timestamp was not named: $incomplete"
      )
    }
  }

  test("missing bounds and commit results cannot create a reset window") {
    for {
      missingBounds <- rig(ends = Right(BatchResult.empty))
      bounds <- missingBounds._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      missingCommit <- rig(committed = Right(BatchResult.empty))
      commit <- missingCommit._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      noCommit <- rig(committed = Right(BatchResult.complete(Map(orders -> Nil))))
      absent <- noCommit._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield {
      assertEquals(bounds.left.map(_.code), Left(ErrorCode.TopicNotFound))
      assert(
        bounds.left.exists(_.message.contains("was not part of this request")),
        s"the missing log end was not named: $bounds"
      )
      assertEquals(commit.left.map(_.code), Left(ErrorCode.GroupNotFound))
      assert(
        commit.left.exists(_.message.contains("was not part of this request")),
        s"the missing commit was not named: $commit"
      )
      assertEquals(absent.map(_.committed), Right(Map.empty[TopicPartition, Offset]))
    }
  }

  test("a relevant skipped bound refuses a reset window even if a value is also present") {
    for {
      rigged <- rig(endsSkipped = Map(partition(0) -> SkipReason.NotAuthorized("end denied")))
      result <- rigged._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield assertEquals(result.left.toOption.map(_.message), Some("end denied"))
  }

  test("a failed metadata lookup is not a topic without leaderless partitions") {
    val error = InfrastructureError.Unreachable("kafka", "metadata unavailable")
    for {
      rigged <- rig(metadataFailure = Some(error))
      result <- rigged._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield assertEquals(result, Left(error))
  }

  test("a described group carries its members, its commits and the lag between them") {
    for {
      rigged <- rig()
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield described match {
      case Right(groups) =>
        val group = groups(orders)
        assertEquals(group.members.map(_.memberId), List("m-1"))
        assertEquals(group.subscriptions.map(_.topic), List(topic))
        assertEquals(group.lagTotal.value, Some(10L))
        assert(group.completeness.isComplete)
        val held = group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 is missing"))
        assertEquals(
          held.begin.map(_.value),
          Some(10L),
          clue = "the log start did not come from beginningOffsets"
        )
        assertEquals(held.end.map(_.value), Some(100L), clue = "the log end did not come from endOffsets")
        assertEquals(held.lag.anomalies, Set.empty[LagAnomaly])
      case Left(error) => fail(s"describe failed: $error")
    }
  }

  test("a partition a member holds but has never committed on still has a row, with NO_COMMIT") {
    for {
      rigged <- rig()
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val states = described.map(_(orders).partitions).getOrElse(Nil)
      assertEquals(states.size, 2)
      val uncommitted = states.find(_.partition.value == 1).getOrElse(fail("partition 1 is missing"))
      assertEquals(uncommitted.lag.anomalies, Set(LagAnomaly.NoCommit))
      assertEquals(uncommitted.lag.value, None)
    }
  }

  test("a leaderless partition is NO_LEADER and contributes nothing, and the group says it was excluded") {
    for {
      rigged <- rig(endsSkipped = Map(partition(0) -> SkipReason.NoLeader))
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail("describe failed"))(orders)
      val offline = group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 is missing"))

      assertEquals(offline.lag.anomalies, Set(LagAnomaly.NoLeader))
      assertEquals(group.lagTotal.value, None)
      assert(group.completeness.excludedPartitions.contains(partition(0)))
    }
  }

  test("committed offsets KUI may not read degrade the page rather than failing it") {
    for {
      rigged <- rig(committed = Left(kui.kernel.error.ApplicationError.Forbidden("no READ on the topic")))
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail("describe failed"))(orders)
      assert(!group.completeness.committedOffsetsKnown)
      assertEquals(group.members.size, 1, clue = "the members were lost with the offsets")
    }
  }

  test("log ends KUI cannot read leave every lag undefined, and say so") {
    for {
      rigged <- rig(ends = Left(InfrastructureError.Unreachable("kafka", "no leader anywhere")))
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail("describe failed"))(orders)
      assert(!group.completeness.endOffsetsKnown)
      assertEquals(group.lagTotal.value, None)
    }
  }

  test("existence is answered from the listing, so a group that is not listed does not exist") {
    for {
      rigged <- rig()
      (port, admin) = rigged
      present <- port.exists(orders)
      _ <- admin.listing.set(Right(GroupListingResult.complete(Nil)))
      absent <- port.exists(orders)
    } yield {
      assertEquals(present, Right(true))
      assertEquals(absent, Right(false))
    }
  }

  test("exists returns an error rather than false when absent and one or more coordinators failed") {
    for {
      rigged <- rig()
      (port, admin) = rigged
      _ <- admin.listing.set(
        Right(
          GroupListingResult(
            groups = Nil,
            coordinatorFailures = List(SkipReason.Failed(ErrorCode.UpstreamUnavailable, "broker 2 down")),
            nonConsumerGroups = 0
          )
        )
      )
      singleFailure <- port.exists(orders)
      _ <- admin.listing.set(
        Right(
          GroupListingResult(
            groups = Nil,
            coordinatorFailures = List(
              SkipReason.Failed(ErrorCode.UpstreamUnavailable, "broker 2 down"),
              SkipReason.Failed(ErrorCode.Timeout, "broker 3 timed out")
            ),
            nonConsumerGroups = 0
          )
        )
      )
      multiFailure <- port.exists(orders)
    } yield {
      assertEquals(
        singleFailure,
        Left(InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "broker 2 down", Nil))
      )
      multiFailure match {
        case Left(InfrastructureError.Unreachable(upstream, detail)) =>
          assertEquals(upstream, "kafka")
          assert(detail.contains("2 group coordinators"), detail)
        case other =>
          fail(s"expected InfrastructureError.Unreachable for multi-coordinator failure, got $other")
      }
    }
  }

  test("exists still returns true when the group is listed despite another coordinator failing") {
    for {
      rigged <- rig()
      (port, admin) = rigged
      _ <- admin.listing.set(
        Right(
          GroupListingResult(
            groups = List(GroupListing(orders, isSimple = false, GroupState.Stable, GroupProtocol.Classic)),
            coordinatorFailures = List(SkipReason.Failed(ErrorCode.UpstreamUnavailable, "broker 2 down")),
            nonConsumerGroups = 0
          )
        )
      )
      present <- port.exists(orders)
    } yield assertEquals(present, Right(true))
  }

  test("a fabricated dead group still exists as a describe, and still does not exist as a listing") {
    for {
      rigged <- rig(described = Right(BatchResult.complete(Map(orders -> GroupDescription.dead(orders)))))
      (port, admin) = rigged
      _ <- admin.listing.set(Right(GroupListingResult.complete(Nil)))
      described <- port.describe(List(orders))
      exists <- port.exists(orders)
    } yield {
      // This pair is the whole reason existence is checked by listing: the describe is perfectly
      // happy to answer for a group that is not there.
      assertEquals(described.map(_(orders).state), Right(GroupState.Dead))
      assertEquals(exists, Right(false))
    }
  }

  test("an offset window gathers begin, end, committed and the offline set in one pass") {
    for {
      rigged <- rig(offline = Set(partition(1)))
      (port, _) = rigged
      window <- port.offsetWindow(orders, ResetScope(topic, Set(partition(0), partition(1))), None)
    } yield window match {
      case Right(OffsetWindow(begin, end, committed, _, leaderless)) =>
        assertEquals(end.get(partition(0)).map(_.value), Some(100L))
        assertEquals(
          begin.get(partition(0)).map(_.value),
          Some(10L),
          clue = "begin was read from the log end"
        )
        assertEquals(committed.get(partition(0)).map(_.value), Some(90L))
        assertEquals(leaderless, Set(partition(1)))
      case Left(error) => fail(s"the window failed: $error")
    }
  }

  test("a timestamp window resolves offsets only for the partitions that have a leader") {
    for {
      rigged <- rig(offline = Set(partition(1)))
      (port, _) = rigged
      window <- port.offsetWindow(
        orders,
        ResetScope(topic, Set(partition(0), partition(1))),
        Some(Instant.parse("2026-01-01T00:00:00Z"))
      )
    } yield assertEquals(window.map(_.atTimestamp.keySet), Right(Set(partition(0))))
  }

  test("applying offsets passes them through unchanged") {
    for {
      rigged <- rig()
      (port, admin) = rigged
      _ <- port.applyOffsets(orders, Map(partition(0) -> Offset.unsafe(5L)))
      written <- admin.altered.get
    } yield assertEquals(
      written.map((g, offsets) => g -> offsets.values.map(_.value).toList),
      List(orders -> List(5L))
    )
  }

  test("a group the broker refused to delete is a failure, and never an empty success") {
    /*
     * Ungated until now: answering `Right(())` for a per-group skip left
     * `./mill services.consumer.__.test` at 201/201 green -- `FakeAdmin.deleteGroups` could only ever
     * answer a complete success, so the branch that reads the skip had no input that reached it. Forget
     * group is a destructive operation behind ADR-045's confirmation, and a refusal reported as success
     * tells an operator the group is gone while it is still there with its offsets intact. The screen has
     * no second way to find out.
     */
    for {
      rigged <- rig()
      (port, admin) = rigged
      _ <- admin.deletions.set(Map(orders -> SkipReason.NotAuthorized("DELETE on group orders-consumer")))
      refused <- port.deleteGroup(orders)
      _ <- admin.deletions.set(Map.empty)
      accepted <- port.deleteGroup(orders)
    } yield {
      assertEquals(refused.isLeft, true)
      assertEquals(refused.left.toOption.map(_.code), Some(kui.kernel.error.ErrorCode.Forbidden))
      // The other direction, so the case cannot pass by refusing everything.
      assertEquals(accepted, Right(()))
    }
  }

  test("a reset is planned against stable offsets, and a page is not made to wait for one") {
    /*
     * Ungated until now: swapping the two `requireStable` arguments in `KafkaGroupAdminPort` left
     * `./mill services.consumer.infrastructure.test` at 16/16 green, because `FakeAdmin.committedOffsets`
     * dropped the flag on the floor. The two call sites want opposite things and both matter. A plan is
     * signed into a token and applied minutes later (ADR-045), so it must not be computed from an offset
     * an open transaction can still roll back; the list and detail pages, by contrast, must not block
     * behind a producer's in-flight transaction to draw a lag column.
     */
    for {
      rigged <- rig()
      (port, admin) = rigged
      _ <- port.describe(List(orders))
      afterRead <- admin.stability.get
      _ <- admin.stability.set(Nil)
      _ <- port.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      afterPlan <- admin.stability.get
    } yield {
      assertEquals(afterRead, List(false), clue = "a read path asked for stable offsets and would block")
      assertEquals(afterPlan, List(true), clue = "a reset was planned from offsets a transaction can undo")
    }
  }

  test("a row built from a listing alone says what it does not know, rather than reporting zeros") {
    /*
     * Ungated until now: `completeness = GroupCompleteness.Complete` on a listing-derived summary left the
     * suite at 201/201 green. A listing knows a group exists and nothing else, so its `memberCount`,
     * `topicCount` and `partitionCount` are placeholders; marked complete, the list screen draws them as
     * measurements and a running group reads as a group with no members and no lag. `GroupCompleteness`
     * exists precisely so that "nobody is running this" and "KUI did not ask" cannot render the same.
     */
    for {
      rigged <- rig()
      (port, _) = rigged
      listed <- port.list(Set.empty)
    } yield {
      val summary = listed.toOption.flatMap(_.groups.headOption).getOrElse(fail("the listing must answer"))

      assertEquals(summary.groupId, orders)
      assertEquals(summary.completeness.isComplete, false)
      assertEquals(summary.completeness.membersKnown, false)
      assertEquals(summary.completeness.committedOffsetsKnown, false)
      assertEquals(summary.completeness.endOffsetsKnown, false)
      // The three figures the flags are about, so the reason they must not be trusted is on the page.
      assertEquals((summary.memberCount, summary.topicCount, summary.partitionCount), (0, 0, 0))
    }
  }

  test("skipped end offsets for one group do not pollute unrelated groups in the same batch") {
    val healthyGroup = orders
    val brokenGroup = GroupId.unsafe("broken-consumer")
    val brokenTopic = TopicName.unsafe("topic-z")
    val brokenPartition = TopicPartition(brokenTopic, PartitionId.unsafe(0))
    val healthyPartition = partition(0)

    val healthyDescription = description(List(member(Set(0))))
    val brokenDescription = GroupDescription(
      groupId = brokenGroup,
      isSimple = false,
      state = GroupState.Stable,
      protocol = GroupProtocol.Classic,
      partitionAssignor = "range",
      members = List(
        GroupMember.of("m-2", None, "client-z", "10.0.0.8", MemberAssignment(Set(brokenPartition)), None)
      ),
      coordinator = Some(GroupCoordinator(kui.kernel.BrokerId.unsafe(1), "broker-1", 9092)),
      authorizedOperations = None
    )

    for {
      rigged <- rig(
        described = Right(
          BatchResult.complete(
            Map(
              healthyGroup -> healthyDescription,
              brokenGroup -> brokenDescription
            )
          )
        ),
        committed = Right(
          BatchResult.complete(
            Map(
              healthyGroup -> List(CommittedOffset(healthyPartition, Offset.unsafe(90L), None, None)),
              brokenGroup -> List(CommittedOffset(brokenPartition, Offset.unsafe(50L), None, None))
            )
          )
        ),
        ends = Right(BatchResult.complete(Map(healthyPartition -> Offset.unsafe(100L)))),
        endsSkipped = Map(brokenPartition -> SkipReason.NoLeader)
      )
      (port, _) = rigged
      described <- port.describe(List(healthyGroup, brokenGroup))
    } yield {
      val groups = described.getOrElse(fail(s"describe failed: $described"))
      val healthy = groups(healthyGroup)
      val broken = groups(brokenGroup)

      assert(
        healthy.completeness.isComplete,
        clue = s"unrelated healthy group marked incomplete: ${healthy.completeness}"
      )
      assertEquals(healthy.completeness.excludedPartitions, Map.empty[TopicPartition, String])
      assertEquals(healthy.lagTotal.value, Some(10L))

      assert(!broken.completeness.isComplete)
      assertEquals(broken.completeness.excludedPartitions.keySet, Set(brokenPartition))
      assertEquals(broken.lagTotal.value, None)
      assertEquals(
        broken.partitions.find(_.partition == brokenPartition.partition).map(_.lag.anomalies),
        Some(Set(LagAnomaly.NoLeader))
      )
    }
  }

  test("subscriptions and partitions are sorted per topic across assigned and committed-only partitions") {
    val topicB = TopicName.unsafe("topic-b")
    val topicA = TopicName.unsafe("topic-a")
    val tpB2 = TopicPartition(topicB, PartitionId.unsafe(2))
    val tpB0 = TopicPartition(topicB, PartitionId.unsafe(0))
    val tpA1 = TopicPartition(topicA, PartitionId.unsafe(1))
    val tpA0 = TopicPartition(topicA, PartitionId.unsafe(0))

    val multiDesc = GroupDescription(
      groupId = orders,
      isSimple = false,
      state = GroupState.Stable,
      protocol = GroupProtocol.Classic,
      partitionAssignor = "range",
      members = List(
        GroupMember.of("m-1", None, "c-1", "10.0.0.1", MemberAssignment(Set(tpB2, tpA1)), None)
      ),
      coordinator = Some(GroupCoordinator(kui.kernel.BrokerId.unsafe(1), "broker-1", 9092)),
      authorizedOperations = None
    )

    for {
      rigged <- rig(
        described = Right(BatchResult.complete(Map(orders -> multiDesc))),
        committed = Right(
          BatchResult.complete(
            Map(
              orders -> List(
                CommittedOffset(tpB0, Offset.unsafe(10L), None, None),
                CommittedOffset(tpA0, Offset.unsafe(5L), None, None),
                CommittedOffset(tpA1, Offset.unsafe(20L), None, None)
              )
            )
          )
        ),
        ends = Right(
          BatchResult.complete(
            Map(
              tpA0 -> Offset.unsafe(15L),
              tpA1 -> Offset.unsafe(25L),
              tpB0 -> Offset.unsafe(30L),
              tpB2 -> Offset.unsafe(40L)
            )
          )
        )
      )
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail(s"describe failed: $described"))(orders)
      assertEquals(group.subscriptions.map(_.topic), List(topicA, topicB))
      assertEquals(
        group.subscriptions.map(_.partitions.map(_.partition.value)),
        List(List(0, 1), List(0, 2))
      )
      assertEquals(group.lagTotal.value, Some(35L))
    }
  }

  test("a commit behind the log start is CommittedBeforeStart, and the lag is still measured to the end") {
    for {
      rigged <- rig(begins = Right(BatchResult.complete(Map(partition(0) -> Offset.unsafe(95L)))))
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail(s"describe failed: $described"))(orders)
      val behind = group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 is missing"))
      assertEquals(behind.begin.map(_.value), Some(95L))
      assertEquals(behind.lag.anomalies, Set(LagAnomaly.CommittedBeforeStart))
      assertEquals(behind.lag.value, Some(10L))
    }
  }

  test("log starts KUI cannot read leave begin unknown on reads, without failing the page or the lag") {
    val error = InfrastructureError.Unreachable("kafka", "log start unavailable")
    for {
      logger <- FakeStructuredLogger[IO]
      rigged <- rig(begins = Left(error), loggerOverride = Some(logger))
      (port, _) = rigged
      described <- port.describe(List(orders))
      entries <- logger.entries
    } yield {
      val group = described.getOrElse(fail(s"describe failed: $described"))(orders)
      val held = group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 is missing"))
      assertEquals(held.begin, None)
      assertEquals(held.end.map(_.value), Some(100L))
      assertEquals(held.lag.anomalies, Set.empty[LagAnomaly])
      assertEquals(group.lagTotal.value, Some(10L))
      assert(group.completeness.endOffsetsKnown)
      assert(
        entries.exists(entry =>
          entry.level == "debug" &&
            entry.context.get("cluster.id").contains(connection.id.value) &&
            entry.context.get("component").contains(GroupAdmin.Component) &&
            entry.context.get("error.code").contains(error.code.wire) &&
            entry.message.contains("log beginning offsets are not available") &&
            entry.message.contains(error.message)
        ),
        clue = entries.map(e => s"${e.level} ${e.context}: ${e.message}").mkString("\n")
      )
    }
  }

  test("a skipped log start leaves that begin unknown on reads and does not exclude the partition") {
    for {
      rigged <- rig(
        begins = Right(BatchResult.empty),
        beginsSkipped = Map(partition(0) -> SkipReason.NotAuthorized("begin denied"))
      )
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail(s"describe failed: $described"))(orders)
      val held = group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 is missing"))
      assertEquals(held.begin, None)
      assertEquals(held.lag.value, Some(10L))
      assertEquals(group.completeness.excludedPartitions, Map.empty[TopicPartition, String])
    }
  }

  test("a failed log start lookup refuses a reset window with that error") {
    val error = InfrastructureError.Unreachable("kafka", "log start unavailable")
    for {
      rigged <- rig(begins = Left(error))
      result <- rigged._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield assertEquals(result, Left(error))
  }

  test("a skipped log start refuses a reset window even though the log end answered") {
    for {
      rigged <- rig(beginsSkipped = Map(partition(0) -> SkipReason.NotAuthorized("begin denied")))
      result <- rigged._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
    } yield assertEquals(result, Left(ApplicationError.Forbidden("begin denied")))
  }

  test(
    "SkipReason.Failed maps infrastructure codes to InfrastructureError.Remote and application codes to Refused"
  ) {
    for {
      unavailableRig <- rig(endsSkipped =
        Map(partition(0) -> SkipReason.Failed(ErrorCode.UpstreamUnavailable, "broker disconnected"))
      )
      unavailable <- unavailableRig._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      timeoutRig <- rig(described =
        Right(
          BatchResult(Map.empty, Map(orders -> SkipReason.Failed(ErrorCode.Timeout, "describe timed out")))
        )
      )
      timedOut <- timeoutRig._1.describe(List(orders))
      refusedRig <- rig()
      (refusedPort, refusedAdmin) = refusedRig
      _ <- refusedAdmin.deletions.set(
        Map(orders -> SkipReason.Failed(ErrorCode.GroupNotEmpty, "group still has active members"))
      )
      refused <- refusedPort.deleteGroup(orders)
    } yield {
      assertEquals(
        unavailable,
        Left(InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "broker disconnected", Nil))
      )
      assertEquals(
        timedOut,
        Left(InfrastructureError.Remote(ErrorCode.Timeout, "describe timed out", Nil))
      )
      assertEquals(
        refused,
        Left(ApplicationError.Refused(ErrorCode.GroupNotEmpty, "group still has active members"))
      )
    }
  }

  test(
    "SkipReason.NotFound maps topic-partition lookups to TopicNotFound and group lookups to GroupNotFound"
  ) {
    for {
      missingTopicRig <- rig(beginsSkipped = Map(partition(0) -> SkipReason.NotFound("orders-0")))
      missingTopic <- missingTopicRig._1.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      missingGroupRig <- rig(described =
        Right(BatchResult(Map.empty, Map(orders -> SkipReason.NotFound(orders.value))))
      )
      missingGroup <- missingGroupRig._1.describe(List(orders))
    } yield {
      assertEquals(
        missingTopic,
        Left(ApplicationError.NotFound("topic partition", "orders-0", ErrorCode.TopicNotFound))
      )
      assertEquals(
        missingGroup,
        Left(ApplicationError.NotFound("consumer group", orders.value, ErrorCode.GroupNotFound))
      )
    }
  }

  test(
    "offsetWindow rejects pre-epoch and overflowing instants without throwing or calling offsetsForTimes"
  ) {
    val invalidInstants = List(
      Instant.ofEpochMilli(-1L),
      Instant.ofEpochMilli(-2L),
      Instant.ofEpochMilli(-3L),
      Instant.MIN,
      Instant.MAX,
      Instant.ofEpochMilli(Long.MaxValue).plusMillis(1L)
    )
    val validInstants = List(
      Instant.EPOCH -> 0L,
      Instant.ofEpochMilli(Long.MaxValue) -> Long.MaxValue
    )

    for {
      askedTimestamps <- Ref.of[IO, List[Map[TopicPartition, Long]]](Nil)
      listing <- Ref.of[IO, Either[KuiError, GroupListingResult]](
        Right(
          GroupListingResult.complete(
            List(GroupListing(orders, isSimple = false, GroupState.Stable, GroupProtocol.Classic))
          )
        )
      )
      describedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, GroupDescription]]](
        Right(BatchResult.complete(Map(orders -> description(List(member(Set(0)))))))
      )
      committedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]](
        Right(BatchResult.complete(Map(orders -> Nil)))
      )
      altered <- Ref.of[IO, List[(GroupId, Map[TopicPartition, Offset])]](Nil)
      deleteSkips <- Ref.of[IO, Map[GroupId, SkipReason]](Map.empty)
      stability <- Ref.of[IO, List[Boolean]](Nil)
      admin = new FakeAdmin(listing, describedRef, committedRef, altered, deleteSkips, stability)
      lookup = new FakeOffsets(
        Right(BatchResult.complete(Map(partition(0) -> Offset.unsafe(100L)))),
        Right(BatchResult.complete(Map(partition(0) -> Offset.unsafe(10L)))),
        Set.empty,
        None,
        None,
        askedTimestamps
      )
      logger <- FakeStructuredLogger[IO]
      port = KafkaGroupAdminPort.make[IO](admin, lookup, connection, logger)
      rejected <- invalidInstants.foldLeft(IO.pure(List.empty[(Instant, Either[KuiError, OffsetWindow])])) {
        (acc, instant) =>
          acc.flatMap(list =>
            port
              .offsetWindow(orders, ResetScope(topic, Set(partition(0))), Some(instant))
              .map(res => list :+ (instant -> res))
          )
      }
      askedAfterRejects <- askedTimestamps.get
      accepted <- validInstants.foldLeft(IO.pure(List.empty[(Long, Either[KuiError, OffsetWindow])])) {
        case (acc, (instant, expectedMs)) =>
          acc.flatMap(list =>
            port
              .offsetWindow(orders, ResetScope(topic, Set(partition(0))), Some(instant))
              .map(res => list :+ (expectedMs -> res))
          )
      }
      askedAfterAccepts <- askedTimestamps.get
    } yield {
      rejected.foreach { (instant, result) =>
        assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.Validation), clue = instant.toString)
      }
      assertEquals(askedAfterRejects, Nil, "offsetsForTimes must not be invoked for invalid timestamps")
      accepted.foreach { (expectedMs, result) =>
        assert(result.isRight, s"expected valid timestamp $expectedMs to succeed, got $result")
      }
      assertEquals(
        askedAfterAccepts,
        List(Map(partition(0) -> 0L), Map(partition(0) -> Long.MaxValue))
      )
    }
  }

  test("describe and offsetWindow delegate to shared-metadata OffsetLookup batch methods") {
    for {
      boundsCalls <- Ref.of[IO, Int](0)
      windowCalls <- Ref.of[IO, List[Option[Long]]](Nil)
      singleCalls <- Ref.of[IO, List[String]](Nil)
      listing <- Ref.of[IO, Either[KuiError, GroupListingResult]](
        Right(
          GroupListingResult.complete(
            List(GroupListing(orders, isSimple = false, GroupState.Stable, GroupProtocol.Classic))
          )
        )
      )
      describedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, GroupDescription]]](
        Right(BatchResult.complete(Map(orders -> description(List(member(Set(0)))))))
      )
      committedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]](
        Right(
          BatchResult.complete(
            Map(orders -> List(CommittedOffset(partition(0), Offset.unsafe(90L), None, None)))
          )
        )
      )
      altered <- Ref.of[IO, List[(GroupId, Map[TopicPartition, Offset])]](Nil)
      deleteSkips <- Ref.of[IO, Map[GroupId, SkipReason]](Map.empty)
      stability <- Ref.of[IO, List[Boolean]](Nil)
      admin = new FakeAdmin(listing, describedRef, committedRef, altered, deleteSkips, stability)
      spyOffsets = new OffsetLookup[IO] {
        def endOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) =
          singleCalls.update(_ :+ "endOffsets").as(Right(BatchResult.empty))
        def beginningOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) =
          singleCalls.update(_ :+ "beginningOffsets").as(Right(BatchResult.empty))
        def offsetsForTimes(conn: ClusterConnection, timestamps: Map[TopicPartition, Long]) =
          singleCalls.update(_ :+ "offsetsForTimes").as(Right(BatchResult.empty))
        def leaderless(conn: ClusterConnection, partitions: Set[TopicPartition]) =
          singleCalls.update(_ :+ "leaderless").as(Right(Set.empty))
        override def offsetBounds(
            conn: ClusterConnection,
            partitions: Set[TopicPartition]
        )(using cats.Monad[IO]) =
          boundsCalls.update(_ + 1).as {
            (
              Right(BatchResult.complete(Map(partition(0) -> Offset.unsafe(100L)))),
              Right(BatchResult.complete(Map(partition(0) -> Offset.unsafe(10L))))
            )
          }
        override def offsetWindow(
            conn: ClusterConnection,
            partitions: Set[TopicPartition],
            timestampMs: Option[Long]
        )(using cats.Monad[IO]) =
          windowCalls.update(_ :+ timestampMs).as {
            Right(
              OffsetLookup.OffsetWindowResult(
                leaderless = Set.empty,
                beginning = BatchResult.complete(Map(partition(0) -> Offset.unsafe(10L))),
                end = BatchResult.complete(Map(partition(0) -> Offset.unsafe(100L))),
                atTimestamp = timestampMs.fold(BatchResult.empty[TopicPartition, Option[Offset]])(_ =>
                  BatchResult.complete(Map(partition(0) -> Some(Offset.unsafe(55L))))
                )
              )
            )
          }
      }
      logger <- FakeStructuredLogger[IO]
      port = KafkaGroupAdminPort.make[IO](admin, spyOffsets, connection, logger)
      described <- port.describe(List(orders))
      windowNoTs <- port.offsetWindow(orders, ResetScope(topic, Set(partition(0))), None)
      windowWithTs <- port.offsetWindow(
        orders,
        ResetScope(topic, Set(partition(0))),
        Some(Instant.ofEpochMilli(1700000000000L))
      )
      seenBounds <- boundsCalls.get
      seenWindows <- windowCalls.get
      seenSingles <- singleCalls.get
    } yield {
      assertEquals(seenBounds, 1)
      assertEquals(seenWindows, List(None, Some(1700000000000L)))
      assertEquals(
        seenSingles,
        Nil,
        "describe and offsetWindow must use shared-metadata batch methods instead of individual lookups"
      )
      assertEquals(described.map(_(orders).lagTotal.value), Right(Some(10L)))
      assertEquals(windowNoTs.map(_.begin), Right(Map(partition(0) -> Offset.unsafe(10L))))
      assertEquals(windowNoTs.map(_.end), Right(Map(partition(0) -> Offset.unsafe(100L))))
      assertEquals(
        windowWithTs.map(_.atTimestamp),
        Right(Map(partition(0) -> Some(Offset.unsafe(55L))))
      )
    }
  }

  test(
    "non-leaderless end-offset skips and globally failed endOffsets classify committed partitions as Unknown, not NoLeader"
  ) {
    val nonLeaderlessSkips: List[(String, SkipReason)] = List(
      "NotAuthorized" -> SkipReason.NotAuthorized("DESCRIBE on orders"),
      "NotFound" -> SkipReason.NotFound("orders-0"),
      "Unsupported" -> SkipReason.Unsupported("listOffsets"),
      "Failed" -> SkipReason.Failed(ErrorCode.UpstreamUnavailable, "broker timeout")
    )

    val checkSkips = nonLeaderlessSkips.foldLeft(IO.unit) { case (acc, (label, reason)) =>
      acc *> (for {
        rigged <- rig(
          ends = Right(BatchResult.empty),
          endsSkipped = Map(partition(0) -> reason, partition(1) -> reason)
        )
        (port, _) = rigged
        described <- port.describe(List(orders))
      } yield {
        val group = described.getOrElse(fail(s"$label: describe failed"))(orders)
        val committedPart =
          group.partitions.find(_.partition.value == 0).getOrElse(fail(s"$label: partition 0 missing"))
        val uncommittedPart =
          group.partitions.find(_.partition.value == 1).getOrElse(fail(s"$label: partition 1 missing"))

        assertEquals(committedPart.lag, kui.consumer.domain.PartitionLag.Unknown, clue = label)
        assert(!committedPart.lag.has(LagAnomaly.NoLeader), clue = label)
        assertEquals(uncommittedPart.lag, kui.consumer.domain.PartitionLag.noCommit, clue = label)
        assert(group.completeness.excludedPartitions.contains(partition(0)), clue = label)
      })
    }

    val checkGlobalFailure = for {
      rigged <- rig(ends = Left(InfrastructureError.Unreachable("kafka", "broker unreachable")))
      (port, _) = rigged
      described <- port.describe(List(orders))
    } yield {
      val group = described.getOrElse(fail("global failure: describe failed"))(orders)
      val committedPart =
        group.partitions.find(_.partition.value == 0).getOrElse(fail("partition 0 missing"))
      val uncommittedPart =
        group.partitions.find(_.partition.value == 1).getOrElse(fail("partition 1 missing"))

      assert(!group.completeness.endOffsetsKnown)
      assertEquals(committedPart.lag, kui.consumer.domain.PartitionLag.Unknown)
      assert(!committedPart.lag.has(LagAnomaly.NoLeader))
      assertEquals(uncommittedPart.lag, kui.consumer.domain.PartitionLag.noCommit)
    }

    checkSkips *> checkGlobalFailure
  }

  test("describe degrades cleanly when committed, end, and beginning offsets fail and logger fails") {
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger down"))
    val forbidden = ApplicationError.Forbidden("no topic read acl")

    for {
      listing <- Ref.of[IO, Either[KuiError, GroupListingResult]](
        Right(
          GroupListingResult.complete(
            List(GroupListing(orders, isSimple = false, GroupState.Stable, GroupProtocol.Classic))
          )
        )
      )
      describedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, GroupDescription]]](
        Right(BatchResult.complete(Map(orders -> description(List(member(Set(0)))))))
      )
      committedRef <- Ref.of[IO, Either[KuiError, BatchResult[GroupId, List[CommittedOffset]]]](
        Left(forbidden)
      )
      altered <- Ref.of[IO, List[(GroupId, Map[TopicPartition, Offset])]](Nil)
      deleteSkips <- Ref.of[IO, Map[GroupId, SkipReason]](Map.empty)
      stability <- Ref.of[IO, List[Boolean]](Nil)
      askedTimestamps <- Ref.of[IO, List[Map[TopicPartition, Long]]](Nil)
      admin = new FakeAdmin(listing, describedRef, committedRef, altered, deleteSkips, stability)
      lookup = new FakeOffsets(
        ends = Left(forbidden),
        begins = Left(forbidden),
        offline = Set.empty,
        times = None,
        metadataFailure = None,
        askedTimestamps = askedTimestamps
      )
      port = KafkaGroupAdminPort.make[IO](admin, lookup, connection, failingLogger)
      result <- port.describe(List(orders))
    } yield result match {
      case Right(groups) =>
        val group = groups(orders)
        assert(!group.completeness.committedOffsetsKnown)
        assert(!group.completeness.endOffsetsKnown)
        assertEquals(group.members.map(_.memberId), List("m-1"))
      case Left(error) => fail(s"failing logger broke degraded describe: $error")
    }
  }
}
