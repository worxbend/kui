package kui.consumer.domain

import java.time.Instant

import scala.concurrent.duration.*

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.consumer.domain.fixtures.GroupFixtures
import kui.kernel.{GroupId, Offset, TopicPartition}

/** Where a running application will start reading next, decided by a pure function.
  *
  * Two properties carry most of the weight: no proposed offset is ever outside the range the partition holds,
  * and every clamp is reported. A silent clamp is what Kafbat does, and it means an operator who typed 900
  * 000 into a partition holding 400 records is shown a confirmation that agrees with them and a cluster that
  * does something else.
  */
final class ResetPlannerSuite extends ScalaCheckSuite {

  private val group: GroupId = GroupId.unsafe("orders-consumer")
  private val now: Instant = GroupFixtures.At

  private def partition(n: Int): TopicPartition = GroupFixtures.partition(n)

  private val scope: ResetScope = ResetScope(GroupFixtures.Orders, Set(partition(0), partition(1)))

  private def offsets(pairs: (Int, Long)*): Map[TopicPartition, Offset] =
    pairs.map((n, offset) => partition(n) -> Offset.unsafe(offset)).toMap

  private val window: OffsetWindow = OffsetWindow(
    begin = offsets(0 -> 10L, 1 -> 0L),
    end = offsets(0 -> 100L, 1 -> 50L),
    committed = offsets(0 -> 40L, 1 -> 25L),
    atTimestamp = Map(partition(0) -> Some(Offset.unsafe(60L)), partition(1) -> None),
    leaderless = Set.empty
  )

  private def planned(result: Either[ResetRefusal, ResetPlan]): Map[Int, Long] =
    result.fold(
      refusal => fail(s"expected a plan, got a refusal: ${refusal.message}"),
      _.partitions.map(one => one.partition.partition.value -> one.proposed.value).toMap
    )

  test("earliest plans the beginning of each partition") {
    assertEquals(
      planned(ResetPlanner.plan(group, scope, ResetSpec.ToEarliest, window, now)),
      Map(0 -> 10L, 1 -> 0L)
    )
  }

  test("latest plans the end of each partition") {
    assertEquals(
      planned(ResetPlanner.plan(group, scope, ResetSpec.ToLatest, window, now)),
      Map(0 -> 100L, 1 -> 50L)
    )
  }

  test("a timestamp plans the offset the cluster resolved for it") {
    val plan = ResetPlanner.plan(group, scope, ResetSpec.ToTimestamp(now), window, now)
    assertEquals(planned(plan).apply(0), 60L)
  }

  test("no record at or after the timestamp plans the end of the partition, and says so") {
    val plan = ResetPlanner.plan(group, scope, ResetSpec.ToTimestamp(now), window, now)

    assertEquals(planned(plan).apply(1), 50L)
    assert(
      plan.exists(_.warnings.exists {
        case ResetWarning.TimestampBeyondEnd(p, applied) => p == partition(1) && applied.value == 50L
        case _ => false
      }),
      "KIP-122's rule was applied without telling the operator they will skip the partition"
    )
  }

  test("a duration plans exactly what the equivalent timestamp plans") {
    val at = now.minusMillis(2.hours.toMillis)
    val byDuration = ResetPlanner.plan(group, scope, ResetSpec.ByDuration(2.hours), window, now)
    val byTimestamp = ResetPlanner.plan(group, scope, ResetSpec.ToTimestamp(at), window, now)

    assertEquals(planned(byDuration), planned(byTimestamp))
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ByDuration(2.hours), now), Some(at))
  }

  test("a shift moves from the committed offset") {
    assertEquals(
      planned(ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(5L), window, now)),
      Map(0 -> 45L, 1 -> 30L)
    )
    assertEquals(
      planned(ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(-5L), window, now)),
      Map(0 -> 35L, 1 -> 20L)
    )
  }

  test("a shift with no committed offset counts from the beginning, and says so") {
    val uncommitted = window.copy(committed = Map.empty)
    val plan = ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(5L), uncommitted, now)

    assertEquals(planned(plan), Map(0 -> 15L, 1 -> 5L))
    assertEquals(plan.map(_.warnings.count(_.isInstanceOf[ResetWarning.ShiftedFromBeginning])), Right(2))
  }

  test("ShiftBy(Long.MaxValue) clamps to end with Clamped warning instead of overflowing") {
    val plan = ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(Long.MaxValue), window, now)

    assertEquals(planned(plan), Map(0 -> 100L, 1 -> 50L))
    val clamped = plan.fold(r => fail(r.message), _.warnings.collect { case c: ResetWarning.Clamped => c })
    assertEquals(
      clamped.map(c => c.partition.partition.value -> c.applied.value).toMap,
      Map(0 -> 100L, 1 -> 50L)
    )
    assert(clamped.forall(_.requested.value >= 0L))
  }

  test("ShiftBy(Long.MinValue) and negative shifts past 0 clamp to begin and always emit Clamped") {
    for (records <- List(Long.MinValue, -100L)) {
      val plan = ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(records), window, now)

      assertEquals(planned(plan), Map(0 -> 10L, 1 -> 0L))
      val clamped = plan.fold(r => fail(r.message), _.warnings.collect { case c: ResetWarning.Clamped => c })
      assertEquals(
        clamped.map(c => c.partition.partition.value -> c.applied.value).toMap,
        Map(0 -> 10L, 1 -> 0L),
        clue = s"records=$records must emit Clamped even when shifting below 0"
      )
      assert(clamped.forall(_.requested.value >= 0L))
    }
  }

  test("timestampOf resolves only timestamp and duration specs") {
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ToEarliest, now), None)
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ToLatest, now), None)
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ToOffsets(Map.empty), now), None)
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ShiftBy(10L), now), None)
    assertEquals(ResetPlanner.timestampOf(ResetSpec.ToTimestamp(now), now), Some(now))
  }

  test("timestampOf clamps ByDuration at Instant.EPOCH so it never yields negative Kafka sentinels") {
    val maxDuration = (Long.MaxValue / 1_000_000L).millis

    assertEquals(ResetPlanner.timestampOf(ResetSpec.ByDuration(maxDuration), now), Some(Instant.EPOCH))
    assertEquals(
      ResetPlanner.timestampOf(ResetSpec.ByDuration(1001.millis), Instant.ofEpochMilli(1000L)),
      Some(Instant.EPOCH)
    )
    assertEquals(
      ResetPlanner.timestampOf(ResetSpec.ByDuration(1002.millis), Instant.ofEpochMilli(1000L)),
      Some(Instant.EPOCH)
    )
    assertEquals(
      ResetPlanner.timestampOf(ResetSpec.ByDuration(1003.millis), Instant.ofEpochMilli(1000L)),
      Some(Instant.EPOCH)
    )
    assertEquals(
      ResetPlanner.timestampOf(ResetSpec.ByDuration(1000.millis), Instant.ofEpochMilli(1000L)),
      Some(Instant.EPOCH)
    )
    assertEquals(
      ResetPlanner.timestampOf(ResetSpec.ByDuration(1.second), Instant.MIN),
      Some(Instant.EPOCH)
    )
  }

  test("a partition with no leader refuses the whole reset rather than resetting the rest") {
    val offline = window.copy(leaderless = Set(partition(1)))

    ResetPlanner.plan(group, scope, ResetSpec.ToEarliest, offline, now) match {
      case Left(ResetRefusal.Leaderless(partitions)) => assertEquals(partitions, Set(partition(1)))
      case other => fail(s"a leaderless partition did not refuse the plan: $other")
    }
  }

  test("a scope with no partitions is a refusal, not a silent success") {
    assertEquals(
      ResetPlanner.plan(group, scope.copy(partitions = Set.empty), ResetSpec.ToLatest, window, now),
      Left(ResetRefusal.NoPartitionsInScope)
    )
  }

  test("a partition the cluster does not have is a refusal") {
    val shrunk = window.copy(begin = window.begin - partition(1), end = window.end - partition(1))

    ResetPlanner.plan(group, scope, ResetSpec.ToLatest, shrunk, now) match {
      case Left(ResetRefusal.UnknownPartition(partitions)) => assertEquals(partitions, Set(partition(1)))
      case other => fail(s"a vanished partition did not refuse the plan: $other")
    }
  }

  test("the planned partitions come out in partition order, whatever order the scope iterated in") {
    // W12-A1: `partitions.toList.sorted` in `ResetPlanner.plan` with the `.sorted` deleted left all
    // **1,390** tasks of `./mill services.consumer.__.test` SUCCESS. Every existing case reads the plan
    // through `planned`, which folds the list into a `Map[Int, Long]` and throws the order away, and the
    // suites that do care about byte-stability read it through `PlanToken`, which sorts again on its own
    // account — so the planner's own ordering had no reader at all.
    //
    // It is not only about the token. `ResetPlan.partitions` is the confirmation table an operator reads
    // before pressing apply, and a table whose rows arrive in `Set` iteration order puts partition 7 above
    // partition 2 on one plan and below it on the next, for the same reset.
    val outOfOrder = scala.collection.immutable.ListSet(partition(1), partition(0))
    val reversed = ResetScope(GroupFixtures.Orders, outOfOrder)

    assertEquals(
      outOfOrder.toList.map(_.partition.value),
      List(1, 0),
      "the fixture's set did not iterate out of order, so this case proves nothing"
    )

    ResetPlanner.plan(group, reversed, ResetSpec.ToEarliest, window, now) match {
      case Right(plan) => assertEquals(plan.partitions.map(_.partition.partition.value), List(0, 1))
      case Left(refusal) => fail(s"expected a plan, got a refusal: ${refusal.message}")
    }
  }

  test("resetting to where it already is succeeds, and says nothing will change") {
    val single = ResetScope(GroupFixtures.Orders, Set(partition(0)))
    val plan = ResetPlanner.plan(group, single, ResetSpec.ToOffsets(offsets(0 -> 40L)), window, now)

    assert(plan.exists(_.isNoOp))
    assert(plan.exists(_.warnings.contains(ResetWarning.NoChange(partition(0)))))
  }

  test("a delta is None when the group has never committed") {
    val uncommitted = window.copy(committed = Map.empty)
    val plan = ResetPlanner.plan(group, scope, ResetSpec.ToLatest, uncommitted, now)

    assert(plan.exists(_.partitions.forall(_.delta.isEmpty)))
    assert(plan.exists(_.partitions.forall(_.current.isEmpty)))
  }

  test("the same inputs produce an equal plan, warnings included") {
    val first = ResetPlanner.plan(group, scope, ResetSpec.ToTimestamp(now), window, now)
    val second = ResetPlanner.plan(group, scope, ResetSpec.ToTimestamp(now), window, now)

    assertEquals(first, second)
    // The plan is signed into a token, so its partition order must not depend on set iteration.
    assertEquals(first.map(_.partitions.map(_.partition.partition.value)), Right(List(0, 1)))
  }

  test("warnings preserve per-partition order followed by NoChange warnings in partition order") {
    val outOfOrder = scala.collection.immutable.ListSet(partition(2), partition(0), partition(1))
    val multiScope = ResetScope(GroupFixtures.Orders, outOfOrder)
    val multiWindow = OffsetWindow(
      begin = offsets(0 -> 10L, 1 -> 0L, 2 -> 5L),
      end = offsets(0 -> 20L, 1 -> 10L, 2 -> 50L),
      // p0: uncommitted -> ShiftedFromBeginning + Clamped (10 - 100 -> 10), no current -> no NoChange
      // p1: committed at 0 -> Clamped (0 - 100 -> 0) AND NoChange (current == proposed == 0)
      // p2: committed at 5 -> Clamped (5 - 100 -> 5) AND NoChange (current == proposed == 5)
      committed = offsets(1 -> 0L, 2 -> 5L),
      atTimestamp = Map.empty,
      leaderless = Set.empty
    )

    val result = ResetPlanner.plan(group, multiScope, ResetSpec.ShiftBy(-100L), multiWindow, now)
    val plan = result.fold(r => fail(s"expected plan, got refusal: ${r.message}"), identity)

    assertEquals(plan.partitions.map(_.partition.partition.value), List(0, 1, 2))
    assertEquals(
      plan.warnings,
      List(
        ResetWarning.ShiftedFromBeginning(partition(0)),
        ResetWarning.Clamped(partition(0), Offset.unsafe(0L), Offset.unsafe(10L)),
        ResetWarning.Clamped(partition(1), Offset.unsafe(0L), Offset.unsafe(0L)),
        ResetWarning.Clamped(partition(2), Offset.unsafe(0L), Offset.unsafe(5L)),
        ResetWarning.NoChange(partition(1)),
        ResetWarning.NoChange(partition(2))
      )
    )
  }

  test("a refusal on an early partition short-circuits multi-partition planning") {
    val multiScope = ResetScope(GroupFixtures.Orders, Set(partition(0), partition(1), partition(2)))
    val multiWindow = OffsetWindow(
      begin = offsets(0 -> 0L, 1 -> 0L, 2 -> 0L),
      end = offsets(0 -> 100L, 1 -> 100L, 2 -> 100L),
      committed = offsets(0 -> 10L, 1 -> 20L, 2 -> 30L),
      atTimestamp = Map.empty,
      leaderless = Set.empty
    )
    val badOffsets = ResetSpec.ToOffsets(offsets(0 -> -5L, 1 -> -10L, 2 -> 50L))

    assertEquals(
      ResetPlanner.plan(group, multiScope, badOffsets, multiWindow, now),
      Left(ResetRefusal.NegativeResult(partition(0)))
    )
  }

  test("large partition counts plan linearly with exact partition and warning order") {
    val count = 5000
    val tps = (0 until count).map(partition).toList
    val largeScope = ResetScope(GroupFixtures.Orders, tps.toSet)
    val largeWindow = OffsetWindow(
      begin = tps.map(_ -> Offset.unsafe(0L)).toMap,
      end = tps.map(_ -> Offset.unsafe(100L)).toMap,
      committed = tps.zipWithIndex.collect { case (tp, i) if i % 2 == 0 => tp -> Offset.unsafe(100L) }.toMap,
      atTimestamp = Map.empty,
      leaderless = Set.empty
    )

    val result = ResetPlanner.plan(group, largeScope, ResetSpec.ShiftBy(50L), largeWindow, now)
    val plan = result.fold(r => fail(s"expected plan, got refusal: ${r.message}"), identity)

    assertEquals(plan.partitions.size, count)
    assertEquals(plan.partitions.map(_.partition.partition.value), (0 until count).toList)
    // Even partitions (2500): committed=100, shift +50 -> Clamped + NoChange.
    // Odd partitions (2500): uncommitted, shift from 0 +50 -> ShiftedFromBeginning (proposed 50).
    assertEquals(plan.warnings.size, count + count / 2)
    val (perPartitionWarnings, noChangeWarnings) = plan.warnings.splitAt(count)
    assertEquals(
      perPartitionWarnings.map {
        case ResetWarning.Clamped(tp, _, _) => tp.partition.value
        case ResetWarning.ShiftedFromBeginning(tp) => tp.partition.value
        case other => fail(s"unexpected warning: $other")
      },
      (0 until count).toList
    )
    assertEquals(
      noChangeWarnings,
      (0 until count by 2).map(i => ResetWarning.NoChange(partition(i))).toList
    )
  }

  test("foreign-topic partitions in ResetScope are refused even when present in the offset window") {
    val foreign = TopicPartition(kui.kernel.TopicName.unsafe("payments"), kui.kernel.PartitionId.unsafe(0))
    val smuggledScope = ResetScope(GroupFixtures.Orders, Set(partition(0), foreign))
    val smuggledWindow = window.copy(
      begin = window.begin + (foreign -> Offset.unsafe(0L)),
      end = window.end + (foreign -> Offset.unsafe(10L)),
      committed = window.committed + (foreign -> Offset.unsafe(5L))
    )

    assertEquals(
      ResetPlanner.plan(group, smuggledScope, ResetSpec.ToEarliest, smuggledWindow, now),
      Left(ResetRefusal.UnknownPartition(Set(foreign)))
    )
  }

  test("ResetSpec.ToOffsets refuses explicit targets outside scope.partitions") {
    val single = ResetScope(GroupFixtures.Orders, Set(partition(0)))
    val foreign = TopicPartition(kui.kernel.TopicName.unsafe("payments"), kui.kernel.PartitionId.unsafe(0))

    assertEquals(
      ResetPlanner.plan(group, single, ResetSpec.ToOffsets(offsets(0 -> 20L, 1 -> 30L)), window, now),
      Left(ResetRefusal.UnknownPartition(Set(partition(1))))
    )
    assertEquals(
      ResetPlanner.plan(
        group,
        single,
        ResetSpec.ToOffsets(Map(partition(0) -> Offset.unsafe(20L), foreign -> Offset.unsafe(5L))),
        window,
        now
      ),
      Left(ResetRefusal.UnknownPartition(Set(foreign)))
    )
  }

  test("ResetSpec.ToOffsets keeps committed unmentioned partitions as no-ops and omits uncommitted ones") {
    val twoPartitions = ResetScope(GroupFixtures.Orders, Set(partition(0), partition(1)))
    val p0OnlyCommitted = window.copy(committed = offsets(0 -> 40L))

    // p1 is uncommitted and unmentioned: omitted rather than fabricating begin=0.
    val omittedPlan = ResetPlanner
      .plan(group, twoPartitions, ResetSpec.ToOffsets(offsets(0 -> 60L)), p0OnlyCommitted, now)
      .fold(r => fail(s"expected plan, got refusal: ${r.message}"), identity)

    assertEquals(omittedPlan.partitions.map(_.partition), List(partition(0)))
    assertEquals(omittedPlan.offsets, Map(partition(0) -> Offset.unsafe(60L)))
    assertEquals(omittedPlan.scope.partitions, Set(partition(0)))
    assertEquals(omittedPlan.warnings, Nil)

    // p1 is committed and unmentioned: kept at current=25 with NoChange warning.
    val keptPlan = ResetPlanner
      .plan(group, twoPartitions, ResetSpec.ToOffsets(offsets(0 -> 60L)), window, now)
      .fold(r => fail(s"expected plan, got refusal: ${r.message}"), identity)

    assertEquals(keptPlan.partitions.map(_.partition), List(partition(0), partition(1)))
    assertEquals(
      keptPlan.offsets,
      Map(partition(0) -> Offset.unsafe(60L), partition(1) -> Offset.unsafe(25L))
    )
    assertEquals(keptPlan.warnings, List(ResetWarning.NoChange(partition(1))))

    // No explicit targets and no committed offsets: refuses with NoPartitionsInScope.
    val emptyUncommitted = window.copy(committed = Map.empty)
    assertEquals(
      ResetPlanner.plan(group, twoPartitions, ResetSpec.ToOffsets(Map.empty), emptyUncommitted, now),
      Left(ResetRefusal.NoPartitionsInScope)
    )
  }

  // ------------------------------------------------------------------ properties

  private val anyOffset: Gen[Long] = Gen.choose(-1000L, 1000000L)

  property("an explicit offset is always clamped into the range the partition holds") {
    forAll(anyOffset) { requested =>
      val single = ResetScope(GroupFixtures.Orders, Set(partition(0)))
      val plan = ResetPlanner.plan(group, single, ResetSpec.ToOffsets(offsets(0 -> requested)), window, now)

      requested match {
        case negative if negative < 0L =>
          assertEquals(plan, Left(ResetRefusal.NegativeResult(partition(0))))
        case _ =>
          val proposed = planned(plan).apply(0)
          assert(proposed >= 10L && proposed <= 100L, s"$requested planned $proposed, outside [10, 100]")
      }
    }
  }

  property("every clamp is reported") {
    forAll(Gen.choose(0L, 1000000L)) { requested =>
      val single = ResetScope(GroupFixtures.Orders, Set(partition(0)))
      val plan = ResetPlanner.plan(group, single, ResetSpec.ToOffsets(offsets(0 -> requested)), window, now)
      val outOfRange = requested < 10L || requested > 100L

      val clamps = plan.fold(_ => 0, _.warnings.count(_.isInstanceOf[ResetWarning.Clamped]))
      assertEquals(clamps, if outOfRange then 1 else 0, clue = s"requested $requested")
    }
  }

  property(
    "a shift of any size stays inside the partition and reports every clamp, including Long extremes"
  ) {
    val shifts: Gen[Long] = Gen.frequency(
      1 -> Gen.const(Long.MaxValue),
      1 -> Gen.const(Long.MinValue),
      1 -> Gen.const(Long.MaxValue - 1L),
      1 -> Gen.const(Long.MinValue + 1L),
      6 -> Gen.choose(-1000000L, 1000000L)
    )

    forAll(shifts) { records =>
      val result = ResetPlanner.plan(group, scope, ResetSpec.ShiftBy(records), window, now)
      val plan = result.fold(r => fail(s"ShiftBy($records) refused: ${r.message}"), identity)
      val byPartition = plan.partitions.map(p => p.partition.partition.value -> p.proposed.value).toMap

      assert(byPartition(0) >= 10L && byPartition(0) <= 100L)
      assert(byPartition(1) >= 0L && byPartition(1) <= 50L)

      val expectedClamped0 =
        BigInt(40L) + BigInt(records) < BigInt(10L) || BigInt(40L) + BigInt(records) > BigInt(100L)
      val expectedClamped1 =
        BigInt(25L) + BigInt(records) < BigInt(0L) || BigInt(25L) + BigInt(records) > BigInt(50L)
      val clampedPartitions = plan.warnings.collect { case ResetWarning.Clamped(tp, _, _) =>
        tp.partition.value
      }.toSet

      assertEquals(clampedPartitions.contains(0), expectedClamped0, clue = s"p0 records=$records")
      assertEquals(clampedPartitions.contains(1), expectedClamped1, clue = s"p1 records=$records")
    }
  }

  property("no mode ever proposes a negative offset") {
    val specs: Gen[ResetSpec] = Gen.oneOf(
      Gen.const(ResetSpec.ToEarliest),
      Gen.const(ResetSpec.ToLatest),
      Gen.const(ResetSpec.ToTimestamp(now)),
      Gen.choose(-1000000L, 1000000L).map(ResetSpec.ShiftBy.apply),
      Gen.choose(1L, 100000L).map(millis => ResetSpec.ByDuration(millis.millis))
    )

    forAll(specs) { spec =>
      ResetPlanner.plan(group, scope, spec, window, now) match {
        case Right(plan) => assert(plan.partitions.forall(_.proposed.value >= 0L))
        case Left(_) => ()
      }
    }
  }
}
