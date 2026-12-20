package kui.message.domain

import java.time.Instant

import scala.util.Random

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{Offset, PartitionId, TopicName}

/** What a purge plan says before anything is deleted.
  *
  * These are rules about the operation rather than about HTTP, which is why they are asserted here: "a
  * partition that is already empty is not asked to delete anything" is true of a `curl`, of a future MCP tool
  * and of the screen, and a rule asserted only through a route is one the next caller walks around.
  */
final class PurgePlanSuite extends ScalaCheckSuite {

  private val topic = TopicName.unsafe("orders.v1")
  private val at = Instant.parse("2026-09-04T09:00:00Z")

  private val cleanupPolicyGen: Gen[Option[String]] =
    Gen.oneOf(None, Some("delete"), Some("compact"), Some("compact,delete"), Some("delete,compact"))

  private val uniquePartitionsGen: Gen[List[PlannedPurge]] =
    for {
      ids <- Gen.containerOf[Set, PartitionId](MessageGenerators.partitionId)
      entries <- Gen.sequence[List[PlannedPurge], PlannedPurge](
        ids.toList.map { id =>
          for {
            low <- Gen.oneOf(Gen.const(0L), Gen.chooseNum(0L, 10000L), Gen.const(Long.MaxValue - 10L))
            high <- Gen.oneOf(Gen.const(low), Gen.chooseNum(0L, 20000L), Gen.const(Long.MaxValue))
          } yield PlannedPurge(id, Offset.unsafe(low), Offset.unsafe(high))
        }
      )
    } yield entries

  private def partition(id: Int, low: Long, high: Long): PlannedPurge =
    PlannedPurge(PartitionId.unsafe(id), Offset.unsafe(low), Offset.unsafe(high))

  test("theRecordCountIsTheWindowAndNotTheEndOffset") {
    // A partition whose retention has already moved the start forward holds `high - low` records, not
    // `high`. Reporting the end offset would tell an operator they are about to lose a great deal more
    // than they are.
    val plan = PurgePlan.of(topic, List(partition(0, 900L, 1000L)), Some("delete"), at)

    assertEquals(plan.records, 100L)
  }

  test("anAlreadyEmptyPartitionIsNotAskedToDeleteAnything") {
    // Asking Kafka to delete before a partition's own low watermark is a call that changes nothing and can
    // still fail, so the plan leaves it out of the work while keeping it in the report.
    val plan = PurgePlan.of(topic, List(partition(0, 5L, 5L), partition(1, 0L, 3L)), Some("delete"), at)

    assertEquals(plan.partitions.size, 2)
    assertEquals(plan.deletions.keySet.map(_.value), Set(1))
  }

  test("aTopicWithNothingInItIsANoOpAndCarriesNoWarnings") {
    // No records, so nothing to warn about — and a screen that rendered a "cannot be undone" warning over
    // an operation that changes nothing would be teaching operators to ignore the warning.
    val plan = PurgePlan.of(topic, List(partition(0, 4L, 4L)), Some("delete"), at)

    assert(plan.isNoOp)
    assertEquals(plan.warnings, Nil)
    assertEquals(plan.deletions, Map.empty[PartitionId, Offset])
  }

  test("aPurgeAlwaysSaysThatCommittedOffsetsAreNotMoved") {
    // The thing operators are most often surprised by: the group is left pointing below the new start of
    // the log and follows its own auto.offset.reset, which by default skips to the end.
    val plan = PurgePlan.of(topic, List(partition(0, 0L, 10L)), Some("delete"), at)

    assert(plan.warnings.map(_.code).contains(PurgeWarning.ConsumerOffsets))
    assert(plan.warnings.map(_.code).contains(PurgeWarning.RecordsLost))
  }

  test("aCompactedTopicIsWarnedAboutBeforeTheBrokerRefusesIt") {
    // Kafka refuses `deleteRecords` on a topic that is only compacted, with an exception that names
    // nothing an operator can act on. Saying so in the plan turns a failed apply into a decision.
    val compacted = PurgePlan.of(topic, List(partition(0, 0L, 10L)), Some("compact"), at)
    val both = PurgePlan.of(topic, List(partition(0, 0L, 10L)), Some("compact,delete"), at)
    val unknown = PurgePlan.of(topic, List(partition(0, 0L, 10L)), None, at)

    assert(compacted.warnings.map(_.code).contains(PurgeWarning.Compacted))
    // `compact,delete` does delete, so the purge will work and the warning would be noise.
    assert(!both.warnings.map(_.code).contains(PurgeWarning.Compacted))
    // KUI could not read the policy: it says nothing rather than guessing either way.
    assert(!unknown.warnings.map(_.code).contains(PurgeWarning.Compacted))
  }

  test("thePartitionsAreOrderedSoTwoReadingsOfTheSamePlanLookTheSame") {
    // The plan is signed, and a token is only as good as the guarantee that the same plan renders to the
    // same bytes.
    val plan = PurgePlan.of(topic, List(partition(2, 0L, 1L), partition(0, 0L, 1L)), Some("delete"), at)

    assertEquals(plan.partitions.map(_.partition.value), List(0, 2))
  }

  test("invertedWatermarksClampToZeroRatherThanNegative") {
    val inverted = partition(0, 25L, 10L)

    assertEquals(inverted.records, 0L)
    assert(inverted.isEmpty)
  }

  test("totalRecordCountSaturatesAtLongMaxValueInsteadOfWrappingNegative") {
    val huge = List(partition(0, 0L, Long.MaxValue), partition(1, 0L, Long.MaxValue))
    val plan = PurgePlan.of(topic, huge, Some("delete"), at)

    assertEquals(plan.records, Long.MaxValue)
    assert(!plan.isNoOp)
    assert(plan.warnings.map(_.code).contains(PurgeWarning.RecordsLost))
    assert(plan.warnings.map(_.code).contains(PurgeWarning.ConsumerOffsets))
  }

  property("purgePlanIsInvariantUnderInputPartitionPermutations") {
    forAll(
      MessageGenerators.topicName,
      uniquePartitionsGen,
      cleanupPolicyGen,
      MessageGenerators.instant,
      Gen.chooseNum(Long.MinValue, Long.MaxValue)
    ) { (t, entries, policy, instant, seed) =>
      val shuffled = new Random(seed).shuffle(entries)
      val first = PurgePlan.of(t, entries, policy, instant)
      val second = PurgePlan.of(t, shuffled, policy, instant)
      assertEquals(first, second)
    }
  }

  property("purgePlanInvariantsHoldForAllPartitionWindowsAndCleanupPolicies") {
    forAll(
      MessageGenerators.topicName,
      uniquePartitionsGen,
      cleanupPolicyGen,
      MessageGenerators.instant
    ) { (t, entries, policy, instant) =>
      val plan = PurgePlan.of(t, entries, policy, instant)
      val ids = plan.partitions.map(_.partition.value)
      assertEquals(ids, ids.sorted)
      assert(plan.records >= 0L, s"record count must be non-negative, got ${plan.records}")
      assertEquals(plan.isNoOp, plan.records == 0L)
      assertEquals(plan.deletions.isEmpty, plan.isNoOp)
      assertEquals(
        plan.deletions,
        plan.partitions.filterNot(_.isEmpty).map(p => p.partition -> p.highWatermark).toMap
      )

      val warningCodes = plan.warnings.map(_.code).toSet
      val expectDestructiveWarnings = plan.records > 0L
      assertEquals(warningCodes.contains(PurgeWarning.RecordsLost), expectDestructiveWarnings)
      assertEquals(warningCodes.contains(PurgeWarning.ConsumerOffsets), expectDestructiveWarnings)
      val expectCompacted = policy.exists(p => p.contains("compact") && !p.contains("delete"))
      assertEquals(warningCodes.contains(PurgeWarning.Compacted), expectCompacted)
    }
  }
}
