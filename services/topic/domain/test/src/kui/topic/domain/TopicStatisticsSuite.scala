package kui.topic.domain

import java.time.Instant

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{BrokerId, PartitionId, TopicName}
import kui.testkit.KuiSuite

/** The cluster-wide totals, and which of them each kind of gap takes away.
  *
  * Two cases carry the whole design: a topic the scrape could not describe leaves the *count* intact and
  * removes both sums, and a topic whose size nobody could read removes only the size. If either of those
  * collapsed into the other, a screen would either understate the cluster or refuse a figure it has.
  */
final class TopicStatisticsSuite extends KuiSuite {

  private val at: Instant = Instant.parse("2026-09-04T10:00:00Z")

  private def row(name: String, partitions: Int, size: Option[Long]): TopicSummary =
    TopicSummary.of(
      TopicName.unsafe(name),
      isInternal = false,
      partitions = (0 until partitions).toList.map(id => partition(id, size))
    )

  test("aCompleteScrapeAnswersAllThree") {
    val snapshot = TopicSnapshot.of(Vector(row("orders", 12, Some(1024L)), row("payments", 3, Some(64L))), at)

    assertEquals(
      TopicStatistics.of(snapshot),
      TopicStatistics(
        topicCount = 2,
        partitionCount = Some(15L),
        sizeBytes = Some(12_480L),
        incompleteTopics = 0
      )
    )
  }

  test("aTopicTheScrapeCouldNotDescribeIsCountedAndRemovesBothSums") {
    // It was listed, so KUI knows it exists and the count says so. Nothing knows its partitions or its
    // bytes, so a sum over the topics that *did* answer would be a number that looks measured and is too
    // small — which is the shape of understatement an operator acts on without noticing.
    val snapshot = TopicSnapshot.of(
      Vector(row("orders", 12, Some(1024L))),
      at,
      Map(TopicName.unsafe("audit") -> "KUI may not describe this topic")
    )

    val statistics = TopicStatistics.of(snapshot)

    assertEquals(statistics.topicCount, 2)
    assertEquals(statistics.incompleteTopics, 1)
    assertEquals(statistics.partitionCount, None)
    assertEquals(statistics.sizeBytes, None)
  }

  test("aSizeNobodyCouldReadCostsTheSizeTotalAndNothingElse") {
    // The independent refusal. A cluster that answers `describeTopics` and refuses `describeLogDirs` shows
    // a partition total beside an em dash for storage, and losing the figure it did give would have no
    // upside at all.
    val snapshot = TopicSnapshot.of(Vector(row("orders", 12, Some(1024L)), row("payments", 3, None)), at)

    val statistics = TopicStatistics.of(snapshot)

    assertEquals(statistics.topicCount, 2)
    assertEquals(statistics.partitionCount, Some(15L))
    assertEquals(statistics.sizeBytes, None)
  }

  test("anEmptyClusterIsZeroAndNotAbsent") {
    // Zero is the right answer here and only here: the scrape completed and found nothing. The refusals
    // above are what stop this zero from being confused with them.
    assertEquals(
      TopicStatistics.of(TopicSnapshot.empty(at)),
      TopicStatistics(topicCount = 0, partitionCount = Some(0L), sizeBytes = Some(0L), incompleteTopics = 0)
    )
  }

  test("theCountIsTheNamesIndexesOwnCount") {
    // One definition of "how many topics are there", used by the statistics document and by the drawer's
    // names index, so the tree's rows cannot add up to something the statistics region contradicts.
    val snapshot = TopicSnapshot.of(
      Vector(row("orders", 1, Some(1L)), row("payments", 1, Some(1L))),
      at,
      Map(TopicName.unsafe("audit") -> "unreadable")
    )

    assertEquals(TopicStatistics.of(snapshot).topicCount, snapshot.names.size)
    assertEquals(snapshot.names.map(_.value), Vector("audit", "orders", "payments"))
  }

  test("aTopicInBothHalvesOfAnOverlappingSnapshotIsCountedOnce") {
    val snapshot = TopicSnapshot.of(
      Vector(row("orders", 1, Some(1L)), row("payments", 1, Some(1L))),
      at,
      Map(TopicName.unsafe("payments") -> "unreadable")
    )

    assertEquals(TopicStatistics.of(snapshot).topicCount, 2)
    assertEquals(snapshot.names.size, snapshot.names.distinct.size)
  }

  // ---------------------------------------------------------------------------------- visibility (ADR-021)

  private val payments: TopicName => Boolean = _.value.startsWith("payments.")

  test("aVisibilityPredicateRestrictsEveryFigureToTheTopicsTheCallerMaySee") {
    // A restricted caller must not learn from a total that topics outside their role exist.
    val snapshot = TopicSnapshot.of(
      Vector(
        row("payments.orders", 4, Some(10L)),
        row("payments.refunds", 2, Some(5L)),
        row("secrets", 12, Some(1_000L))
      ),
      at
    )

    assertEquals(
      TopicStatistics.of(snapshot, payments),
      TopicStatistics(topicCount = 2, partitionCount = Some(6L), sizeBytes = Some(50L), incompleteTopics = 0)
    )
  }

  test("anIncompleteTopicTheCallerMayNotSeeNeitherCountsNorWithholdsTheSums") {
    // If an invisible topic's failed describe still took the sums away, the em dash would itself say that
    // the caller is missing something.
    val snapshot = TopicSnapshot.of(
      Vector(row("payments.orders", 4, Some(10L))),
      at,
      Map(TopicName.unsafe("secrets.audit") -> "unreadable")
    )

    assertEquals(
      TopicStatistics.of(snapshot, payments),
      TopicStatistics(topicCount = 1, partitionCount = Some(4L), sizeBytes = Some(40L), incompleteTopics = 0)
    )
  }

  test("anIncompleteTopicTheCallerMaySeeIsCountedAndWithholdsTheSums") {
    val snapshot = TopicSnapshot.of(
      Vector(row("payments.orders", 4, Some(10L)), row("secrets", 1, Some(1L))),
      at,
      Map(TopicName.unsafe("payments.audit") -> "unreadable", TopicName.unsafe("secrets.audit") -> "x")
    )

    assertEquals(
      TopicStatistics.of(snapshot, payments),
      TopicStatistics(topicCount = 2, partitionCount = None, sizeBytes = None, incompleteTopics = 1)
    )
  }

  test("aCallerWhoMaySeeNothingGetsZeroesAndNotTheClusterTotals") {
    val snapshot = TopicSnapshot.of(Vector(row("secrets", 3, Some(7L))), at)

    assertEquals(
      TopicStatistics.of(snapshot, _ => false),
      TopicStatistics(topicCount = 0, partitionCount = Some(0L), sizeBytes = Some(0L), incompleteTopics = 0)
    )
  }

  property("aRestrictedFoldNeverReportsMoreThanTheCallerCouldListThemselves") {
    // Whatever the predicate, the count is exactly the visible names and the partition total is exactly the
    // visible rows' — the same numbers the caller could add up from `/topics/names` and `/topics`.
    forAll(TopicGenerators.snapshot, Gen.choose(1, 4)) { (snapshot, modulus) =>
      val visible: TopicName => Boolean = name => math.floorMod(name.value.hashCode, modulus) == 0
      val statistics = TopicStatistics.of(snapshot, visible)

      assertEquals(statistics.topicCount, snapshot.names.count(visible))
      assertEquals(
        statistics.partitionCount,
        Some(snapshot.topics.filter(row => visible(row.name)).map(_.partitionCount.toLong).sum)
      )
      assert(statistics.topicCount <= TopicStatistics.of(snapshot).topicCount)
    }
  }

  test("aPredicateAdmittingEverythingIsTheUnrestrictedFold") {
    val snapshot = TopicSnapshot.of(
      Vector(row("orders", 12, Some(1024L)), row("payments", 3, None)),
      at,
      Map(TopicName.unsafe("audit") -> "unreadable")
    )

    assertEquals(TopicStatistics.of(snapshot, _ => true), TopicStatistics.of(snapshot))
  }

  test("visibilityPredicateIsEvaluatedOncePerTopicWhenSnapshotHasNoIncompleteTopics") {
    val snapshot = TopicSnapshot.of(
      Vector(
        row("payments.orders", 4, Some(10L)),
        row("payments.refunds", 2, Some(5L)),
        row("secrets", 12, Some(1_000L))
      ),
      at
    )
    val calls = scala.collection.mutable.HashMap.empty[TopicName, Int]
    val visible: TopicName => Boolean = { name =>
      calls.update(name, calls.getOrElse(name, 0) + 1)
      payments(name)
    }

    val statistics = TopicStatistics.of(snapshot, visible)

    assertEquals(
      statistics,
      TopicStatistics(topicCount = 2, partitionCount = Some(6L), sizeBytes = Some(50L), incompleteTopics = 0)
    )
    assertEquals(calls.values.toSet, Set(1))
    assertEquals(calls.size, 3)
  }

  property("restrictedFoldMatchesReferenceEvenWithDisjointAndOverlappingIncompleteTopics") {
    val snapshotWithIncomplete: Gen[TopicSnapshot] =
      for {
        base <- TopicGenerators.snapshot
        extraNames <- Gen.listOfN(3, TopicGenerators.topicName)
        overlapCount <- Gen.choose(0, math.min(2, base.topics.size))
      } yield {
        val overlapping = base.topics.take(overlapCount).map(_.name)
        val incomplete = (extraNames ++ overlapping).map(_ -> "unreadable").toMap
        TopicSnapshot.of(base.topics, base.scrapedAt, incomplete)
      }

    forAll(snapshotWithIncomplete, Gen.choose(1, 4)) { (snapshot, modulus) =>
      val visible: TopicName => Boolean = name => math.floorMod(name.value.hashCode, modulus) == 0
      val statistics = TopicStatistics.of(snapshot, visible)

      val expectedTopics = snapshot.topics.filter(row => visible(row.name))
      val expectedIncomplete = snapshot.incomplete.keys.count(visible)
      val described = expectedIncomplete == 0
      val expected = TopicStatistics(
        topicCount = snapshot.names.count(visible),
        partitionCount = Option.when(described)(expectedTopics.map(_.partitionCount.toLong).sum),
        sizeBytes = if described then Aggregate.sumOrRefuse(expectedTopics.map(_.sizeBytes)) else None,
        incompleteTopics = expectedIncomplete
      )

      assertEquals(statistics, expected)
    }
  }

  test("duplicateTopicNamesUseLastWinsSemanticsAndMatchSnapshotNames") {
    val sortedDuplicates = TopicSnapshot.of(
      Vector(
        row("a", 2, None),
        row("a", 5, Some(10L)),
        row("b", 3, Some(20L))
      ),
      at
    )

    val sortedStats = TopicStatistics.of(sortedDuplicates)
    assertEquals(sortedStats.topicCount, sortedDuplicates.names.size)
    assertEquals(
      sortedStats,
      TopicStatistics(
        topicCount = 2,
        partitionCount = Some(8L),
        sizeBytes = Some(110L),
        incompleteTopics = 0
      )
    )

    val unsortedDuplicates = TopicSnapshot.of(
      Vector(
        row("b", 1, Some(5L)),
        row("a", 4, Some(10L)),
        row("a", 2, None)
      ),
      at
    )

    val unsortedStats = TopicStatistics.of(unsortedDuplicates)
    assertEquals(unsortedStats.topicCount, unsortedDuplicates.names.size)
    assertEquals(
      unsortedStats,
      TopicStatistics(
        topicCount = 2,
        partitionCount = Some(3L),
        sizeBytes = None,
        incompleteTopics = 0
      )
    )

    val overlappingWithVisibility = TopicSnapshot.of(
      Vector(
        row("payments.a", 2, Some(10L)),
        row("payments.a", 4, Some(25L)),
        row("secrets.a", 3, Some(100L)),
        row("secrets.a", 1, None)
      ),
      at,
      Map(
        TopicName.unsafe("payments.a") -> "unreadable",
        TopicName.unsafe("secrets.b") -> "unreadable"
      )
    )

    assertEquals(
      TopicStatistics.of(overlappingWithVisibility, payments),
      TopicStatistics(
        topicCount = 1,
        partitionCount = None,
        sizeBytes = None,
        incompleteTopics = 1
      )
    )
    assertEquals(
      TopicStatistics.of(overlappingWithVisibility),
      TopicStatistics(
        topicCount = 3,
        partitionCount = None,
        sizeBytes = None,
        incompleteTopics = 2
      )
    )
    assertEquals(
      TopicStatistics.of(overlappingWithVisibility).topicCount,
      overlappingWithVisibility.names.size
    )
  }

  property("duplicateAndUnsortedSnapshotsMatchByNameLastWinsReference") {
    val snapshotWithDuplicates: Gen[TopicSnapshot] =
      for {
        base <- TopicGenerators.snapshot
        dupCount <- Gen.choose(0, math.min(4, base.topics.size))
        dupIndices <- Gen.listOfN(dupCount, Gen.choose(0, math.max(0, base.topics.size - 1)))
        dupSizes <- Gen.listOfN(dupCount, Gen.option(Gen.choose(0L, 1000L)))
        dupParts <- Gen.listOfN(dupCount, Gen.choose(1, 5))
        extraIncomplete <- Gen.listOfN(2, TopicGenerators.topicName)
        overlapCount <- Gen.choose(0, math.min(2, base.topics.size))
      } yield {
        val duplicates =
          if base.topics.isEmpty then Vector.empty
          else
            dupIndices.zip(dupParts.zip(dupSizes)).toVector.map { case (idx, (parts, size)) =>
              row(base.topics(idx).name.value, parts, size)
            }
        val combined = base.topics ++ duplicates
        val overlapping = base.topics.take(overlapCount).map(_.name)
        val incomplete = (extraIncomplete ++ overlapping).map(_ -> "unreadable").toMap
        TopicSnapshot.of(combined, base.scrapedAt, incomplete)
      }

    forAll(snapshotWithDuplicates, Gen.choose(1, 4)) { (snapshot, modulus) =>
      val visible: TopicName => Boolean = name => math.floorMod(name.value.hashCode, modulus) == 0
      val statistics = TopicStatistics.of(snapshot, visible)

      val expectedRows = snapshot.byName.values.filter(row => visible(row.name)).toVector
      val expectedIncomplete = snapshot.incomplete.keys.count(visible)
      val described = expectedIncomplete == 0
      val expected = TopicStatistics(
        topicCount = snapshot.names.count(visible),
        partitionCount = Option.when(described)(expectedRows.map(_.partitionCount.toLong).sum),
        sizeBytes = if described then Aggregate.sumOrRefuse(expectedRows.map(_.sizeBytes)) else None,
        incompleteTopics = expectedIncomplete
      )

      assertEquals(statistics, expected)
    }
  }

  private def partition(id: Int, size: Option[Long]): PartitionView =
    PartitionView
      .from(
        partition = PartitionId.unsafe(id),
        leader = Some(BrokerId.unsafe(1)),
        replicas = List(BrokerId.unsafe(1)),
        inSync = List(BrokerId.unsafe(1)),
        earliestOffset = Some(0L),
        latestOffset = Some(100L),
        sizeBytes = size
      )
      .fold(error => fail(s"the fixture partition should be valid: ${error.message}"), identity)
}
