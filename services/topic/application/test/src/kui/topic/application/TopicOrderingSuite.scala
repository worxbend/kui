package kui.topic.application

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{Sort, SortOrder, TopicName}
import kui.testkit.KuiSuite
import kui.topic.domain.{TopicGenerators, TopicSortField, TopicSummary}

/** The orderings, and the two rules that apply to all of them. */
final class TopicOrderingSuite extends KuiSuite {

  private def row(
      name: String,
      partitions: Int = 1,
      replicationFactor: Option[Int] = Some(1),
      outOfSync: Int = 0,
      count: Option[Long] = Some(0L),
      size: Option[Long] = Some(0L)
  ): TopicSummary =
    TopicSummary(
      name = TopicName.unsafe(name),
      isInternal = false,
      partitionCount = partitions,
      replicationFactor = replicationFactor,
      outOfSyncReplicas = outOfSync,
      offlinePartitions = 0,
      messageCount = count,
      sizeBytes = size
    )

  private def sortedBy(field: TopicSortField, order: SortOrder)(rows: List[TopicSummary]): List[String] =
    rows.sorted(using TopicOrdering.of(Sort(field, order))).map(_.name.value)

  private def sortFieldGen: Gen[TopicSortField] = Gen.oneOf(TopicSortField.values.toSeq)

  private def sortOrderGen: Gen[SortOrder] = Gen.oneOf(SortOrder.Asc, SortOrder.Desc)

  test("missingValuesSortLastAscending") {
    val rows = List(row("b", count = None), row("a", count = Some(5L)), row("c", count = Some(1L)))

    assertEquals(sortedBy(TopicSortField.MessageCount, SortOrder.Asc)(rows), List("c", "a", "b"))
  }

  test("missingValuesSortLastDescending") {
    // The rule that is easy to get right in one direction and wrong in the other: a naive `reverse` of the
    // ascending order would float the rows with no data to the top, which is a screenful of em dashes above
    // the rows the user actually asked to see.
    val rows = List(row("b", count = None), row("a", count = Some(5L)), row("c", count = Some(1L)))

    assertEquals(sortedBy(TopicSortField.MessageCount, SortOrder.Desc)(rows), List("a", "c", "b"))
  }

  test("missingSizesAndMissingReplicationFactorsSortLastToo") {
    val bySize = List(row("b", size = None), row("a", size = Some(10L)))
    val byFactor = List(row("b", replicationFactor = None), row("a", replicationFactor = Some(3)))

    assertEquals(sortedBy(TopicSortField.Size, SortOrder.Desc)(bySize), List("a", "b"))
    assertEquals(sortedBy(TopicSortField.ReplicationFactor, SortOrder.Desc)(byFactor), List("a", "b"))
  }

  property("theTiebreakIsTheName") {
    val names = Gen.listOfN(6, Gen.identifier).map(_.distinct)

    forAll(names) { values =>
      // Every row has the same size, so only the tiebreak decides. Shuffling the input must not change the
      // output: without a tiebreak two equal rows swap places between two identical requests, and page 2 of
      // a "stable" list would show a row that also appeared on page 1.
      val rows = values.map(name => row(name, size = Some(7L)))
      val ordering = TopicOrdering.of(Sort(TopicSortField.Size, SortOrder.Desc))

      assertEquals(rows.sorted(using ordering).map(_.name.value), values.sorted)
      assertEquals(rows.reverse.sorted(using ordering).map(_.name.value), values.sorted)
    }
  }

  test("everySortFieldOrdersDistinctValuesInBothDirections") {
    // An exhaustive match over the enum, using distinct values ordered oppositely to the topic name so that
    // the name tiebreak cannot mask a broken primary ordering. Adding a field fails compilation under -Werror.
    TopicSortField.values.foreach { field =>
      val rows = field match {
        case TopicSortField.Name =>
          List(row("c"), row("a"), row("b"))
        case TopicSortField.Partitions =>
          List(row("a", partitions = 12), row("b", partitions = 1), row("c", partitions = 4))
        case TopicSortField.ReplicationFactor =>
          List(
            row("a", replicationFactor = Some(3)),
            row("b", replicationFactor = Some(1)),
            row("c", replicationFactor = Some(2))
          )
        case TopicSortField.OutOfSyncReplicas =>
          List(row("a", outOfSync = 5), row("b", outOfSync = 0), row("c", outOfSync = 2))
        case TopicSortField.Size =>
          List(row("a", size = Some(300L)), row("b", size = Some(10L)), row("c", size = Some(100L)))
        case TopicSortField.MessageCount =>
          List(row("a", count = Some(50L)), row("b", count = Some(5L)), row("c", count = Some(20L)))
      }

      val expectedAsc = field match {
        case TopicSortField.Name => List("a", "b", "c")
        case TopicSortField.Partitions | TopicSortField.ReplicationFactor | TopicSortField.OutOfSyncReplicas |
            TopicSortField.Size | TopicSortField.MessageCount =>
          List("b", "c", "a")
      }

      assertEquals(sortedBy(field, SortOrder.Asc)(rows), expectedAsc, s"$field Asc")
      assertEquals(sortedBy(field, SortOrder.Desc)(rows), expectedAsc.reverse, s"$field Desc")
    }
  }

  test("sortingByNameHonoursTheDirection") {
    val rows = List(row("a"), row("b"))

    assertEquals(sortedBy(TopicSortField.Name, SortOrder.Desc)(rows), List("b", "a"))
  }

  test("ofReturnsPreAllocatedStaticOrderingInstancesForAllTwelveCombinations") {
    assert(TopicOrdering.of(Sort(TopicSortField.Name, SortOrder.Asc)) eq TopicOrdering.byName)
    TopicSortField.values.foreach { field =>
      List(SortOrder.Asc, SortOrder.Desc).foreach { order =>
        val first = TopicOrdering.of(Sort(field, order))
        val second = TopicOrdering.of(Sort(field, order))
        assert(first eq second, s"$field/$order should return a pre-allocated singleton Ordering")
      }
    }
  }

  property("everyOrderingSatisfiesTotalOrderLaws") {
    val triple = for {
      field <- sortFieldGen
      order <- sortOrderGen
      a <- TopicGenerators.topicSummary
      b <- TopicGenerators.topicSummary
      c <- TopicGenerators.topicSummary
    } yield (field, order, a, b, c)

    forAll(triple) { case (field, order, a, b, c) =>
      val ord = TopicOrdering.of(Sort(field, order))

      // Reflexivity
      assertEquals(ord.compare(a, a), 0, s"$field/$order reflexivity")

      // Antisymmetry
      assertEquals(
        math.signum(ord.compare(a, b)),
        -math.signum(ord.compare(b, a)),
        s"$field/$order antisymmetry"
      )

      // Transitivity
      if ord.compare(a, b) <= 0 && ord.compare(b, c) <= 0 then {
        assert(ord.compare(a, c) <= 0, s"$field/$order transitivity failed for ($a, $b, $c)")
      }
    }
  }

  property("optionalFieldsAlwaysPlaceNoneLastInBothDirections") {
    val optionalFields: Gen[(TopicSortField, TopicSummary => Option[Any])] = Gen.oneOf(
      (TopicSortField.ReplicationFactor, (s: TopicSummary) => s.replicationFactor),
      (TopicSortField.Size, (s: TopicSummary) => s.sizeBytes),
      (TopicSortField.MessageCount, (s: TopicSummary) => s.messageCount)
    )

    val input = for {
      spec <- optionalFields
      order <- sortOrderGen
      rows <- Gen.listOfN(12, TopicGenerators.topicSummary)
    } yield (spec._1, spec._2, order, rows)

    forAll(input) { case (field, extract, order, rows) =>
      val sorted = rows.sorted(using TopicOrdering.of(Sort(field, order)))
      val afterFirstNone = sorted.dropWhile(s => extract(s).isDefined)

      assert(
        afterFirstNone.forall(s => extract(s).isEmpty),
        s"$field/$order placed a defined value after None: ${sorted.map(extract)}"
      )
    }
  }
}
