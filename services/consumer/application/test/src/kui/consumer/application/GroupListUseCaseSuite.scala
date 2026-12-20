package kui.consumer.application

import cats.effect.IO
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import org.scalacheck.Test.Parameters

import kui.cache.SnapshotCell
import kui.consumer.domain.GroupSummary
import kui.kernel.ClusterId
import kui.kernel.group.GroupState
import kui.kernel.search.NameIndex
import kui.testkit.KuiIOSuite

/** Filter, search, sort, page — the order, and the two orderings that are lies if they are got wrong. */
final class GroupListUseCaseSuite extends KuiIOSuite with ScalaCheckSuite {

  override def scalaCheckTestParameters: Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(100).withWorkers(1)

  private def row(
      id: String,
      state: GroupState = GroupState.Stable,
      lag: Option[Long] = Some(10L),
      members: Int,
      topics: Int = 1
  ): GroupSummary =
    ConsumerRig
      .group(id, state = state, members = math.max(1, members))
      .summary
      .copy(totalLag = lag, memberCount = members, topicCount = topics)

  private val rows: Vector[GroupSummary] = Vector(
    row("orders", GroupState.Stable, Some(30L), members = 3),
    row("audit", GroupState.Empty, None, members = 0),
    row("billing", GroupState.PreparingRebalance, Some(5L), members = 2),
    row("shipping", GroupState.Dead, Some(100L), members = 0)
  )

  private val index: NameIndex = NameIndex.of(rows.map(_.groupId.value).toList)

  private def ids(query: GroupQuery): List[String] =
    GroupListUseCase.applyQuery(rows, query, index).items.map(_.groupId.value)

  test("no filter and no search returns every row, ordered by id") {
    assertEquals(ids(GroupQuery.Default), List("audit", "billing", "orders", "shipping"))
  }

  test("the state filter narrows the rows") {
    assertEquals(ids(GroupQuery.Default.copy(states = Set(GroupState.Empty))), List("audit"))
  }

  test("search is a substring match over the group id") {
    assertEquals(ids(GroupQuery.Default.copy(search = Some("ill"))), List("billing"))
    assertEquals(ids(GroupQuery.Default.copy(search = Some("ORDERS"))), List("orders"))
  }

  test("a total counts what is left after filtering, not before it") {
    val page =
      GroupListUseCase.applyQuery(rows, GroupQuery.Default.copy(states = Set(GroupState.Empty)), index)
    assertEquals(page.totalItems, Some(1L))
  }

  test("a group with no computable lag sorts last in both directions") {
    val ascending = ids(GroupQuery.Default.copy(sort = GroupSortField.Lag))
    val descending = ids(GroupQuery.Default.copy(sort = GroupSortField.Lag, descending = true))

    assertEquals(ascending, List("billing", "orders", "shipping", "audit"))
    assertEquals(descending, List("shipping", "orders", "billing", "audit"))
  }

  test("state sorts by what an operator is looking for, not by the alphabet") {
    assertEquals(
      ids(GroupQuery.Default.copy(sort = GroupSortField.State)),
      List("billing", "orders", "audit", "shipping")
    )
  }

  test("ties break on the group id in both directions, so paging is deterministic") {
    val tied = Vector(row("b", members = 1), row("a", members = 1), row("c", members = 1))
    val ascending = GroupListUseCase.applyQuery(
      tied,
      GroupQuery.Default.copy(sort = GroupSortField.Members),
      NameIndex.of(Nil)
    )
    val descending = GroupListUseCase.applyQuery(
      tied,
      GroupQuery.Default.copy(sort = GroupSortField.Members, descending = true),
      NameIndex.of(Nil)
    )

    assertEquals(ascending.items.map(_.groupId.value), List("a", "b", "c"))
    assertEquals(descending.items.map(_.groupId.value), List("a", "b", "c"))
  }

  test("paging cuts the sorted list and reports the full total") {
    val page = GroupListUseCase.applyQuery(rows, GroupQuery.Default.copy(page = 2, pageSize = 2), index)

    assertEquals(page.items.map(_.groupId.value), List("orders", "shipping"))
    assertEquals(page.totalItems, Some(4L))
  }

  test("a page past the end is empty and still reports the total") {
    val page = GroupListUseCase.applyQuery(rows, GroupQuery.Default.copy(page = 9, pageSize = 2), index)

    assertEquals(page.items, Nil)
    assertEquals(page.totalItems, Some(4L))
  }

  test("an absurd page size is clamped and reported rather than refused") {
    val (normalised, notes) = GroupQuery.normalise(GroupQuery.Default.copy(pageSize = 5000, page = 0))

    assertEquals(normalised.pageSize, GroupQuery.MaxPageSize)
    assertEquals(normalised.page, 1)
    assertEquals(notes.size, 2)
  }

  test("a blank search is no search at all") {
    val (normalised, _) = GroupQuery.normalise(GroupQuery.Default.copy(search = Some("   ")))
    assertEquals(normalised.search, None)
  }

  test("id sort reverses cleanly in descending order") {
    assertEquals(
      ids(GroupQuery.Default.copy(sort = GroupSortField.Id, descending = true)),
      List("shipping", "orders", "billing", "audit")
    )
  }

  test("topics and state sorts break ties on ascending group id in both directions") {
    val tied = Vector(
      row("c", state = GroupState.Stable, topics = 2, members = 1),
      row("a", state = GroupState.Stable, topics = 2, members = 1),
      row("b", state = GroupState.Dead, topics = 1, members = 1)
    )
    val topicsAsc = GroupListUseCase
      .applyQuery(tied, GroupQuery.Default.copy(sort = GroupSortField.Topics), NameIndex.of(Nil))
      .items
      .map(_.groupId.value)
    val topicsDesc = GroupListUseCase
      .applyQuery(
        tied,
        GroupQuery.Default.copy(sort = GroupSortField.Topics, descending = true),
        NameIndex.of(Nil)
      )
      .items
      .map(_.groupId.value)
    val stateDesc = GroupListUseCase
      .applyQuery(
        tied,
        GroupQuery.Default.copy(sort = GroupSortField.State, descending = true),
        NameIndex.of(Nil)
      )
      .items
      .map(_.groupId.value)

    assertEquals(topicsAsc, List("b", "a", "c"))
    assertEquals(topicsDesc, List("a", "c", "b"))
    assertEquals(stateDesc, List("b", "a", "c"))
  }

  test("multiple groups with unknown lag sort last in ascending id order in both directions") {
    val mixed = Vector(
      row("z-none", lag = None, members = 0),
      row("m-tie", lag = Some(10L), members = 1),
      row("a-none", lag = None, members = 0),
      row("b-tie", lag = Some(10L), members = 1),
      row("c-high", lag = Some(50L), members = 1)
    )
    val asc = GroupListUseCase
      .applyQuery(mixed, GroupQuery.Default.copy(sort = GroupSortField.Lag), NameIndex.of(Nil))
      .items
      .map(_.groupId.value)
    val desc = GroupListUseCase
      .applyQuery(
        mixed,
        GroupQuery.Default.copy(sort = GroupSortField.Lag, descending = true),
        NameIndex.of(Nil)
      )
      .items
      .map(_.groupId.value)

    assertEquals(asc, List("b-tie", "m-tie", "c-high", "a-none", "z-none"))
    assertEquals(desc, List("c-high", "b-tie", "m-tie", "a-none", "z-none"))
  }

  test("a huge page number does not overflow slicing arithmetic") {
    val page = GroupListUseCase.applyQuery(
      rows,
      GroupQuery.Default.copy(page = 100_000_000, pageSize = GroupQuery.MaxPageSize),
      index
    )

    assertEquals(page.items, Nil)
    assertEquals(page.totalItems, Some(4L))
  }

  test("GroupSnapshot caches per-state counts matching its summaries") {
    val snapshot = GroupSnapshot(
      version = 1L,
      summaries = rows :+ row("extra-stable", GroupState.Stable, Some(1L), members = 1),
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = ConsumerRig.At
    )

    assertEquals(
      snapshot.stateCounts,
      Map(
        GroupState.Stable -> 2,
        GroupState.Empty -> 1,
        GroupState.PreparingRebalance -> 1,
        GroupState.Dead -> 1
      )
    )
  }

  test("an empty search match short-circuits to an empty page with totalItems = 0") {
    val page = GroupListUseCase.applyQuery(
      rows,
      GroupQuery.Default.copy(
        states = Set(GroupState.Stable),
        search = Some("definitely-no-match"),
        sort = GroupSortField.Lag
      ),
      index
    )

    assertEquals(page.items, Nil)
    assertEquals(page.totalItems, Some(0L))
  }

  test("combined state and search filters intersect both criteria before paging") {
    val page = GroupListUseCase.applyQuery(
      rows,
      GroupQuery.Default.copy(
        states = Set(GroupState.Stable, GroupState.Dead),
        search = Some("ing")
      ),
      index
    )

    assertEquals(page.items.map(_.groupId.value), List("shipping"))
    assertEquals(page.totalItems, Some(1L))
  }

  // -----------------------------------------------------------------------------------------------
  // ScalaCheck properties: GroupQuery.normalise, sorting, pagination, and summariesByIdAsc fast path
  // -----------------------------------------------------------------------------------------------

  private val stateRank: Map[GroupState, Int] = Map(
    GroupState.PreparingRebalance -> 0,
    GroupState.CompletingRebalance -> 1,
    GroupState.Stable -> 2,
    GroupState.Empty -> 3,
    GroupState.Dead -> 4,
    GroupState.Unknown -> 5
  )

  private val genGroupId: Gen[String] =
    for {
      prefix <- Gen.oneOf("orders", "billing", "audit", "shipping", "team/app", "Metrics", "alpha", "zeta")
      suffix <- Gen.chooseNum(0, 99)
    } yield s"$prefix-$suffix"

  private val genSummaryList: Gen[Vector[GroupSummary]] =
    for {
      size <- Gen.chooseNum(0, 35)
      ids <- Gen.listOfN(size, genGroupId).map(_.distinct)
      built <- Gen.sequence[List[GroupSummary], GroupSummary](
        ids.map { id =>
          for {
            state <- Gen.oneOf(GroupState.All)
            lag <- Gen.option(Gen.chooseNum(0L, 100_000L))
            members <- Gen.chooseNum(0, 20)
            topics <- Gen.chooseNum(0, 10)
          } yield row(id, state = state, lag = lag, members = members, topics = topics)
        }
      )
    } yield built.toVector

  private val genStatesFilter: Gen[Set[GroupState]] =
    Gen.someOf(GroupState.All).map(_.toSet)

  private val genSearch: Gen[Option[String]] =
    Gen.frequency(
      3 -> Gen.const(None),
      1 -> Gen.const(Some("")),
      1 -> Gen.const(Some("   ")),
      2 -> Gen.oneOf("ord", "BILL", "team/", "0", "1", "no-such-group", "  orders  ").map(Some(_))
    )

  private val genSortField: Gen[GroupSortField] = Gen.oneOf(GroupSortField.All)

  private val genRawQuery: Gen[GroupQuery] =
    for {
      states <- genStatesFilter
      search <- genSearch
      sort <- genSortField
      descending <- Gen.oneOf(true, false)
      page <- Gen.frequency(
        1 -> Gen.chooseNum(-10, 0),
        4 -> Gen.chooseNum(1, 8),
        1 -> Gen.const(100_000_000)
      )
      pageSize <- Gen.frequency(
        1 -> Gen.chooseNum(-10, 0),
        4 -> Gen.chooseNum(1, 30),
        1 -> Gen.chooseNum(GroupQuery.MaxPageSize + 1, 1000)
      )
    } yield GroupQuery(states, search, sort, descending, page, pageSize)

  private def assertPairOrder(a: GroupSummary, b: GroupSummary, sort: GroupSortField, desc: Boolean): Unit = {
    val cmp = sort match {
      case GroupSortField.Id =>
        val c = a.groupId.value.compareTo(b.groupId.value)
        if desc then -c else c
      case GroupSortField.Members =>
        val c = java.lang.Integer.compare(a.memberCount, b.memberCount)
        val directed = if desc then -c else c
        if directed != 0 then directed else a.groupId.value.compareTo(b.groupId.value)
      case GroupSortField.Topics =>
        val c = java.lang.Integer.compare(a.topicCount, b.topicCount)
        val directed = if desc then -c else c
        if directed != 0 then directed else a.groupId.value.compareTo(b.groupId.value)
      case GroupSortField.State =>
        val c = java.lang.Integer.compare(stateRank(a.state), stateRank(b.state))
        val directed = if desc then -c else c
        if directed != 0 then directed else a.groupId.value.compareTo(b.groupId.value)
      case GroupSortField.Lag =>
        val lagCmp = (a.totalLag, b.totalLag) match {
          case (Some(al), Some(bl)) =>
            val c = java.lang.Long.compare(al, bl)
            if desc then -c else c
          case (Some(_), None) => -1
          case (None, Some(_)) => 1
          case (None, None) => 0
        }
        if lagCmp != 0 then lagCmp else a.groupId.value.compareTo(b.groupId.value)
    }
    assert(
      cmp < 0,
      s"ordering violated for sort=$sort desc=$desc between $a and $b"
    )
  }

  property("GroupQuery.normalise is idempotent and enforces page, pageSize, and search invariants") {
    forAll(genRawQuery) { raw =>
      val first = GroupQuery.normalise(raw)
      val norm1 = first._1
      val notes1 = first._2
      val second = GroupQuery.normalise(norm1)
      val norm2 = second._1
      val notes2 = second._2

      assertEquals(norm2, norm1)
      assertEquals(notes2, Nil)
      assert(norm1.page >= 1, s"page not clamped: $norm1")
      assert(norm1.pageSize >= 1 && norm1.pageSize <= GroupQuery.MaxPageSize, s"pageSize not clamped: $norm1")
      assert(norm1.search.forall(s => s.nonEmpty && s == s.trim), s"search not trimmed: $norm1")
      val expectClamped = raw.page < 1 || raw.pageSize < 1 || raw.pageSize > GroupQuery.MaxPageSize
      assertEquals(notes1.nonEmpty, expectClamped, s"notes=$notes1 raw=$raw")
    }
  }

  property(
    "applyQuery enforces total deterministic ordering and None-lag-last across all sort fields and directions"
  ) {
    val gen = for {
      summaries <- genSummaryList
      states <- genStatesFilter
      search <- genSearch
      sort <- genSortField
      descending <- Gen.oneOf(true, false)
      shuffleSeed <- Gen.long
    } yield (summaries, states, search, sort, descending, shuffleSeed)

    forAll(gen) { (summaries, states, search, sort, descending, shuffleSeed) =>
      val normalised = GroupQuery
        .normalise(GroupQuery(states, search, sort, descending, page = 1, pageSize = GroupQuery.MaxPageSize))
        ._1
      val nameIndex = NameIndex.of(summaries.map(_.groupId.value).toList)
      val shuffled = new scala.util.Random(shuffleSeed).shuffle(summaries.toList).toVector
      val shuffledIndex = NameIndex.of(shuffled.map(_.groupId.value).toList)

      val ordered = GroupListUseCase.applyQuery(summaries, normalised, nameIndex)
      val orderedShuffled = GroupListUseCase.applyQuery(shuffled, normalised, shuffledIndex)

      assertEquals(ordered, orderedShuffled, "ordering must be independent of input vector order")
      assertEquals(ordered.totalItems, Some(ordered.items.size.toLong))

      if sort == GroupSortField.Lag then {
        val afterFirstNone = ordered.items.dropWhile(_.totalLag.isDefined)
        assert(
          afterFirstNone.forall(_.totalLag.isEmpty),
          s"Some lag appeared after None lag (desc=$descending): ${ordered.items
              .map(r => r.groupId.value -> r.totalLag)}"
        )
      }

      ordered.items.sliding(2).foreach {
        case List(a, b) => assertPairOrder(a, b, sort, descending)
        case _ => ()
      }
    }
  }

  property("concatenating all pages reconstructs the complete sorted result without gaps or duplicates") {
    val gen = for {
      summaries <- genSummaryList
      states <- genStatesFilter
      search <- genSearch
      sort <- genSortField
      descending <- Gen.oneOf(true, false)
      pageSize <- Gen.chooseNum(1, 12)
    } yield (summaries, states, search, sort, descending, pageSize)

    forAll(gen) { (summaries, states, search, sort, descending, pageSize) =>
      val base = GroupQuery
        .normalise(GroupQuery(states, search, sort, descending, page = 1, pageSize = GroupQuery.MaxPageSize))
        ._1
      val nameIndex = NameIndex.of(summaries.map(_.groupId.value).toList)
      val full = GroupListUseCase.applyQuery(summaries, base, nameIndex)
      val total = full.items.size
      val pageCount = if total == 0 then 0 else (total + pageSize - 1) / pageSize

      val pages = (1 to pageCount).toList.map { p =>
        GroupListUseCase.applyQuery(summaries, base.copy(page = p, pageSize = pageSize), nameIndex)
      }
      pages.foreach { page =>
        assertEquals(page.totalItems, Some(total.toLong))
        assert(page.items.size <= pageSize)
      }
      assertEquals(pages.flatMap(_.items), full.items)

      val pastEnd = GroupListUseCase.applyQuery(
        summaries,
        base.copy(page = pageCount + 1, pageSize = pageSize),
        nameIndex
      )
      assertEquals(pastEnd.items, Nil)
      assertEquals(pastEnd.totalItems, Some(total.toLong))
    }
  }

  property(
    "GroupListUseCase.make summariesByIdAsc fast path matches applyQuery for all queries and visibility filters"
  ) {
    val gen = for {
      summaries <- genSummaryList
      rawQuery <- genRawQuery
      visibilityMod <- Gen.chooseNum(1, 4)
    } yield (summaries, rawQuery, visibilityMod)

    forAll(gen) { (summaries, rawQuery, visibilityMod) =>
      val snapshot = GroupSnapshot(
        version = 1L,
        summaries = summaries,
        groups = Map.empty,
        paceSamples = Map.empty,
        incompleteCoordinators = 0,
        takenAt = ConsumerRig.At
      )
      val cell = SnapshotCell.constant[IO, GroupSnapshot](snapshot, ConsumerRig.At)
      val cluster = ConsumerRig.Cluster
      val snapshots = new GroupSnapshots[IO] {
        def of(id: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] =
          IO.pure(Option.when(id == cluster)(cell))
        def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] =
          IO.pure(List(cluster -> cell))
        def previousOf(id: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
        def requestRefresh(id: ClusterId): IO[Boolean] = IO.pure(false)
        def invalidate(id: ClusterId, reason: String): IO[Unit] = IO.unit
      }
      val useCase = GroupListUseCase.make[IO](snapshots)
      val visible: String => Boolean = id => math.floorMod(id.hashCode, visibilityMod) == 0

      val expectedNorm = GroupQuery.normalise(rawQuery)
      val normalised = expectedNorm._1
      val expectedNotes = expectedNorm._2

      val unfilteredView = useCase
        .list(cluster, rawQuery)
        .unsafeRunSync()(using munitIORuntime)
        .fold(err => fail(err.message), identity)
      val expectedUnfilteredPage = GroupListUseCase.applyQuery(summaries, normalised, snapshot.index)

      assertEquals(unfilteredView.page, expectedUnfilteredPage)
      assertEquals(unfilteredView.notes, expectedNotes)
      assertEquals(unfilteredView.stateCounts, GroupListUseCase.stateCountsOf(summaries))

      val filteredView = useCase
        .list(cluster, rawQuery, visible)
        .unsafeRunSync()(using munitIORuntime)
        .fold(err => fail(err.message), identity)
      val visibleRows = summaries.filter(s => visible(s.groupId.value))
      val expectedFilteredPage = GroupListUseCase.applyQuery(visibleRows, normalised, snapshot.index)

      assertEquals(filteredView.page, expectedFilteredPage)
      assertEquals(filteredView.notes, expectedNotes)
      assertEquals(filteredView.stateCounts, GroupListUseCase.stateCountsOf(visibleRows))
    }
  }
}
