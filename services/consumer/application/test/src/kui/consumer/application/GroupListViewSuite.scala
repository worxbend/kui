package kui.consumer.application

import scala.concurrent.duration.*

import cats.effect.IO

import kui.consumer.domain.{GroupListingPage, GroupSummary}
import kui.kernel.group.GroupState
import kui.kernel.search.NameIndex
import kui.testkit.KuiIOSuite

/** Two rules of the group list that `GroupListUseCaseSuite` leaves open, both found by mutation against
  * `./mill -k services.cluster.__.test + services.consumer.__.test + services.schema.__.test`, which stayed
  * green for each.
  *
  *   - `GroupListView.stateCounts` is documented as *"computed **before** the state filter is applied, so a
  *     filter chip can show how many groups filtering it in would reveal"*. Computing it from the filtered
  *     rows instead changed nothing anywhere: the field reaches no response today — `ConsumerRoutes` sends
  *     `groups` and `incompleteCoordinators` and nothing else — so the rule had no reader and no gate.
  *   - `sortRows`' `if query.sort == GroupSortField.Id && query.descending then ordered.reverse` is the only
  *     descending direction the `Id` sort has; the other four go through `stable`, which reverses the
  *     `Ordering` instead. Deleting the branch left every existing case green, because none of them asks for
  *     a descending `Id` sort — and `sort=id&order=desc` would then answer in ascending order and say nothing
  *     about having ignored the parameter, which is the defect `GroupSortField` exists to prevent.
  */
final class GroupListViewSuite extends KuiIOSuite {

  private def row(id: String, state: GroupState, members: Int): GroupSummary =
    ConsumerRig
      .group(id, state = state, members = math.max(1, members))
      .summary
      .copy(memberCount = members)

  private val rows: Vector[GroupSummary] = Vector(
    row("orders", GroupState.Stable, members = 3),
    row("audit", GroupState.Empty, members = 0),
    row("billing", GroupState.Stable, members = 2),
    row("shipping", GroupState.Dead, members = 0)
  )

  private val index: NameIndex = NameIndex.of(rows.map(_.groupId.value).toList)

  /** The use case over a snapshots component that has completed one pass over [[rows]].
    *
    * The pass runs in the background, so the first read can land before it. Rather than polling until it has,
    * the read waits on the cell's own `refresh`, which joins the pass already in flight (or runs one) and
    * returns only once a pass has landed; the timeout fails a snapshot that never arrives instead of hanging.
    */
  private def viewOf(query: GroupQuery): IO[GroupListView] = viewOf(query, None)

  /** The same, through the visibility overload when `visible` is given. */
  private def viewOf(query: GroupQuery, visible: Option[String => Boolean]): IO[GroupListView] =
    for {
      profiles <- ConsumerRig.profiles()
      port <- ConsumerRig.port(
        ConsumerRig.PortState.Empty.copy(listing = Right(GroupListingPage(rows.toList, 0)))
      )
      view <- ConsumerRig
        .snapshots(port, profiles)
        .use(snapshots => loaded(snapshots, query, visible).timeout(5.seconds))
    } yield view

  private def loaded(
      snapshots: GroupSnapshots[IO],
      query: GroupQuery,
      visible: Option[String => Boolean]
  ): IO[GroupListView] =
    for {
      cell <- snapshots
        .of(ConsumerRig.Cluster)
        .flatMap(IO.fromOption(_)(new AssertionError("the cluster has no snapshot cell")))
      _ <- cell.refresh
      useCase = GroupListUseCase.make[IO](snapshots)
      result <- visible.fold(useCase.list(ConsumerRig.Cluster, query))(
        useCase.list(ConsumerRig.Cluster, query, _)
      )
      view <- result match {
        case Right(fresh) if fresh.freshness.isFresh => IO.pure(fresh)
        case Right(stale) => IO.raiseError(new AssertionError(s"the list is not fresh: ${stale.freshness}"))
        case Left(error) => IO.raiseError(new AssertionError(s"the list failed: $error"))
      }
    } yield view

  test("theStateCountsAreOfTheWholeClusterAndNotOfTheFilteredPage") {
    // The chip says "Empty (1)" while the page shows only the stable groups. Counting after the filter
    // makes every chip read as the number of rows already on screen, which is the one number a chip that
    // offers to widen the filter must not be.
    viewOf(GroupQuery.Default.copy(states = Set(GroupState.Stable))).map { view =>
      assertEquals(view.page.items.map(_.groupId.value), List("billing", "orders"))
      assertEquals(
        view.stateCounts,
        Map(GroupState.Stable -> 2, GroupState.Empty -> 1, GroupState.Dead -> 1)
      )
    }
  }

  test("theNotesOnTheViewSayWhatTheRequestWasClampedTo") {
    // W12-A1: the other half of TD-032, and it was still open after the `stateCounts` half was closed.
    // `notes = notes.take(0)` in `GroupListUseCase.list` — the whole list silently emptied — left all
    // **1,390** tasks of `./mill services.consumer.__.test` SUCCESS, `GroupQuery.normalise`'s own cases
    // included, because those assert the *function* and nothing asserted that what it returns ever leaves
    // the use case. A client that asked for five thousand rows and received two hundred would then be told
    // nothing about it, which is exactly the silence `normalise` was written to avoid: it bounds rather
    // than rejects **and says what it changed**, and half of that sentence had no reader.
    //
    // Driven through `list` rather than through `normalise`, because the seam that was cut is the one
    // between them.
    viewOf(GroupQuery.Default.copy(pageSize = 5000, page = 0)).map { view =>
      assertEquals(
        view.notes,
        List(s"pageSize 5000 was clamped to ${GroupQuery.MaxPageSize}", "page 0 was clamped to 1"),
        "the use case answered a clamped request without saying what it clamped"
      )
      // And the other direction, so a mutation that always says something fails here too.
      assertEquals(view.page.items.size, 4)
    }
  }

  test("aRequestThatWasNotClampedCarriesNoNotes") {
    viewOf(GroupQuery.Default).map(view => assertEquals(view.notes, Nil))
  }

  // ------------------------------------------------------------------------------ visibility (ADR-021)

  /** A caller whose role covers every group but `shipping`, the cluster's only `DEAD` one. */
  private val notShipping: String => Boolean = _ != "shipping"

  test("aHiddenGroupIsNeitherListedNorCountedNorReflectedInTheStateCounts") {
    // Each of the three would tell the caller that a group outside their role exists: the row by name, the
    // total by being one higher than the rows add up to, and the chip by offering a state none of their
    // groups is in.
    viewOf(GroupQuery.Default, Some(notShipping)).map { view =>
      assertEquals(view.page.items.map(_.groupId.value), List("audit", "billing", "orders"))
      assertEquals(view.page.totalItems, Some(3L))
      assertEquals(view.stateCounts, Map(GroupState.Stable -> 2, GroupState.Empty -> 1))
    }
  }

  test("theVisibleStateCountsAreStillCountedBeforeTheStateFilter") {
    // Visibility comes first and the state filter after it, so the chips keep their "before the filter"
    // meaning — over the groups the caller may see.
    viewOf(GroupQuery.Default.copy(states = Set(GroupState.Empty)), Some(notShipping)).map { view =>
      assertEquals(view.page.items.map(_.groupId.value), List("audit"))
      assertEquals(view.page.totalItems, Some(1L))
      assertEquals(view.stateCounts, Map(GroupState.Stable -> 2, GroupState.Empty -> 1))
    }
  }

  test("searchingForAHiddenGroupByNameFindsNothing") {
    viewOf(GroupQuery.Default.copy(search = Some("ship")), Some(notShipping)).map { view =>
      assertEquals(view.page.items, Nil)
      assertEquals(view.page.totalItems, Some(0L))
    }
  }

  test("aCallerWhoMaySeeNoGroupGetsAnEmptyPageAndNoStates") {
    viewOf(GroupQuery.Default, Some(_ => false)).map { view =>
      assertEquals(view.page.items, Nil)
      assertEquals(view.page.totalItems, Some(0L))
      assertEquals(view.stateCounts, Map.empty[GroupState, Int])
    }
  }

  test("aPredicateAdmittingEveryGroupIsTheUnfilteredList") {
    for {
      unfiltered <- viewOf(GroupQuery.Default)
      everything <- viewOf(GroupQuery.Default, Some(_ => true))
    } yield {
      assertEquals(everything.page, unfiltered.page)
      assertEquals(everything.stateCounts, unfiltered.stateCounts)
      assertEquals(everything.notes, unfiltered.notes)
    }
  }

  test("anImplementationThatPredatesTheOverloadDelegatesToItsUnfilteredList") {
    // Source compatibility: an implementation written before the overload still compiles and answers
    // through its own `list`. It shows everything, which is why the route also filters the rows.
    val fixed = GroupListView(
      page = GroupListUseCase.applyQuery(rows, GroupQuery.Default, index),
      freshness = SnapshotFreshness.Fresh(ConsumerRig.At),
      incompleteCoordinators = 0,
      stateCounts = Map.empty,
      notes = Nil
    )
    val legacy = new GroupListUseCase[IO] {
      def list(
          cluster: kui.kernel.ClusterId,
          query: GroupQuery
      ): IO[Either[kui.kernel.error.KuiError, GroupListView]] = IO.pure(Right(fixed))
    }

    legacy
      .list(ConsumerRig.Cluster, GroupQuery.Default, notShipping)
      .map(answer => assertEquals(answer, Right(fixed)))
  }

  test("stateCountsOfCountsOnlyTheStatesPresent") {
    assertEquals(
      GroupListUseCase.stateCountsOf(rows),
      Map(GroupState.Stable -> 2, GroupState.Empty -> 1, GroupState.Dead -> 1)
    )
    assertEquals(GroupListUseCase.stateCountsOf(Vector.empty), Map.empty[GroupState, Int])
  }

  test("aDescendingSortByIdReversesTheList") {
    val ascending =
      GroupListUseCase.applyQuery(rows, GroupQuery.Default, index).items.map(_.groupId.value)
    val descending = GroupListUseCase
      .applyQuery(rows, GroupQuery.Default.copy(descending = true), index)
      .items
      .map(_.groupId.value)

    assertEquals(ascending, List("audit", "billing", "orders", "shipping"))
    assertEquals(descending, ascending.reverse)
  }

  test("aDescendingSortByIdStillPagesFromTheRightEnd") {
    // The reverse has to happen before `Page.of` cuts, or page one of a descending list holds the ascending
    // list's first rows under a descending heading.
    val page = GroupListUseCase.applyQuery(
      rows,
      GroupQuery.Default.copy(descending = true, page = 1, pageSize = 2),
      index
    )

    assertEquals(page.items.map(_.groupId.value), List("shipping", "orders"))
    assertEquals(page.totalItems, Some(4L))
  }

  test("unfilteredAndFilteredIdPagingThroughUseCaseMatchesApplyQueryInBothDirections") {
    val snapshotRows =
      rows.map(r => r.copy(completeness = r.completeness.withoutMembers.withoutCommittedOffsets))
    val queries = List(
      GroupQuery.Default.copy(page = 1, pageSize = 2),
      GroupQuery.Default.copy(page = 2, pageSize = 2),
      GroupQuery.Default.copy(page = 3, pageSize = 2),
      GroupQuery.Default.copy(descending = true, page = 1, pageSize = 2),
      GroupQuery.Default.copy(descending = true, page = 2, pageSize = 2),
      GroupQuery.Default.copy(descending = true, page = 1, pageSize = 3),
      GroupQuery.Default.copy(descending = true, page = 2, pageSize = 3),
      GroupQuery.Default.copy(sort = GroupSortField.Members, descending = true, page = 1, pageSize = 2),
      GroupQuery.Default.copy(states = Set(GroupState.Stable), descending = true, page = 1, pageSize = 1)
    )

    queries.foldLeft(IO.unit) { (acc, q) =>
      acc >>
        viewOf(q).map { view =>
          assertEquals(
            view.page,
            GroupListUseCase.applyQuery(snapshotRows, q, index),
            clue = s"unfiltered $q"
          )
        } >>
        viewOf(q, Some(notShipping)).map { view =>
          val visibleRows = snapshotRows.filter(r => notShipping(r.groupId.value))
          assertEquals(
            view.page,
            GroupListUseCase.applyQuery(visibleRows, q, index),
            clue = s"filtered $q"
          )
        }
    }
  }
}
