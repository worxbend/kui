package kui.consumer.application

import java.util.Arrays

import scala.annotation.{tailrec, unused}
import scala.collection.mutable

import cats.effect.kernel.Temporal
import cats.syntax.all.*

import kui.consumer.domain.GroupSummary
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.group.GroupState
import kui.kernel.search.{NameIndex, SearchMode}
import kui.kernel.{ClusterId, Page, PageRequest, PageSize, PositiveInt}

/** What a group list may be sorted by. */
enum GroupSortField(val wire: String) {
  case Id extends GroupSortField("id")
  case Members extends GroupSortField("members")
  case Topics extends GroupSortField("topics")
  case Lag extends GroupSortField("lag")
  case State extends GroupSortField("state")
}

object GroupSortField {

  val All: List[GroupSortField] = values.toList

  def from(wire: String): Option[GroupSortField] = All.find(_.wire == wire)

  given CanEqual[GroupSortField, GroupSortField] = CanEqual.derived
}

/** One request for a page of groups. */
final case class GroupQuery(
    states: Set[GroupState],
    search: Option[String],
    sort: GroupSortField,
    descending: Boolean,
    page: Int,
    pageSize: Int
)

object GroupQuery {

  val MaxPageSize: Int = 200

  val Default: GroupQuery =
    GroupQuery(Set.empty, None, GroupSortField.Id, descending = false, page = 1, pageSize = 25)

  /** Bounds rather than rejects, and says what it changed.
    *
    * A client asking for five thousand rows gets two hundred and a note, not a 400: the request is
    * understandable, and answering it with an error helps nobody. A page beyond the last is an empty page
    * with the right `totalItems`, which is `Page.of`'s rule and not this one's.
    */
  def normalise(raw: GroupQuery): (GroupQuery, List[String]) = {
    val boundedSize =
      if raw.pageSize < 1 then 1
      else if raw.pageSize > MaxPageSize then MaxPageSize
      else raw.pageSize

    val boundedPage = math.max(1, raw.page)
    val trimmed = raw.search.map(_.trim).filter(_.nonEmpty)

    val notes = List(
      Option.when(boundedSize != raw.pageSize)(
        s"pageSize ${raw.pageSize} was clamped to $boundedSize"
      ),
      Option.when(boundedPage != raw.page)(s"page ${raw.page} was clamped to $boundedPage")
    ).flatten

    (raw.copy(pageSize = boundedSize, page = boundedPage, search = trimmed), notes)
  }

  given CanEqual[GroupQuery, GroupQuery] = CanEqual.derived
}

/** A page of groups, and everything the screen needs to say how much of the truth it is showing. */
final case class GroupListView(
    page: Page[GroupSummary],
    freshness: SnapshotFreshness,
    /** How many coordinators did not answer the pass this page was cut from. Non-zero means the list may be
      * short, and the screen says so rather than silently showing fewer groups.
      */
    incompleteCoordinators: Int,
    /** Every state present on the cluster with its count, computed **before** the state filter is applied, so
      * a filter chip can show how many groups filtering it in would reveal.
      */
    stateCounts: Map[GroupState, Int],
    /** What `normalise` changed about the request. */
    notes: List[String]
)

trait GroupListUseCase[F[_]] {

  /** Never fails for a configured cluster.
    *
    * `Left(NotFound)` only for a cluster id this service is not serving. A configured cluster that cannot be
    * reached is a `Right` whose freshness says `Unavailable`, because "this cluster is not configured" and
    * "this cluster is not answering" are different screens and only one of them is the operator's mistake.
    */
  def list(cluster: ClusterId, query: GroupQuery): F[Either[KuiError, GroupListView]]

  /** The same page, cut from only the groups `visible` admits — the caller's RBAC visibility (ADR-021).
    *
    * A list filters rather than refusing, so a caller learns nothing about groups outside their role: not
    * from the rows, and not from the numbers around them. That is why the predicate has to reach the use case
    * rather than be applied to the page afterwards — `totalItems` and `stateCounts` are counted over the
    * visible groups, so neither a page count nor a filter chip can reveal that a hidden group exists.
    *
    * The default delegates to the unfiltered [[list]], so an implementation that predates this method still
    * compiles; such an implementation **shows everything**. [[GroupListUseCase.make]] overrides it, and the
    * route additionally drops any row the predicate refuses, so a lossy implementation can over-count but can
    * never return a hidden row.
    *
    * @param visible
    *   whether the caller may see the group with this id
    */
  def list(
      cluster: ClusterId,
      query: GroupQuery,
      @unused visible: String => Boolean
  ): F[Either[KuiError, GroupListView]] =
    list(cluster, query)
}

object GroupListUseCase {

  val Operation: String = "kui.consumer.list"

  def make[F[_]: Temporal](snapshots: GroupSnapshots[F]): GroupListUseCase[F] =
    new GroupListUseCase[F] {

      def list(cluster: ClusterId, query: GroupQuery): F[Either[KuiError, GroupListView]] =
        listWith(cluster, query, None)

      override def list(
          cluster: ClusterId,
          query: GroupQuery,
          visible: String => Boolean
      ): F[Either[KuiError, GroupListView]] =
        listWith(cluster, query, Some(visible))

      private def listWith(
          cluster: ClusterId,
          query: GroupQuery,
          visible: Option[String => Boolean]
      ): F[Either[KuiError, GroupListView]] =
        snapshots.of(cluster).flatMap {
          case None =>
            ApplicationError
              .NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)
              .asLeft[GroupListView]
              .pure[F]

          case Some(cell) =>
            cell.get.map { snapshot =>
              val (normalised, notes) = GroupQuery.normalise(query)
              val freshness = SnapshotFreshness.of(
                snapshot,
                kui.kernel.error.InfrastructureError
                  .Unreachable("kafka", "no group listing has been loaded yet")
              )
              val held = snapshot.value.getOrElse(
                GroupSnapshot.empty(snapshot.scrapedAt.getOrElse(java.time.Instant.EPOCH))
              )
              // Visibility is the first filter, ahead of the state filter, the search and the page cut, so
              // every number below is a number about groups the caller may see.
              val sortedRows = held.summariesByIdAsc
              val (rows, stateCounts) = visible match {
                case None => (sortedRows, held.stateCounts)
                case Some(predicate) =>
                  filterVisibleWithStateCounts(sortedRows, predicate, held.stateCounts)
              }

              GroupListView(
                page = applyQueryInternal(rows, normalised, held.index, sortedByIdAsc = true),
                freshness = freshness,
                incompleteCoordinators = held.incompleteCoordinators,
                // The snapshot's cached counts when nothing was hidden, which is every request on a
                // deployment without roles; recounted over the visible rows otherwise.
                stateCounts = stateCounts,
                notes = notes
              ).asRight[KuiError]
            }
        }
    }

  private def filterVisibleWithStateCounts(
      rows: Vector[GroupSummary],
      visible: String => Boolean,
      fullStateCounts: Map[GroupState, Int]
  ): (Vector[GroupSummary], Map[GroupState, Int]) = {
    val kept = Vector.newBuilder[GroupSummary]
    val counts = mutable.HashMap.empty[GroupState, Int]
    rows.foreach { row =>
      if visible(row.groupId.value) then {
        val _ = kept.addOne(row)
        val _ = counts.put(row.state, counts.getOrElse(row.state, 0) + 1)
      }
    }
    val filtered = kept.result()
    if filtered.sizeIs == rows.size then (rows, fullStateCounts)
    else (filtered, counts.toMap)
  }

  /** How many of `rows` are in each state, for the filter chips. Only states that occur are keys. */
  private[application] def stateCountsOf(rows: Vector[GroupSummary]): Map[GroupState, Int] =
    rows.groupMapReduce(_.state)(_ => 1)(_ + _)

  /** Filter, then search, then sort, then page — in that order, and pure so the order can be asserted
    * directly rather than through six effectful scenarios.
    *
    * The order matters for one reason above the others: `Page.of` counts what it is given, so every filter
    * has to have run before it. The reference product counts before filtering, and its page count is wrong
    * whenever a filter removes anything.
    */
  def applyQuery(
      rows: Vector[GroupSummary],
      query: GroupQuery,
      index: NameIndex
  ): Page[GroupSummary] =
    applyQueryInternal(rows, query, index, sortedByIdAsc = false)

  private def applyQueryInternal(
      rows: Vector[GroupSummary],
      query: GroupQuery,
      index: NameIndex,
      sortedByIdAsc: Boolean
  ): Page[GroupSummary] = {
    val request = PageRequest(PositiveInt.unsafe(query.page), PageSize.unsafe(query.pageSize))
    val offset = request.offset
    val pageSize = request.pageSize.value

    if rows.isEmpty then emptyPage(request, 0L)
    else {
      val searchMatches: Option[Set[String]] = query.search.map { needle =>
        val hits = index.search(needle, SearchMode.Plain)
        if hits.isEmpty then Set.empty[String] else hits.toSet
      }

      if searchMatches.exists(_.isEmpty) then emptyPage(request, 0L)
      else {
        val filtered = (query.states.nonEmpty, searchMatches) match {
          case (false, None) => rows
          case (true, None) => rows.filter(row => query.states.contains(row.state))
          case (false, Some(ids)) => rows.filter(row => ids.contains(row.groupId.value))
          case (true, Some(ids)) =>
            rows.filter(row => query.states.contains(row.state) && ids.contains(row.groupId.value))
        }

        val total = filtered.size
        if offset >= total then emptyPage(request, total.toLong)
        else {
          val end = math.min(offset.toLong + pageSize.toLong, total.toLong).toInt
          val items =
            if sortedByIdAsc && query.sort == GroupSortField.Id then
              if !query.descending then sliceForward(filtered, end - 1, offset, Nil)
              else sliceBackward(filtered, total - end, total - 1 - offset, Nil)
            else {
              val arr = filtered.toArray
              Arrays.sort(arr, orderingFor(query.sort, query.descending))
              sliceArray(arr, end - 1, offset, Nil)
            }

          Page(
            items = items,
            page = request.page.value,
            pageSize = pageSize,
            totalItems = Some(total.toLong),
            nextPageToken = None
          )
        }
      }
    }
  }

  private def emptyPage(request: PageRequest, total: Long): Page[GroupSummary] =
    Page(
      items = Nil,
      page = request.page.value,
      pageSize = request.pageSize.value,
      totalItems = Some(total),
      nextPageToken = None
    )

  @tailrec
  private def sliceForward(
      rows: Vector[GroupSummary],
      idx: Int,
      stop: Int,
      acc: List[GroupSummary]
  ): List[GroupSummary] =
    if idx < stop then acc
    else sliceForward(rows, idx - 1, stop, rows(idx) :: acc)

  @tailrec
  private def sliceBackward(
      rows: Vector[GroupSummary],
      idx: Int,
      stop: Int,
      acc: List[GroupSummary]
  ): List[GroupSummary] =
    if idx > stop then acc
    else sliceBackward(rows, idx + 1, stop, rows(idx) :: acc)

  @tailrec
  private def sliceArray(
      rows: Array[GroupSummary],
      idx: Int,
      stop: Int,
      acc: List[GroupSummary]
  ): List[GroupSummary] =
    if idx < stop then acc
    else sliceArray(rows, idx - 1, stop, rows(idx) :: acc)

  private def orderingFor(sort: GroupSortField, descending: Boolean): Ordering[GroupSummary] =
    (sort, descending) match {
      case (GroupSortField.Id, false) => IdAsc
      case (GroupSortField.Id, true) => IdDesc
      case (GroupSortField.Members, false) => MembersAsc
      case (GroupSortField.Members, true) => MembersDesc
      case (GroupSortField.Topics, false) => TopicsAsc
      case (GroupSortField.Topics, true) => TopicsDesc
      case (GroupSortField.State, false) => StateAsc
      case (GroupSortField.State, true) => StateDesc
      case (GroupSortField.Lag, false) => LagAsc
      case (GroupSortField.Lag, true) => LagDesc
    }

  private val IdAsc: Ordering[GroupSummary] =
    (a, b) => a.groupId.value.compareTo(b.groupId.value)

  private val IdDesc: Ordering[GroupSummary] =
    (a, b) => b.groupId.value.compareTo(a.groupId.value)

  private def byIntWithIdTieBreak(key: GroupSummary => Int, descending: Boolean): Ordering[GroupSummary] =
    (a, b) => {
      val cmp =
        if descending then java.lang.Integer.compare(key(b), key(a))
        else java.lang.Integer.compare(key(a), key(b))
      if cmp != 0 then cmp else a.groupId.value.compareTo(b.groupId.value)
    }

  private val MembersAsc: Ordering[GroupSummary] = byIntWithIdTieBreak(_.memberCount, descending = false)
  private val MembersDesc: Ordering[GroupSummary] = byIntWithIdTieBreak(_.memberCount, descending = true)
  private val TopicsAsc: Ordering[GroupSummary] = byIntWithIdTieBreak(_.topicCount, descending = false)
  private val TopicsDesc: Ordering[GroupSummary] = byIntWithIdTieBreak(_.topicCount, descending = true)
  private val StateAsc: Ordering[GroupSummary] =
    byIntWithIdTieBreak(row => stateRank(row.state), descending = false)
  private val StateDesc: Ordering[GroupSummary] =
    byIntWithIdTieBreak(row => stateRank(row.state), descending = true)

  // A group with no computable lag sorts last in *both* directions. It is not a zero, so it
  // must not lead an ascending sort, and it is not the largest, so it must not lead a
  // descending one. "Unknown last" is the only ordering that is not a lie in one direction.
  private def byLagWithIdTieBreak(descending: Boolean): Ordering[GroupSummary] =
    (a, b) => {
      val cmp = (a.totalLag, b.totalLag) match {
        case (Some(al), Some(bl)) =>
          if descending then java.lang.Long.compare(bl, al) else java.lang.Long.compare(al, bl)
        case (Some(_), None) => -1
        case (None, Some(_)) => 1
        case (None, None) => 0
      }
      if cmp != 0 then cmp else a.groupId.value.compareTo(b.groupId.value)
    }

  private val LagAsc: Ordering[GroupSummary] = byLagWithIdTieBreak(descending = false)
  private val LagDesc: Ordering[GroupSummary] = byLagWithIdTieBreak(descending = true)

  /** Operational severity, not the alphabet.
    *
    * A rebalancing group is what an operator is looking for; a dead one is what they are not. Alphabetical
    * order puts `COMPLETING_REBALANCE` above `DEAD` for no reason anybody can act on.
    */
  private def stateRank(state: GroupState): Int = state match {
    case GroupState.PreparingRebalance => 0
    case GroupState.CompletingRebalance => 1
    case GroupState.Stable => 2
    case GroupState.Empty => 3
    case GroupState.Dead => 4
    case GroupState.Unknown => 5
  }
}
