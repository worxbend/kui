package kui.topic.application

import java.util.Arrays

import scala.annotation.tailrec
import scala.collection.mutable

import kui.kernel.search.SearchMode
import kui.kernel.{Page, Sort, SortOrder, TopicName}
import kui.topic.domain.{TopicSnapshot, TopicSortField, TopicSummary}

/** The one place a topic list is produced.
  *
  * ==The order is the contract==
  *
  *   1. `visible` — RBAC (M6). A user must not be able to learn that a topic exists from a page count.
  *   1. internal — the `showInternal` toggle.
  *   1. `q` / `mode` — the name search.
  *   1. `sort`.
  *   1. slicing — which counts exactly what survived every filter.
  *
  * Every filter runs before the total is taken, and that is the whole difference from the implementation this
  * product is modelled on. Its page count is computed from the list *before* the internal-topic filter
  * (`research/kafbat/api-analysis.md` §3.3, `TopicsController.java:213-220`), so it overstates the number of
  * pages whenever internal topics are hidden — which is the default. The user sees "page 3 of 40", clicks
  * through to page 34 and finds nothing there, and there is no error anywhere to explain it.
  *
  * Getting the order right once is not enough, because the bug is reintroduced by any later edit that moves a
  * filter below the count. `ListTopicsSuite` asserts the equivalence as a property over generated snapshots
  * and generated queries, so such an edit fails a test rather than a user.
  *
  * This is pure computation over a snapshot that is already in memory. It performs no I/O, and it neither
  * knows nor cares whether that snapshot is stale: staleness is carried by the `SnapshotCell` the snapshot
  * came out of and rendered at the edge. The separation is deliberate — a list must remain computable from an
  * old snapshot, or a cluster outage would empty the screen instead of ageing it.
  */
object ListTopics {

  def apply(snapshot: TopicSnapshot, query: TopicListQuery): Page[TopicSummary] = {
    val term = query.term
    val size = query.page.pageSize.value
    val offsetLong = query.page.offset.toLong
    val endLong = offsetLong + size.toLong

    // 1..5: Filter, search, order, and slice in a single pass whenever the snapshot's existing order or
    // the search index's hit order already matches the requested sort; otherwise sort a single flat Array
    // and slice only the requested page window.
    val result: (List[TopicSummary], Long) = (term, query.sort) match {
      case (None, None | Some(Sort(TopicSortField.Name, SortOrder.Asc))) if snapshot.isSortedByName =>
        scanSorted(snapshot.topics, query, offsetLong, endLong, reverse = false)
      case (None, Some(Sort(TopicSortField.Name, SortOrder.Desc))) if snapshot.isStrictlySortedByName =>
        scanSorted(snapshot.topics, query, offsetLong, endLong, reverse = true)
      case (Some(needle), None) if query.mode == SearchMode.Fts =>
        scanSearchHits(snapshot, snapshot.index.search(needle, query.mode), query, offsetLong, endLong)
      case (Some(needle), None | Some(Sort(TopicSortField.Name, SortOrder.Asc)))
          if query.mode == SearchMode.Plain && snapshot.isSortedByName =>
        scanSearchHits(snapshot, snapshot.index.search(needle, query.mode), query, offsetLong, endLong)
      case (_, Some(sort)) =>
        collectAndSort(snapshot, query, term, TopicOrdering.of(sort), offsetLong, endLong)
      case (_, None) =>
        collectAndSort(snapshot, query, term, TopicOrdering.byName, offsetLong, endLong)
    }

    Page(
      items = result._1,
      page = query.page.page.value,
      pageSize = size,
      totalItems = Some(result._2),
      nextPageToken = None
    )
  }

  private def matchesFilter(row: TopicSummary, query: TopicListQuery): Boolean =
    query.visible(row.name) && (query.showInternal || !row.isInternal)

  /** Scans an already name-sorted snapshot forward (`Name:Asc` / default) or in reverse (`Name:Desc`),
    * counting every surviving row while retaining only `[offsetLong, endLong)`.
    */
  private def scanSorted(
      topics: Vector[TopicSummary],
      query: TopicListQuery,
      offsetLong: Long,
      endLong: Long,
      reverse: Boolean
  ): (List[TopicSummary], Long) = {
    val len = topics.length
    if query.showInternal && (query.visible eq TopicListQuery.EverythingVisible) then {
      val items =
        if offsetLong >= len.toLong then Nil
        else if !reverse then sliceVector(topics, offsetLong.toInt, math.min(endLong, len.toLong).toInt)
        else sliceVectorReverse(topics, offsetLong.toInt, math.min(endLong, len.toLong).toInt)
      (items, len.toLong)
    } else {
      val pageItems = List.newBuilder[TopicSummary]
      val step = if reverse then -1 else 1
      val startIdx = if reverse then len - 1 else 0

      @tailrec
      def loop(index: Int, matched: Long): Long =
        if index < 0 || index >= len then matched
        else {
          val row = topics(index)
          if matchesFilter(row, query) then {
            if matched >= offsetLong && matched < endLong then {
              val _ = pageItems.addOne(row)
            }
            loop(index + step, matched + 1L)
          } else loop(index + step, matched)
        }

      val total = loop(startIdx, 0L)
      (pageItems.result(), total)
    }
  }

  /** Streams over index hits in the order the index returned them, evaluating `visible` and `showInternal`
    * only on hits and retaining only `[offsetLong, endLong)`.
    */
  private def scanSearchHits(
      snapshot: TopicSnapshot,
      hits: List[String],
      query: TopicListQuery,
      offsetLong: Long,
      endLong: Long
  ): (List[TopicSummary], Long) = {
    val pageItems = List.newBuilder[TopicSummary]

    @tailrec
    def loop(remaining: List[String], matched: Long): Long =
      remaining match {
        case Nil => matched
        case name :: tail =>
          snapshot.get(TopicName.unsafe(name)) match {
            case Some(row) if matchesFilter(row, query) =>
              if matched >= offsetLong && matched < endLong then {
                val _ = pageItems.addOne(row)
              }
              loop(tail, matched + 1L)
            case _ =>
              loop(tail, matched)
          }
      }

    val total = loop(hits, 0L)
    (pageItems.result(), total)
  }

  /** Collects surviving rows into a single flat `Array[TopicSummary]`, sorts in-place with Java's stable
    * TimSort, and slices `[offsetLong, endLong)` directly to `List`.
    */
  private def collectAndSort(
      snapshot: TopicSnapshot,
      query: TopicListQuery,
      term: Option[String],
      ord: Ordering[TopicSummary],
      offsetLong: Long,
      endLong: Long
  ): (List[TopicSummary], Long) = {
    val arr: Array[TopicSummary] = term match {
      case None =>
        if query.showInternal && (query.visible eq TopicListQuery.EverythingVisible) then
          snapshot.topics.toArray
        else {
          val buf = new mutable.ArrayBuffer[TopicSummary]()
          val topics = snapshot.topics
          val len = topics.length

          @tailrec
          def collect(index: Int): Unit =
            if index >= len then ()
            else {
              val row = topics(index)
              if matchesFilter(row, query) then {
                val _ = buf.addOne(row)
              }
              collect(index + 1)
            }

          collect(0)
          buf.toArray
        }
      case Some(needle) =>
        val buf = new mutable.ArrayBuffer[TopicSummary]()
        val hits = snapshot.index.search(needle, query.mode)

        @tailrec
        def collect(remaining: List[String]): Unit =
          remaining match {
            case Nil => ()
            case name :: tail =>
              snapshot.get(TopicName.unsafe(name)) match {
                case Some(row) if matchesFilter(row, query) =>
                  val _ = buf.addOne(row)
                case _ => ()
              }
              collect(tail)
          }

        collect(hits)
        buf.toArray
    }

    val total = arr.length
    if total > 1 then Arrays.sort(arr, ord)
    val items =
      if offsetLong >= total.toLong then Nil
      else sliceArray(arr, offsetLong.toInt, math.min(endLong, total.toLong).toInt)
    (items, total.toLong)
  }

  private def sliceVector(topics: Vector[TopicSummary], offset: Int, end: Int): List[TopicSummary] = {
    @tailrec
    def loop(index: Int, acc: List[TopicSummary]): List[TopicSummary] =
      if index < offset then acc
      else loop(index - 1, topics(index) :: acc)

    loop(end - 1, Nil)
  }

  private def sliceVectorReverse(topics: Vector[TopicSummary], offset: Int, end: Int): List[TopicSummary] = {
    val last = topics.length - 1

    @tailrec
    def loop(pos: Int, acc: List[TopicSummary]): List[TopicSummary] =
      if pos < offset then acc
      else loop(pos - 1, topics(last - pos) :: acc)

    loop(end - 1, Nil)
  }

  private def sliceArray(rows: Array[TopicSummary], offset: Int, end: Int): List[TopicSummary] = {
    @tailrec
    def loop(index: Int, acc: List[TopicSummary]): List[TopicSummary] =
      if index < offset then acc
      else loop(index - 1, rows(index) :: acc)

    loop(end - 1, Nil)
  }

  /** Whether one row would survive this query's filters, exposed so that a suite can state the expected set
    * independently of the pipeline that produces it — the property that closes the reference product's
    * page-count defect is only worth anything if the two sides are computed differently.
    */
  def matches(snapshot: TopicSnapshot, query: TopicListQuery, name: TopicName): Boolean =
    query.visible(name) &&
      (query.showInternal || !snapshot.get(name).exists(_.isInternal)) &&
      query.term.forall(term => snapshot.index.search(term, query.mode).contains(name.value))
}
