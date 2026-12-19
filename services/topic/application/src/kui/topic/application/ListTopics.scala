package kui.topic.application

import scala.annotation.tailrec

import kui.kernel.search.SearchMode
import kui.kernel.{Page, TopicName}
import kui.topic.domain.{TopicSnapshot, TopicSummary}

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

    // 1, 2, and 3. Filter and search before anything counts anything.
    // When a search term is present, consulting the index first avoids scanning and evaluating RBAC over
    // non-matching topics while still enforcing `visible` and `showInternal` on every hit before counting.
    val matched: Vector[TopicSummary] = term match {
      case None =>
        if query.showInternal && (query.visible eq TopicListQuery.EverythingVisible) then snapshot.topics
        else
          snapshot.topics.iterator
            .filter(row => query.visible(row.name) && (query.showInternal || !row.isInternal))
            .toVector
      case Some(needle) =>
        search(snapshot, query, needle)
    }

    // 4. The sort. Relevance order — the order `search` returned — is honoured only when the request named
    // no sort field, so that an explicit `sort` is never silently ignored in `fts` mode.
    val ordered = (query.sort, term) match {
      case (Some(sort), _) => sortIfNeeded(matched, TopicOrdering.of(sort))
      case (None, Some(_)) if query.mode == SearchMode.Fts => matched
      case (None, _) => sortIfNeeded(matched, TopicOrdering.byName)
    }

    // 5. The page, sliced directly from the filtered & sorted Vector without converting all rows to a List.
    val offset = query.page.offset
    val size = query.page.pageSize.value
    val end = math.min(offset.toLong + size.toLong, ordered.length.toLong).toInt
    val items = if offset >= ordered.length then Nil else ordered.slice(offset, end).toList

    Page(
      items = items,
      page = query.page.page.value,
      pageSize = size,
      totalItems = Some(ordered.length.toLong),
      nextPageToken = None
    )
  }

  /** Matches `term` against the snapshot's index and keeps only rows that survive `visible` and
    * `showInternal`.
    *
    * The index is built over every name in the snapshot, including ones this query filters out, because it
    * belongs to the snapshot rather than to the request — building a per-request index over ten thousand
    * names would rebuild it on every keystroke. Restricting each hit through `snapshot.get` and the query
    * predicates afterwards keeps the result identical to filtering first while evaluating RBAC only on hits.
    *
    * The order the index returned is preserved, which is what makes relevance ranking available to step 4.
    */
  private def search(
      snapshot: TopicSnapshot,
      query: TopicListQuery,
      term: String
  ): Vector[TopicSummary] =
    snapshot.index
      .search(term, query.mode)
      .iterator
      .flatMap(name => snapshot.get(TopicName.unsafe(name)))
      .filter(row => query.visible(row.name) && (query.showInternal || !row.isInternal))
      .toVector

  private def sortIfNeeded(
      rows: Vector[TopicSummary],
      ord: Ordering[TopicSummary]
  ): Vector[TopicSummary] =
    if isSorted(rows, ord) then rows else rows.sorted(using ord)

  private def isSorted(rows: Vector[TopicSummary], ord: Ordering[TopicSummary]): Boolean = {
    val len = rows.length

    @tailrec
    def loop(index: Int): Boolean =
      if index >= len then true
      else if ord.compare(rows(index - 1), rows(index)) > 0 then false
      else loop(index + 1)

    loop(1)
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
