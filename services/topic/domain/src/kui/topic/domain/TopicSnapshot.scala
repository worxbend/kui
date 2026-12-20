package kui.topic.domain

import java.time.Instant

import scala.annotation.tailrec
import scala.compiletime.asMatchable

import kui.kernel.TopicName
import kui.kernel.search.NameIndex

/** Every topic of one cluster, at one instant, with the index the list searches.
  *
  * ==Why the index is part of the value==
  *
  * A search index built per request over ten thousand names would be rebuilt for every keystroke of every
  * user. Built here, it is built once per scrape and thrown away with the snapshot it belongs to, which is
  * the whole of ADR-038's "in memory first" position. Making it a field rather than something the list
  * pipeline constructs also removes the way that design goes wrong: an index built from a different list from
  * the rows would make search quietly return topics the list cannot show, or hide topics it can. The
  * constructor is private and [[TopicSnapshot.of]] builds both halves from one input, so they cannot drift.
  *
  * @param incomplete
  *   topics the scrape listed and could not describe, with the reason, so the list can say "9 998 of 10 000
  *   topics; 2 could not be read" instead of quietly showing fewer. It is disjoint from `topics`: the adapter
  *   keys it by `listings.keySet.diff(described.keySet)`, so a topic here has no row at all, which is exactly
  *   why it needs naming. [[TopicSnapshot.names]] and `TopicStatistics.topicCount` do not trust that
  *   disjointness blindly — they merge the two halves, because a topic counted twice would inflate the
  *   cluster total the topics screen prints above its table.
  */
final case class TopicSnapshot private (
    topics: Vector[TopicSummary],
    index: NameIndex,
    scrapedAt: Instant,
    incomplete: Map[TopicName, String]
) {

  /** The rows by name. A `lazy val` because the detail path looks a topic up by name on every request and the
    * list path never does, so neither one should pay for the other.
    */
  lazy val byName: Map[TopicName, TopicSummary] = topics.map(row => row.name -> row).toMap

  def get(name: TopicName): Option[TopicSummary] = byName.get(name)

  def size: Int = topics.size

  /** How many topics the scrape could not fully read. Rendered beside the total, never subtracted from it. */
  def incompleteCount: Int = incomplete.size

  /** Whether `topics` is strictly ascending by `name.value` (sorted and duplicate-free). Computed at most
    * once per snapshot so [[names]] and descending list scans can bypass deduplication and sorting.
    */
  private[topic] lazy val isStrictlySortedByName: Boolean = TopicSnapshot.isStrictlyAscendingByName(topics)

  /** Whether `topics` is non-decreasing by `name.value`. Computed at most once per snapshot so list queries
    * and produce-rate differencing can stream directly without re-checking order on every request.
    */
  private[topic] lazy val isSortedByName: Boolean =
    isStrictlySortedByName || TopicSnapshot.isNonDecreasingByName(topics)

  /** Every topic name this scrape learned of, sorted, including the ones it could not describe.
    *
    * The names index is deliberately *more* complete than the list: a topic KUI may see and may not describe
    * has no row, but it exists, and a drawer tree built from names that quietly omitted it would tell an
    * operator the topic is gone. The adapter keys `incomplete` by names that were listed and not described,
    * so the two halves are normally disjoint — but the constructor does not enforce that, so this merges
    * rather than concatenates: an incomplete name that also has a row is dropped, and the result is
    * de-duplicated, so every topic is named (and counted by `TopicStatistics.topicCount`) exactly once.
    */
  lazy val names: Vector[TopicName] =
    if incomplete.isEmpty then
      if isStrictlySortedByName then topics.map(_.name)
      else topics.map(_.name).distinct.sortBy(_.value)
    else (topics.map(_.name) ++ incomplete.keys.filterNot(byName.contains)).distinct.sortBy(_.value)

  /** Value equality over the snapshot's canonical state.
    *
    * `index` is derived from `topics` by [[TopicSnapshot.of]] and is a [[NameIndex]], which has reference
    * equality; letting the case-class `equals` compare it would make two snapshots built from the same input
    * unequal. Comparing the state the index is derived from restores the case-class equality laws.
    */
  override def equals(other: Any): Boolean =
    other.asMatchable match {
      case that: TopicSnapshot =>
        (this eq that) || (
          topics == that.topics && scrapedAt == that.scrapedAt && incomplete == that.incomplete
        )
      case _ => false
    }

  /** Consistent with [[equals]]: hashes exactly the fields it compares. */
  override def hashCode(): Int = (topics, scrapedAt, incomplete).##
}

object TopicSnapshot {

  given CanEqual[TopicSnapshot, TopicSnapshot] = CanEqual.derived

  /** Builds a snapshot, and the index over exactly the names it holds.
    *
    * `topics` is a `Vector` and not a `List` because the list pipeline slices it by index for every page of
    * every request over a ten-thousand-element collection, and a `List` makes that a walk from the head each
    * time for no reason at all.
    *
    * The order given here is the order the index resolves ties in, so a caller that hands over an already
    * sorted vector gets deterministic search results and a stable later sort over them.
    */
  def of(
      topics: Vector[TopicSummary],
      scrapedAt: Instant,
      incomplete: Map[TopicName, String] = Map.empty,
      previous: Option[TopicSnapshot] = None
  ): TopicSnapshot =
    new TopicSnapshot(
      topics = withRates(topics, scrapedAt, previous),
      index = NameIndex.of(collectNameValues(topics)),
      scrapedAt = scrapedAt,
      incomplete = incomplete
    )

  private def collectNameValues(topics: Vector[TopicSummary]): List[String] = {
    @tailrec
    def loop(index: Int, acc: List[String]): List[String] =
      if index < 0 then acc
      else loop(index - 1, topics(index).name.value :: acc)

    loop(topics.length - 1, Nil)
  }

  private def isStrictlyAscendingByName(topics: Vector[TopicSummary]): Boolean = {
    val len = topics.length

    @tailrec
    def loop(index: Int): Boolean =
      if index >= len then true
      else if topics(index - 1).name.value.compareTo(topics(index).name.value) >= 0 then false
      else loop(index + 1)

    loop(1)
  }

  private def isNonDecreasingByName(topics: Vector[TopicSummary]): Boolean = {
    val len = topics.length

    @tailrec
    def loop(index: Int): Boolean =
      if index >= len then true
      else if topics(index - 1).name.value.compareTo(topics(index).name.value) > 0 then false
      else loop(index + 1)

    loop(1)
  }

  /** Fills each row's produce rate by differencing it against the same topic in the previous scrape.
    *
    * This is the only place two consecutive scrapes are both in scope, which is why the rate is written here
    * rather than by whatever built the rows. The adapter that reads a broker sees one cluster at one instant;
    * `TopicSummary.of` sees one topic's partitions. Neither can subtract, and a rate computed anywhere else
    * would need the previous scrape threaded through both of them.
    *
    * A topic the previous scrape did not hold — created since, or unreadable then — has no sample to subtract
    * from and keeps its `None`, which is [[ProduceRate.of]]'s first refusal reached by the ordinary route
    * rather than by a special case here.
    */
  private def withRates(
      topics: Vector[TopicSummary],
      at: Instant,
      previous: Option[TopicSnapshot]
  ): Vector[TopicSummary] =
    previous match {
      case None => topics
      case Some(before) =>
        val seconds = (at.toEpochMilli - before.scrapedAt.toEpochMilli).toDouble / 1000.0
        val minSeconds = ProduceRate.MinimumInterval.toMillis.toDouble / 1000.0
        if topics.isEmpty || before.topics.isEmpty || seconds < minSeconds then
          if topics.forall(_.produceRate.isEmpty) then topics
          else topics.map(row => if row.produceRate.isEmpty then row else row.copy(produceRate = None))
        else if before.isSortedByName && isNonDecreasingByName(topics) then
          withRatesSorted(before.topics, topics, seconds)
        else {
          val prevByName = before.byName
          topics.map { row =>
            val nextRate = prevByName.get(row.name).flatMap(computeRate(_, row, seconds))
            applyRate(row, nextRate)
          }
        }
    }

  private def withRatesSorted(
      beforeTopics: Vector[TopicSummary],
      topics: Vector[TopicSummary],
      seconds: Double
  ): Vector[TopicSummary] = {
    val beforeLen = beforeTopics.length
    val currentLen = topics.length
    val out = Vector.newBuilder[TopicSummary]
    out.sizeHint(currentLen)

    @tailrec
    def lastDuplicate(index: Int, name: String): Int =
      if index + 1 < beforeLen && beforeTopics(index + 1).name.value == name then
        lastDuplicate(index + 1, name)
      else index

    @tailrec
    def loop(curIdx: Int, prevIdx: Int): Vector[TopicSummary] =
      if curIdx >= currentLen then out.result()
      else {
        val row = topics(curIdx)
        val curName = row.name.value
        if prevIdx >= beforeLen then {
          val _ = out.addOne(applyRate(row, None))
          loop(curIdx + 1, prevIdx)
        } else {
          val cmp = beforeTopics(prevIdx).name.value.compareTo(curName)
          if cmp < 0 then loop(curIdx, prevIdx + 1)
          else if cmp > 0 then {
            val _ = out.addOne(applyRate(row, None))
            loop(curIdx + 1, prevIdx)
          } else {
            val matchedIdx = lastDuplicate(prevIdx, curName)
            val nextRate = computeRate(beforeTopics(matchedIdx), row, seconds)
            val _ = out.addOne(applyRate(row, nextRate))
            loop(curIdx + 1, matchedIdx)
          }
        }
      }

    loop(0, 0)
  }

  private def computeRate(earlier: TopicSummary, current: TopicSummary, seconds: Double): Option[Double] =
    if earlier.partitionCount != current.partitionCount then None
    else
      earlier.endOffsetTotal match {
        case Some(before) =>
          current.endOffsetTotal match {
            case Some(after) if after >= before => Some((after - before).toDouble / seconds)
            case _ => None
          }
        case None => None
      }

  private def applyRate(row: TopicSummary, nextRate: Option[Double]): TopicSummary =
    if row.produceRate == nextRate then row else row.copy(produceRate = nextRate)

  /** An empty snapshot, for a cluster whose first scrape has not produced anything yet. */
  def empty(scrapedAt: Instant): TopicSnapshot = of(Vector.empty, scrapedAt)
}
