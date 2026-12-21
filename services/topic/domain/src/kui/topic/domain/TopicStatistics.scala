package kui.topic.domain

import scala.annotation.tailrec

import kui.kernel.TopicName

/** The cluster-wide totals the topics list draws above its table.
  *
  * `SCREENS-V4.md` §4.6 makes the load-bearing point about this document explicitly: the statistics are
  * cluster-wide and **unaffected by the list's filter** — `TOTAL TOPICS` still reads 128 while the table
  * shows the three rows matching `orders.`. That is why it is a separate document folded from the whole
  * snapshot rather than a footer computed from a page: a total derived from the rows on screen would track
  * the search box, and the number an operator is reading it for is the one that does not.
  *
  * ==Each figure refuses on its own==
  *
  * A scrape that could not describe two of ten thousand topics still knows that ten thousand topics exist —
  * `listTopics` answered, and being unable to *describe* a topic is not being unable to see it. So the count
  * survives an incomplete scrape and the two sums do not: KUI does not know how many partitions those two
  * topics have, and a partition total that silently omitted them is the "number that looks measured and is
  * wrong in the direction that reassures" this milestone exists to keep off a screen. The size total refuses
  * for that reason *and* for its own, because `describeLogDirs` can fail on a cluster whose describe worked —
  * so a cluster can honestly show a partition total beside an em dash for storage.
  *
  * ==Cluster-wide means everything the caller may see==
  *
  * The totals ignore the list's *search* filter, never its *permission* filter. A caller whose role covers
  * `payments\..*` reads the totals of the payments topics: a count or a byte total that included topics they
  * cannot list would tell them those topics exist, which is exactly what the list filtering instead of
  * refusing is there to prevent (ADR-021). `TopicStatistics.of(snapshot, visible)` is that fold; a deployment
  * without roles passes a predicate that admits everything and gets the whole cluster.
  *
  * @param topicCount
  *   every topic the scrape learned of, the ones it could not describe included. Not an `Option`: it comes
  *   from the listing, and a snapshot cannot exist without one — the outage that would remove it removes the
  *   whole document instead, as an `unavailable` section
  * @param incompleteTopics
  *   how many of those the scrape could not describe. It is what lets the screen say *why* the two totals are
  *   absent, rather than showing two unexplained em dashes under a count of 128
  */
final case class TopicStatistics(
    topicCount: Int,
    partitionCount: Option[Long],
    sizeBytes: Option[Long],
    incompleteTopics: Int
)

object TopicStatistics {

  /** The totals of one scrape.
    *
    * The sums go through [[Aggregate.sumOrRefuse]], the same function the per-topic rows are built with. A
    * cluster-wide size that refused by a different rule from the per-topic one would let a list of rows each
    * showing a size sit under a total showing an em dash, or the reverse, and neither screen would look wrong
    * on its own.
    */
  def of(snapshot: TopicSnapshot): TopicStatistics = of(snapshot, _ => true)

  /** The totals of one scrape, over only the topics `visible` admits.
    *
    * Every figure is restricted by the same predicate, the undescribed topics included: an incomplete topic
    * the caller may not see neither counts towards `topicCount` nor withholds the sums, because a sum that
    * vanished whenever an invisible topic failed to describe would itself say that the topic exists. The
    * refusal rules are otherwise exactly the single-argument `of`'s, applied to the visible subset.
    */
  def of(snapshot: TopicSnapshot, visible: TopicName => Boolean): TopicStatistics = {
    val topics = snapshot.topics
    val topicLen = topics.length

    def finish(
        visibleTopics: Int,
        partitionSum: Long,
        sizeSum: Long,
        allSizesPresent: Boolean,
        visibleIncomplete: Int,
        extraVisibleIncomplete: Int
    ): TopicStatistics = {
      val described = visibleIncomplete == 0
      TopicStatistics(
        topicCount = visibleTopics + extraVisibleIncomplete,
        partitionCount = Option.when(described)(partitionSum),
        sizeBytes = Option.when(described && allSizesPresent)(sizeSum),
        incompleteTopics = visibleIncomplete
      )
    }

    @tailrec
    def scanTopics(
        index: Int,
        visibleTopics: Int,
        partitionSum: Long,
        sizeSum: Long,
        allSizesPresent: Boolean,
        visibleIncomplete: Int,
        extraVisibleIncomplete: Int
    ): TopicStatistics =
      if index >= topicLen then
        finish(
          visibleTopics,
          partitionSum,
          sizeSum,
          allSizesPresent,
          visibleIncomplete,
          extraVisibleIncomplete
        )
      else {
        val row = topics(index)
        if visible(row.name) then {
          if visibleIncomplete == 0 then {
            val nextAllSizes = allSizesPresent && row.sizeBytes.isDefined
            val nextSizeSum =
              if !allSizesPresent then 0L
              else
                row.sizeBytes match {
                  case Some(bytes) => sizeSum + bytes
                  case None => 0L
                }
            scanTopics(
              index = index + 1,
              visibleTopics = visibleTopics + 1,
              partitionSum = partitionSum + row.partitionCount.toLong,
              sizeSum = nextSizeSum,
              allSizesPresent = nextAllSizes,
              visibleIncomplete = visibleIncomplete,
              extraVisibleIncomplete = extraVisibleIncomplete
            )
          } else
            scanTopics(
              index = index + 1,
              visibleTopics = visibleTopics + 1,
              partitionSum = 0L,
              sizeSum = 0L,
              allSizesPresent = false,
              visibleIncomplete = visibleIncomplete,
              extraVisibleIncomplete = extraVisibleIncomplete
            )
        } else
          scanTopics(
            index = index + 1,
            visibleTopics = visibleTopics,
            partitionSum = partitionSum,
            sizeSum = sizeSum,
            allSizesPresent = allSizesPresent,
            visibleIncomplete = visibleIncomplete,
            extraVisibleIncomplete = extraVisibleIncomplete
          )
      }

    @tailrec
    def scanUniqueTopics(
        iter: Iterator[TopicSummary],
        visibleTopics: Int,
        partitionSum: Long,
        sizeSum: Long,
        allSizesPresent: Boolean,
        visibleIncomplete: Int,
        extraVisibleIncomplete: Int
    ): TopicStatistics =
      if !iter.hasNext then
        finish(
          visibleTopics,
          partitionSum,
          sizeSum,
          allSizesPresent,
          visibleIncomplete,
          extraVisibleIncomplete
        )
      else {
        val row = iter.next()
        if visible(row.name) then {
          if visibleIncomplete == 0 then {
            val nextAllSizes = allSizesPresent && row.sizeBytes.isDefined
            val nextSizeSum =
              if !allSizesPresent then 0L
              else
                row.sizeBytes match {
                  case Some(bytes) => sizeSum + bytes
                  case None => 0L
                }
            scanUniqueTopics(
              iter = iter,
              visibleTopics = visibleTopics + 1,
              partitionSum = partitionSum + row.partitionCount.toLong,
              sizeSum = nextSizeSum,
              allSizesPresent = nextAllSizes,
              visibleIncomplete = visibleIncomplete,
              extraVisibleIncomplete = extraVisibleIncomplete
            )
          } else
            scanUniqueTopics(
              iter = iter,
              visibleTopics = visibleTopics + 1,
              partitionSum = 0L,
              sizeSum = 0L,
              allSizesPresent = false,
              visibleIncomplete = visibleIncomplete,
              extraVisibleIncomplete = extraVisibleIncomplete
            )
        } else
          scanUniqueTopics(
            iter = iter,
            visibleTopics = visibleTopics,
            partitionSum = partitionSum,
            sizeSum = sizeSum,
            allSizesPresent = allSizesPresent,
            visibleIncomplete = visibleIncomplete,
            extraVisibleIncomplete = extraVisibleIncomplete
          )
      }

    def scan(visibleIncomplete: Int, extraVisibleIncomplete: Int): TopicStatistics =
      if snapshot.isStrictlySortedByName then
        scanTopics(
          index = 0,
          visibleTopics = 0,
          partitionSum = 0L,
          sizeSum = 0L,
          allSizesPresent = true,
          visibleIncomplete = visibleIncomplete,
          extraVisibleIncomplete = extraVisibleIncomplete
        )
      else
        scanUniqueTopics(
          iter = snapshot.byName.valuesIterator,
          visibleTopics = 0,
          partitionSum = 0L,
          sizeSum = 0L,
          allSizesPresent = true,
          visibleIncomplete = visibleIncomplete,
          extraVisibleIncomplete = extraVisibleIncomplete
        )

    if snapshot.incomplete.isEmpty then scan(visibleIncomplete = 0, extraVisibleIncomplete = 0)
    else {
      val incompleteKeys = snapshot.incomplete.keysIterator

      @tailrec
      def scanIncomplete(visibleIncomplete: Int, extraVisibleIncomplete: Int): TopicStatistics =
        if !incompleteKeys.hasNext then scan(visibleIncomplete, extraVisibleIncomplete)
        else {
          val name = incompleteKeys.next()
          if visible(name) then {
            val extra =
              if snapshot.byName.contains(name) then extraVisibleIncomplete
              else extraVisibleIncomplete + 1
            scanIncomplete(visibleIncomplete + 1, extra)
          } else scanIncomplete(visibleIncomplete, extraVisibleIncomplete)
        }

      scanIncomplete(0, 0)
    }
  }

  given CanEqual[TopicStatistics, TopicStatistics] = CanEqual.derived
}
