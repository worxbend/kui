package kui.gateway.contract.dto

import io.circe.syntax.*
import io.circe.{Codec, HCursor, Json}
import sttp.tapir.Schema

import kui.contracts.KernelCodecs.given
import kui.contracts.KernelSchemas.given
import kui.contracts.consumer.GroupCodecs.given
import kui.kernel.TopicName
import kui.kernel.group.GroupState

/** One topic, reduced to the one number the dashboard draws a bar for.
  *
  * The dashboard shows the few largest topics on a cluster so that "where are this cluster's partitions" is
  * answerable at a glance. Partition count and not size: size comes from `describeLogDirs`, which is a
  * per-broker sweep over every partition, and the topic list does not have it. A bar drawn against a number
  * KUI does not have would be an invented picture, which is worse than no picture.
  */
final case class TopicMagnitudeDto(name: TopicName, partitionCount: Int)

object TopicMagnitudeDto {

  given Codec[TopicMagnitudeDto] = Codec.from(
    (cursor: HCursor) =>
      for {
        name <- cursor.get[TopicName]("name")
        partitionCount <- cursor.get[Int]("partitionCount")
      } yield TopicMagnitudeDto(name, partitionCount),
    (dto: TopicMagnitudeDto) =>
      Json.obj("name" -> dto.name.asJson, "partitionCount" -> dto.partitionCount.asJson)
  )

  given Schema[TopicMagnitudeDto] =
    Schema.derived[TopicMagnitudeDto].description("One topic and how many partitions it has")

  given CanEqual[TopicMagnitudeDto, TopicMagnitudeDto] = CanEqual.derived
}

/** How many topics a cluster has, how many partitions they hold, and the biggest few.
  *
  * ==Why `partitionCount` is optional==
  *
  * It is a sum over every topic, and the gateway computes it from one page of the topic list. When a cluster
  * has more topics than that page holds, the sum would be a sum over *some* of them — a number that looks
  * exact, is not, and gets smaller when somebody creates a topic. It is `None` in that case and the screen
  * renders a dash. `topicCount` stays, because it is the list's own total and is exact however many pages
  * there are.
  *
  * @param topicCount
  *   every topic on the cluster, internal ones included. The dashboard is an operator's view of what the
  *   broker is actually holding, and `__consumer_offsets` with fifty partitions is part of that
  * @param countedTopics
  *   how many topics the sums above were computed over. Equal to `topicCount` whenever `partitionCount` is
  *   present; it is published so that a client can say *why* the figure is missing rather than only that it
  *   is
  */
final case class TopicTotalsDto(
    topicCount: Long,
    countedTopics: Int,
    partitionCount: Option[Int],
    largest: List[TopicMagnitudeDto]
)

object TopicTotalsDto {

  /** How many topics the dashboard draws a bar for. Five is what fits beside the figures without the card
    * turning into a second topic list; the whole list is one click away on the topics screen.
    */
  val LargestShown: Int = 5

  /** The totals over one page of the topic list.
    *
    * `partitionCount` is present only when the page held every topic there is, which is the rule this whole
    * document exists to keep: a figure nobody can compute is absent, never estimated.
    */
  def of(rows: List[TopicMagnitudeDto], topicCount: Long): TopicTotalsDto =
    from(rows, Some(topicCount))(_.name, _.partitionCount)

  /** Single-pass totals over an arbitrary topic row list without allocating intermediate magnitude lists or
    * sorting all entries. Only topics entering the top [[LargestShown]] allocate a [[TopicMagnitudeDto]].
    */
  def from[A](rows: List[A], totalItems: Option[Long])(
      nameOf: A => TopicName,
      partitionsOf: A => Int
  ): TopicTotalsDto = {
    val top = new Array[TopicMagnitudeDto](LargestShown)
    var topCount = 0
    var counted = 0
    var partitionSum = 0
    var rest = rows
    while rest.nonEmpty do {
      val row = rest.head
      val partitions = partitionsOf(row)
      val name = nameOf(row)
      counted += 1
      partitionSum += partitions
      if topCount < LargestShown || ranksBefore(partitions, name, top(topCount - 1)) then {
        val magnitude = TopicMagnitudeDto(name, partitions)
        var pos = if topCount < LargestShown then topCount else LargestShown - 1
        while pos > 0 && ranksBefore(partitions, name, top(pos - 1)) do {
          top(pos) = top(pos - 1)
          pos -= 1
        }
        top(pos) = magnitude
        if topCount < LargestShown then topCount += 1
      }
      rest = rest.tail
    }
    val effectiveTopicCount = totalItems.getOrElse(counted.toLong)
    var largest: List[TopicMagnitudeDto] = Nil
    var idx = topCount - 1
    while idx >= 0 do {
      largest = top(idx) :: largest
      idx -= 1
    }
    TopicTotalsDto(
      topicCount = effectiveTopicCount,
      countedTopics = counted,
      partitionCount = Option.when(counted.toLong == effectiveTopicCount)(partitionSum),
      largest = largest
    )
  }

  private def ranksBefore(partitions: Int, name: TopicName, other: TopicMagnitudeDto): Boolean =
    partitions > other.partitionCount ||
      (partitions == other.partitionCount && name.value.compareTo(other.name.value) < 0)

  given Codec[TopicTotalsDto] = Codec.from(
    (cursor: HCursor) =>
      for {
        topicCount <- cursor.get[Long]("topicCount")
        countedTopics <- cursor.get[Int]("countedTopics")
        partitionCount <- cursor.get[Option[Int]]("partitionCount")
        largest <- cursor.getOrElse[List[TopicMagnitudeDto]]("largest")(Nil)
      } yield TopicTotalsDto(topicCount, countedTopics, partitionCount, largest),
    (dto: TopicTotalsDto) =>
      Json.obj(
        "topicCount" -> dto.topicCount.asJson,
        "countedTopics" -> dto.countedTopics.asJson,
        "partitionCount" -> dto.partitionCount.asJson,
        "largest" -> dto.largest.asJson
      )
  )

  given Schema[TopicTotalsDto] = Schema
    .derived[TopicTotalsDto]
    .description("A cluster's topic and partition totals; partitionCount is null when it could not be summed")

  given CanEqual[TopicTotalsDto, TopicTotalsDto] = CanEqual.derived
}

/** How many of a cluster's consumer groups are in one state.
  *
  * A list of pairs and not a map, so that the order the dashboard draws the chips in is the server's and is
  * the same on every load. A JSON object's member order is not something a client may rely on.
  */
final case class GroupStateCountDto(state: GroupState, count: Int)

object GroupStateCountDto {

  given Codec[GroupStateCountDto] = Codec.from(
    (cursor: HCursor) =>
      for {
        state <- cursor.get[GroupState]("state")
        count <- cursor.get[Int]("count")
      } yield GroupStateCountDto(state, count),
    (dto: GroupStateCountDto) => Json.obj("state" -> dto.state.asJson, "count" -> dto.count.asJson)
  )

  given Schema[GroupStateCountDto] =
    Schema.derived[GroupStateCountDto].description("How many consumer groups are in one lifecycle state")

  given CanEqual[GroupStateCountDto, GroupStateCountDto] = CanEqual.derived
}

/** A cluster's consumer groups, as the dashboard shows them.
  *
  * @param groupCount
  *   every group the cluster reported
  * @param byState
  *   the states that actually occur, in [[kui.kernel.group.GroupState.All]]'s order, with the states that do
  *   not occur left out. A chip reading "Dead 0" on every dashboard in the world teaches an operator to stop
  *   reading the chips
  * @param totalLag
  *   the sum of every group's lag, or `None` when any group's own lag could not be computed. Kafka reports no
  *   lag for a partition whose group has never committed and for one whose leader is unreachable, and a total
  *   that silently treated those as zero would say a cluster is keeping up at the exact moment it is not
  * @param groupsWithoutLag
  *   how many groups reported no lag, which is what makes `totalLag` absent. Published so the screen can say
  *   why rather than only showing a dash
  */
final case class GroupTotalsDto(
    groupCount: Long,
    byState: List[GroupStateCountDto],
    totalLag: Option[Long],
    groupsWithoutLag: Int
)

object GroupTotalsDto {

  /** The totals over one page of the group list.
    *
    * @param lags
    *   each group's own `totalLag`, in the same order as `states`, `None` where the group had none
    */
  def of(states: List[GroupState], lags: List[Option[Long]], groupCount: Long): GroupTotalsDto = {
    val allStates = GroupState.values
    val counts = new Array[Int](allStates.length)
    var stateCount = 0
    var restStates = states
    while restStates.nonEmpty do {
      counts(restStates.head.ordinal) += 1
      stateCount += 1
      restStates = restStates.tail
    }

    var lagCount = 0
    var missing = 0
    var lagSum = 0L
    var restLags = lags
    while restLags.nonEmpty do {
      lagCount += 1
      restLags.head match {
        case Some(lag) => lagSum += lag
        case None => missing += 1
      }
      restLags = restLags.tail
    }

    val effectiveMissing = missing + math.max(0, stateCount - lagCount)
    build(
      allStates,
      counts,
      stateCount,
      effectiveMissing,
      lagSum,
      groupCount,
      aligned = lagCount == stateCount
    )
  }

  /** Single-pass totals over an arbitrary consumer-group row list without allocating intermediate state or
    * lag lists.
    */
  def from[A](rows: List[A], totalItems: Option[Long])(
      stateOf: A => GroupState,
      lagOf: A => Option[Long]
  ): GroupTotalsDto = {
    val allStates = GroupState.values
    val counts = new Array[Int](allStates.length)
    var counted = 0
    var missing = 0
    var lagSum = 0L
    var rest = rows
    while rest.nonEmpty do {
      val row = rest.head
      counts(stateOf(row).ordinal) += 1
      counted += 1
      lagOf(row) match {
        case Some(lag) => lagSum += lag
        case None => missing += 1
      }
      rest = rest.tail
    }
    val effectiveGroupCount = totalItems.getOrElse(counted.toLong)
    build(allStates, counts, counted, missing, lagSum, effectiveGroupCount, aligned = true)
  }

  private def build(
      allStates: Array[GroupState],
      counts: Array[Int],
      counted: Int,
      missing: Int,
      lagSum: Long,
      groupCount: Long,
      aligned: Boolean
  ): GroupTotalsDto = {
    var byState: List[GroupStateCountDto] = Nil
    var idx = allStates.length - 1
    while idx >= 0 do {
      val count = counts(idx)
      if count > 0 then byState = GroupStateCountDto(allStates(idx), count) :: byState
      idx -= 1
    }
    GroupTotalsDto(
      groupCount = groupCount,
      byState = byState,
      // Absent, not zero, and absent for two different reasons that a screen renders the same way: a group
      // whose lag Kafka would not report, and a list longer than the page this was summed over.
      totalLag = Option.when(aligned && missing == 0 && counted.toLong == groupCount)(lagSum),
      groupsWithoutLag = missing
    )
  }

  given Codec[GroupTotalsDto] = Codec.from(
    (cursor: HCursor) =>
      for {
        groupCount <- cursor.get[Long]("groupCount")
        byState <- cursor.getOrElse[List[GroupStateCountDto]]("byState")(Nil)
        totalLag <- cursor.get[Option[Long]]("totalLag")
        groupsWithoutLag <- cursor.getOrElse[Int]("groupsWithoutLag")(0)
      } yield GroupTotalsDto(groupCount, byState, totalLag, groupsWithoutLag),
    (dto: GroupTotalsDto) =>
      Json.obj(
        "groupCount" -> dto.groupCount.asJson,
        "byState" -> dto.byState.asJson,
        "totalLag" -> dto.totalLag.asJson,
        "groupsWithoutLag" -> dto.groupsWithoutLag.asJson
      )
  )

  given Schema[GroupTotalsDto] = Schema
    .derived[GroupTotalsDto]
    .description("A cluster's consumer groups by state, with the total lag when every group reported one")

  given CanEqual[GroupTotalsDto, GroupTotalsDto] = CanEqual.derived
}
