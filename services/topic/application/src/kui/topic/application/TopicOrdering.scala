package kui.topic.application

import kui.kernel.{Sort, SortOrder}
import kui.topic.domain.{TopicSortField, TopicSummary}

/** The orderings, one per sort field.
  *
  * Two rules apply to all of them, and they are the reason this is a named object rather than six inline
  * lambdas at the one call site that needs them today:
  *
  *   - **Missing values sort last in both directions.** A topic whose message count could not be computed
  *     must not float to the top when the user sorts descending by count. The rows with data are what the
  *     user asked to see, and a screenful of em dashes above them is a list that has answered a different
  *     question. This is the rule that is easy to get right in one direction and wrong in the other, which is
  *     why the suite tests each direction separately.
  *   - **The tiebreak is always the name, ascending.** Without it, two topics of equal size swap places
  *     between two identical requests, and page 2 of a "stable" list is not stable — the same row can appear
  *     on two pages and another row on none.
  */
object TopicOrdering {

  /** The order a list takes when the request named no sort field. */
  val byName: Ordering[TopicSummary] =
    (left, right) => left.name.value.compareTo(right.name.value)

  private val byNameDesc: Ordering[TopicSummary] =
    (left, right) => right.name.value.compareTo(left.name.value)

  private val byPartitionsAsc: Ordering[TopicSummary] =
    (left, right) => {
      val cmp = Integer.compare(left.partitionCount, right.partitionCount)
      if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
    }

  private val byPartitionsDesc: Ordering[TopicSummary] =
    (left, right) => {
      val cmp = Integer.compare(right.partitionCount, left.partitionCount)
      if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
    }

  private val byReplicationFactorAsc: Ordering[TopicSummary] =
    (left, right) => compareOptionalInt(left, right, left.replicationFactor, right.replicationFactor, true)

  private val byReplicationFactorDesc: Ordering[TopicSummary] =
    (left, right) => compareOptionalInt(left, right, left.replicationFactor, right.replicationFactor, false)

  private val byOutOfSyncReplicasAsc: Ordering[TopicSummary] =
    (left, right) => {
      val cmp = Integer.compare(left.outOfSyncReplicas, right.outOfSyncReplicas)
      if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
    }

  private val byOutOfSyncReplicasDesc: Ordering[TopicSummary] =
    (left, right) => {
      val cmp = Integer.compare(right.outOfSyncReplicas, left.outOfSyncReplicas)
      if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
    }

  private val bySizeAsc: Ordering[TopicSummary] =
    (left, right) => compareOptionalLong(left, right, left.sizeBytes, right.sizeBytes, true)

  private val bySizeDesc: Ordering[TopicSummary] =
    (left, right) => compareOptionalLong(left, right, left.sizeBytes, right.sizeBytes, false)

  private val byMessageCountAsc: Ordering[TopicSummary] =
    (left, right) => compareOptionalLong(left, right, left.messageCount, right.messageCount, true)

  private val byMessageCountDesc: Ordering[TopicSummary] =
    (left, right) => compareOptionalLong(left, right, left.messageCount, right.messageCount, false)

  def of(sort: Sort[TopicSortField]): Ordering[TopicSummary] =
    sort.field match {
      case TopicSortField.Name =>
        sort.order match {
          case SortOrder.Asc => byName
          case SortOrder.Desc => byNameDesc
        }
      case TopicSortField.Partitions =>
        sort.order match {
          case SortOrder.Asc => byPartitionsAsc
          case SortOrder.Desc => byPartitionsDesc
        }
      case TopicSortField.ReplicationFactor =>
        sort.order match {
          case SortOrder.Asc => byReplicationFactorAsc
          case SortOrder.Desc => byReplicationFactorDesc
        }
      case TopicSortField.OutOfSyncReplicas =>
        sort.order match {
          case SortOrder.Asc => byOutOfSyncReplicasAsc
          case SortOrder.Desc => byOutOfSyncReplicasDesc
        }
      case TopicSortField.Size =>
        sort.order match {
          case SortOrder.Asc => bySizeAsc
          case SortOrder.Desc => bySizeDesc
        }
      case TopicSortField.MessageCount =>
        sort.order match {
          case SortOrder.Asc => byMessageCountAsc
          case SortOrder.Desc => byMessageCountDesc
        }
    }

  /** Compares optional `Int` fields with absence pinned to the end regardless of direction, breaking ties by
    * ascending topic name.
    *
    * Written directly rather than via `Ordering.Option`, because `Ordering.Option` puts `None` *first* and
    * reversing it for a descending sort would move absent rows to the top.
    */
  private def compareOptionalInt(
      left: TopicSummary,
      right: TopicSummary,
      leftOpt: Option[Int],
      rightOpt: Option[Int],
      ascending: Boolean
  ): Int =
    leftOpt match {
      case None =>
        if rightOpt.isEmpty then left.name.value.compareTo(right.name.value) else 1
      case Some(a) =>
        rightOpt match {
          case None => -1
          case Some(b) =>
            val cmp = if ascending then Integer.compare(a, b) else Integer.compare(b, a)
            if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
        }
    }

  /** Compares optional `Long` fields with absence pinned to the end regardless of direction, breaking ties by
    * ascending topic name.
    */
  private def compareOptionalLong(
      left: TopicSummary,
      right: TopicSummary,
      leftOpt: Option[Long],
      rightOpt: Option[Long],
      ascending: Boolean
  ): Int =
    leftOpt match {
      case None =>
        if rightOpt.isEmpty then left.name.value.compareTo(right.name.value) else 1
      case Some(a) =>
        rightOpt match {
          case None => -1
          case Some(b) =>
            val cmp = if ascending then java.lang.Long.compare(a, b) else java.lang.Long.compare(b, a)
            if cmp != 0 then cmp else left.name.value.compareTo(right.name.value)
        }
    }
}
