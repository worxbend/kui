package kui.message.infrastructure

import cats.effect.kernel.Temporal
import cats.syntax.all.*
import fs2.Stream

import kui.kernel.PartitionId
import kui.kernel.browse.PollBudget
import kui.kernel.error.KuiError
import kui.message.application.{RawRecord, ScanCompletion, ScanEvent}
import kui.message.domain.BrowseRequest
import kui.message.infrastructure.KafkaRecordSource.{
  assignAndSeek,
  emitBatch,
  exhausted,
  pollWithPositions,
  reachedEnd,
  saturatingAdd,
  within,
  Progress,
  Selected,
  Window
}

/** Backward window-walking engine for [[KafkaRecordSource]].
  *
  * Kafka consumers only ever move forward, so a backward browse walks each active partition in bounded
  * half-open offset windows, reads those windows forward, and merges descending-offset partition heads.
  *
  * Ordinary pages use [[batch]] to fetch up to `request.limit` candidates per partition under one assignment,
  * falling back to [[fill]] (one-offset round-robin windows) when the aggregate budget is tight or payloads
  * exceed the prefetch allowance. Every poll drain loop runs via `Temporal[F].tailRecM` for stack safety.
  */
final private[infrastructure] class BackwardWalker[F[_]: Temporal](
    consumer: BrowseConsumer[F],
    request: BrowseRequest,
    budget: PollBudget,
    tuning: BrowseTuning
) {

  import BackwardWalker.*

  def stream(windows: List[Window]): Stream[F, ScanEvent] =
    Stream
      .unfoldLoopEval(Walk(windows, emitted = 0, bytes = 0L))(step)
      .flatMap { case (records, terminal) => emitBatch(records, terminal) }

  private def step(walk: Walk): F[((List[RawRecord], Option[ScanEvent]), Option[Walk])] =
    if walk.remaining.isEmpty then
      ((Nil, Some(ScanEvent.Completed(ScanCompletion.End): ScanEvent)), Option.empty[Walk]).pure[F]
    else if exhausted(walk.emitted, walk.bytes, budget) then {
      val reason =
        if walk.emitted >= budget.recordsLeft then ScanCompletion.RecordBudget
        else ScanCompletion.ByteBudget
      ((Nil, Some(ScanEvent.Completed(reason): ScanEvent)), Option.empty[Walk]).pure[F]
    } else {
      val recordsRemaining = budget.recordsLeft - walk.emitted
      val target = aggregateChunkSize(request.limit, walk.remaining.size, recordsRemaining)

      batch(walk).flatMap {
        case Left(error) =>
          ((Nil, Some(ScanEvent.Failed(error): ScanEvent)), Option.empty[Walk]).pure[F]
        case Right(Some(answer)) => emit(answer).pure[F]
        case Right(None) =>
          fill(walk, target).map {
            case Left(error) => ((Nil, Some(ScanEvent.Failed(error): ScanEvent)), Option.empty[Walk])
            case Right(answer) => emit(answer)
          }
      }
    }

  /** Reads one request-depth window per partition with one assignment. This is the ordinary page path: Kafka
    * can return the whole bounded range in one poll instead of paying one assignment and fetch setup per
    * offset. A small aggregate record budget still uses [[fill]], whose one-offset round robin is what
    * prevents a high partition id from being starved.
    *
    * The fetched candidates are replayed in the same depth-first, partition-round-robin order as [[fill]]
    * before the byte budget is applied. The broker work is batched; the logical selection is unchanged.
    */
  private def batch(walk: Walk): F[Either[KuiError, Option[(Walk, Selected)]]] = {
    val split = walk.remaining.flatMap(_.newest(size = request.limit.toLong))
    val round = split.map((window, _) => window)
    val slots = round.foldLeft(0L)((total, window) => saturatingAdd(total, window.size))
    val recordsRemaining = math.max(0, budget.recordsLeft - walk.emitted).toLong
    val prefetchAllowance = multiplyLong(slots, CandidatePrefetchBytesPerRecord)

    if round.isEmpty || slots > recordsRemaining || prefetchAllowance > budget.bytesLeft - walk.bytes then
      Option.empty[(Walk, Selected)].asRight.pure[F]
    else
      readCandidateBatch(round, prefetchAllowance).map {
        case Left(error) => error.asLeft[Option[(Walk, Selected)]]
        case Right(None) => Option.empty[(Walk, Selected)].asRight[KuiError]
        case Right(Some((candidates, retainedBytes))) =>
          val recordsLeft = math.min(recordsRemaining, Int.MaxValue.toLong).toInt
          val bytesLeft = budget.bytesLeft - walk.bytes
          val selected =
            if candidates.sizeCompare(recordsLeft) <= 0 && retainedBytes < bytesLeft then
              Selected(candidates, retainedBytes)
            else
              within(
                inScanOrder(round, candidates),
                recordsLeft = recordsLeft,
                bytesLeft = bytesLeft
              )
          val selectedCount = selected.records.size
          val truncated = (selected.records ne candidates) && selectedCount < candidates.size
          Some(
            Walk(
              if truncated then walk.remaining
              else split.flatMap((_, below) => below),
              emitted = walk.emitted + selectedCount,
              bytes = saturatingAdd(walk.bytes, selected.bytes)
            ) -> selected
          ).asRight[KuiError]
      }
  }

  private def fill(walk: Walk, target: Int): F[Either[KuiError, (Walk, Selected)]] =
    Temporal[F].tailRecM(Fill.from(walk)) { filling =>
      if filling.remaining.isEmpty ||
        exhausted(filling.emitted, filling.bytes, budget) ||
        filling.chunkRecords >= target
      then
        Right(
          Right(
            Walk(
              filling.remaining ++ filling.deferredReversed.reverse,
              filling.emitted,
              filling.bytes
            ) ->
              Selected(filling.reversed.reverse, filling.chunkBytes)
          )
        ).pure[F]
      else {
        val room = target - filling.chunkRecords
        val (chosen, waiting) = filling.remaining.splitAt(room)
        val split = chosen.flatMap(_.newest(size = 1L))
        val round = split.map((window, _) => window)

        if round.isEmpty then Left(filling.copy(remaining = waiting)).pure[F]
        else {
          val choice = RoundChoice(chosen, waiting, split)
          readWindows(round, recordsLeft = room, bytesLeft = budget.bytesLeft - filling.bytes).map {
            case Left(error) => Right(Left(error))
            case Right(outcome) => Left(advanceFill(filling, choice, outcome))
          }
        }
      }
    }

  private def advanceFill(
      filling: Fill,
      choice: RoundChoice,
      outcome: (Selected, List[Window])
  ): Fill = {
    val (selected, unread) = outcome
    val unreadPartitions = unread.map(_.partition).toSet
    val visited = choice.split.filterNot(pair => unreadPartitions.contains(pair._1.partition))
    val untouched = choice.chosen.filter(window => unreadPartitions.contains(window.partition))
    val depths = visited.foldLeft(filling.depths)((seen, pair) =>
      seen.updated(pair._1.partition, seen.getOrElse(pair._1.partition, 0) + 1)
    )
    val (continuing, deferred) = visited
      .flatMap((_, below) => below)
      .partition(window => depths.getOrElse(window.partition, 0) < request.limit)

    Fill(
      // Partitions not chosen for this depth stay ahead of the partitions that just moved down one.
      // That is the round-robin boundary which prevents a small aggregate budget from starving the tail
      // of a high-partition assignment.
      remaining = untouched ++ choice.waiting ++ continuing,
      deferredReversed = deferred.reverse ::: filling.deferredReversed,
      depths = depths,
      emitted = filling.emitted + selected.records.size,
      bytes = saturatingAdd(filling.bytes, selected.bytes),
      reversed = selected.records.reverse ::: filling.reversed,
      chunkRecords = filling.chunkRecords + selected.records.size,
      chunkBytes = saturatingAdd(filling.chunkBytes, selected.bytes)
    )
  }

  private def emit(
      answer: (Walk, Selected)
  ): ((List[RawRecord], Option[ScanEvent]), Option[Walk]) = {
    val (next, selected) = answer
    val newestFirst = mergeHeads(selected.records)
    val more = Option.when(
      next.remaining.nonEmpty && !exhausted(next.emitted, next.bytes, budget)
    )(next)
    val terminal: Option[ScanEvent] = Option.when(more.isEmpty) {
      val reason =
        if next.remaining.isEmpty then ScanCompletion.End
        else if next.emitted >= budget.recordsLeft then ScanCompletion.RecordBudget
        else ScanCompletion.ByteBudget
      ScanEvent.Completed(reason)
    }
    ((newestFirst, terminal), more)
  }

  /** Drains several widened backward windows under one assignment.
    *
    * The retained candidate set is bounded by `request.limit * partitions` before this method is called.
    * Records are accumulated because none can be called globally newest until every partition in the
    * candidate range has answered. Kafka may transport records just outside a resumed upper bound in the same
    * poll; `holds` drops those before they enter the retained set.
    */
  private def readCandidateBatch(
      round: List[Window],
      maxRetainedBytes: Long
  ): F[Either[KuiError, Option[(List[RawRecord], Long)]]] = {
    val roundByPartition = round.map(window => window.partition -> window).toMap
    val bounds = roundByPartition.map((partition, window) => partition -> window.high)

    assignAndSeek(consumer, request.topic, round.map(window => window.partition -> window.low)).flatMap {
      case Left(error) => error.asLeft[Option[(List[RawRecord], Long)]].pure[F]
      case Right(_) => drainCandidates(roundByPartition, bounds, maxRetainedBytes)
    }
  }

  private def drainCandidates(
      roundByPartition: Map[PartitionId, Window],
      bounds: Map[PartitionId, Long],
      maxRetainedBytes: Long
  ): F[Either[KuiError, Option[(List[RawRecord], Long)]]] =
    Temporal[F].tailRecM(CandidateDrain(Progress.empty, reversed = Nil, retainedBytes = 0L)) { state =>
      if reachedEnd(state.progress, bounds) then
        Right(Some((state.reversed.reverse, state.retainedBytes)).asRight[KuiError]).pure[F]
      else
        pollWithPositions(consumer, tuning.pollTimeout).map {
          case Left(error) => Right(error.asLeft[Option[(List[RawRecord], Long)]])
          case Right((polled, positions)) =>
            val kept = polled.filter(record =>
              roundByPartition.get(record.partition).exists(_.holds(record.partition, record.offset))
            )
            val keptBytes =
              kept.foldLeft(0L)((total, record) => saturatingAdd(total, record.serialisedSize))
            val nextBytes = saturatingAdd(state.retainedBytes, keptBytes)
            if nextBytes > maxRetainedBytes then
              Right(Option.empty[(List[RawRecord], Long)].asRight[KuiError])
            else
              Left(
                CandidateDrain(
                  progress = state.progress.copy(next = positions),
                  reversed = kept.reverse ::: state.reversed,
                  retainedBytes = nextBytes
                )
              )
        }
    }

  /** Reads one bounded window on each of several partitions, to their ends.
    *
    * The one-offset windows drain one partition at a time. A completed partition is therefore unassigned
    * before it can feed records above its window while another partition is still catching up, and the
    * aggregate record and byte allowance can stop between two complete windows without creating a cursor gap.
    * Accumulation prepends into a reversed list, so the cost stays linear in the bounded result.
    */
  private def readWindows(
      round: List[Window],
      recordsLeft: Int,
      bytesLeft: Long
  ): F[Either[KuiError, (Selected, List[Window])]] =
    Temporal[F].tailRecM(WindowDrain(round, reversed = Nil, records = 0, bytes = 0L)) { draining =>
      if draining.remaining.isEmpty || draining.records >= recordsLeft || draining.bytes >= bytesLeft then
        Right(Right((Selected(draining.reversed.reverse, draining.bytes), draining.remaining))).pure[F]
      else
        readWindow(
          draining.remaining.head,
          recordRoom = recordsLeft - draining.records,
          byteRoom = bytesLeft - draining.bytes
        ).map {
          case Left(error) => Right(Left(error))
          case Right(selected) =>
            Left(
              WindowDrain(
                remaining = draining.remaining.tail,
                reversed = selected.records.reverse ::: draining.reversed,
                records = draining.records + selected.records.size,
                bytes = saturatingAdd(draining.bytes, selected.bytes)
              )
            )
        }
    }

  private def readWindow(window: Window, recordRoom: Int, byteRoom: Long): F[Either[KuiError, Selected]] =
    assignAndSeek(consumer, request.topic, List(window.partition -> window.low)).flatMap {
      case Left(error) => error.asLeft[Selected].pure[F]
      case Right(_) => drainWindow(window, recordRoom, byteRoom)
    }

  private def drainWindow(window: Window, recordRoom: Int, byteRoom: Long): F[Either[KuiError, Selected]] = {
    val bounds = Map(window.partition -> window.high)

    Temporal[F].tailRecM(SingleWindowDrain(Progress.empty, reversed = Nil, count = 0, bytes = 0L)) { state =>
      if reachedEnd(state.progress, bounds) ||
        state.count >= recordRoom ||
        state.bytes >= byteRoom
      then Right(Selected(state.reversed.reverse, state.bytes).asRight[KuiError]).pure[F]
      else
        pollWithPositions(consumer, tuning.pollTimeout).map {
          case Left(error) => Right(error.asLeft[Selected])
          case Right((polled, positions)) =>
            val selected = within(
              polled,
              recordsLeft = recordRoom - state.count,
              bytesLeft = byteRoom - state.bytes,
              include = record => window.holds(record.partition, record.offset)
            )
            Left(
              SingleWindowDrain(
                progress = state.progress.copy(next = positions),
                reversed = selected.records.reverse ::: state.reversed,
                count = state.count + selected.records.size,
                bytes = saturatingAdd(state.bytes, selected.bytes)
              )
            )
        }
    }
  }
}

private[infrastructure] object BackwardWalker {

  /** The state of a backward walk: which windows are still to be read, and how much raw input it consumed. */
  final private case class Walk(remaining: List[Window], emitted: Int, bytes: Long)

  /** A bounded backward output chunk while it is being filled one complete offset-depth at a time. */
  final private case class Fill(
      remaining: List[Window],
      deferredReversed: List[Window],
      depths: Map[PartitionId, Int],
      emitted: Int,
      bytes: Long,
      reversed: List[RawRecord],
      chunkRecords: Int,
      chunkBytes: Long
  )

  private object Fill {
    def from(walk: Walk): Fill =
      Fill(
        remaining = walk.remaining,
        deferredReversed = Nil,
        depths = Map.empty,
        emitted = walk.emitted,
        bytes = walk.bytes,
        reversed = Nil,
        chunkRecords = 0,
        chunkBytes = 0L
      )
  }

  final private case class RoundChoice(
      chosen: List[Window],
      waiting: List[Window],
      split: List[(Window, Option[Window])]
  )

  /** Aggregate state while the one-offset windows selected for a backward round drain in order. */
  final private case class WindowDrain(
      remaining: List[Window],
      reversed: List[RawRecord],
      records: Int,
      bytes: Long
  )

  final private case class CandidateDrain(
      progress: Progress,
      reversed: List[RawRecord],
      retainedBytes: Long
  )

  final private case class SingleWindowDrain(
      progress: Progress,
      reversed: List[RawRecord],
      count: Int,
      bytes: Long
  )

  /** Candidate batching is a latency optimization, never permission to speculatively read an enormous range
    * near an exhausted byte budget. Four KiB per offset keeps ordinary pages on the fast path while large
    * assignments and deliberately small budgets retain the exact one-offset walk. The actual bytes are still
    * measured; a batch whose records exceed this allowance falls back before emitting anything.
    */
  private val CandidatePrefetchBytesPerRecord: Long = 4L * 1024L

  private def multiplyLong(left: Long, right: Long): Long =
    if left <= 0L || right <= 0L then 0L
    else if left > Long.MaxValue / right then Long.MaxValue
    else left * right

  /** The order the exact one-offset walker would have accounted these candidates: newest offset depth first,
    * then the stable partition order of the current walk. Replaying that order before `within` makes a tight
    * byte budget select the same records even though Kafka fetched their windows together.
    */
  private def inScanOrder(round: List[Window], records: List[RawRecord]): List[RawRecord] = {
    val positions = round.zipWithIndex.map((window, index) => window.partition -> (window, index)).toMap
    val ordering: Ordering[RawRecord] = new Ordering[RawRecord] {
      def compare(x: RawRecord, y: RawRecord): Int = {
        val xEntry = positions(x.partition)
        val yEntry = positions(y.partition)
        val xDepth = math.max(0L, xEntry._1.high - 1L - x.offset.value)
        val yDepth = math.max(0L, yEntry._1.high - 1L - y.offset.value)
        val depthCmp = java.lang.Long.compare(xDepth, yDepth)
        if depthCmp != 0 then depthCmp
        else Integer.compare(xEntry._2, yEntry._2)
      }
    }
    records.sorted(using ordering)
  }

  /** The old backward read needed `limit` candidates from every partition to preserve newest-first order.
    * Keep that depth when the aggregate record budget can afford it, but never let multiplication by a large
    * assignment escape the request-wide cap.
    */
  private def aggregateChunkSize(limit: Int, partitions: Int, recordsRemaining: Int): Int = {
    val candidates = math.max(1L, limit.toLong) * math.max(1L, partitions.toLong)
    math.max(1L, math.min(math.max(1L, recordsRemaining.toLong), candidates)).toInt
  }

  /** Compare only partition heads; timestamps must never reorder offsets within a partition. */
  private def mergeHeads(records: List[RawRecord]): List[RawRecord] = {
    val heads = scala.collection.mutable.PriorityQueue.empty[List[RawRecord]](using PartitionHeadMax)
    records
      .groupBy(_.partition)
      .values
      .foreach(partition => heads.enqueue(partition.sorted(using OffsetDescending)))
    val result = List.newBuilder[RawRecord]
    while heads.nonEmpty do {
      val next = heads.dequeue()
      val _ = result += next.head
      if next.tail.nonEmpty then heads.enqueue(next.tail)
    }
    result.result()
  }

  /** Descending offset ordering within a single partition. */
  private val OffsetDescending: Ordering[RawRecord] = new Ordering[RawRecord] {
    def compare(x: RawRecord, y: RawRecord): Int =
      java.lang.Long.compare(y.offset.value, x.offset.value)
  }

  /** Deterministic ordering between partition heads (newest first); never applied to a whole partition. */
  private val Newest: Ordering[RawRecord] = new Ordering[RawRecord] {
    def compare(x: RawRecord, y: RawRecord): Int = {
      val ts = y.timestamp.compareTo(x.timestamp)
      if ts != 0 then ts
      else {
        val part = Integer.compare(y.partition.value, x.partition.value)
        if part != 0 then part
        else java.lang.Long.compare(y.offset.value, x.offset.value)
      }
    }
  }

  /** Ascending ordering on partition-head lists so `PriorityQueue` (a max-heap) dequeues [[Newest]] first. */
  private val PartitionHeadMax: Ordering[List[RawRecord]] = new Ordering[List[RawRecord]] {
    def compare(x: List[RawRecord], y: List[RawRecord]): Int =
      Newest.compare(y.head, x.head)
  }
}
