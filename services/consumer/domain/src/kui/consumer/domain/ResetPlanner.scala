package kui.consumer.domain

import java.time.Instant

import scala.annotation.tailrec

import kui.kernel.{GroupId, Offset, TopicPartition}

/** Every rule of KIP-122, and every rule the reference products learned, in one pure function.
  *
  * Pure on purpose. The most consequential arithmetic in the milestone — where a running application will
  * start reading — is decided by a function whose inputs are a record and whose output is a value, so every
  * one of its rules is reachable by a constructor call rather than by arranging a broker into a state.
  *
  * The planner refuses rather than partially plans. A leaderless partition fails the whole reset, which is
  * what `failOnUnknownLeader = true` means in the reference: a partial reset leaves a group where nobody
  * asked for it, and the operator finds out when one partition replays and the others do not.
  */
object ResetPlanner {

  def plan(
      group: GroupId,
      scope: ResetScope,
      spec: ResetSpec,
      window: OffsetWindow,
      now: Instant
  ): Either[ResetRefusal, ResetPlan] = {
    val partitions = scope.partitions

    val offline = partitions.intersect(window.leaderless)
    val unknown =
      partitions.filterNot(partition => window.begin.contains(partition) && window.end.contains(partition))

    if partitions.isEmpty then Left(ResetRefusal.NoPartitionsInScope)
    else if offline.nonEmpty then Left(ResetRefusal.Leaderless(offline))
    else if unknown.nonEmpty then Left(ResetRefusal.UnknownPartition(unknown -- offline))
    else {
      // Sorted, so that the same inputs produce a byte-identical plan: the plan is signed into a
      // token (ADR-045), and a set's iteration order would make the same reset produce two tokens.
      @tailrec
      def loop(
          remaining: List[TopicPartition],
          plannedRev: List[PlannedPartition],
          warningsRev: List[ResetWarning],
          settledRev: List[ResetWarning]
      ): Either[ResetRefusal, ResetPlan] =
        remaining match {
          case Nil =>
            Right(
              ResetPlan(
                group = group,
                scope = scope,
                spec = spec,
                partitions = plannedRev.reverse,
                warnings = prependReversed(warningsRev, settledRev.reverse),
                computedAt = now
              )
            )
          case partition :: tail =>
            planOne(partition, spec, window) match {
              case Left(refusal) => Left(refusal)
              case Right((one, said)) =>
                val nextWarningsRev = prependReversed(said, warningsRev)
                val nextSettledRev =
                  if one.current.contains(one.proposed) then
                    ResetWarning.NoChange(one.partition) :: settledRev
                  else settledRev
                loop(tail, one :: plannedRev, nextWarningsRev, nextSettledRev)
            }
        }

      loop(partitions.toList.sorted, Nil, Nil, Nil)
    }
  }

  /** One partition, one mode. Every branch ends in a clamp, so nothing below can propose an offset the
    * partition does not hold.
    */
  private def planOne(
      partition: TopicPartition,
      spec: ResetSpec,
      window: OffsetWindow
  ): Either[ResetRefusal, (PlannedPartition, List[ResetWarning])] = {
    val begin = window.begin.getOrElse(partition, Offset.unsafe(0L))
    val end = window.end.getOrElse(partition, begin)
    val current = window.committed.get(partition)

    val proposal: Either[ResetRefusal, (BigInt, Boolean, List[ResetWarning])] = spec match {
      case ResetSpec.ToEarliest => Right((BigInt(begin.value), false, Nil))
      case ResetSpec.ToLatest => Right((BigInt(end.value), false, Nil))

      case ResetSpec.ToTimestamp(_) | ResetSpec.ByDuration(_) =>
        window.atTimestamp.get(partition).flatten match {
          case Some(at) => Right((BigInt(at.value), false, Nil))
          // KIP-122: no record at or after that time means the end of the partition. That is
          // "skip everything", so it is warned about rather than quietly applied.
          case None =>
            Right((BigInt(end.value), false, List(ResetWarning.TimestampBeyondEnd(partition, end))))
        }

      case ResetSpec.ToOffsets(offsets) =>
        offsets.get(partition) match {
          case Some(requested) => Right((BigInt(requested.value), true, Nil))
          // A mode that names offsets per partition and names none for this one leaves it where it
          // is, rather than inventing a target for a partition the operator did not mention.
          case None => Right((BigInt(current.getOrElse(begin).value), false, Nil))
        }

      case ResetSpec.ShiftBy(records) =>
        val from = current.getOrElse(begin)
        val warned =
          if current.isEmpty then List(ResetWarning.ShiftedFromBeginning(partition)) else Nil
        // Exact arbitrary-precision arithmetic: `from.value + records` overflows signed 64-bit `Long`
        // for large positive or negative shifts, and shifting back past `0` must clamp to `begin`
        // while still emitting `ResetWarning.Clamped`.
        Right((BigInt(from.value) + BigInt(records), false, warned))
    }

    proposal.flatMap { (raw, refuseNegative, warnings) =>
      if refuseNegative && raw < BigInt(0L) then Left(ResetRefusal.NegativeResult(partition))
      else {
        val beginBig = BigInt(begin.value)
        val endBig = BigInt(end.value)
        val clamped = raw.min(endBig).max(beginBig).toLong
        val outOfBounds = raw < beginBig || raw > endBig
        val clampWarning =
          Option.when(outOfBounds) {
            val reportedRequested = raw.max(BigInt(0L)).min(BigInt(Long.MaxValue)).toLong
            ResetWarning.Clamped(partition, Offset.unsafe(reportedRequested), Offset.unsafe(clamped))
          }

        val combinedWarnings = clampWarning match {
          case None => warnings
          case Some(clampedWarning) =>
            if warnings.isEmpty then clampedWarning :: Nil
            else warnings ::: (clampedWarning :: Nil)
        }

        Right(
          (
            PlannedPartition(
              partition = partition,
              current = current,
              proposed = Offset.unsafe(clamped),
              delta = current.map(at => clamped - at.value)
            ),
            combinedWarnings
          )
        )
      }
    }
  }

  /** The instant a `ByDuration` spec resolves to.
    *
    * Exposed because the caller has to resolve it *before* it can ask the cluster for offsets at that time,
    * and because `ByDuration(2.hours)` and `ToTimestamp(now - 2.hours)` must plan identically — one rule, one
    * place, rather than a subtraction in the use case and another one here.
    */
  def timestampOf(spec: ResetSpec, now: Instant): Option[Instant] = spec match {
    case ResetSpec.ToTimestamp(at) => Some(at)
    case ResetSpec.ByDuration(back) =>
      val backMillis = back.toMillis
      val resolved =
        if now.isBefore(Instant.EPOCH) && backMillis >= 0L then Instant.EPOCH
        else {
          val candidate = now.minusMillis(backMillis)
          if candidate.isBefore(Instant.EPOCH) then Instant.EPOCH else candidate
        }
      Some(resolved)
    case ResetSpec.ToEarliest | ResetSpec.ToLatest | ResetSpec.ToOffsets(_) | ResetSpec.ShiftBy(_) => None
  }

  @tailrec
  private def prependReversed[A](prefix: List[A], suffix: List[A]): List[A] =
    prefix match {
      case Nil => suffix
      case head :: tail => prependReversed(tail, head :: suffix)
    }
}
