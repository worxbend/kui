package kui.kafka

/** A per-key result where some keys may be missing, and every missing key says why.
  *
  * One invariant makes this type worth having: `values` and `skipped` have disjoint key sets, and their union
  * is exactly the set of keys that were asked for. A key cannot vanish.
  *
  * That is the whole difference from the reference implementations, which return an empty map when a key
  * fails and leave the caller to guess whether the cluster has no log directories or simply would not say
  * (`research/kafka/admin-capabilities.md` §1, "Log dirs" and "Broker configs"). The distinction matters at
  * the pixel: "0 bytes" and "we are not allowed to look" are different screens, and only one of them should
  * make an operator start an investigation.
  */
final case class BatchResult[K, A](values: Map[K, A], skipped: Map[K, SkipReason]) {

  /** Every key that was asked about, whether or not it answered. */
  def requested: Set[K] = values.keySet ++ skipped.keySet

  def isComplete: Boolean = skipped.isEmpty

  def isEmpty: Boolean = values.isEmpty && skipped.isEmpty

  def map[B](f: A => B): BatchResult[K, B] = BatchResult(values.map((k, v) => k -> f(v)), skipped)

  /** The value, or the reason there is none. Never an `Option`, because "no value" without a reason is the
    * thing this type exists to prevent.
    */
  def get(key: K): Either[SkipReason, A] =
    values.get(key) match {
      case Some(value) => Right(value)
      case None =>
        skipped.get(key) match {
          case Some(reason) => Left(reason)
          case None => Left(SkipReason.NotFound(s"$key was not part of this request"))
        }
    }

  /** Merges two results over disjoint key sets, which is what a chunked call produces (KAFKA-006).
    *
    * A key present in both halves is a programming error rather than a data condition, so this takes the left
    * side's value silently and `combineChecked` is the version that says so.
    */
  def combine(that: BatchResult[K, A]): BatchResult[K, A] = {
    val mergedValues = BatchResult.mergeLeftBiased(values, that.values)
    // A key that succeeded anywhere is not skipped: a chunk that failed and a retry that worked
    // must not leave the key in both halves and break the disjointness invariant. Only the skipped
    // entries are walked, never the (usually far larger) value map, and an all-success merge — the
    // common case — does no subtraction at all.
    val mergedSkipped =
      if skipped.isEmpty && that.skipped.isEmpty then skipped
      else if mergedValues.isEmpty then BatchResult.mergeLeftBiased(skipped, that.skipped)
      else
        BatchResult.mergeLeftBiased(skipped, that.skipped).filterNot((key, _) => mergedValues.contains(key))

    BatchResult(mergedValues, mergedSkipped)
  }

  def combineChecked(that: BatchResult[K, A]): Either[String, BatchResult[K, A]] = {
    val overlap = requested.intersect(that.requested)

    if overlap.isEmpty then Right(combine(that))
    else
      Left(
        s"the two halves of a batch both carry ${overlap.size} key(s): " +
          overlap.toList.map(_.toString).sorted.take(5).mkString(", ")
      )
  }
}

object BatchResult {

  def empty[K, A]: BatchResult[K, A] = BatchResult(Map.empty, Map.empty)

  /** Merges a sequence of chunk results in strict linear time (`O(N)` total entries).
    *
    * Semantically identical to `parts.foldLeft(BatchResult.empty[K, A])(_.combine(_))`: the first value seen
    * for a key wins, the first skip reason seen for a key wins, and a key that succeeded in any part is never
    * retained in `skipped`. Unlike folding `combine` directly, this never re-scans the accumulated `skipped`
    * map on each chunk.
    */
  private[kafka] def combineAll[K, A](parts: Iterable[BatchResult[K, A]]): BatchResult[K, A] = {
    val mergedValues = parts.foldLeft(Map.empty[K, A]) { (acc, part) =>
      if part.values.isEmpty then acc
      else if acc.isEmpty then part.values
      else
        part.values.foldLeft(acc) { (m, entry) =>
          if m.contains(entry._1) then m else m.updated(entry._1, entry._2)
        }
    }
    val mergedSkipped =
      if mergedValues.isEmpty then
        parts.foldLeft(Map.empty[K, SkipReason]) { (acc, part) =>
          if part.skipped.isEmpty then acc
          else if acc.isEmpty then part.skipped
          else
            part.skipped.foldLeft(acc) { (m, entry) =>
              if m.contains(entry._1) then m else m.updated(entry._1, entry._2)
            }
        }
      else
        parts.foldLeft(Map.empty[K, SkipReason]) { (acc, part) =>
          if part.skipped.isEmpty then acc
          else
            part.skipped.foldLeft(acc) { (m, entry) =>
              if m.contains(entry._1) || mergedValues.contains(entry._1) then m
              else m.updated(entry._1, entry._2)
            }
        }

    BatchResult(mergedValues, mergedSkipped)
  }

  /** Assembles one result from per-key outcomes in a single pass, rather than folding one single-entry
    * `BatchResult` per key through `combine`.
    *
    * The answer is exactly what that fold would give: the first value seen for a key wins, the first reason
    * seen for a key wins, and a key that has a value anywhere is not skipped.
    */
  private[kafka] def fromOutcomes[K, A](outcomes: Iterable[(K, Either[SkipReason, A])]): BatchResult[K, A] = {
    val values = outcomes.foldLeft(Map.empty[K, A]) {
      case (acc, (key, Right(value))) if !acc.contains(key) => acc.updated(key, value)
      case (acc, _) => acc
    }
    val skipped = outcomes.foldLeft(Map.empty[K, SkipReason]) {
      case (acc, (key, Left(reason))) if !acc.contains(key) && !values.contains(key) =>
        acc.updated(key, reason)
      case (acc, _) => acc
    }

    BatchResult(values, skipped)
  }

  /** `right ++ left` — every key of `left` keeps its own value — in time proportional to the smaller side, so
    * folding many small results into one growing accumulator stays linear rather than quadratic.
    */
  private def mergeLeftBiased[K, V](left: Map[K, V], right: Map[K, V]): Map[K, V] =
    if right.isEmpty then left
    else if left.isEmpty then right
    else if right.size <= left.size then
      right.foldLeft(left) { (acc, entry) =>
        if acc.contains(entry._1) then acc else acc.updated(entry._1, entry._2)
      }
    else right ++ left

  def complete[K, A](values: Map[K, A]): BatchResult[K, A] = BatchResult(values, Map.empty)

  /** Every key failed for the same reason. A valid result, not an error: it is the shape a cluster that
    * authenticates but authorizes nothing produces, and the page it renders is a full list of brokers with a
    * lock icon on each — not an error banner.
    */
  def allSkipped[K, A](keys: Set[K], reason: SkipReason): BatchResult[K, A] =
    BatchResult(Map.empty, keys.map(_ -> reason).toMap)

  /** A deterministic rendering, so that a chunked result is reproducible and a golden file over one does not
    * flap with map iteration order.
    */
  extension [K: Ordering, A](result: BatchResult[K, A]) {
    def orderedValues: List[(K, A)] = result.values.toList.sortBy(_._1)
    def orderedSkipped: List[(K, SkipReason)] = result.skipped.toList.sortBy(_._1)
  }

  given [K, A] => CanEqual[BatchResult[K, A], BatchResult[K, A]] = CanEqual.derived
}
