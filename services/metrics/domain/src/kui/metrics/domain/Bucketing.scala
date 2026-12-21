package kui.metrics.domain

import java.time.Instant

import scala.annotation.tailrec

/** The time axis every series in this service is drawn on, in one place.
  *
  * Throughput and latency are folded into buckets by two different rules — a mean of rates, and the worst of
  * a set of percentiles — but they are folded onto the *same* axis, and the axis is the part that has a wrong
  * answer which reaches a screen. A bucket boundary anchored to "now" rather than to the epoch makes a live
  * chart shiver between two polls; a series that returned only the buckets it had would draw a quiet hour on
  * a narrower axis than a busy one.
  *
  * Stated once here rather than copied per series, so that a second metric added later cannot disagree with
  * the first about where a bucket starts or how many there are.
  */
private[domain] object Bucketing {

  /** Folds samples onto `range`'s axis, ending at `endingAt`.
    *
    * @param instantOf
    *   where a sample sits on the axis. Supplied rather than required by a common supertype, because the two
    *   sample types share nothing but the fact that they were measured at a moment
    * @param bucket
    *   what one step is worth, given the samples that fell in it. It is called for **every** step, including
    *   the ones nothing fell in, which is what makes an unsampled bucket a value the caller decides rather
    *   than a hole this function leaves.
    * @return
    *   the axis's own `from` and `to` beside the buckets. Both are carried out rather than left to be
    *   derived, because a series whose every bucket is absent still has to draw a full-width axis.
    */
  def over[S, B](
      range: ThroughputRange,
      endingAt: Instant,
      samples: List[S],
      instantOf: S => Instant
  )(bucket: (Instant, List[S]) => B): (Instant, Instant, List[B]) = {
    val stepSeconds = range.step.toSeconds
    val to = floorTo(endingAt, stepSeconds).plusSeconds(stepSeconds)
    val from = to.minusSeconds(range.window.toSeconds)
    val fromEpoch = from.getEpochSecond
    val toEpoch = to.getEpochSecond

    @tailrec
    def group(remaining: List[S], acc: Map[Long, List[S]]): Map[Long, List[S]] =
      remaining match {
        case Nil => acc
        case head :: tail =>
          val at = instantOf(head)
          if !at.isBefore(from) && at.isBefore(to) then {
            val key = Math.floorDiv(at.getEpochSecond, stepSeconds) * stepSeconds
            val updated = acc.updated(key, head :: acc.getOrElse(key, Nil))
            group(tail, updated)
          } else group(tail, acc)
      }

    val byBucket = group(samples, Map.empty)

    @tailrec
    def buildBuckets(cursorEpoch: Long, acc: List[B]): List[B] =
      if cursorEpoch < fromEpoch then acc
      else {
        val start = Instant.ofEpochSecond(cursorEpoch)
        val built = bucket(start, byBucket.getOrElse(cursorEpoch, Nil))
        buildBuckets(cursorEpoch - stepSeconds, built :: acc)
      }

    val buckets =
      if fromEpoch >= toEpoch then Nil
      else buildBuckets(toEpoch - stepSeconds, Nil)

    (from, to, buckets)
  }

  /** `None` for a figure nothing in the bucket measured — which is the one arithmetic mistake this file
    * exists to prevent, since `0.0 / 0` is `NaN` and a `NaN` serialises to `null` by a route nobody chose.
    */
  def mean(values: List[Double]): Option[Double] = {
    @tailrec
    def sumFinite(remaining: List[Double], sum: Double, count: Int): Option[Double] =
      remaining match {
        case Nil =>
          if count == 0 then None
          else {
            val divisor = count.toDouble
            val direct = sum / divisor
            // Two readings near `Double.MaxValue` overflow the plain sum; dividing first keeps the mean finite.
            if direct.isFinite then Some(direct)
            else scaledMean(values, divisor, 0.0)
          }
        case head :: tail =>
          if head.isFinite then sumFinite(tail, sum + head, count + 1)
          else sumFinite(tail, sum, count)
      }

    @tailrec
    def scaledMean(remaining: List[Double], divisor: Double, acc: Double): Option[Double] =
      remaining match {
        case Nil => Option.when(acc.isFinite)(acc)
        case head :: tail =>
          if head.isFinite then scaledMean(tail, divisor, acc + head / divisor)
          else scaledMean(tail, divisor, acc)
      }

    sumFinite(values, 0.0, 0)
  }

  /** Single-pass finite mean over an extracted optional reading, avoiding intermediate boxed `List[Double]`.
    */
  def meanOf[S](samples: List[S])(extract: S => Option[Double]): Option[Double] = {
    @tailrec
    def sumFinite(remaining: List[S], sum: Double, count: Int): Option[Double] =
      remaining match {
        case Nil =>
          if count == 0 then None
          else {
            val divisor = count.toDouble
            val direct = sum / divisor
            // Two readings near `Double.MaxValue` overflow the plain sum; dividing first keeps the mean finite.
            if direct.isFinite then Some(direct)
            else scaledMean(samples, divisor, 0.0)
          }
        case head :: tail =>
          extract(head) match {
            case Some(value) if value.isFinite => sumFinite(tail, sum + value, count + 1)
            case _ => sumFinite(tail, sum, count)
          }
      }

    @tailrec
    def scaledMean(remaining: List[S], divisor: Double, acc: Double): Option[Double] =
      remaining match {
        case Nil => Option.when(acc.isFinite)(acc)
        case head :: tail =>
          extract(head) match {
            case Some(value) if value.isFinite => scaledMean(tail, divisor, acc + value / divisor)
            case _ => scaledMean(tail, divisor, acc)
          }
      }

    sumFinite(samples, 0.0, 0)
  }

  /** The largest of the readings, or `None` when there were none.
    *
    * The fold latency uses, and it is deliberately not [[mean]]: the mean of four p99s is not a p99 of
    * anything. Taking the worst one keeps the number a reader can act on — "in this five minutes, one in a
    * hundred produce requests took at least this long" is true of the maximum and true of nothing the mean
    * describes.
    *
    * Readings that are not finite numbers are not readings: a `NaN` or `Infinity` from an exporter would
    * otherwise win the fold and serialise to `null`.
    */
  def worst(values: List[Double]): Option[Double] = {
    @tailrec
    def loop(remaining: List[Double], found: Boolean, best: Double): Option[Double] =
      remaining match {
        case Nil => Option.when(found)(best)
        case head :: tail =>
          if !head.isFinite then loop(tail, found, best)
          else if !found || java.lang.Double.compare(head, best) > 0 then loop(tail, true, head)
          else loop(tail, found, best)
      }

    loop(values, found = false, best = 0.0)
  }

  /** Single-pass finite maximum over an extracted optional reading, avoiding intermediate boxed
    * `List[Double]`.
    */
  def worstOf[S](samples: List[S])(extract: S => Option[Double]): Option[Double] = {
    @tailrec
    def loop(remaining: List[S], found: Boolean, best: Double): Option[Double] =
      remaining match {
        case Nil => Option.when(found)(best)
        case head :: tail =>
          extract(head) match {
            case Some(value) if value.isFinite =>
              if !found || java.lang.Double.compare(value, best) > 0 then loop(tail, true, value)
              else loop(tail, found, best)
            case _ => loop(tail, found, best)
          }
      }

    loop(samples, found = false, best = 0.0)
  }

  /** The start of the step `at` falls in, measured from the epoch rather than from the request. */
  def floorTo(at: Instant, stepSeconds: Long): Instant =
    Instant.ofEpochSecond(Math.floorDiv(at.getEpochSecond, stepSeconds) * stepSeconds)
}
