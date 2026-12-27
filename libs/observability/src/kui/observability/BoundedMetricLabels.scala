package kui.observability

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/** Caps distinct values for high-cardinality metric labels (such as Kafka topic names) so an attacker or a
  * cluster with thousands of topics cannot cause unbounded Prometheus/OpenTelemetry time-series allocation
  * (SEC-04).
  *
  * Once `maxDistinct` unique label values have been observed, any new value collapses into `overflowLabel`
  * (`"_other"`), keeping memory and TSDB series strictly bounded while preserving exact labels on ordinary
  * deployments.
  */
final class BoundedMetricLabels(
    val maxDistinct: Int = BoundedMetricLabels.DefaultMaxTopics,
    val overflowLabel: String = BoundedMetricLabels.OverflowLabel
) {
  private val seen: java.util.Set[String] = ConcurrentHashMap.newKeySet[String]()
  private val count: AtomicInteger = new AtomicInteger(0)

  def bound(raw: String): String =
    if maxDistinct <= 0 then overflowLabel
    else if seen.contains(raw) then raw
    else if count.get() >= maxDistinct then overflowLabel
    else {
      val reserved = count.incrementAndGet()
      if reserved <= maxDistinct then
        if seen.add(raw) then raw
        else {
          val _ = count.decrementAndGet()
          raw
        }
      else {
        val _ = count.decrementAndGet()
        if seen.contains(raw) then raw else overflowLabel
      }
    }
}

object BoundedMetricLabels {
  val DefaultMaxTopics: Int = 256
  val OverflowLabel: String = "_other"

  def forTopics(maxDistinct: Int = DefaultMaxTopics): BoundedMetricLabels =
    new BoundedMetricLabels(maxDistinct = maxDistinct, overflowLabel = OverflowLabel)
}
