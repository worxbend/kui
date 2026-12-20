package kui.observability

import java.util.concurrent.ConcurrentHashMap

import scala.compiletime.asMatchable

import sttp.tapir.AnyEndpoint

/** Bounded, reference-identity cache keyed by [[AnyEndpoint]].
  *
  * Tapir endpoints are immutable value trees whose structural `equals`/`hashCode` walks their inputs and
  * outputs, whereas a running server serves a fixed set of endpoint instances by identity. Keying on
  * `System.identityHashCode` and `eq` makes per-request lookups O(1), while capping entries at `maxEntries`
  * prevents unbounded growth if a caller constructs ephemeral endpoints dynamically.
  */
final private[kui] class EndpointCache[A](maxEntries: Int = EndpointCache.DefaultMaxEntries)(
    compute: AnyEndpoint => A
) {
  require(maxEntries >= 0, "maxEntries must not be negative")

  private val entries = new ConcurrentHashMap[EndpointCache.EndpointRef, EndpointCache.Entry[A]]()

  def get(endpoint: AnyEndpoint): A = {
    val ref = new EndpointCache.EndpointRef(endpoint)
    entries.getOrDefault(ref, EndpointCache.Entry.Uncached) match {
      case EndpointCache.Entry.Cached(value) => value
      case EndpointCache.Entry.Uncached =>
        val computed = compute(endpoint)
        if entries.size() < maxEntries then {
          val _ = entries.putIfAbsent(ref, EndpointCache.Entry.Cached(computed))
        }
        computed
    }
  }
}

private[kui] object EndpointCache {

  val DefaultMaxEntries: Int = 1024

  final private class EndpointRef(val endpoint: AnyEndpoint) {
    override def hashCode(): Int = System.identityHashCode(endpoint)

    override def equals(other: Any): Boolean =
      other.asMatchable match {
        case that: EndpointRef => endpoint eq that.endpoint
        case _ => false
      }
  }

  private enum Entry[+A] {
    case Uncached
    case Cached(value: A)
  }
}
