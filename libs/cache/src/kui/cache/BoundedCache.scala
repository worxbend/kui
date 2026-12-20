package kui.cache

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Outcome
import cats.effect.std.Mutex
import cats.effect.syntax.all.*
import cats.effect.{Async, Clock, Deferred, Ref, Resource, Sync}
import cats.syntax.all.*
import com.github.benmanes.caffeine.cache.{Cache as CaffeineCache, Caffeine, Ticker}

import kui.kernel.ClusterId

/** What a cache is doing, for the metric and for an operator asking whether it is helping. */
final case class CacheStats(hits: Long, misses: Long, evictions: Long, size: Long)

object CacheStats {
  val empty: CacheStats = CacheStats(0L, 0L, 0L, 0L)
  given CanEqual[CacheStats, CacheStats] = CanEqual.derived
}

/** ADR-016's second primitive: many values, a maximum size, an optional time to live.
  *
  * `SnapshotCell` is the other one and answers a different question. A snapshot is *one* value that must
  * always be readable, even when stale, because a screen has to show something. This is *many* values that
  * are merely expensive to compute — a compiled CEL program, a schema fetched by id — where a miss is a short
  * wait rather than a blank page. That difference is why the two are separate types and not one type with a
  * flag: the snapshot never evicts and this one must.
  *
  * It arrives now rather than in M1 because ADR-016 ties each primitive to a named consumer and M1 had none.
  * Its two first callers ship in the same milestone: `libs/filter`'s compiled programs (10 000 entries, one
  * hour) and `libs/serde-confluent`'s schemas by id (size-bounded, no expiry — a schema id is immutable, so a
  * cached schema can never be wrong, only unused).
  *
  * **Bounds are parameters, never literals in the file.** An operator whose registry holds forty thousand
  * schemas needs a different number from one with forty, and a cache whose size is a constant is a cache they
  * cannot fix without a release.
  */
trait BoundedCache[F[_], K, V] {

  /** The value if it is present. Never loads: a caller that only wants to know is not a caller that wants to
    * wait.
    */
  def get(key: K): F[Option[V]]

  /** The value, loading it once if it is absent.
    *
    * "Once" is under concurrency too, and that is the whole reason this method exists rather than
    * `get`-then-`put` at each call site. Twenty records of a page arriving at the same missing schema must
    * produce one registry call, not twenty; the failure this prevents is a cache that turns a burst of reads
    * into a burst of upstream requests exactly when the upstream is already slow.
    *
    * A failing `load` is not cached. The next caller tries again — which is right for a network failure and
    * would be wrong only if failures were permanent, and a permanent failure is a configuration problem that
    * caching cannot help with.
    */
  def getOrLoad(key: K)(load: => F[V]): F[V]

  def put(key: K, value: V): F[Unit]

  def invalidate(key: K): F[Unit]

  /** Everything, dropped. For a profile change, where every cached value describes a system KUI is no longer
    * talking to.
    */
  def invalidateAll: F[Unit]

  def stats: F[CacheStats]
}

/** A [[BoundedCache]] whose single-flight loader can also propagate a typed failure `E` without caching it
  * and without tunneling `E` through a `Throwable`.
  *
  * Concurrent callers arriving during a miss share either a typed `Left(error)` or a raised `Throwable`
  * defect, while subsequent callers retry immediately because only `Right(value)` is stored.
  */
trait TypedBoundedCache[F[_], K, E, V] extends BoundedCache[F, K, V] {

  /** The value if present, or loads it once under concurrency, propagating typed failures `E` as `Left(e)`
    * without caching them and unexpected defects as raised `F` errors.
    */
  def getOrLoadEither(key: K)(load: => F[Either[E, V]]): F[Either[E, V]]
}

object BoundedCache {

  private enum FlightOutcome[+E, +V] {
    case Value(value: V)
    case Failed(error: E)
    case Defect(error: Throwable)
  }

  /** @param name
    *   the `cache` metric attribute: one short, stable string per *kind* of cache — `filter.programs`,
    *   `serde.registry.schemas`. Never a per-cluster value; the cluster is its own attribute, and a label
    *   whose cardinality grows with the number of clusters is how a metrics backend runs out of memory.
    * @param cluster
    *   which cluster's data this cache holds, for the metric attribute of the same name.
    * @param maxSize
    *   the entry bound. Caffeine evicts approximately at this size rather than exactly, using a frequency
    *   sketch that keeps the entries actually being used; the suite therefore asserts that the cache stays
    *   near its bound, not that it never holds `maxSize + 1` entries.
    * @param ttl
    *   how long an entry stays valid after it is written. `None` for values that cannot go stale — a schema
    *   fetched by its immutable id.
    */
  def make[F[_]: Async, K <: AnyRef, V <: AnyRef](
      name: String,
      cluster: ClusterId,
      maxSize: Long,
      ttl: Option[FiniteDuration],
      metrics: CacheMetrics[F]
  ): Resource[F, BoundedCache[F, K, V]] =
    makeImpl[F, K, V](name, cluster, maxSize, ttl, metrics).widen

  /** Creates a [[TypedBoundedCache]] with single-flight typed-error propagation via
    * [[TypedBoundedCache.getOrLoadEither]].
    */
  def makeEither[F[_]: Async, K <: AnyRef, E, V <: AnyRef](
      name: String,
      cluster: ClusterId,
      maxSize: Long,
      ttl: Option[FiniteDuration],
      metrics: CacheMetrics[F]
  ): Resource[F, TypedBoundedCache[F, K, E, V]] =
    makeEitherImpl[F, K, E, V](name, cluster, maxSize, ttl, metrics).widen

  private[cache] def makeImpl[F[_]: Async, K <: AnyRef, V <: AnyRef](
      name: String,
      cluster: ClusterId,
      maxSize: Long,
      ttl: Option[FiniteDuration],
      metrics: CacheMetrics[F]
  ): Resource[F, Impl[F, K, Nothing, V]] =
    makeEitherImpl[F, K, Nothing, V](name, cluster, maxSize, ttl, metrics)

  private[cache] def makeEitherImpl[F[_]: Async, K <: AnyRef, E, V <: AnyRef](
      name: String,
      cluster: ClusterId,
      maxSize: Long,
      ttl: Option[FiniteDuration],
      metrics: CacheMetrics[F]
  ): Resource[F, Impl[F, K, E, V]] =
    Resource.make(
      for {
        clock <- ttl.traverse(_ => Clock[F].monotonic.flatMap(d => Sync[F].delay(new AtomicLong(d.toNanos))))
        underlying <- Sync[F].delay(build[K, V](maxSize, ttl, clock))
        inFlight <- Ref.of[F, Map[K, Deferred[F, Option[FlightOutcome[E, V]]]]](Map.empty)
        lock <- Mutex[F]
      } yield new Impl[F, K, E, V](
        underlying,
        inFlight,
        clock,
        CacheMetrics.bind(metrics, name, cluster),
        lock
      )
    )(cache => cache.invalidateAll)

  /** Caffeine reads `System.nanoTime` unless it is given a ticker, and `System.nanoTime` is not the clock the
    * effect runs on. That difference is not academic: it is the difference between a time-to-live that can be
    * tested in virtual time in a millisecond and one whose only honest test takes an hour. When `ttl` is set,
    * the ticker below reads an `AtomicLong` that cache operations advance monotonically from `Clock[F]`
    * first, so expiry is decided against the effect's own clock. When `ttl` is absent, no ticker or clock
    * write is wired so hot-path lookups avoid `Clock[F].monotonic` and volatile contention completely.
    */
  private def build[K <: AnyRef, V <: AnyRef](
      maxSize: Long,
      ttl: Option[FiniteDuration],
      clock: Option[AtomicLong]
  ): CaffeineCache[K, V] = {
    val builder = Caffeine.newBuilder().maximumSize(maxSize).recordStats()
    val timed = (ttl, clock) match {
      case (Some(d), Some(c)) =>
        val ticker: Ticker = () => c.get()
        builder.ticker(ticker).expireAfterWrite(d.toMillis, TimeUnit.MILLISECONDS)
      case _ => builder
    }
    timed.build[K, V]()
  }

  final private[cache] class Impl[F[_]: Async, K <: AnyRef, E, V <: AnyRef] private[BoundedCache] (
      underlying: CaffeineCache[K, V],
      inFlight: Ref[F, Map[K, Deferred[F, Option[FlightOutcome[E, V]]]]],
      clock: Option[AtomicLong],
      metrics: CacheMetrics.Bound[F],
      lock: Mutex[F]
  ) extends TypedBoundedCache[F, K, E, V] {

    /** Monotonically advances Caffeine's ticker without moving backwards under concurrent fibers. */
    private def advanceClock(c: AtomicLong, now: Long): Unit =
      if now > c.get() then {
        val _ = c.accumulateAndGet(now, Math.max)
      }

    private def peek(key: K): F[Option[V]] =
      clock match {
        case None => Sync[F].delay(Option(underlying.getIfPresent(key)))
        case Some(c) =>
          Clock[F].monotonic.flatMap { d =>
            Sync[F].delay {
              advanceClock(c, d.toNanos)
              Option(underlying.getIfPresent(key))
            }
          }
      }

    private def writeEntry(key: K, value: V): F[Unit] =
      clock match {
        case None => Sync[F].delay(underlying.put(key, value))
        case Some(c) =>
          Clock[F].monotonic.flatMap { d =>
            Sync[F].delay {
              advanceClock(c, d.toNanos)
              underlying.put(key, value)
            }
          }
      }

    def get(key: K): F[Option[V]] =
      peek(key).flatTap {
        case Some(_) => metrics.hit
        case None => metrics.miss
      }

    def getOrLoad(key: K)(load: => F[V]): F[V] =
      peek(key).flatMap {
        case Some(value) => metrics.hit.as(value)
        case None => joinOrLoad(key)(load)
      }

    def getOrLoadEither(key: K)(load: => F[Either[E, V]]): F[Either[E, V]] =
      peek(key).flatMap {
        case Some(value) => metrics.hit.as(Right(value))
        case None => joinOrLoadEither(key)(load)
      }

    private[cache] def joinOrLoad(key: K)(load: => F[V]): F[V] =
      joinOrLoadEither(key)(load.map(Right(_))).flatMap {
        case Right(value) => Async[F].pure(value)
        case Left(_) => getOrLoad(key)(load)
      }

    /** Coordinate only callers for this key. A global lock would also prevent duplicate loads, but at the
      * cost of serializing unrelated misses behind the slowest upstream request.
      *
      * `None` is a cancelled leader: waiters retry rather than hang. A completed typed failure or defect is
      * shared with the callers that were already waiting, then removed so the next caller can recover
      * immediately.
      */
    private[cache] def joinOrLoadEither(key: K)(load: => F[Either[E, V]]): F[Either[E, V]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Option[FlightOutcome[E, V]]].flatMap { candidate =>
          lock.lock
            .surround(
              inFlight
                .modify { current =>
                  current.get(key) match {
                    case Some(running) => (current, Left(running))
                    case None => (current.updated(key, candidate), Right(()))
                  }
                }
            )
            .flatMap {
              case Left(running) =>
                poll(running.get).flatMap {
                  case Some(FlightOutcome.Value(value)) => metrics.hit.as(Right(value))
                  case Some(FlightOutcome.Failed(error)) => metrics.miss.as(Left(error))
                  case Some(FlightOutcome.Defect(failure)) =>
                    metrics.miss >> Async[F].raiseError(failure)
                  case None => poll(getOrLoadEither(key)(load))
                }

              case Right(()) =>
                // The gate is the generation token. Publication, puts, and invalidation share this short
                // lock; loaders never hold it while doing I/O, so unrelated keys still load concurrently.
                // Only entries produced by `load` (`loaded == true`) are written back to Caffeine so a
                // post-race `peek` hit never resets `expireAfterWrite`.
                def complete(outcome: Option[(FlightOutcome[E, V], Boolean)]): F[Boolean] =
                  lock.lock.surround {
                    inFlight
                      .modify { current =>
                        if current.get(key).contains(candidate) then (current - key, true)
                        else (current, false)
                      }
                      .flatMap {
                        case false => candidate.complete(None).as(false)
                        case true =>
                          outcome
                            .traverse_ {
                              case (FlightOutcome.Value(value), true) => writeEntry(key, value)
                              case _ => Async[F].unit
                            }
                            .guaranteeCase {
                              case Outcome.Succeeded(_) =>
                                candidate.complete(outcome.map(_._1)).void
                              case Outcome.Errored(err) =>
                                candidate.complete(Some(FlightOutcome.Defect(err))).void
                              case Outcome.Canceled() =>
                                candidate.complete(None).void
                            }
                            .as(true)
                      }
                  }

                // Close the race between the fast-path miss and registering this flight: an earlier leader
                // may have populated the cache before this caller won the empty slot.
                val readThrough: F[(FlightOutcome[E, V], Boolean)] =
                  peek(key).flatMap {
                    case Some(value) => metrics.hit.as((FlightOutcome.Value(value), false))
                    case None =>
                      metrics.miss >> load.attempt.map {
                        case Right(Right(value)) => (FlightOutcome.Value(value), true)
                        case Right(Left(error)) => (FlightOutcome.Failed(error), false)
                        case Left(defect) => (FlightOutcome.Defect(defect), false)
                      }
                  }

                poll(readThrough.attempt)
                  .onCancel(complete(None).void)
                  .flatMap {
                    case Left(defect) =>
                      complete(Some((FlightOutcome.Defect(defect), false))).flatMap {
                        case true => Async[F].raiseError(defect)
                        case false => poll(getOrLoadEither(key)(load))
                      }
                    case Right(loaded) =>
                      complete(Some(loaded)).flatMap {
                        case true =>
                          loaded._1 match {
                            case FlightOutcome.Value(value) => Async[F].pure(Right(value))
                            case FlightOutcome.Failed(error) => Async[F].pure(Left(error))
                            case FlightOutcome.Defect(defect) => Async[F].raiseError(defect)
                          }
                        case false => poll(getOrLoadEither(key)(load))
                      }
                  }
            }
        }
      }

    def put(key: K, value: V): F[Unit] = Async[F].uncancelable { _ =>
      lock.lock.surround {
        inFlight.modify(current => (current - key, current.get(key))).flatMap { old =>
          writeEntry(key, value).guarantee(old.traverse_(_.complete(None).void))
        }
      }
    }

    def invalidate(key: K): F[Unit] = Async[F].uncancelable { _ =>
      lock.lock.surround {
        inFlight.modify(current => (current - key, current.get(key))).flatMap { old =>
          Sync[F].delay(underlying.invalidate(key)).guarantee(old.traverse_(_.complete(None).void))
        }
      }
    }

    def invalidateAll: F[Unit] = Async[F].uncancelable { _ =>
      lock.lock.surround {
        inFlight.getAndSet(Map.empty).flatMap { old =>
          Sync[F]
            .delay(underlying.invalidateAll())
            .guarantee(old.values.toList.traverse_(_.complete(None).void))
        }
      }
    }

    def stats: F[CacheStats] = {
      def readStats: CacheStats = {
        // Caffeine's own counters are approximate under concurrency and are enough for this: the numbers
        // exist to tell an operator whether the cache is helping, not to balance a ledger. `cleanUp` is
        // called first so that an eviction that has been decided but not yet applied is counted, which is
        // what makes `evictsAtTheBound` assertable rather than timing-dependent.
        underlying.cleanUp()
        val recorded = underlying.stats()
        CacheStats(
          hits = recorded.hitCount(),
          misses = recorded.missCount(),
          evictions = recorded.evictionCount(),
          size = underlying.estimatedSize()
        )
      }

      clock match {
        case None => Sync[F].delay(readStats)
        case Some(c) =>
          Clock[F].monotonic.flatMap { d =>
            Sync[F].delay {
              advanceClock(c, d.toNanos)
              readStats
            }
          }
      }
    }
  }
}
