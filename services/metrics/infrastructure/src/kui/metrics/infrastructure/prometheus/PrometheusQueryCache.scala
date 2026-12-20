package kui.metrics.infrastructure.prometheus

import scala.annotation.tailrec
import scala.collection.immutable.TreeMap
import scala.concurrent.duration.FiniteDuration

import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.effect.{Deferred, Ref, Resource, Temporal}
import cats.syntax.all.*

import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}

enum QueryCacheAccess {
  case Loaded, Hit, Coalesced
}

enum QueryCacheFreshness {
  case Fresh, Stale
}

final case class CachedQuery[+A](
    value: A,
    access: QueryCacheAccess,
    freshness: QueryCacheFreshness
)

/** One logical lookup, including the cache path even when the physical load failed.
  *
  * Keeping access outside the successful value lets telemetry count an owner miss and its coalesced waiters
  * exactly once without turning cache instrumentation into an effect inside the cache state machine.
  */
final case class QueryCacheLookup[+A](
    result: Either[KuiError, CachedQuery[A]],
    access: QueryCacheAccess,
    freshness: QueryCacheFreshness
)

final case class PrometheusQueryCacheStats(
    entries: Int,
    weightBytes: Long,
    inFlight: Int,
    coalescedWaiters: Int,
    closed: Boolean
)

trait PrometheusQueryCache[F[_], K, V] {
  def getOrLoad(key: K)(load: F[Either[KuiError, V]])(
      isTransient: KuiError => Boolean
  ): F[Either[KuiError, CachedQuery[V]]]

  private[prometheus] def lookup(key: K)(load: F[Either[KuiError, V]])(
      isTransient: KuiError => Boolean
  ): F[QueryCacheLookup[V]]

  def stats: F[PrometheusQueryCacheStats]
}

object PrometheusQueryCache {
  val MaxEntries: Int = 1024

  def resource[F[_]: Temporal, K, V](
      freshTtl: FiniteDuration,
      staleTtl: FiniteDuration,
      maxBytes: Long,
      weigh: V => Long,
      maxEntries: Int = MaxEntries
  ): Resource[F, PrometheusQueryCache[F, K, V]] =
    resourceWithHooks[F, K, V](
      freshTtl = freshTtl,
      staleTtl = staleTtl,
      maxBytes = maxBytes,
      weigh = weigh,
      maxEntries = maxEntries,
      beforeDispatch = None,
      beforeLoad = None
    ).map(_._1)

  private[prometheus] def resourceWithHooks[F[_]: Temporal, K, V](
      freshTtl: FiniteDuration,
      staleTtl: FiniteDuration,
      maxBytes: Long,
      weigh: V => Long,
      maxEntries: Int = MaxEntries,
      beforeDispatch: Option[F[Unit]] = None,
      beforeLoad: Option[F[Unit]] = None
  ): Resource[F, (PrometheusQueryCache[F, K, V], F[Unit])] =
    for {
      state <- Resource.eval(Ref.of[F, State[F, K, V]](State.empty))
      supervisor <- Supervisor[F](await = false)
      cache = new Impl[F, K, V](
        freshTtl,
        staleTtl,
        maxBytes.max(1L),
        maxEntries.max(1),
        weigh,
        state,
        supervisor,
        beforeDispatch,
        beforeLoad
      )
      _ <- Resource.make(Temporal[F].unit)(_ => cache.close)
    } yield (cache, cache.close)

  final private case class Entry[V](
      value: V,
      weight: Long,
      writtenAt: FiniteDuration,
      writtenSeq: Long,
      lastAccess: Long
  )

  final private case class State[F[_], K, V](
      entries: Map[K, Entry[V]],
      lru: TreeMap[Long, K],
      expiries: TreeMap[(Long, Long), K],
      inFlight: Map[K, Flight[F, V]],
      weightBytes: Long,
      sequence: Long,
      closed: Boolean
  )

  private object State {
    def empty[F[_], K, V]: State[F, K, V] =
      State(Map.empty, TreeMap.empty, TreeMap.empty, Map.empty, 0L, 0L, closed = false)
  }

  final private case class Flight[F[_], V](
      gate: Deferred[F, Either[KuiError, CachedQuery[V]]],
      waiters: Int
  )

  sealed private trait Decision[F[_], V]

  private object Decision {
    final case class Hit[F[_], V](value: V) extends Decision[F, V]
    final case class Join[F[_], V](gate: Deferred[F, Either[KuiError, CachedQuery[V]]]) extends Decision[F, V]
    final case class Load[F[_], V](gate: Deferred[F, Either[KuiError, CachedQuery[V]]]) extends Decision[F, V]
    final case class Closed[F[_], V]() extends Decision[F, V]
  }

  final private class Impl[F[_]: Temporal, K, V](
      freshTtl: FiniteDuration,
      staleTtl: FiniteDuration,
      maxBytes: Long,
      maxEntries: Int,
      weigh: V => Long,
      state: Ref[F, State[F, K, V]],
      supervisor: Supervisor[F],
      beforeDispatch: Option[F[Unit]],
      beforeLoad: Option[F[Unit]]
  ) extends PrometheusQueryCache[F, K, V] {

    def getOrLoad(key: K)(load: F[Either[KuiError, V]])(
        isTransient: KuiError => Boolean
    ): F[Either[KuiError, CachedQuery[V]]] = lookup(key)(load)(isTransient).map(_.result)

    def lookup(key: K)(load: F[Either[KuiError, V]])(
        isTransient: KuiError => Boolean
    ): F[QueryCacheLookup[V]] =
      Temporal[F].uncancelable { poll =>
        for {
          now <- Temporal[F].monotonic
          decision <- acquire(key, now)
          result <- decision match {
            case Decision.Hit(value) =>
              lookupOf(
                CachedQuery(value, QueryCacheAccess.Hit, QueryCacheFreshness.Fresh).asRight[KuiError],
                QueryCacheAccess.Hit
              ).pure[F]
            case Decision.Join(running) =>
              poll(running.get)
                .onCancel(decrementWaiter(key, running))
                .map(result => lookupOf(result, QueryCacheAccess.Coalesced))
            case Decision.Load(candidate) =>
              val dispatch = startLoad(key, candidate, load, isTransient)
              beforeDispatch.fold(dispatch)(_ *> dispatch) *>
                poll(candidate.get).map(result => lookupOf(result, QueryCacheAccess.Loaded))
            case Decision.Closed() =>
              lookupOf(cacheClosed.asLeft[CachedQuery[V]], QueryCacheAccess.Loaded).pure[F]
          }
        } yield result
      }

    private def acquire(key: K, now: FiniteDuration): F[Decision[F, V]] =
      state.get.flatMap { snapshot =>
        if snapshot.closed then (Decision.Closed(): Decision[F, V]).pure[F]
        else
          snapshot.entries.get(key) match {
            case Some(entry)
                if now - entry.writtenAt <= freshTtl &&
                  entry.lastAccess == snapshot.sequence &&
                  !hasExpired(snapshot, now) =>
              (Decision.Hit(entry.value): Decision[F, V]).pure[F]
            case Some(entry) if now - entry.writtenAt <= freshTtl =>
              tryHitOrJoinOrLoad(key, now)
            case _ if snapshot.inFlight.contains(key) =>
              tryHitOrJoinOrLoad(key, now)
            case _ =>
              allocateAndRegister(key, now)
          }
      }

    private def tryHitOrJoinOrLoad(key: K, now: FiniteDuration): F[Decision[F, V]] =
      state.modify(hitOrJoin(key, now)).flatMap {
        case Some(decision) => decision.pure[F]
        case None => allocateAndRegister(key, now)
      }

    private def allocateAndRegister(key: K, now: FiniteDuration): F[Decision[F, V]] =
      Deferred[F, Either[KuiError, CachedQuery[V]]].flatMap { candidate =>
        state.modify(register(key, candidate, now))
      }

    private def lookupOf(
        result: Either[KuiError, CachedQuery[V]],
        access: QueryCacheAccess
    ): QueryCacheLookup[V] = {
      val accessed = result.map(_.copy(access = access))
      QueryCacheLookup(
        accessed,
        access,
        accessed.toOption.fold(QueryCacheFreshness.Fresh)(_.freshness)
      )
    }

    def stats: F[PrometheusQueryCacheStats] =
      state.get.map(current =>
        PrometheusQueryCacheStats(
          current.entries.size,
          current.weightBytes,
          current.inFlight.size,
          current.inFlight.valuesIterator.map(_.waiters).sum,
          current.closed
        )
      )

    private[prometheus] def close: F[Unit] =
      Temporal[F].uncancelable { _ =>
        state
          .modify { current =>
            val pending = current.inFlight.values.map(_.gate).toList
            val next = State.empty[F, K, V].copy(closed = true)
            (next, pending)
          }
          .flatMap(_.traverse_(_.complete(Left(cacheClosed)).void))
      }

    private def decrementWaiter(
        key: K,
        gate: Deferred[F, Either[KuiError, CachedQuery[V]]]
    ): F[Unit] =
      state.update { current =>
        current.inFlight.get(key) match {
          case Some(flight) if flight.gate eq gate =>
            val updated = flight.copy(waiters = math.max(0, flight.waiters - 1))
            current.copy(inFlight = current.inFlight.updated(key, updated))
          case _ => current
        }
      }

    private def hitOrJoin(
        key: K,
        now: FiniteDuration
    )(current: State[F, K, V]): (State[F, K, V], Option[Decision[F, V]]) = {
      val live = prune(current, now)
      if live.closed then (live, Some(Decision.Closed()))
      else
        live.entries.get(key) match {
          case Some(entry) if now - entry.writtenAt <= freshTtl =>
            if entry.lastAccess == live.sequence then (live, Some(Decision.Hit(entry.value)))
            else {
              val nextSequence = live.sequence + 1L
              val touched = entry.copy(lastAccess = nextSequence)
              (
                live.copy(
                  entries = live.entries.updated(key, touched),
                  lru = (live.lru - entry.lastAccess).updated(nextSequence, key),
                  sequence = nextSequence
                ),
                Some(Decision.Hit(entry.value))
              )
            }
          case _ =>
            live.inFlight.get(key) match {
              case Some(running) =>
                val joined = running.copy(waiters = running.waiters + 1)
                (
                  live.copy(inFlight = live.inFlight.updated(key, joined)),
                  Some(Decision.Join(running.gate))
                )
              case None =>
                (live, None)
            }
        }
    }

    private def register(
        key: K,
        candidate: Deferred[F, Either[KuiError, CachedQuery[V]]],
        now: FiniteDuration
    )(current: State[F, K, V]): (State[F, K, V], Decision[F, V]) = {
      val checked = hitOrJoin(key, now)(current)
      checked._2 match {
        case Some(decision) => (checked._1, decision)
        case None =>
          val live = checked._1
          (
            live.copy(inFlight = live.inFlight.updated(key, Flight(candidate, waiters = 0))),
            Decision.Load(candidate)
          )
      }
    }

    private def isActiveGate(
        current: State[F, K, V],
        key: K,
        gate: Deferred[F, Either[KuiError, CachedQuery[V]]]
    ): Boolean =
      !current.closed && current.inFlight.get(key).exists(_.gate eq gate)

    private def startLoad(
        key: K,
        candidate: Deferred[F, Either[KuiError, CachedQuery[V]]],
        load: F[Either[KuiError, V]],
        isTransient: KuiError => Boolean
    ): F[Unit] =
      state.get.flatMap { current =>
        if !isActiveGate(current, key, candidate) then candidate.complete(Left(cacheClosed)).void
        else
          supervisor
            .supervise(runLoad(key, candidate, load, isTransient))
            .void
            .handleErrorWith(_ => clearAndComplete(key, candidate, cacheClosed))
      }

    private def runLoad(
        key: K,
        gate: Deferred[F, Either[KuiError, CachedQuery[V]]],
        load: F[Either[KuiError, V]],
        isTransient: KuiError => Boolean
    ): F[Unit] =
      Temporal[F]
        .uncancelable { poll =>
          val checkAndRun = state.get.flatMap { current =>
            if !isActiveGate(current, key, gate) then gate.complete(Left(cacheClosed)).void
            else
              poll(load.attempt).flatMap { attempt =>
                val outcome = attempt.fold(_ => Left(loadFailed), identity)
                finish(key, gate, outcome, isTransient).flatMap(result => gate.complete(result).void)
              }
          }
          beforeLoad
            .fold(checkAndRun)(_ *> checkAndRun)
            .handleErrorWith(_ => clearAndComplete(key, gate, loadFailed))
        }
        .onCancel(clearAndComplete(key, gate, loadCancelled))

    private def finish(
        key: K,
        gate: Deferred[F, Either[KuiError, CachedQuery[V]]],
        result: Either[KuiError, V],
        isTransient: KuiError => Boolean
    ): F[Either[KuiError, CachedQuery[V]]] =
      Temporal[F].monotonic.flatMap { now =>
        state.modify { current =>
          val nextInFlight =
            if current.inFlight.get(key).exists(_.gate eq gate) then current.inFlight - key
            else current.inFlight
          val withoutFlight = prune(current.copy(inFlight = nextInFlight), now)
          result match {
            case Right(value) if !withoutFlight.closed =>
              val inserted = insert(withoutFlight, key, value, now)
              (inserted, Right(CachedQuery(value, QueryCacheAccess.Loaded, QueryCacheFreshness.Fresh)))
            case Right(value) =>
              (withoutFlight, Right(CachedQuery(value, QueryCacheAccess.Loaded, QueryCacheFreshness.Fresh)))
            case Left(error) if isTransient(error) =>
              withoutFlight.entries.get(key) match {
                case Some(entry) if now - entry.writtenAt <= staleTtl =>
                  val stale = CachedQuery(entry.value, QueryCacheAccess.Loaded, QueryCacheFreshness.Stale)
                  (withoutFlight, Right(stale))
                case _ => (withoutFlight, Left(error))
              }
            case Left(error) => (withoutFlight, Left(error))
          }
        }
      }

    private def insert(current: State[F, K, V], key: K, value: V, now: FiniteDuration): State[F, K, V] = {
      val weight = weigh(value).max(1L)
      if weight > maxBytes then current
      else {
        val base = current.entries.get(key) match {
          case Some(existing) => removeEntry(current, key, existing)
          case None => current
        }
        val nextSequence = base.sequence + 1L
        val entry = Entry(value, weight, now, writtenSeq = nextSequence, lastAccess = nextSequence)
        val updated = base.copy(
          entries = base.entries.updated(key, entry),
          lru = base.lru.updated(nextSequence, key),
          expiries = base.expiries.updated((now.toNanos, nextSequence), key),
          weightBytes = saturatingAdd(base.weightBytes, weight),
          sequence = nextSequence
        )
        evict(updated)
      }
    }

    @tailrec
    private def evict(current: State[F, K, V]): State[F, K, V] =
      if current.entries.size <= maxEntries && current.weightBytes <= maxBytes then current
      else
        current.lru.headOption match {
          case Some((seq, key)) =>
            current.entries.get(key) match {
              case Some(entry) => evict(removeEntry(current, key, entry))
              case None => evict(current.copy(lru = current.lru - seq))
            }
          case None => current.copy(weightBytes = 0L)
        }

    private def hasExpired(current: State[F, K, V], now: FiniteDuration): Boolean =
      current.expiries.headOption match {
        case None => false
        case Some((_, key)) =>
          current.entries.get(key).forall(entry => now - entry.writtenAt > staleTtl)
      }

    @tailrec
    private def prune(current: State[F, K, V], now: FiniteDuration): State[F, K, V] =
      current.expiries.headOption match {
        case None => current
        case Some((expiryKey, key)) =>
          current.entries.get(key) match {
            case Some(entry) if now - entry.writtenAt > staleTtl =>
              prune(removeEntry(current, key, entry), now)
            case Some(_) => current
            case None => prune(current.copy(expiries = current.expiries - expiryKey), now)
          }
      }

    private def removeEntry(current: State[F, K, V], key: K, entry: Entry[V]): State[F, K, V] = {
      val nextEntries = current.entries - key
      val nextWeight =
        if current.weightBytes == Long.MaxValue then totalWeight(nextEntries)
        else math.max(0L, current.weightBytes - entry.weight)
      current.copy(
        entries = nextEntries,
        lru = current.lru - entry.lastAccess,
        expiries = current.expiries - ((entry.writtenAt.toNanos, entry.writtenSeq)),
        weightBytes = nextWeight
      )
    }

    private def totalWeight(entries: Map[K, Entry[V]]): Long =
      entries.valuesIterator.foldLeft(0L)((total, entry) => saturatingAdd(total, entry.weight))

    private def saturatingAdd(left: Long, right: Long): Long =
      if left > Long.MaxValue - right then Long.MaxValue else left + right

    private def clearAndComplete(
        key: K,
        gate: Deferred[F, Either[KuiError, CachedQuery[V]]],
        error: KuiError
    ): F[Unit] =
      state.update { current =>
        if current.inFlight.get(key).exists(_.gate eq gate) then
          current.copy(inFlight = current.inFlight - key)
        else current
      } *> gate.complete(Left(error)).void
  }

  private val cacheClosed: KuiError =
    InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "Prometheus query cache is closed", Nil)

  private val loadFailed: KuiError =
    InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "Prometheus query cache load failed", Nil)

  private val loadCancelled: KuiError =
    InfrastructureError.Remote(
      ErrorCode.UpstreamUnavailable,
      "Prometheus query cache load was cancelled",
      Nil
    )
}
