package kui.gateway.application.capability

import java.time.Instant
import java.util.HashSet as JHashSet

import scala.collection.immutable.Queue as ScalaQueue
import scala.util.control.{NoStackTrace, NonFatal}

import cats.effect.kernel.{Async, Clock, Deferred, Ref, Resource}
import cats.effect.std.{Semaphore, Supervisor}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.UpDownCounter

import kui.contracts.capability.{CapabilityChange, CapabilityEntry, CapabilityKey, CapabilityState}
import kui.kernel.ServiceId
import kui.observability.{MetricNames, Telemetry}

/** What KUI can do right now, per service and per cluster, and every change to it.
  *
  * One place knows whether a feature is available, degraded, unavailable-since-when, or simply not
  * configured. The sidebar dims from here, the fallback panels are chosen from here, and the "retry now"
  * button pokes this. `ARCHITECTURE.md` §4.5 and §6 describe it; ADR-039 decides what it computes.
  *
  * ==Why the registry may never fail==
  *
  * `report` is total and swallows nothing important: an unexpected combination of inputs folds to a degraded
  * state rather than throwing, because a registry that crashed would take the shell's navigation with it and
  * turn a single broken service into a broken product. That is the failure mode this whole component exists
  * to prevent, so it must not be the component's own failure mode.
  */
trait CapabilityRegistry[F[_]] {

  /** Everything known right now. Used to answer `GET /api/v1/capabilities` and as the first event of the
    * change stream, so that a subscriber never has to guess what it missed before it connected.
    */
  def snapshot: F[Map[CapabilityKey, CapabilityState]]

  /** The same thing, with the instant each state was last decided.
    *
    * The wire shape carries `updatedAt` per entry, and stamping every entry with "now" when the document is
    * rendered would answer a different question -- "when did you ask?" rather than "when did this last
    * change?" -- while looking identical. A user comparing two entries to see which broke first would get a
    * wrong answer.
    */
  def entries: F[List[CapabilityEntry]]

  def state(key: CapabilityKey): F[CapabilityState]

  /** Every transition, from the moment of subscription onwards.
    *
    * A subscriber that stops reading loses its own oldest events and nothing else: it cannot slow the
    * registry down, and it cannot slow another subscriber down. A browser tab that a laptop suspended
    * mid-stream must not be able to stall the sidebar of everyone else in the building.
    */
  def changes: Stream[F, CapabilityChange]

  /** The same subscription, with its lifetime made explicit.
    *
    * A caller that needs to read the snapshot *and* receive every change from that instant on has to open the
    * subscription first and read the snapshot inside it; otherwise a change landing between the two is lost,
    * and the client's view drifts from the registry with nothing to correct it. `changes` cannot express that
    * ordering, because it opens and closes the subscription around its own stream.
    */
  def subscribe: Resource[F, Stream[F, CapabilityChange]]

  /** Records what the pollers and feeds observed. Total: it never fails and never blocks.
    *
    * @param name
    *   the display name of the thing this key is about, when the caller knows one. Remembered per key and
    *   carried on every entry the registry publishes, so the browser's cluster switcher can show an
    *   operator's own name for a cluster rather than its slug. A later report that knows no name leaves the
    *   remembered one alone: a circuit-breaker feed knows a key's health and nothing about its name, and
    *   letting it blank the label would make the switcher flip between the name and the slug as breakers
    *   opened and closed.
    */
  def report(key: CapabilityKey, state: CapabilityState, name: Option[String] = None): F[Unit]

  /** Forces an immediate re-check of one service and returns once its state has been recomputed, so the UI's
    * "Retry now" button is honest rather than decorative.
    */
  def probeNow(service: ServiceId): F[Unit]

  /** Hands the registry the poller's trigger.
    *
    * The registry and the poller each need the other: the poller reports into the registry, and `probeNow`
    * has to make the poller poll. Rather than merge two components that have nothing else in common, the
    * cycle is cut here, once, at construction time. Before it is called, `probeNow` is a no-op that returns
    * successfully — which is the right answer for a deployment with no poller at all.
    */
  def attachProbe(probe: ServiceId => F[Unit]): F[Unit]
}

object CapabilityRegistry {

  /** Default cap on concurrent capability stream subscribers per gateway instance.
    *
    * Each subscriber holds its own bounded mailbox queue and is traversed on every committed capability
    * transition; bounding concurrency prevents unbounded heap and lock-hold growth under connection floods.
    */
  val DefaultMaxSubscribers: Int = 1024

  /** Raised when a new capability subscription arrives while `maxSubscribers` connections are already active.
    */
  final case class SubscriberLimitExceeded(limit: Int)
      extends RuntimeException(s"capability subscriber limit ($limit) reached")
      with NoStackTrace

  def resource[F[_]: Async](
      config: RegistryConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, CapabilityRegistry[F]] =
    resource(config, telemetry, logger, DefaultMaxSubscribers)

  /** Same as [[resource]], with an explicit upper bound on concurrent stream subscribers. */
  def resource[F[_]: Async](
      config: RegistryConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      maxSubscribers: Int
  ): Resource[F, CapabilityRegistry[F]] = {
    val subscriberLimit = math.max(1, maxSubscribers)
    for {
      supervisor <- Supervisor[F](await = false)
      gauge <- Resource.eval(stateGauge[F](telemetry))
      // One permit, held across the whole decide-then-commit sequence. Reading the state and writing
      // it back are several effects apart, so two reports about the same key that overlap would each
      // decide against the same `previous`: the gauge would be decremented twice for one increment and
      // one of the two published changes would name a `previous` that was never a committed state.
      lock <- Resource.eval(Semaphore[F](1))
      subscriberSlots <- Resource.eval(Semaphore[F](subscriberLimit.toLong))
      states <- Resource.eval(Ref.of[F, Map[CapabilityKey, CapabilityEntry]](Map.empty))
      pending <- Resource.eval(Ref.of[F, Map[CapabilityKey, PendingOutage[F]]](Map.empty))
      nextPendingToken <- Resource.eval(Ref.of[F, Long](0L))
      subscribers <- Resource.eval(Ref.of[F, Option[Map[Long, Subscriber[F]]]](Some(Map.empty)))
      nextId <- Resource.eval(Ref.of[F, Long](0L))
      probe <- Resource.eval(Ref.of[F, ServiceId => F[Unit]](_ => Async[F].unit))
      names <- Resource.eval(Ref.of[F, Map[CapabilityKey, String]](Map.empty))
      // Allocated last so LIFO release closes subscribers and cancels pending debounce timers under `lock`
      // before `supervisor` shuts down.
      closed <- Resource.make(Ref.of[F, Boolean](false)) { flag =>
        lock.permit.surround {
          for {
            _ <- flag.set(true)
            active <- subscribers.getAndSet(None)
            _ <- active.toList.flatMap(_.values).traverse_(_.close.recover { case NonFatal(_) => () })
            held <- pending.getAndSet(Map.empty)
            _ <- held.values.toList.traverse_(_.cancel.recover { case NonFatal(_) => () })
          } yield ()
        }
      }
    } yield new Impl[F](
      config,
      logger,
      supervisor,
      lock,
      subscriberSlots,
      subscriberLimit,
      gauge,
      states,
      pending,
      nextPendingToken,
      subscribers,
      nextId,
      probe,
      names,
      closed
    )
  }

  private enum TakeStep {
    case Emit(change: CapabilityChange)
    case Closed
    case Retry
  }

  final private case class MailboxState[F[_]](
      items: ScalaQueue[CapabilityChange],
      size: Int,
      closed: Boolean,
      waiter: Option[Deferred[F, Unit]]
  )

  /** Lock-free single-consumer bounded coalescing mailbox (following `DropOldestBuffer` in
    * `kui.http.sse.Sse`).
    *
    * Normal-path enqueue is O(1). On overflow, a single atomic `Ref.modify` collapses queued items + the
    * incoming change down to at most the latest change per key in causal order; only if the number of
    * distinct keys exceeds `maxSize` are oldest distinct entries dropped and counted. `close` flips `closed`
    * without occupying a queue slot, avoiding any EOF-sentinel ordering race or release deadlock.
    */
  final private class Subscriber[F[_]: Async](
      maxSize: Int,
      state: Ref[F, MailboxState[F]]
  ) {

    def offer(change: CapabilityChange): F[Int] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, (0, None))
            else if current.size < maxSize then
              (
                current.copy(
                  items = current.items.enqueue(change),
                  size = current.size + 1,
                  waiter = None
                ),
                (0, current.waiter)
              )
            else {
              val collapsed = Subscriber.coalesceQueue(current.items, current.size, change, maxSize)
              (
                current.copy(
                  items = collapsed._1,
                  size = collapsed._2,
                  waiter = None
                ),
                (collapsed._3, current.waiter)
              )
            }
          }
          .flatMap { case (dropped, waiter) =>
            waiter.traverse_(_.complete(()).void).as(dropped)
          }
      }

    def close: F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, None)
            else (current.copy(closed = true, waiter = None), current.waiter)
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def take: F[Option[CapabilityChange]] =
      takeStep.flatMap {
        case TakeStep.Emit(change) => Async[F].pure(Some(change))
        case TakeStep.Closed => Async[F].pure(None)
        case TakeStep.Retry => take
      }

    private def takeStep: F[TakeStep] =
      state
        .modify { current =>
          current.items.dequeueOption match {
            case Some((head, rest)) =>
              (current.copy(items = rest, size = current.size - 1), TakeStep.Emit(head))
            case None if current.closed =>
              (current, TakeStep.Closed)
            case None =>
              (current, TakeStep.Retry)
          }
        }
        .flatMap {
          case TakeStep.Retry => awaitWake
          case done => Async[F].pure(done)
        }

    private def awaitWake: F[TakeStep] =
      Async[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { signal =>
          state
            .modify { current =>
              current.items.dequeueOption match {
                case Some((head, rest)) =>
                  (current.copy(items = rest, size = current.size - 1), TakeStep.Emit(head))
                case None if current.closed =>
                  (current, TakeStep.Closed)
                case None =>
                  (current.copy(waiter = Some(signal)), TakeStep.Retry)
              }
            }
            .flatMap {
              case TakeStep.Retry =>
                poll(signal.get)
                  .onCancel(
                    state.update(current =>
                      if current.waiter.exists(_ eq signal) then current.copy(waiter = None) else current
                    )
                  )
                  .as(TakeStep.Retry)
              case done => Async[F].pure(done)
            }
        }
      }
  }

  private object Subscriber {
    def make[F[_]: Async](maxSize: Int): F[Subscriber[F]] =
      Ref
        .of[F, MailboxState[F]](MailboxState(ScalaQueue.empty, size = 0, closed = false, waiter = None))
        .map(new Subscriber[F](math.max(1, maxSize), _))

    /** Deduplicates `existing :+ incoming` keeping at most the latest change per key in causal order, then
      * bounds the result to `maxSize` slots (returning `(queue, size, droppedCount)`).
      */
    def coalesceQueue(
        existing: ScalaQueue[CapabilityChange],
        existingSize: Int,
        incoming: CapabilityChange,
        maxSize: Int
    ): (ScalaQueue[CapabilityChange], Int, Int) = {
      val len = existingSize + 1
      val buf = new Array[CapabilityChange](len)
      var idx = 0
      val iter = existing.iterator
      while iter.hasNext && idx < existingSize do {
        buf(idx) = iter.next()
        idx += 1
      }
      buf(idx) = incoming
      val actualLen = idx + 1

      val seen = new JHashSet[CapabilityKey](actualLen * 2)
      var write = actualLen - 1
      var read = actualLen - 1
      while read >= 0 do {
        val item = buf(read)
        if seen.add(item.entry.key) then {
          buf(write) = item
          write -= 1
        }
        read -= 1
      }

      val firstKept = write + 1
      val distinctCount = actualLen - firstKept
      val dropped = math.max(0, distinctCount - maxSize)
      val start = firstKept + dropped
      val keptCount = actualLen - start
      val builder = ScalaQueue.newBuilder[CapabilityChange]
      var k = start
      while k < actualLen do {
        builder += buf(k)
        k += 1
      }
      (builder.result(), keptCount, dropped)
    }
  }

  private def stateGauge[F[_]: Async](telemetry: Telemetry[F]): F[UpDownCounter[F, Long]] =
    telemetry
      .meter("kui.gateway.capability")
      .flatMap(
        _.upDownCounter[Long](MetricNames.CapabilityState)
          .withDescription("How many capability keys are currently in each state")
          .create
      )

  final private case class PendingOutage[F[_]](
      state: CapabilityState,
      token: Long,
      cancel: F[Unit]
  )

  final private class Impl[F[_]: Async](
      config: RegistryConfig,
      logger: StructuredLogger[F],
      supervisor: Supervisor[F],
      lock: Semaphore[F],
      subscriberSlots: Semaphore[F],
      subscriberLimit: Int,
      gauge: UpDownCounter[F, Long],
      states: Ref[F, Map[CapabilityKey, CapabilityEntry]],
      pending: Ref[F, Map[CapabilityKey, PendingOutage[F]]],
      nextPendingToken: Ref[F, Long],
      subscribers: Ref[F, Option[Map[Long, Subscriber[F]]]],
      nextId: Ref[F, Long],
      probe: Ref[F, ServiceId => F[Unit]],
      names: Ref[F, Map[CapabilityKey, String]],
      closed: Ref[F, Boolean]
  ) extends CapabilityRegistry[F] {

    def snapshot: F[Map[CapabilityKey, CapabilityState]] = states.get.map(_.view.mapValues(_.state).toMap)

    def entries: F[List[CapabilityEntry]] =
      states.get.map(
        _.values.toList.sortBy(entry => (entry.key.service.value, entry.key.cluster.map(_.value)))
      )

    def state(key: CapabilityKey): F[CapabilityState] =
      states.get.map(_.get(key).fold(CapabilityState.NotConfigured)(_.state))

    def attachProbe(next: ServiceId => F[Unit]): F[Unit] = probe.set(next)

    def probeNow(service: ServiceId): F[Unit] = probe.get.flatMap(_.apply(service))

    def report(key: CapabilityKey, next: CapabilityState, name: Option[String]): F[Unit] =
      lock.permit.surround {
        Async[F].uncancelable { _ =>
          closed.get.flatMap {
            case true => Async[F].unit
            case false =>
              rememberName(key, name) *> Clock[F].realTimeInstant.flatMap { now =>
                decide(key, next, name).flatMap {
                  // Any report other than the outage itself cancels a pending outage and its timer fiber.
                  // Without this, a service that failed once and recovered inside the debounce window would
                  // still be published as down when the window closed -- or a stale timer could prematurely
                  // commit a subsequent transient outage before its own debounce window elapsed.
                  case Decision.Ignore => clearPending(key)
                  case Decision.UpdateName(entry, resolvedName) =>
                    commitNameUpdate(key, entry, resolvedName, now)
                  case Decision.Publish(previous) => commit(key, next, previous, now)
                  case Decision.Hold => hold(key, next)
                }
              }
          }
        }
      }

    /** Whether this report is news, and if so whether it may be published at once (ADR-039 §4).
      *
      * Slow to fail, instant to recover. A single dropped readiness poll is not an outage and publishing it
      * as one makes the sidebar flicker; waiting one interval costs ten seconds of notice on a real outage,
      * which nobody notices against the outage itself. Recovery is the opposite: someone is staring at a
      * fallback panel waiting for exactly this, so it goes out immediately.
      */
    private def decide(key: CapabilityKey, next: CapabilityState, name: Option[String]): F[Decision] =
      (states.get, names.get).mapN { (current, known) =>
        val resolvedName = name.orElse(known.get(key))
        current.get(key) match {
          case Some(entry) if entry.state == next =>
            if entry.name == resolvedName then Decision.Ignore
            else Decision.UpdateName(entry, resolvedName)
          case Some(entry) if isOutage(next) && entry.state == CapabilityState.Available =>
            Decision.Hold
          case existing =>
            Decision.Publish(existing.map(_.state))
        }
      }

    private def isOutage(state: CapabilityState): Boolean =
      state match {
        case CapabilityState.Unavailable(_, _, _) => true
        case _ => false
      }

    /** Remembers the pending outage and, one debounce later, publishes it if the same outage generation is
      * still pending.
      *
      * The fiber is supervised so that releasing the registry cancels it; a pending outage that outlived its
      * registry would publish into a closed topic.
      */
    private def hold(key: CapabilityKey, next: CapabilityState): F[Unit] =
      pending.get.flatMap { held =>
        held.get(key) match {
          case Some(existing) =>
            // A service that is failing on every proxied request reports the same outage many times a
            // second, and each report carries a freshly stamped `since` because the committed state is
            // still `Available`, so `CapabilityFold.stickySince` has nothing to be sticky about. The
            // pending entry is where the outage first became known, so `since` is taken from it and the
            // later report only refreshes the reason and message while keeping the original timer and
            // generation token.
            pending.update(_.updated(key, existing.copy(state = carrySince(existing.state, next))))
          case None =>
            // One timer per pending outage generation, not one per report. Supervised so that releasing the
            // registry cancels it; a pending outage that outlived its registry would publish into a closed
            // topic.
            for {
              token <- nextPendingToken.getAndUpdate(_ + 1L)
              supervised <- supervisor
                .supervise(Async[F].sleep(config.debounce) *> confirm(key, token))
                .map(Some(_))
                .recover { case _: IllegalStateException => None }
              _ <- supervised.traverse_(fiber =>
                pending.update(_.updated(key, PendingOutage(next, token, fiber.cancel)))
              )
            } yield ()
        }
      }

    /** Removes any pending outage for `key` and cancels its superseded debounce fiber best-effort. */
    private def clearPending(key: CapabilityKey): F[Unit] =
      pending
        .modify(held => (held - key, held.get(key)))
        .flatMap(_.traverse_(_.cancel.recover { case NonFatal(_) => () }))

    /** Keeps the instant an outage began while its reason is allowed to change underneath it.
      *
      * A refused connection that becomes an open circuit is the same outage; restarting the clock would
      * answer "when did we last notice?" rather than "how long has this been broken?".
      */
    private def carrySince(held: CapabilityState, next: CapabilityState): CapabilityState =
      (held, next) match {
        case (CapabilityState.Unavailable(_, _, since), CapabilityState.Unavailable(reason, message, _)) =>
          CapabilityState.Unavailable(reason, message, since)
        case _ => next
      }

    /** Publishes the pending outage for `key` once its debounce window has closed, iff the entry still
      * matches `expectedToken`.
      *
      * It deliberately compares the monotonic generation token rather than the exact `CapabilityState` value:
      * repeated reports of the same ongoing outage update the message/reason in place while keeping the same
      * token, whereas a recovery followed by a later outage receives a fresh token so an older timer that
      * raced with cancellation can never prematurely commit the newer outage.
      */
    private def confirm(key: CapabilityKey, expectedToken: Long): F[Unit] =
      lock.permit.surround {
        Async[F].uncancelable { _ =>
          closed.get.flatMap {
            case true => Async[F].unit
            case false =>
              pending
                .modify { held =>
                  held.get(key) match {
                    case Some(entry) if entry.token == expectedToken => (held - key, Some(entry.state))
                    case _ => (held, None)
                  }
                }
                .flatMap {
                  case Some(held) =>
                    Clock[F].realTimeInstant
                      .flatMap(now =>
                        states.get.flatMap(current => commit(key, held, current.get(key).map(_.state), now))
                      )
                  case None => Async[F].unit
                }
          }
        }
      }

    /** Keeps the last name anybody supplied for this key, and never unlearns one. */
    private def rememberName(key: CapabilityKey, name: Option[String]): F[Unit] =
      name.traverse_(value => names.update(_.updated(key, value)))

    private def commitNameUpdate(
        key: CapabilityKey,
        entry: CapabilityEntry,
        resolvedName: Option[String],
        now: Instant
    ): F[Unit] = {
      val updatedEntry = entry.copy(name = resolvedName, updatedAt = now)
      states.update(_.updated(key, updatedEntry)) *>
        clearPending(key) *>
        publish(CapabilityChange(updatedEntry, Some(entry.state)))
    }

    private def commit(
        key: CapabilityKey,
        next: CapabilityState,
        previous: Option[CapabilityState],
        now: Instant
    ): F[Unit] =
      names.get.flatMap { known =>
        val entry = CapabilityEntry(key, next, now, known.get(key))

        states.update(_.updated(key, entry)) *>
          clearPending(key) *>
          Async[F].defer(record(key, previous, next)).recover { case NonFatal(_) => () } *>
          Async[F].defer(log(key, previous, next)).recover { case NonFatal(_) => () } *>
          publish(CapabilityChange(entry, previous))
      }

    /** One gauge that moves between buckets, so `sum by (state)` is the number of keys in each. */
    private def record(
        key: CapabilityKey,
        previous: Option[CapabilityState],
        next: CapabilityState
    ): F[Unit] = {
      // `kui.capability.state {service, cluster, state}` is what PLAN section 30 and ARCHITECTURE.md
      // section 13 document. Without the first two labels the metric can say how many keys are
      // unavailable but never which, which is the only question an operator actually has.
      def at(state: CapabilityState): List[Attribute[String]] =
        List(
          Attribute(MetricNames.Attr.Service, key.service.value),
          Attribute(MetricNames.Attr.Cluster, key.cluster.fold("-")(_.value)),
          Attribute(MetricNames.Attr.State, state.status)
        )

      previous.traverse_(state => gauge.dec(at(state)*)) *> gauge.inc(at(next)*)
    }

    /** One line per transition and none while a state is steady. A log that repeats itself every ten seconds
      * for every healthy service is a log nobody reads.
      */
    private def log(
        key: CapabilityKey,
        previous: Option[CapabilityState],
        next: CapabilityState
    ): F[Unit] =
      logger.info(
        Map(
          MetricNames.Attr.Service -> key.service.value,
          MetricNames.Attr.Cluster -> key.cluster.fold("-")(_.value),
          "from" -> previous.fold("unknown")(_.status),
          "to" -> next.status,
          MetricNames.Attr.Reason -> reasonOf(next)
        )
      )(
        s"${key.service.value} is now ${next.status}"
      )

    private def reasonOf(state: CapabilityState): String =
      state match {
        case CapabilityState.Degraded(reason) => reason.code.wire
        case CapabilityState.Unavailable(reason, _, _) => reason.wire
        case _ => "-"
      }

    def changes: Stream[F, CapabilityChange] = Stream.resource(subscribe).flatten

    def subscribe: Resource[F, Stream[F, CapabilityChange]] =
      mailbox.map(subscriber => Stream.repeatEval(subscriber.take).unNoneTerminate)

    private def mailbox: Resource[F, Subscriber[F]] =
      Resource
        .make(
          subscriberSlots.tryAcquire.flatMap {
            case true => Async[F].unit
            case false =>
              Async[F]
                .defer(
                  logger.warn(
                    Map("maxSubscribers" -> subscriberLimit.toString)
                  )(
                    s"capability subscriber limit ($subscriberLimit) reached; refusing new subscription"
                  )
                )
                .recover { case NonFatal(_) => () } *>
                Async[F].raiseError[Unit](SubscriberLimitExceeded(subscriberLimit))
          }
        )(_ => subscriberSlots.release)
        .flatMap { _ =>
          Resource
            .make(
              for {
                id <- nextId.getAndUpdate(_ + 1)
                subscriber <- Subscriber.make[F](config.subscriberQueueSize)
                registered <- subscribers.modify {
                  case Some(current) => (Some(current.updated(id, subscriber)), true)
                  case None => (None, false)
                }
                _ <- Async[F].unlessA(registered)(subscriber.close)
              } yield (id, subscriber)
            )((id, subscriber) =>
              // `close` is lock-free and never touches queue capacity, so cancelling a backlogged
              // subscriber can never block or deadlock cleanup.
              subscribers.update(_.map(_ - id)) *> subscriber.close
            )
            .map(_._2)
        }

    /** Offers to every subscriber without ever waiting for one, coalescing per-key on overflow inside each
      * subscriber's lock-free mailbox and logging at most one aggregated drop warning per transition.
      */
    private def publish(change: CapabilityChange): F[Unit] =
      subscribers.get.flatMap {
        case None => Async[F].unit
        case Some(current) if current.isEmpty => Async[F].unit
        case Some(current) =>
          current.values.toList
            .foldLeftM((0, 0)) { case ((totalDropped, affected), subscriber) =>
              subscriber.offer(change).map { dropped =>
                if dropped > 0 then (totalDropped + dropped, affected + 1)
                else (totalDropped, affected)
              }
            }
            .flatMap { case (totalDropped, affected) =>
              Async[F].whenA(totalDropped > 0)(
                Async[F]
                  .defer(
                    logger.warn(
                      Map(
                        MetricNames.Attr.Service -> change.entry.key.service.value,
                        "dropped" -> totalDropped.toString,
                        "affectedSubscribers" -> affected.toString
                      )
                    )(
                      "a capability subscriber is not keeping up; changes were dropped from its mailbox"
                    )
                  )
                  .recover { case NonFatal(_) => () }
              )
            }
      }
  }

  /** What to do with one report. */
  private enum Decision {
    case Ignore
    case UpdateName(entry: CapabilityEntry, name: Option[String])
    case Publish(previous: Option[CapabilityState])
    case Hold
  }
}
