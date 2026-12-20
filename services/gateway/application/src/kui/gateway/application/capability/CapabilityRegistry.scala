package kui.gateway.application.capability

import java.time.Instant

import scala.util.control.{NoStackTrace, NonFatal}

import cats.effect.kernel.{Async, Clock, Ref, Resource}
import cats.effect.std.{Queue, Semaphore, Supervisor}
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
      pending <- Resource.eval(Ref.of[F, Map[CapabilityKey, CapabilityState]](Map.empty))
      subscribers <- Resource.eval(Ref.of[F, Map[Long, Subscriber[F]]](Map.empty))
      nextId <- Resource.eval(Ref.of[F, Long](0L))
      probe <- Resource.eval(Ref.of[F, ServiceId => F[Unit]](_ => Async[F].unit))
      names <- Resource.eval(Ref.of[F, Map[CapabilityKey, String]](Map.empty))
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
      subscribers,
      nextId,
      probe,
      names
    )
  }

  /** One subscriber's bounded mailbox. `None` ends the stream. */
  final private case class Subscriber[F[_]](queue: Queue[F, Option[CapabilityChange]])

  private def stateGauge[F[_]: Async](telemetry: Telemetry[F]): F[UpDownCounter[F, Long]] =
    telemetry
      .meter("kui.gateway.capability")
      .flatMap(
        _.upDownCounter[Long](MetricNames.CapabilityState)
          .withDescription("How many capability keys are currently in each state")
          .create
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
      pending: Ref[F, Map[CapabilityKey, CapabilityState]],
      subscribers: Ref[F, Map[Long, Subscriber[F]]],
      nextId: Ref[F, Long],
      probe: Ref[F, ServiceId => F[Unit]],
      names: Ref[F, Map[CapabilityKey, String]]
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
          rememberName(key, name) *> Clock[F].realTimeInstant.flatMap { now =>
            decide(key, next).flatMap {
              // Any report other than the outage itself cancels a pending outage. Without this, a service
              // that failed once and recovered inside the debounce window would still be published as down
              // when the window closed -- the sidebar would go red for a service that was already fine
              // again, which is precisely the flicker the debounce exists to remove.
              case Decision.Ignore => pending.update(_ - key)
              case Decision.Publish(previous) => commit(key, next, previous, now)
              case Decision.Hold => hold(key, next)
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
    private def decide(key: CapabilityKey, next: CapabilityState): F[Decision] =
      states.get.map { current =>
        val previous = current.get(key).map(_.state)
        if previous.contains(next) then Decision.Ignore
        else if isOutage(next) && previous.contains(CapabilityState.Available) then Decision.Hold
        else Decision.Publish(previous)
      }

    private def isOutage(state: CapabilityState): Boolean =
      state match {
        case CapabilityState.Unavailable(_, _, _) => true
        case _ => false
      }

    /** Remembers the pending outage and, one debounce later, publishes it if it is still true.
      *
      * The fiber is supervised so that releasing the registry cancels it; a pending outage that outlived its
      * registry would publish into a closed topic.
      */
    private def hold(key: CapabilityKey, next: CapabilityState): F[Unit] =
      pending
        .modify { held =>
          // A service that is failing on every proxied request reports the same outage many times a
          // second, and each report carries a freshly stamped `since` because the committed state is
          // still `Available`, so `CapabilityFold.stickySince` has nothing to be sticky about. The
          // pending entry is where the outage first became known, so `since` is taken from it and the
          // later report only refreshes the reason and message. Without this the pending value changed
          // on every report and no timer ever recognised the outage it was scheduled for.
          val entering = !held.contains(key)
          val effective = held.get(key).fold(next)(carrySince(_, next))
          (held.updated(key, effective), entering)
        }
        .flatMap { entering =>
          // One timer per pending outage, not one per report. Supervised so that releasing the registry
          // cancels it; a pending outage that outlived its registry would publish into a closed topic.
          Async[F]
            .whenA(entering)(
              supervisor.supervise(Async[F].sleep(config.debounce) *> confirm(key)).void
            )
        }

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

    /** Publishes whatever outage is still pending for this key once the debounce window has closed.
      *
      * It deliberately does not compare against the value the timer was scheduled with. Anything that is not
      * an outage -- a recovery, a `NotConfigured` -- already removed the pending entry when it was reported,
      * so an entry that is still here has been an outage for the whole window. Requiring exact equality
      * instead meant a second report of the same outage, differing only in its message, both failed the check
      * and was deleted by it, and the outage was never published at all.
      */
    private def confirm(key: CapabilityKey): F[Unit] =
      lock.permit.surround {
        Async[F].uncancelable { _ =>
          pending.modify(held => (held - key, held.get(key))).flatMap {
            case Some(held) =>
              Clock[F].realTimeInstant
                .flatMap(now =>
                  states.get.flatMap(current => commit(key, held, current.get(key).map(_.state), now))
                )
            case None => Async[F].unit
          }
        }
      }

    /** Keeps the last name anybody supplied for this key, and never unlearns one. */
    private def rememberName(key: CapabilityKey, name: Option[String]): F[Unit] =
      name.traverse_(value => names.update(_.updated(key, value)))

    private def commit(
        key: CapabilityKey,
        next: CapabilityState,
        previous: Option[CapabilityState],
        now: Instant
    ): F[Unit] =
      names.get.flatMap { known =>
        val entry = CapabilityEntry(key, next, now, known.get(key))

        states.update(_.updated(key, entry)) *>
          pending.update(_ - key) *>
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
      mailbox.map(subscriber => Stream.fromQueueNoneTerminated(subscriber.queue))

    private def mailbox: Resource[F, Subscriber[F]] =
      Resource
        .make(
          subscriberSlots.tryAcquire.flatMap {
            case true => Async[F].unit
            case false =>
              logger.warn(
                Map("maxSubscribers" -> subscriberLimit.toString)
              )(
                s"capability subscriber limit ($subscriberLimit) reached; refusing new subscription"
              ) *> Async[F].raiseError[Unit](SubscriberLimitExceeded(subscriberLimit))
          }
        )(_ => subscriberSlots.release)
        .flatMap { _ =>
          Resource
            .make(
              for {
                id <- nextId.getAndUpdate(_ + 1)
                queue <- Queue.bounded[F, Option[CapabilityChange]](math.max(1, config.subscriberQueueSize))
                subscriber = Subscriber(queue)
                _ <- subscribers.update(_.updated(id, subscriber))
              } yield (id, subscriber)
            )((id, subscriber) =>
              // `tryOffer` and never `offer`. Release runs when the consumer is already going away, and a
              // subscriber that fell far enough behind has a full mailbox: a blocking offer there would hang
              // the very cancellation that is trying to clean it up, so the one subscriber this component is
              // designed to survive would be the one that could deadlock it.
              subscribers.update(_ - id) *> subscriber.queue.tryOffer(None).void
            )
            .map(_._2)
        }

    /** Offers to every subscriber without ever waiting for one.
      *
      * `tryOffer` and not `offer`: a full mailbox means that subscriber has stopped reading, and blocking on
      * it would let one suspended laptop stall the sidebar of everyone else in the building.
      */
    private def publish(change: CapabilityChange): F[Unit] =
      subscribers.get.flatMap(_.values.toList.traverse_(offer(_, change)))

    /** Makes room in a full mailbox by collapsing it, never by forgetting a key.
      *
      * The mailbox used to drop its oldest event, on the reasoning that the subscriber would resynchronise
      * from the next snapshot it asked for. For this stream there is no next snapshot: a client is sent one
      * snapshot when it connects and deltas forever after, and it patches one key at a time. Dropping the
      * oldest event keeps the newest state per *queue*, which is not the same as the newest state per key --
      * if the dropped event was the only queued change for the topic service, that browser's topic entry was
      * wrong for as long as the tab stayed open, with the stream still healthy and nothing to tell it.
      *
      * So the backlog is coalesced instead: everything queued is taken out, at most the latest change per key
      * is put back, and the new change goes on the end. Nothing a subscriber has not yet seen about any key
      * is lost, and replaying what it does receive still reproduces the registry. The only case that still
      * has to drop is a backlog holding more distinct keys than the mailbox has slots, and that is logged,
      * because a subscriber that falls that far behind is a bug somewhere else.
      */
    private def offer(subscriber: Subscriber[F], change: CapabilityChange): F[Unit] =
      subscriber.queue.tryOffer(Some(change)).flatMap {
        case true => Async[F].unit
        case false => coalesce(subscriber, change)
      }

    private def coalesce(subscriber: Subscriber[F], change: CapabilityChange): F[Unit] =
      for {
        queued <- drain(subscriber, Vector.empty)
        // `distinctBy` keeps the first of each key, so the vector is reversed, deduplicated and reversed
        // back: the *latest* change per key survives, in the order the changes happened.
        collapsed = (queued :+ change).reverse.distinctBy(_.entry.key).reverse
        offered <- collapsed.traverse(pending => subscriber.queue.tryOffer(Some(pending)))
        dropped = offered.count(!_)
        _ <- Async[F].whenA(dropped > 0)(
          Async[F]
            .defer(
              logger.warn(
                Map(
                  MetricNames.Attr.Service -> change.entry.key.service.value,
                  "dropped" -> dropped.toString
                )
              )(
                "a capability subscriber is not keeping up; changes were dropped from its mailbox"
              )
            )
            .recover { case NonFatal(_) => () }
        )
      } yield ()

    private def drain(
        subscriber: Subscriber[F],
        taken: Vector[CapabilityChange]
    ): F[Vector[CapabilityChange]] =
      subscriber.queue.tryTake.flatMap {
        case Some(Some(queued)) => drain(subscriber, taken :+ queued)
        // The end-of-stream marker is put straight back: a subscriber that is being released must still
        // see its stream end, and it is the last thing in the queue in any case.
        case Some(None) => subscriber.queue.tryOffer(None).as(taken)
        case None => taken.pure[F]
      }
  }

  /** What to do with one report. */
  private enum Decision {
    case Ignore
    case Publish(previous: Option[CapabilityState])
    case Hold
  }
}
