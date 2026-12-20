package kui.http.upstream

import java.time.Instant

import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

import cats.Functor
import cats.effect.kernel.{Clock, Outcome, Ref, Resource, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.Topic

import kui.kernel.PositiveInt

/** Whether KUI is currently willing to call an upstream. */
enum CircuitState {
  case Closed, Open, HalfOpen

  /** The numeric form the `kui.upstream.circuit.state` gauge carries, so a dashboard can graph it. */
  def code: Long = this match {
    case Closed => 0L
    case Open => 1L
    case HalfOpen => 2L
  }
}

object CircuitState {
  given CanEqual[CircuitState, CircuitState] = CanEqual.derived
}

/** One transition, published so the capability registry can grey a feature out the moment KUI stops calling
  * the thing behind it.
  */
final case class CircuitEvent(
    upstream: String,
    state: CircuitState,
    at: Instant,
    lastError: Option[String]
)

object CircuitEvent {
  given CanEqual[CircuitEvent, CircuitEvent] = CanEqual.derived
}

/** Stops calling an upstream that is failing, and finds out when it has recovered.
  *
  * The problem it solves is not the failing upstream — that is already broken — but what happens to *KUI*
  * while it is broken. Without a breaker, every request queues behind a connection that will time out, KUI's
  * own threads fill up waiting, and a dead schema registry takes the topic list down with it. With one, calls
  * fail immediately and cheaply, and the parts of the UI that do not need that upstream keep working.
  *
  * The three states:
  *
  *   - **closed** — calls go through. `failureThreshold` failures *in a row* opens it; a single success
  *     anywhere in the run resets the count, because an upstream that answers one call in three is degraded,
  *     not down, and cutting it off entirely would lose the two that worked.
  *   - **open** — calls fail immediately with `CircuitOpen`, without touching the network, for
  *     `resetTimeout`.
  *   - **half-open** — exactly one call is allowed through as a probe. It succeeds and the circuit closes; it
  *     fails and the circuit reopens with a fresh timer. Every other caller during that window is still
  *     refused, because sending a thousand probes at a recovering upstream is how it goes down again.
  */
trait CircuitBreaker[F[_]] {

  /** Runs `call` if the circuit allows it, and records what happened.
    *
    * Fails with [[CircuitOpenException]] without running `call` at all when the circuit is open — asserted in
    * the suite by counting how many requests reach the backend.
    *
    * `succeeded` decides whether a value that came back counts as a success. It has to be a parameter rather
    * than "did it throw", because an upstream that answers `503` to everything is as down as one that refuses
    * connections, and a breaker that only noticed exceptions would never open for it.
    */
  def protect[A](call: F[A])(succeeded: A => Boolean): F[A]

  /** The shared HTTP transport uses this form for terminal local contract failures, such as a response body
    * crossing its configured byte ceiling. Such a failure proves that the upstream answered, so it must not
    * contribute to opening an availability circuit.
    */
  private[upstream] def protectClassified[A](call: F[A])(succeeded: A => Boolean)(
      @scala.annotation.unused countsAsFailure: Throwable => Boolean
  ): F[A] =
    protect(call)(succeeded)

  /** [[protect]] where any value that comes back counts as a success. */
  def protect[A](call: F[A]): F[A] = protect(call)(_ => true)

  def state: F[CircuitState]

  /** Returns `Some(openedAt)` while the circuit is actively open (before `resetTimeout` elapses), or `None`
    * when closed, half-open, or eligible for a half-open probe.
    *
    * Defaults to `None` so external `CircuitBreaker` implementations remain source- and binary-compatible.
    */
  private[http] def openSince(using F: Functor[F]): F[Option[Instant]] =
    F.as(state, None)

  /** Every transition, and only transitions: a circuit that stays open publishes nothing.
    *
    * Transitions are *published*, not stored, so this stream carries only what happens after it is
    * subscribed. A subscriber that must not miss anything has to be in place before the breaker can trip, and
    * `events` gives it no way to know when that is — see [[subscribed]].
    */
  def events: Stream[F, CircuitEvent]

  /** The same stream, as a `Resource` that is not acquired until the subscription is actually registered.
    *
    * ==Why this exists==
    *
    * `events` starts a subscription when the stream is *run*, which is some unknowable moment after whoever
    * wanted it carried on with their life. `UpstreamClient` runs it in a background fiber and then hands the
    * client to its caller, so there is a window — start-up — in which the breaker exists, the caller can
    * already make requests through it, and nothing is listening. An upstream that is dead when KUI starts
    * trips its breaker inside that window, and the one INFO line an operator needs in order to know the
    * circuit opened is published to nobody and lost.
    *
    * A `Resource` closes the window by construction: acquiring it registers the subscription, so a caller
    * that acquires before exposing the breaker cannot miss a transition. It is the difference between
    * ordering by synchronisation and ordering by hoping the scheduler runs a fiber soon enough — and the
    * latter is why the suite for this file had a test that failed roughly once in five whole-repository runs
    * and never on its own.
    */
  def subscribed: Resource[F, Stream[F, CircuitEvent]]
}

/** Thrown by [[CircuitBreaker.protect]] when the circuit is open.
  *
  * Carries the failing upstream's name and the instant the circuit opened, so a caller can translate it
  * directly into `InfrastructureError.CircuitOpen(upstream, since)`.
  */
final case class CircuitOpenException(upstream: String, since: Instant)
    extends Exception(s"calls to $upstream are suspended while it recovers")

object CircuitBreaker {

  /** What the breaker remembers between calls.
    *
    * Each state carries only the fields valid in that state: open timestamps exist iff the circuit is open or
    * half-open, and [[BreakerState.HalfOpen]] always implies the single exclusive probe is in flight.
    */
  private enum BreakerState {
    case Closed(consecutiveFailures: Int, lastError: Option[String])
    case Open(
        consecutiveFailures: Int,
        openedAt: Instant,
        openedAtMonotonic: FiniteDuration,
        lastError: Option[String]
    )
    case HalfOpen(
        consecutiveFailures: Int,
        openedAt: Instant,
        openedAtMonotonic: FiniteDuration,
        lastError: Option[String]
    )

    def circuitState: CircuitState = this match {
      case _: Closed => CircuitState.Closed
      case _: Open => CircuitState.Open
      case _: HalfOpen => CircuitState.HalfOpen
    }
  }

  private val initial: BreakerState = BreakerState.Closed(0, None)

  private val AdmittedNonProbe: Either[Instant, Boolean] = Right(false)

  /** A breaker for one upstream.
    *
    * @param failureThreshold
    *   consecutive failures that open the circuit
    * @param resetTimeout
    *   how long it stays open before admitting a probe
    */
  def make[F[_]: Temporal](
      upstream: String,
      failureThreshold: PositiveInt,
      resetTimeout: FiniteDuration
  ): F[CircuitBreaker[F]] =
    for {
      memory <- Ref.of[F, BreakerState](initial)
      topic <- Topic[F, CircuitEvent]
    } yield new Impl[F](upstream, failureThreshold.value, resetTimeout, memory, topic)

  final private class Impl[F[_]: Temporal](
      upstream: String,
      failureThreshold: Int,
      resetTimeout: FiniteDuration,
      memory: Ref[F, BreakerState],
      topic: Topic[F, CircuitEvent]
  ) extends CircuitBreaker[F] {

    def state: F[CircuitState] = memory.get.map(_.circuitState)

    override private[http] def openSince(using Functor[F]): F[Option[Instant]] =
      memory.get.flatMap {
        case open: BreakerState.Open =>
          Clock[F].monotonic.map { nowMono =>
            if nowMono - open.openedAtMonotonic < resetTimeout then Some(open.openedAt)
            else None
          }
        case _ => Temporal[F].pure(None)
      }

    def events: Stream[F, CircuitEvent] = topic.subscribeUnbounded

    // `Int.MaxValue`, matching `subscribeUnbounded`: a transition is rare and tiny, and a bound here would
    // mean dropping the very line this exists to guarantee.
    def subscribed: Resource[F, Stream[F, CircuitEvent]] = topic.subscribeAwait(Int.MaxValue)

    def protect[A](call: F[A])(succeeded: A => Boolean): F[A] =
      protectClassified(call)(succeeded)(_ => true)

    override private[upstream] def protectClassified[A](call: F[A])(succeeded: A => Boolean)(
        countsAsFailure: Throwable => Boolean
    ): F[A] =
      Temporal[F].uncancelable { poll =>
        admit.flatMap {
          case Left(openSince) => Temporal[F].raiseError[A](CircuitOpenException(upstream, openSince))
          case Right(isProbe) =>
            // The entire claim -> publish -> poll(call) -> settlement lifecycle runs inside a single
            // `uncancelable` region, with only `poll(call)` cancelable. Cancelling during `publish`,
            // between admission and `call`, during `call`, or between `call` returning and settlement can
            // therefore never leave `HalfOpen` stranded with no path to clear it.
            poll(call).attempt
              .guaranteeCase {
                case Outcome.Canceled() => onCancelled(isProbe)
                case _ => Temporal[F].unit
              }
              .flatMap {
                case Right(value) =>
                  Try(succeeded(value)) match {
                    case Success(true) => onSuccess(isProbe) *> Temporal[F].pure(value)
                    case Success(false) =>
                      onFailure(isProbe, UnsuccessfulResponse) *> Temporal[F].pure(value)
                    case Failure(err) =>
                      onIgnoredFailure(isProbe).attempt.void *> Temporal[F].raiseError[A](err)
                  }
                case Left(error) =>
                  Try(countsAsFailure(error)) match {
                    case Success(true) =>
                      onFailure(isProbe, error) *> Temporal[F].raiseError[A](error)
                    case Success(false) =>
                      onIgnoredFailure(isProbe) *> Temporal[F].raiseError[A](error)
                    case Failure(err) =>
                      onIgnoredFailure(isProbe).attempt.void *> Temporal[F].raiseError[A](err)
                  }
              }
        }
      }

    /** Decides, atomically, whether this caller may proceed and whether it is the probe.
      *
      * Healthy closed calls take a lock-free `memory.get` fast path with no clock read and no contending CAS
      * write. Open and half-open states still read the monotonic clock and run an atomic `memory.modify` so
      * that two callers arriving at the same instant can never both claim the single probe.
      */
    private def admit: F[Either[Instant, Boolean]] =
      memory.get.flatMap {
        case _: BreakerState.Closed => Temporal[F].pure(AdmittedNonProbe)
        case _ =>
          for {
            nowMono <- Clock[F].monotonic
            decision <- memory.modify {
              case state: BreakerState.Closed => (state, AdmittedNonProbe)

              case state: BreakerState.Open =>
                val elapsed = nowMono - state.openedAtMonotonic
                if elapsed >= resetTimeout then
                  (
                    BreakerState.HalfOpen(
                      state.consecutiveFailures,
                      state.openedAt,
                      state.openedAtMonotonic,
                      state.lastError
                    ),
                    Right(true)
                  )
                else (state, Left(state.openedAt))

              case state: BreakerState.HalfOpen =>
                (state, Left(state.openedAt))
            }
            // The transition into half-open is a transition like any other, and the registry needs it.
            result <- decision match {
              case Right(true) =>
                Clock[F].realTimeInstant
                  .flatMap(nowWall => publish(CircuitState.HalfOpen, nowWall, None))
                  .onError(_ => onCancelled(isProbe = true).attempt.void)
                  .as(decision)
              case _ => Temporal[F].pure(decision)
            }
          } yield result
      }

    /** A success clears a closed failure run, or closes the circuit when it belongs to the active probe.
      *
      * Clearing the *run* rather than decrementing it is the decision worth knowing. An upstream that answers
      * one call in three is degraded, not down, and a counter that never reset would eventually open the
      * circuit on it and lose the two calls that were working. Late successes from calls admitted while
      * closed must not close an open circuit or clobber an active half-open probe.
      */
    private def onSuccess(isProbe: Boolean): F[Unit] =
      memory.get.flatMap {
        case BreakerState.Closed(0, _) if !isProbe => Temporal[F].unit
        case _: BreakerState.Open if !isProbe => Temporal[F].unit
        case _: BreakerState.HalfOpen if !isProbe => Temporal[F].unit
        case _ =>
          memory
            .modify { current =>
              (current, isProbe) match {
                case (BreakerState.Closed(0, _), _) => (current, None)
                case (_: BreakerState.Closed, _) => (initial, None)
                case (_: BreakerState.HalfOpen, true) => (initial, Some(CircuitState.Closed))
                case (_: BreakerState.Open, _) | (_: BreakerState.HalfOpen, false) =>
                  // Late successes from concurrent closed-state calls must not prematurely close
                  // an open circuit or clobber an active half-open probe.
                  (current, None)
              }
            }
            .flatMap {
              case Some(next) =>
                Clock[F].realTimeInstant.flatMap(now => publish(next, now, None)).handleError(_ => ())
              case None => Temporal[F].unit
            }
      }

    private def onFailure(isProbe: Boolean, error: Throwable): F[Unit] =
      for {
        nowMono <- Clock[F].monotonic
        nowWall <- Clock[F].realTimeInstant
        reason = failureCategory(error)
        transition <- memory.modify { current =>
          (current, isProbe) match {
            case (closed: BreakerState.Closed, _) =>
              val failures = closed.consecutiveFailures + 1
              if failures >= failureThreshold then
                (
                  BreakerState.Open(failures, nowWall, nowMono, Some(reason)),
                  Some(CircuitState.Open)
                )
              else
                (
                  BreakerState.Closed(failures, Some(reason)),
                  None
                )

            case (halfOpen: BreakerState.HalfOpen, true) =>
              // A failed probe reopens with a *fresh* timer: the upstream had its chance and is
              // still unwell, so the next probe should be another full reset away, not immediate.
              (
                BreakerState.Open(halfOpen.consecutiveFailures + 1, nowWall, nowMono, Some(reason)),
                Some(CircuitState.Open)
              )

            case (_: BreakerState.Open, _) | (_: BreakerState.HalfOpen, false) =>
              // Late failures from concurrent closed-state calls must not reset the open timer,
              // publish duplicate Open transitions, or clobber an active half-open probe.
              (current, None)
          }
        }
        _ <- transition match {
          case Some(next) => publish(next, nowWall, Some(reason)).handleError(_ => ())
          case None => Temporal[F].unit
        }
      } yield ()

    /** A bounded diagnostic category, never an exception message.
      *
      * Transport exceptions routinely embed the destination URL, request path, certificate names, proxy
      * credentials or query parameters in their messages. A circuit transition needs the class of failure for
      * diagnosis, not any of those values.
      */
    private def failureCategory(error: Throwable): String =
      if error eq UnsuccessfulResponse then UnsuccessfulResponseCategory
      else if Failover.hasCause(error) {
          case _: javax.net.ssl.SSLException => true
          case _ => false
        }
      then TlsFailure
      else if Failover.hasCause(error) {
          case _: java.net.UnknownHostException | _: java.nio.channels.UnresolvedAddressException => true
          case _ => false
        }
      then DnsFailure
      else if Failover.isTimeoutCause(error) then TimeoutFailure
      else if Failover.isConnectionFailure(error) then ConnectionFailure
      else TransportFailure

    /** Leaves a closed circuit's failure streak untouched for a terminal local contract failure.
      *
      * A half-open probe still has to release its exclusive claim. Because the ignored failure did not prove
      * recovery, the breaker returns to open with a fresh timer, retaining both its failure count and its
      * last real failure category.
      */
    private def onIgnoredFailure(isProbe: Boolean): F[Unit] =
      reopenProbe(isProbe, identity)

    /** Releases a probe claim whose call was cancelled before it could answer.
      *
      * A cancelled probe told us nothing about the upstream, so the circuit goes back to open with a fresh
      * timer rather than closing: the upstream still has to earn its way back with a probe that actually
      * completes. The consecutive-failure run is left alone, because a cancellation is our decision, not the
      * upstream's, and counting it as a failure would open circuits on upstreams that were merely called by a
      * client that hung up.
      *
      * A cancelled non-probe call changes nothing: it never claimed anything.
      */
    private def onCancelled(isProbe: Boolean): F[Unit] =
      reopenProbe(isProbe, _ => Some(ProbeCancelled))

    private def reopenProbe(isProbe: Boolean, nextError: Option[String] => Option[String]): F[Unit] =
      Temporal[F].whenA(isProbe) {
        for {
          nowMono <- Clock[F].monotonic
          nowWall <- Clock[F].realTimeInstant
          transition <- memory.modify {
            case halfOpen: BreakerState.HalfOpen =>
              val updatedError = nextError(halfOpen.lastError)
              (
                BreakerState.Open(halfOpen.consecutiveFailures, nowWall, nowMono, updatedError),
                Some(updatedError)
              )
            case current => (current, None)
          }
          _ <- transition match {
            case Some(lastError) => publish(CircuitState.Open, nowWall, lastError).handleError(_ => ())
            case None => Temporal[F].unit
          }
        } yield ()
      }

    /** Hands a transition to the subscribers without ever making the caller wait for them.
      *
      * `publish` runs on the request fiber that was calling the upstream, inside the bulkhead permit.
      * `subscribe(n)` gives each subscriber a bounded, *backpressuring* queue, so a subscriber that stopped
      * draining — the capability fold behind a stalled log appender, say — would not miss transitions, it
      * would stop every in-flight upstream call. Subscribers are therefore unbounded: the only things
      * published here are transitions, which are rare by construction, and every subscriber is a stream whose
      * lifetime is a resource that unsubscribes when it ends.
      */
    private def publish(state: CircuitState, at: Instant, lastError: Option[String]): F[Unit] =
      topic.publish1(CircuitEvent(upstream, state, at, lastError)).void
  }

  /** The stand-in cause recorded when a probe was cancelled before the upstream answered. */
  private val ProbeCancelled: String = "cancelled"

  private val ConnectionFailure: String = "connection"
  private val DnsFailure: String = "dns"
  private val TimeoutFailure: String = "timeout"
  private val TlsFailure: String = "tls"
  private val TransportFailure: String = "transport"
  private val UnsuccessfulResponseCategory: String = "unsuccessful_response"

  /** The stand-in cause recorded when a response arrived but did not count as a success.
    *
    * It never reaches a caller — the response itself is returned unchanged — and exists only so that the
    * transition log has something to say about why the circuit opened.
    */
  private val UnsuccessfulResponse: Throwable =
    new RuntimeException("the upstream answered, but not successfully")
}
