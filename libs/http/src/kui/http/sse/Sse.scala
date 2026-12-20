package kui.http.sse

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.collection.immutable.Queue as ScalaQueue
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try

import cats.Monad
import cats.effect.kernel.{Clock, Deferred, Ref, Resource, Sync, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.{Pull, Stream}
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.{Counter, UpDownCounter}
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{streamTextBody, CodecFormat, StreamBodyIO}

import kui.contracts.ErrorEnvelope
import kui.contracts.sse.SseEventName
import kui.http.ErrorInterceptor
import kui.http.upstream.UpstreamFailure
import kui.kernel.CorrelationId
import kui.kernel.error.ErrorCode
import kui.observability.{ContextKeys, MetricNames, Telemetry}

/** How a stream behaves, everywhere.
  *
  * @param heartbeatInterval
  *   how long the stream may be silent before it says something. Fifteen seconds because that is comfortably
  *   inside the idle timeout of every proxy KUI is likely to sit behind, and inside the browser's own
  *   patience.
  * @param bufferSize
  *   how many events may be waiting for a slow reader before the oldest start being dropped
  * @param rateLimit
  *   events per second, when the stream would otherwise produce faster than a person can read. Unused in M0;
  *   message tailing sets it in M3.
  */
final case class SseConfig(
    heartbeatInterval: FiniteDuration = 15.seconds,
    bufferSize: Int = 256,
    rateLimit: Option[Int] = None
)

object SseConfig {
  val default: SseConfig = SseConfig()

  given CanEqual[SseConfig, SseConfig] = CanEqual.derived
}

/** Turns a stream of domain events into one that behaves the way every KUI stream must.
  *
  * Four promises, and each is a failure that has happened to somebody before:
  *
  *   - **it says why it ended.** A stream that just stops leaves the browser unable to tell "there is no more
  *     data" from "the connection broke", so it either shows nothing or reconnects forever. Exactly one
  *     `done` or `error` event ends every stream (ADR-035).
  *   - **it survives an idle proxy.** A stream with nothing to say for a minute looks dead to the reverse
  *     proxy in front of it, which closes it. A heartbeat every fifteen idle seconds keeps it open, and none
  *     is sent while events are flowing.
  *   - **it stops consuming resources the moment the browser goes away.** The cancellation chain is browser
  *     abort → gateway stream cancelled → service fiber cancelled → consumer closed. That first link was
  *     measured at 8 ms on this server, which is why no idle-timeout guard is needed here.
  *   - **a slow reader cannot exhaust the server.** The buffer is bounded and overflow drops the oldest event
  *     with a counter, never buffers without limit (PLAN §28).
  */
object Sse {

  /** Pre-allocates the OpenTelemetry instruments for a named SSE stream so long-lived route factories can
    * create them once at startup rather than re-registering instruments on every connection.
    */
  def instruments[F[_]: Monad](telemetry: Telemetry[F], streamName: String): F[Instruments[F]] =
    Instruments.make[F](telemetry, streamName)

  /** Everything above, applied to `source`.
    *
    * The order of the layers matters, and one part of it is subtle. Rate limiting and the terminal rule apply
    * to the source, before buffering, because the queue hands events on one at a time and the terminal rule
    * reads whole chunks — after the queue it could never see that a caller emitted two terminal events
    * together. Buffering then absorbs a slow reader, and heartbeats come last so that an idle stream still
    * produces them and the terminal event is never held up behind one.
    *
    * Dropping the oldest on overflow is what makes this safe in that order: the terminal event is the newest
    * thing in the queue, so it is never the one thrown away.
    *
    * @param streamName
    *   the stream's name in `kui.stream.active` and `kui.stream.events`, e.g. `capabilities`
    */
  def stream[F[_]: Temporal](
      source: Stream[F, SseEvent],
      config: SseConfig,
      streamName: String,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Stream[F, SseEvent] =
    Stream
      .eval(
        Temporal[F].unit.flatMap { _ =>
          Try(instruments[F](telemetry, streamName)).fold(
            _ => Instruments.noop[F](streamName),
            _.handleErrorWith(_ => Instruments.noop[F](streamName))
          )
        }
      )
      .flatMap(inst => stream(source, config, streamName, inst, logger))

  /** Same as [[stream]], reusing pre-created [[Instruments]] across connections. */
  def stream[F[_]: Temporal](
      source: Stream[F, SseEvent],
      config: SseConfig,
      streamName: String,
      instruments: Instruments[F],
      logger: StructuredLogger[F]
  ): Stream[F, SseEvent] =
    Stream
      .resource(safeActive(instruments))
      .flatMap(_ =>
        buffered(
          rateLimited(source, config).through(atMostOneTerminal(streamName, logger)),
          config,
          instruments
        )
          .through(heartbeats(config.heartbeatInterval))
          .evalTap(event => safeMetric(instruments.emitted(event)))
      )

  /** Turns a failed effect into a terminal `error` event instead of a broken connection.
    *
    * Without it, a failure halfway through arrives at the browser as a truncated response — the connection
    * simply closes — and `EventSource` reconnects, re-runs the query and fails again. With it the browser is
    * told what went wrong and whether retrying is worth anything.
    *
    * Like the logging overload, an [[kui.http.upstream.UpstreamFailure]] preserves its typed `KuiError`
    * envelope (code, message, and retryability); all other causes become the fixed `Internal error` envelope
    * and the cause goes nowhere near the wire, for the same reason it does not in an ordinary error response
    * (ADR-034): a stack trace tells a reader the framework versions, the package layout and often the file
    * paths.
    *
    * This form sends the cause nowhere else: it is not logged, so the correlation id on the event leads to no
    * log entry. Prefer the overload that takes a logger, which keeps ADR-034's other half too.
    */
  def withErrorEvent[F[_]: Sync](
      source: Stream[F, SseEvent],
      correlationId: CorrelationId
  ): Stream[F, SseEvent] =
    source.handleErrorWith { cause =>
      Stream
        .eval(Clock[F].realTimeInstant)
        .map(now => SseEvent.error(errorEnvelope(cause, correlationId, now)))
    }

  /** [[withErrorEvent]], with the cause logged once under the correlation id the event carries.
    *
    * ADR-034 in full: the cause reaches the log, never the wire. The `error` event a browser receives names a
    * correlation id, and this is what makes that id lead somewhere — one entry, carrying the throwable, the
    * id and the stream's name, written before the event is sent.
    *
    * The event says what it can without the cause:
    *
    *   - an [[kui.http.upstream.UpstreamFailure]] is a typed `KuiError` that crossed an sttp backend inside
    *     an exception, so it is rendered as that error, with its own code and retryability, exactly as an
    *     ordinary response renders it. A schema registry that is down is `KUI-UPSTREAM-UNAVAILABLE` and worth
    *     retrying, not an internal error that is not;
    *   - anything else is the fixed `KUI-INTERNAL` envelope.
    *
    * The log entry is written best-effort. A logger that fails — or throws while the entry is built — cannot
    * take the terminal event with it: a stream that ended without one is the failure this method exists to
    * prevent.
    *
    * @param streamName
    *   the stream's name, as given to [[stream]], so the log entry can be found by the same name as its
    *   metrics
    */
  def withErrorEvent[F[_]: Sync](
      source: Stream[F, SseEvent],
      correlationId: CorrelationId,
      logger: StructuredLogger[F],
      streamName: String
  ): Stream[F, SseEvent] =
    source.handleErrorWith { cause =>
      Stream.eval {
        for {
          now <- Clock[F].realTimeInstant
          envelope = errorEnvelope(cause, correlationId, now)
          context = Map(
            "error.code" -> envelope.code,
            ContextKeys.CorrelationId -> correlationId.value,
            MetricNames.Attr.Stream -> streamName
          )
          message = s"the $streamName stream failed and was ended with an ${SseEventName.Error} event"
          _ <- Sync[F].defer(logger.error(context, cause)(message)).handleError(_ => ())
        } yield SseEvent.error(envelope)
      }
    }

  private def errorEnvelope(cause: Throwable, correlationId: CorrelationId, at: Instant): ErrorEnvelope =
    cause match {
      case UpstreamFailure(error) => ErrorEnvelope.of(error, correlationId, at)
      case _ => internalEnvelope(correlationId, at)
    }

  /** The envelope a failure with no `KuiError` of its own is sent as: a fixed message, and nothing of the
    * cause.
    */
  private def internalEnvelope(correlationId: CorrelationId, at: Instant): ErrorEnvelope =
    ErrorEnvelope(
      code = ErrorCode.Internal.wire,
      message = ErrorInterceptor.InternalMessage,
      details = Nil,
      correlationId = correlationId.value,
      timestamp = at,
      retryable = ErrorCode.Internal.retryable
    )

  /** The frames, as bytes, ready for a Tapir stream body. */
  def encode[F[_]](events: Stream[F, SseEvent]): Stream[F, Byte] =
    events.map(SseEvent.render).through(fs2.text.utf8.encode)

  /** The Tapir output an SSE endpoint declares.
    *
    * Tapir gives the generic fs2 text-event-stream body and leaves the framing to the caller, which is what
    * [[encode]] does. The charset is fixed to UTF-8 because the SSE specification fixes it.
    */
  def body[F[_]]: StreamBodyIO[Stream[F, Byte], Stream[F, Byte], Fs2Streams[F]] = {
    val streams: Fs2Streams[F] = Fs2Streams[F]
    streamTextBody(streams)(CodecFormat.TextEventStream(), Some(StandardCharsets.UTF_8))
  }

  // ---------------------------------------------------------------------------------------------

  /** Emits a heartbeat after `every` of silence, and none while events are flowing.
    *
    * `pull.timed` is the primitive that makes "idle" mean what it should: the timeout is re-armed on every
    * chunk, so a busy stream never reaches it. A heartbeat every fifteen seconds regardless would be harmless
    * but wrong — it would tell a reader the connection is idle when it is not, and it would triple the frame
    * count on a busy stream for no reason.
    */
  def heartbeats[F[_]: Temporal](every: FiniteDuration)(source: Stream[F, SseEvent]): Stream[F, SseEvent] =
    source.pull.timed { timed =>
      def go(current: fs2.Pull.Timed[F, SseEvent]): Pull[F, SseEvent, Unit] =
        current.timeout(every) >> current.uncons.flatMap {
          case None => Pull.done
          case Some((Right(chunk), next)) => Pull.output(chunk) >> go(next)
          case Some((Left(_), next)) => Pull.output1(SseEvent.heartbeat) >> go(next)
        }

      go(timed)
    }.stream

  /** Emits everything up to and including the first terminal event, and nothing after it.
    *
    * A source that emits two is a bug in the caller, so the extra is dropped and logged rather than
    * forwarded: a client that received `done` and then more data would have no rule to follow.
    */
  def atMostOneTerminal[F[_]: Temporal](streamName: String, logger: StructuredLogger[F])(
      source: Stream[F, SseEvent]
  ): Stream[F, SseEvent] = {
    def go(remaining: Stream[F, SseEvent]): Pull[F, SseEvent, Unit] =
      remaining.pull.uncons.flatMap {
        case None => Pull.done

        case Some((chunk, rest)) =>
          chunk.indexWhere(_.isTerminal) match {
            case None => Pull.output(chunk) >> go(rest)

            case Some(at) =>
              // Emit up to and including the terminal event, then stop pulling entirely: the
              // source is cancelled rather than drained, so a caller whose stream keeps producing
              // after it said `done` cannot spin here forever.
              val discarded = chunk.size - (at + 1)

              Pull.output(chunk.take(at + 1)) >> Pull
                .eval(
                  Temporal[F].whenA(discarded > 0)(
                    Temporal[F].unit.flatMap { _ =>
                      Try(
                        logger.warn(
                          Map(
                            MetricNames.Attr.Stream -> streamName,
                            "dropped" -> discarded.toString
                          )
                        )(
                          s"the $streamName stream produced $discarded event(s) after its terminal " +
                            "event; they were dropped, because ADR-035 promises exactly one"
                        )
                      ).fold(_ => Temporal[F].unit, _.handleError(_ => ()))
                    }
                  )
                )
                .void
          }
      }

    go(source).stream
  }

  private def rateLimited[F[_]: Temporal](
      source: Stream[F, SseEvent],
      config: SseConfig
  ): Stream[F, SseEvent] =
    config.rateLimit.filter(_ > 0) match {
      case None => source
      case Some(perSecond) => source.metered(1.second / perSecond.toLong)
    }

  private def safeMetric[F[_]: Temporal](effect: => F[Unit]): F[Unit] =
    Temporal[F].unit.flatMap { _ =>
      Try(effect).fold(_ => Temporal[F].unit, _.handleError(_ => ()))
    }

  private def safeActive[F[_]: Temporal](instruments: Instruments[F]): Resource[F, Unit] =
    Resource
      .make(
        Temporal[F].unit.flatMap { _ =>
          Try(instruments.incActive).fold(
            _ => Temporal[F].pure(false),
            _.as(true).handleError(_ => false)
          )
        }
      )(incremented => Temporal[F].whenA(incremented)(safeMetric(instruments.decActive)))
      .void

  /** A bounded hand-off between the producer and the writer, dropping the oldest on overflow.
    *
    * Dropping rather than blocking is PLAN §28's rule, and the reason is what unbounded buffering does
    * instead: a browser tab that stopped reading holds a growing buffer on the server for as long as the
    * connection is open, and a hundred such tabs is an out-of-memory error. Dropping the *oldest* is right
    * for a live view — the newest state is the one worth showing — and the drop is counted rather than
    * silent, because a stream that is dropping events is telling you something about its consumer.
    */
  private def buffered[F[_]: Temporal](
      source: Stream[F, SseEvent],
      config: SseConfig,
      instruments: Instruments[F]
  ): Stream[F, SseEvent] =
    Stream
      .eval(
        Ref
          .of[F, BufferState[F]](BufferState(ScalaQueue.empty, size = 0, closed = false, waiter = None))
          .map(new DropOldestBuffer[F](math.max(1, config.bufferSize), _))
      )
      .flatMap { buffer =>
        val producer = source
          .evalMap { event =>
            buffer
              .offer(event)
              .flatMap(dropped => Temporal[F].whenA(dropped)(safeMetric(instruments.dropped)))
          }
          .onFinalize(buffer.close)

        Stream.repeatEval(buffer.take).unNoneTerminate.concurrently(producer)
      }

  private enum TakeStep {
    case Emit(event: SseEvent)
    case Closed
    case Retry
  }

  final private case class BufferState[F[_]](
      items: ScalaQueue[SseEvent],
      size: Int,
      closed: Boolean,
      waiter: Option[Deferred[F, Unit]]
  )

  /** Lock-free single-consumer bounded drop-oldest buffer whose `close` marks EOF without sharing slots with
    * events, so terminal `done`/`error` events are never evicted under slow readers and client disconnects
    * complete immediately with exact drop accounting.
    */
  final private class DropOldestBuffer[F[_]: Temporal](
      maxSize: Int,
      state: Ref[F, BufferState[F]]
  ) {

    def offer(event: SseEvent): F[Boolean] =
      Temporal[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, (false, None))
            else {
              val dropped = current.size >= maxSize
              val trimmed = if dropped then current.items.tail else current.items
              val nextSize = if dropped then current.size else current.size + 1
              (
                current.copy(items = trimmed.enqueue(event), size = nextSize, waiter = None),
                (dropped, current.waiter)
              )
            }
          }
          .flatMap { case (dropped, waiter) =>
            waiter.traverse_(_.complete(()).void).as(dropped)
          }
      }

    def close: F[Unit] =
      Temporal[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, None)
            else (current.copy(closed = true, waiter = None), current.waiter)
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def take: F[Option[SseEvent]] =
      takeStep.flatMap {
        case TakeStep.Emit(event) => Temporal[F].pure(Some(event))
        case TakeStep.Closed => Temporal[F].pure(None)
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
          case done => Temporal[F].pure(done)
        }

    private def awaitWake: F[TakeStep] =
      Temporal[F].uncancelable { poll =>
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
              case done => Temporal[F].pure(done)
            }
        }
      }
  }

  /** The two stream metrics of `ARCHITECTURE.md` §13, wired once so every stream in every milestone is
    * measured without extra code.
    */
  final class Instruments[F[_]: cats.Functor] private[sse] (
      val streamName: String,
      openStreams: UpDownCounter[F, Long],
      events: Counter[F, Long]
  ) {

    private val stream = Attribute(MetricNames.Attr.Stream, streamName)
    private val droppedAttrs: List[Attribute[String]] = List(stream, DroppedEventAttr)

    private val knownEventAttrs: Map[String, List[Attribute[String]]] =
      KnownEventAttrs.map { (name, attr) =>
        name -> List(stream, attr)
      }

    private[sse] def incActive: F[Unit] =
      openStreams.inc(stream)

    private[sse] def decActive: F[Unit] =
      openStreams.dec(stream)

    /** Held for as long as the stream is open.
      *
      * The decrement is a resource finaliser, so a leaked stream shows up as a gauge that never returns to
      * zero — which is exactly what makes it a leak detector rather than a statistic.
      */
    private[sse] def active: Resource[F, Unit] =
      Resource.make(incActive)(_ => decActive)

    private[sse] def emitted(event: SseEvent): F[Unit] =
      knownEventAttrs.get(event.name) match {
        case Some(attrs) => events.inc(attrs)
        case None => events.inc(stream, Attribute(MetricNames.Attr.Event, event.name))
      }

    private[sse] def dropped: F[Unit] =
      events.inc(droppedAttrs)
  }

  private object Instruments {
    def make[F[_]: Monad](telemetry: Telemetry[F], streamName: String): F[Instruments[F]] =
      for {
        meter <- telemetry.meter("kui.stream")
        open <- meter
          .upDownCounter[Long](MetricNames.StreamActive)
          .withDescription("Streams currently open. A gauge that never returns to zero is a leak.")
          .create
        events <- meter
          .counter[Long](MetricNames.StreamEvents)
          .withDescription("Events pushed down an open stream, by event name")
          .create
      } yield new Instruments[F](streamName, open, events)

    def noop[F[_]: Monad](streamName: String): F[Instruments[F]] =
      make[F](Telemetry.noop[F], streamName)
  }

  /** The `event` label an overflow is counted under.
    *
    * A dropped event is reported through `kui.stream.events` rather than a metric of its own, so that "how
    * many events did this stream produce" and "how many did it have to throw away" are two values of one
    * series and can be graphed against each other.
    */
  val DroppedEvent: String = "dropped"

  private val DroppedEventAttr: Attribute[String] = Attribute(MetricNames.Attr.Event, DroppedEvent)

  private val KnownEventAttrs: Map[String, Attribute[String]] = Map(
    SseEventName.Phase -> Attribute(MetricNames.Attr.Event, SseEventName.Phase),
    SseEventName.Done -> Attribute(MetricNames.Attr.Event, SseEventName.Done),
    SseEventName.Error -> Attribute(MetricNames.Attr.Event, SseEventName.Error),
    SseEventName.Heartbeat -> Attribute(MetricNames.Attr.Event, SseEventName.Heartbeat),
    SseEventName.Capabilities -> Attribute(MetricNames.Attr.Event, SseEventName.Capabilities),
    SseEventName.Row -> Attribute(MetricNames.Attr.Event, SseEventName.Row),
    SseEventName.Alerts -> Attribute(MetricNames.Attr.Event, SseEventName.Alerts),
    SseEventName.Message -> Attribute(MetricNames.Attr.Event, SseEventName.Message),
    SseEventName.Consumed -> Attribute(MetricNames.Attr.Event, SseEventName.Consumed)
  )
}
