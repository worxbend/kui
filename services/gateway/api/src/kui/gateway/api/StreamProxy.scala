package kui.gateway.api

import cats.effect.kernel.{Async, Ref}
import cats.syntax.all.*
import fs2.concurrent.Channel
import fs2.{Chunk, Stream}

import kui.contracts.ErrorEnvelope
import kui.contracts.sse.SseEventName
import kui.http.sse.SseEvent

/** Re-streams an upstream server-sent-events body to the browser.
  *
  * The gateway is the only process a browser talks to, so every stream a service produces has to travel one
  * more hop. This object is that hop, and it does as little as possible on purpose: it moves bytes through a
  * bounded queue and it notices whether the stream ended properly. It never parses an event in order to
  * re-encode it — a gateway that decoded and re-serialised the envelope would be a second place where the
  * envelope is defined, and the two would eventually disagree about a field name with no test able to see it.
  *
  * ==Three rules that are each easy to get wrong, and each a named test==
  *
  *   1. **The per-upstream request timeout applies to the response headers, not to the body.** A tail is
  *      supposed to stay open for hours. A thirty-second call timeout applied to the body would kill live
  *      mode every thirty seconds, and it would look to the user like a Kafka problem rather than a gateway
  *      one. `SttpServiceClient.streamBytes` bounds the call that *obtains* the response headers; nothing
  *      here bounds the body, and `StreamProxySuite.doesNotApplyTheRequestTimeoutToTheBody` runs five minutes
  *      of virtual time through it to say so.
  *   2. **The queue between upstream and downstream is bounded and blocks.** It never drops. Dropping here
  *      would lose records the service has already counted as delivered and reported in its `consumed` event,
  *      and no client could detect the discrepancy: the numbers would simply be wrong. Blocking instead
  *      pushes backpressure up to the Kafka consumer, which is where it belongs.
  *   3. **A stream that dies without a terminal event gets one.** The reference product's failure mode is a
  *      connection that simply stops: the browser cannot tell a finished search from a broken one, so it
  *      shows whatever it has and says nothing. ADR-035 gives every stream a terminal `done` or `error`, and
  *      [[withTerminalEvent]] is what makes that true even when the upstream process was killed mid-body.
  */
object StreamProxy {

  /** How many upstream chunks may sit in the hand-off queue.
    *
    * Chunks, not bytes: fs2 hands the body over in whatever sizes the transport produced, so this bounds the
    * *number* of outstanding pieces rather than the memory exactly. It is small deliberately. The queue is
    * there to decouple the two hops by a little, not to buffer a stream — a large queue would mean the
    * gateway holding records the browser has not asked for and cannot be told about.
    */
  val DefaultQueueSize: Int = 64

  /** Moves an upstream body downstream through a bounded, blocking queue.
    *
    * Cancellation runs the other way: when the browser goes away the downstream stream is cancelled, fs2
    * cancels the producer running under `concurrently`, and that cancellation reaches the upstream request —
    * which reaches the service, which closes its Kafka consumer. That chain is the milestone's third exit
    * criterion, and this is its middle link.
    *
    * An upstream failure is raised here rather than swallowed, so that the caller can decide what the client
    * is told. [[withTerminalEvent]] is that decision for an SSE body. It is raised *after* every chunk the
    * upstream delivered before failing, never instead of them: what arrived stands (ADR-032).
    *
    * @param queueSize
    *   values below one are treated as one. A queue of zero would be a stream that never moves, and failing
    *   the whole request over a misconfigured buffer size would be a worse answer than the smallest one that
    *   works.
    */
  def relay[F[_]: Async](upstream: Stream[F, Byte], queueSize: Int = DefaultQueueSize): Stream[F, Byte] =
    Stream
      .eval(
        (
          Channel.bounded[F, Chunk[Byte]](math.max(1, queueSize)),
          Ref.of[F, Option[Throwable]](None)
        ).tupled
      )
      .flatMap { (channel, failure) =>
        // The failure is recorded rather than raised out of the producer, and `channel.close` runs in
        // `onFinalize` after `handleErrorWith`, so:
        //   1. the consumer drains every chunk that arrived before an upstream failure and only then raises
        //      it (ADR-032);
        //   2. `channel.close` is non-blocking even when the buffer is full, so cancelling the consumer with
        //      a full buffer never deadlocks producer cleanup;
        //   3. if `upstream` itself terminates by cancellation, `onFinalize` still closes the channel so
        //      `drained` finishes cleanly and `withTerminalEvent` can append ADR-035's terminal error frame.
        val producer =
          upstream.chunks
            .evalMap(chunk => channel.send(chunk).void)
            .handleErrorWith(cause => Stream.exec(failure.set(Some(cause))))
            .onFinalize(channel.close.void)

        val drained =
          channel.stream.unchunks ++
            Stream.eval(failure.get).flatMap(_.fold(Stream.empty.covaryAll[F, Byte])(Stream.raiseError[F]))

        // `concurrently` cancels the producer when the consumer finishes or is cancelled, and `onFinalize`
        // guarantees the channel is always closed so the consumer never hangs waiting on a dead producer.
        drained.concurrently(producer)
      }

  /** Relays a body and guarantees it ends with one of ADR-035's terminal events.
    *
    * If the upstream sent its own `done` or `error`, nothing is added: the gateway does not synthesise a
    * terminal event for a stream that already has one, and it does not replace the upstream's `error` with
    * one of its own, because the upstream knows what went wrong and the gateway does not.
    *
    * If the upstream ended — or failed — without a terminal event, the envelope given here is appended as an
    * `error` event. That is the behaviour this milestone exists to beat: a truncated connection with no
    * explanation, which the browser can only render as "the search finished, apparently".
    *
    * The bytes the upstream sent are forwarded unchanged. The detection below reads them as it passes them
    * on; it never rebuilds them.
    */
  def withTerminalEvent[F[_]: Async](
      upstream: Stream[F, Byte],
      onMissingTerminal: => ErrorEnvelope,
      queueSize: Int = DefaultQueueSize
  ): Stream[F, Byte] =
    withTerminalEventF(upstream, Async[F].delay(onMissingTerminal), queueSize)

  /** Effectful variant of [[withTerminalEvent]] that computes the fallback envelope lazily only if the
    * upstream actually finishes or fails without a terminal event — so timestamps reflect the failure time
    * rather than the stream's start time.
    */
  def withTerminalEventF[F[_]: Async](
      upstream: Stream[F, Byte],
      onMissingTerminal: F[ErrorEnvelope],
      queueSize: Int = DefaultQueueSize
  ): Stream[F, Byte] =
    withTerminalEventOnFailure(upstream, _ => onMissingTerminal, queueSize)

  /** [[withTerminalEventF]], told *why* the upstream ended without a terminal event.
    *
    * The fallback receives the failure the upstream raised, or `None` when it closed cleanly having said
    * nothing terminal. That distinction is what lets a relay keep the promise at the top of
    * [[withTerminalEvent]] — the gateway does not replace the upstream's error with one of its own — for the
    * one error an upstream can only report *before* its first byte: a service that refuses a stream answers
    * with an ordinary error response rather than a stream, the client raises that typed refusal through the
    * body, and without the cause every such refusal reached the browser as "the service could not be
    * reached".
    *
    * The bytes and the framing are exactly those of [[withTerminalEventF]], which delegates here: an upstream
    * terminal event still suppresses the fallback, and the fallback is still evaluated only if it is needed.
    */
  def withTerminalEventOnFailure[F[_]: Async](
      upstream: Stream[F, Byte],
      onMissingTerminal: Option[Throwable] => F[ErrorEnvelope],
      queueSize: Int = DefaultQueueSize
  ): Stream[F, Byte] =
    Stream.eval((TerminalWatch[F], Ref.of[F, Option[Throwable]](None)).tupled).flatMap { (watch, failure) =>
      val body = relay(upstream, queueSize).chunks.evalTap(watch.observe).flatMap(Stream.chunk)

      // `handleErrorWith` catches the upstream failure that `relay` raised and keeps it for the fallback; the
      // append after it covers the quieter case: an upstream that closed the connection cleanly having said
      // nothing terminal.
      body.handleErrorWith(cause => Stream.exec(failure.set(Some(cause)))) ++ Stream
        .eval(watch.sawTerminal)
        .flatMap {
          case true => Stream.empty
          case false =>
            Stream
              .eval((watch.separator, failure.get.flatMap(onMissingTerminal)).tupled)
              .flatMap { (prefix, envelope) =>
                val frame = Stream.chunk(Chunk.array(SseEvent.bytes(SseEvent.error(envelope))))
                if prefix.isEmpty then frame
                else Stream.chunk(Chunk.array(prefix)) ++ frame
              }
        }
    }

  /** Whether a terminal event has gone past, worked out from the bytes without decoding them.
    *
    * SSE frames are line-oriented, and a terminal frame is identified by one line: `event: done` or
    * `event: error`. A chunk can end in the middle of a line, so the parser position is carried into the next
    * one. Only complete lines are accepted, which is why a chunk boundary cannot hide a terminal event and
    * cannot invent one either. Bytes from `data:` lines are not retained: once a line cannot be a terminal
    * event, one constant-size discard state is enough until its newline arrives.
    *
    * ==Visible to this package's tests, and why it has to be==
    *
    * `private[api]` rather than `private`, and the one word is load-bearing. The carry is *usually*
    * unreachable from [[withTerminalEvent]]: everything above goes through [[relay]], whose bounded queue
    * re-chunks the body before [[observe]] ever sees it, so a split a caller made upstream usually does not
    * survive to here. *Usually* is the corrected word — this paragraph said "cannot", and published as a
    * measurement that with the carry deleted (`(Vector.empty, pieces.init)`) the whole suite stayed green
    * including `aTerminalEventSplitAcrossChunkBoundariesIsStillSeen`, which feeds `chunkLimit(1)`. That is
    * not what the mutation does. W11-A2 ran it four consecutive times on 2026-09-12: the case was **red on
    * run 2** and green on runs 1, 3 and 4. [[relay]] drains its `Queue.bounded` from a second fibre, so how
    * many source chunks are coalesced into one dequeued chunk is a scheduling outcome rather than a property
    * of this code, and a gate that fires one run in four reads as a flake. So that case holds the end-to-end
    * property only — one terminal event out, none appended — and is not a gate on the carry;
    * `StreamProxySuite` carries the four-run table beside it and says so. Its direct [[observe]] cases are
    * the deterministic gates on parser state crossing chunk boundaries.
    */
  final private[api] class TerminalWatch[F[_]: Async] private (
      state: Ref[F, TerminalWatch.WatchState]
  ) {

    def observe(chunk: Chunk[Byte]): F[Unit] =
      if chunk.isEmpty then Async[F].unit
      else
        state.get.flatMap { current =>
          if current.seen then Async[F].unit
          else
            state.update { latest =>
              if latest.seen then latest
              else TerminalWatch.scan(latest, chunk)
            }
        }

    def sawTerminal: F[Boolean] = state.get.map(_.seen)

    /** Byte separator needed before appending a synthetic fallback SSE frame so mid-line or mid-frame
      * truncation never corrupts the fallback error event.
      */
    private[api] def separator: F[Array[Byte]] = state.get.map(_.separator)

    /** Payload bytes retained solely for terminal detection. Package-visible so the bounded-memory rule can
      * be asserted directly instead of inferred from a timing-sensitive heap measurement.
      */
    private[api] def retainedPayloadBytes: F[Int] = state.get.map(_.line.retainedPayloadBytes)
  }

  private val Newline: Byte = '\n'.toByte
  private val CarriageReturn: Byte = '\r'.toByte
  private val SingleNewline: Array[Byte] = Array(Newline)
  private val DoubleNewline: Array[Byte] = Array(Newline, Newline)

  private[api] object TerminalWatch {

    final private case class WatchState(
        line: LineState,
        atLineStart: Boolean,
        skipNextLf: Boolean,
        inFrame: Boolean,
        frameHasData: Boolean,
        frameTerminalEvent: Boolean,
        seen: Boolean
    ) {
      def separator: Array[Byte] =
        if !inFrame && atLineStart then Array.emptyByteArray
        else if inFrame && atLineStart && !skipNextLf then SingleNewline
        else DoubleNewline
    }

    private val InitialState: WatchState =
      WatchState(
        line = LineState.Start,
        atLineStart = true,
        skipNextLf = false,
        inFrame = false,
        frameHasData = false,
        frameTerminalEvent = false,
        seen = false
      )

    /** Constant-size progress through the SSE field prefixes the watcher cares about (`event:` and `data:`).
      *
      * A Kafka value lives on an SSE `data:` line and can be megabytes long. Keeping that line until its
      * newline both retained the whole payload and re-scanned the growing prefix for every network chunk.
      * Once a line's prefix is classified into [[LineState.DataLine]], [[LineState.EventOther]], or
      * [[LineState.Discard]], a fixed-size parser position is enough until its line break arrives; payload
      * bytes themselves are never retained.
      */
    private enum LineState {
      case Start
      case EventPrefix(matched: Int)
      case EventLeadingWhitespace
      case EventName(target: String, matched: Int)
      case EventTrailingWhitespace
      case EventOther
      case DataPrefix(matched: Int)
      case DataLine
      case Discard

      /** No state contains bytes from the body; each case is a fixed-size parser position. */
      def retainedPayloadBytes: Int = 0
    }

    /** Scans one transport chunk once over its primitive byte array and returns the next frame/line parser
      * state. `0x0a` and `0x0d` cannot occur inside a multi-byte UTF-8 sequence, so byte-level line and blank
      * line detection is exact even when the transport splits a character across chunks.
      */
    private def scan(initial: WatchState, chunk: Chunk[Byte]): WatchState = {
      val slice = chunk.toArraySlice
      val bytes: Array[Byte] = slice.values
      var line = initial.line
      var atLineStart = initial.atLineStart
      var skipNextLf = initial.skipNextLf
      var inFrame = initial.inFrame
      var frameHasData = initial.frameHasData
      var frameTerminalEvent = initial.frameTerminalEvent
      var seen = initial.seen
      var index = slice.offset
      val end = slice.offset + slice.length

      while index < end && !seen do
        if skipNextLf then {
          skipNextLf = false
          if bytes(index) == Newline then index += 1
        } else
          line match {
            case LineState.Discard | LineState.DataLine | LineState.EventOther =>
              while index < end && bytes(index) != Newline && bytes(index) != CarriageReturn do index += 1
              if index < end then {
                if bytes(index) == CarriageReturn then skipNextLf = true
                line match {
                  case LineState.DataLine => frameHasData = true
                  case LineState.EventOther => frameTerminalEvent = false
                  case _ => ()
                }
                inFrame = true
                atLineStart = true
                line = LineState.Start
                index += 1
              }
            case _ =>
              val byte = bytes(index)
              if byte == Newline || byte == CarriageReturn then {
                if byte == CarriageReturn then skipNextLf = true
                if atLineStart then {
                  if inFrame then {
                    if frameTerminalEvent && frameHasData then seen = true
                    inFrame = false
                    frameHasData = false
                    frameTerminalEvent = false
                  }
                  line = LineState.Start
                } else {
                  line match {
                    case LineState.EventTrailingWhitespace =>
                      frameTerminalEvent = true
                    case LineState.EventPrefix(5) | LineState.EventLeadingWhitespace |
                        LineState.EventName(_, _) =>
                      frameTerminalEvent = false
                    case LineState.DataPrefix(4) =>
                      frameHasData = true
                    case _ => ()
                  }
                  inFrame = true
                  atLineStart = true
                  line = LineState.Start
                }
              } else {
                atLineStart = false
                line = advance(line, byte)
              }
              index += 1
          }

      if (line eq initial.line) &&
        atLineStart == initial.atLineStart &&
        skipNextLf == initial.skipNextLf &&
        inFrame == initial.inFrame &&
        frameHasData == initial.frameHasData &&
        frameTerminalEvent == initial.frameTerminalEvent &&
        seen == initial.seen
      then initial
      else WatchState(line, atLineStart, skipNextLf, inFrame, frameHasData, frameTerminalEvent, seen)
    }

    private def advance(current: LineState, byte: Byte): LineState =
      current match {
        case LineState.Start =>
          if byte == EventFieldName.charAt(0).toByte then LineState.EventPrefix(1)
          else if byte == DataFieldName.charAt(0).toByte then LineState.DataPrefix(1)
          else LineState.Discard

        case LineState.EventPrefix(matched) =>
          if matched < EventFieldName.length then
            if byte == EventFieldName.charAt(matched).toByte then LineState.EventPrefix(matched + 1)
            else LineState.Discard
          else if byte == Colon then LineState.EventLeadingWhitespace
          else LineState.Discard

        case LineState.EventLeadingWhitespace =>
          if isTrimWhitespace(byte) then LineState.EventLeadingWhitespace
          else if byte == SseEventName.Done.charAt(0).toByte then
            LineState.EventName(SseEventName.Done, matched = 1)
          else if byte == SseEventName.Error.charAt(0).toByte then
            LineState.EventName(SseEventName.Error, matched = 1)
          else LineState.EventOther

        case LineState.EventName(target, matched) =>
          if byte != target.charAt(matched).toByte then LineState.EventOther
          else if matched + 1 == target.length then LineState.EventTrailingWhitespace
          else LineState.EventName(target, matched + 1)

        case LineState.EventTrailingWhitespace =>
          if isTrimWhitespace(byte) then LineState.EventTrailingWhitespace else LineState.EventOther

        case LineState.EventOther => LineState.EventOther

        case LineState.DataPrefix(matched) =>
          if matched < DataFieldName.length then
            if byte == DataFieldName.charAt(matched).toByte then LineState.DataPrefix(matched + 1)
            else LineState.Discard
          else if byte == Colon then LineState.DataLine
          else LineState.Discard

        case LineState.DataLine => LineState.DataLine

        case LineState.Discard => LineState.Discard
      }

    /** `String.trim`, used by the former implementation, removes characters through U+0020. Terminal names
      * and the field prefix are ASCII, so applying the same rule to their UTF-8 bytes preserves detection.
      */
    private def isTrimWhitespace(byte: Byte): Boolean = (byte & 0xff) <= 0x20

    private val Colon: Byte = ':'.toByte
    private val EventFieldName: String = "event"
    private val DataFieldName: String = "data"

    def apply[F[_]: Async]: F[TerminalWatch[F]] =
      Ref.of[F, WatchState](InitialState).map(new TerminalWatch[F](_))
  }
}
