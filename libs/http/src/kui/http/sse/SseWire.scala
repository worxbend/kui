package kui.http.sse

import scala.annotation.tailrec
import scala.util.control.NoStackTrace

import fs2.{Chunk, Pipe, Pull, RaiseThrowable, Stream}
import io.circe.Json
import io.circe.parser.parse as parseJson

/** The inverse of `kui.http.sse.SseEvent.render`: raw `text/event-stream` bytes back into events.
  *
  * The gateway needs this because it is the one process that both reads and writes SSE. A service renders
  * events; the gateway parses them so that it can re-frame them with its own correlation id and count them on
  * its own metrics, and then renders them again for the browser. Going through the typed value rather than
  * copying bytes through is what lets `Sse.stream` apply the heartbeat and the terminal-event rule (ADR-035)
  * to a proxied stream exactly as it does to a locally produced one.
  *
  * ==Why it lives here==
  *
  * It began in `services/gateway/api`, with a note saying that `libs/http` renders and that nothing else in
  * KUI reads SSE on the JVM, so a shared parser would be a public API for one caller — and that if a second
  * JVM consumer ever appeared, moving the file here was the whole change. `services/cluster/client` is that
  * second consumer (ADR-046): it subscribes to the cluster service's change stream, and a second parser
  * written beside it would be the same wire format understood in two places. So the file moved, unchanged.
  *
  * ==What it deliberately does not implement==
  *
  * The `retry:` field: the gateway does not reconnect upstream, the browser reconnects to the gateway, and
  * neither uses it. It is in the SSE specification and implementing it would be untested code.
  *
  * Comment lines beginning with `:` are ignored directly by [[parseFrame]]'s single-pass parser: a
  * `:`-leading line has an empty field name, which matches none of `data`, `event`, or `id`. There was a
  * `filterNot(_.startsWith(":"))` in [[parseFrame]] saying so twice; it was removed after a mutation proved
  * it inert — deleting it left `SseWireSuite`'s two comment cases green, because they assert the behaviour
  * rather than the line.
  */
object SseWire {

  private val DefaultEventName: String = "message"
  private val Utf8Bom: Char = '\uFEFF'
  private val UnboundedFrameChars: Long = Long.MaxValue

  /** Default ceiling on buffered characters for a single incomplete SSE line or frame (1 MiB of chars). */
  val DefaultMaxFrameChars: Int = 1024 * 1024

  /** Raised by [[parseBounded]] when an upstream omits line or frame terminators past the configured limit.
    */
  final case class FrameLimitExceeded(limitChars: Int)
      extends RuntimeException(s"SSE frame exceeded maximum buffered size of $limitChars characters")
      with NoStackTrace

  /** Splits the byte stream into events on the blank line that terminates each one. */
  def parse[F[_]]: Pipe[F, Byte, SseEvent] =
    bytes =>
      bytes
        .through(fs2.text.utf8.decode)
        .through(frames)
        .map(parseFrame)
        .unNone

  /** Splits the byte stream into events while bounding the buffered size of any single incomplete line or
    * frame. Fails the stream with [[FrameLimitExceeded]] once buffered characters exceed `maxFrameChars`.
    */
  def parseBounded[F[_]: RaiseThrowable](
      maxFrameChars: Int = DefaultMaxFrameChars
  ): Pipe[F, Byte, SseEvent] =
    bytes =>
      bytes
        .through(fs2.text.utf8.decode)
        .through(framesBounded(maxFrameChars))
        .map(parseFrame)
        .unNone

  final private case class FrameState(
      isFirstChar: Boolean,
      skipNextLf: Boolean,
      pendingLineParts: List[String],
      pendingLineChars: Int,
      acc: List[String],
      frameChars: Int
  )

  private enum ScanOutcome {
    case Continue(state: FrameState, emitted: List[List[String]])
    case Exceeded(emitted: List[List[String]], limitChars: Int)
  }

  private val InitialFrameState: FrameState =
    FrameState(
      isFirstChar = true,
      skipNextLf = false,
      pendingLineParts = Nil,
      pendingLineChars = 0,
      acc = Nil,
      frameChars = 0
    )

  private def assembleLine(
      reversedParts: List[String],
      tailPart: String,
      totalChars: Int
  ): String =
    if reversedParts.isEmpty then tailPart
    else {
      val parts =
        if tailPart.isEmpty then reversedParts.reverse
        else (tailPart :: reversedParts).reverse
      val sb = new java.lang.StringBuilder(totalChars)
      parts.foreach { part =>
        val _ = sb.append(part)
      }
      sb.toString
    }

  private def finishString(
      s: String,
      segStart: Int,
      isFirstChar: Boolean,
      skipNextLf: Boolean,
      pendingLineParts: List[String],
      pendingLineChars: Int,
      acc: List[String],
      frameChars: Int
  ): FrameState = {
    val tailLen = s.length - segStart
    if tailLen == 0 then
      FrameState(isFirstChar, skipNextLf, pendingLineParts, pendingLineChars, acc, frameChars)
    else {
      val fragment = if segStart == 0 then s else s.substring(segStart)
      FrameState(
        isFirstChar = isFirstChar,
        skipNextLf = skipNextLf,
        pendingLineParts = fragment :: pendingLineParts,
        pendingLineChars = pendingLineChars + tailLen,
        acc = acc,
        frameChars = frameChars
      )
    }
  }

  private def completeLine(
      s: String,
      segStart: Int,
      idx: Int,
      pendingLineParts: List[String],
      lineChars: Int
  ): String = {
    val tailPart = if idx == segStart then "" else s.substring(segStart, idx)
    assembleLine(pendingLineParts, tailPart, lineChars)
  }

  private def exceedsLimit(frameChars: Int, pendingLineChars: Int, segLen: Int, limitChars: Long): Boolean =
    limitChars != UnboundedFrameChars &&
      frameChars.toLong + pendingLineChars.toLong + segLen.toLong + 1L > limitChars

  private def scanString(
      s: String,
      state: FrameState,
      initialEmitted: List[List[String]],
      limitChars: Long
  ): ScanOutcome = {
    val len = s.length

    @tailrec
    def loop(
        idx: Int,
        segStart: Int,
        isFirstChar: Boolean,
        skipNextLf: Boolean,
        pendingLineParts: List[String],
        pendingLineChars: Int,
        acc: List[String],
        frameChars: Int,
        emitted: List[List[String]]
    ): ScanOutcome =
      if idx >= len then
        ScanOutcome.Continue(
          finishString(
            s,
            segStart,
            isFirstChar,
            skipNextLf,
            pendingLineParts,
            pendingLineChars,
            acc,
            frameChars
          ),
          emitted
        )
      else {
        val c = s.charAt(idx)
        if (isFirstChar && c == Utf8Bom) || (skipNextLf && c == '\n') then
          loop(
            idx = idx + 1,
            segStart = idx + 1,
            isFirstChar = false,
            skipNextLf = false,
            pendingLineParts = pendingLineParts,
            pendingLineChars = pendingLineChars,
            acc = acc,
            frameChars = frameChars,
            emitted = emitted
          )
        else if c == '\n' || c == '\r' then {
          val nextSkipLf = c == '\r'
          val lineChars = pendingLineChars + (idx - segStart)
          if lineChars == 0 then
            loop(
              idx = idx + 1,
              segStart = idx + 1,
              isFirstChar = false,
              skipNextLf = nextSkipLf,
              pendingLineParts = Nil,
              pendingLineChars = 0,
              acc = Nil,
              frameChars = 0,
              emitted = if acc.nonEmpty then acc.reverse :: emitted else emitted
            )
          else {
            val line = completeLine(s, segStart, idx, pendingLineParts, lineChars)
            loop(
              idx = idx + 1,
              segStart = idx + 1,
              isFirstChar = false,
              skipNextLf = nextSkipLf,
              pendingLineParts = Nil,
              pendingLineChars = 0,
              acc = line :: acc,
              frameChars = frameChars + lineChars,
              emitted = emitted
            )
          }
        } else if exceedsLimit(frameChars, pendingLineChars, idx - segStart, limitChars) then
          ScanOutcome.Exceeded(emitted, limitChars.toInt)
        else
          loop(
            idx = idx + 1,
            segStart = segStart,
            isFirstChar = false,
            skipNextLf = false,
            pendingLineParts = pendingLineParts,
            pendingLineChars = pendingLineChars,
            acc = acc,
            frameChars = frameChars,
            emitted = emitted
          )
      }

    loop(
      idx = 0,
      segStart = 0,
      isFirstChar = state.isFirstChar,
      skipNextLf = state.skipNextLf,
      pendingLineParts = state.pendingLineParts,
      pendingLineChars = state.pendingLineChars,
      acc = state.acc,
      frameChars = state.frameChars,
      emitted = initialEmitted
    )
  }

  private def stepChunk(
      chunk: Chunk[String],
      initialState: FrameState,
      limitChars: Long
  ): ScanOutcome = {
    @tailrec
    def processChunk(
        chunkIdx: Int,
        state: FrameState,
        emitted: List[List[String]]
    ): ScanOutcome =
      if chunkIdx >= chunk.size then ScanOutcome.Continue(state, emitted.reverse)
      else {
        val s = chunk(chunkIdx)
        if s.isEmpty then processChunk(chunkIdx + 1, state, emitted)
        else
          scanString(s, state, emitted, limitChars) match {
            case ScanOutcome.Continue(nextState, nextEmitted) =>
              processChunk(chunkIdx + 1, nextState, nextEmitted)
            case ScanOutcome.Exceeded(emittedSoFar, limit) =>
              ScanOutcome.Exceeded(emittedSoFar.reverse, limit)
          }
      }

    processChunk(0, initialState, Nil)
  }

  private def framesWith[F[_]](limitChars: Long)(
      onExceeded: Int => Pull[F, List[String], Unit]
  ): Pipe[F, String, List[String]] = {
    def emitThen(
        completed: List[List[String]],
        next: Pull[F, List[String], Unit]
    ): Pull[F, List[String], Unit] =
      if completed.isEmpty then next
      else Pull.output(Chunk.from(completed)) >> next

    def go(remaining: Stream[F, String], state: FrameState): Pull[F, List[String], Unit] =
      remaining.pull.uncons.flatMap {
        case None => Pull.done
        case Some((chunk, rest)) =>
          stepChunk(chunk, state, limitChars) match {
            case ScanOutcome.Continue(nextState, completed) =>
              emitThen(completed, go(rest, nextState))
            case ScanOutcome.Exceeded(completed, exceededLimit) =>
              emitThen(completed, onExceeded(exceededLimit))
          }
      }

    text => go(text, InitialFrameState).stream
  }

  /** Splits decoded text into frames terminated by an empty line (`\n`, `\r\n`, or `\r`), discarding any
    * incomplete trailing line or frame at EOF and stripping a single optional leading UTF-8 BOM (WHATWG SSE
    * §9.2.6).
    */
  private def frames[F[_]]: Pipe[F, String, List[String]] =
    framesWith[F](UnboundedFrameChars)(_ => Pull.done)

  private def framesBounded[F[_]: RaiseThrowable](maxFrameChars: Int): Pipe[F, String, List[String]] =
    framesWith[F](maxFrameChars.toLong)(limit => Pull.raiseError[F](FrameLimitExceeded(limit)))

  /** One frame's field lines into an event, or `None` when the frame carries no `data:` at all. */
  def parseFrame(lines: List[String]): Option[SseEvent] = {
    @tailrec
    def loop(
        remaining: List[String],
        eventName: String,
        eventId: Option[String],
        dataLines: List[String]
    ): Option[SseEvent] =
      remaining match {
        case Nil =>
          dataLines match {
            case Nil => None
            case single :: Nil => Some(SseEvent(eventName, payload(single), eventId))
            case multiple => Some(SseEvent(eventName, payload(multiple.reverse.mkString("\n")), eventId))
          }

        case line :: tail =>
          val colon = line.indexOf(':')
          if colon == 0 then loop(tail, eventName, eventId, dataLines)
          else {
            val nameLen = if colon < 0 then line.length else colon
            if nameLen == 4 && line.regionMatches(0, "data", 0, 4) then
              loop(tail, eventName, eventId, extractFieldValue(line, colon) :: dataLines)
            else if nameLen == 5 && line.regionMatches(0, "event", 0, 5) then
              loop(tail, extractFieldValue(line, colon), eventId, dataLines)
            else if nameLen == 2 && line.regionMatches(0, "id", 0, 2) then
              loop(tail, eventName, parseIdField(line, colon).orElse(eventId), dataLines)
            else loop(tail, eventName, eventId, dataLines)
          }
      }

    loop(lines, DefaultEventName, None, Nil)
  }

  private def fieldValueStart(line: String, colon: Int): Int = {
    val after = colon + 1
    if after < line.length && line.charAt(after) == ' ' then after + 1
    else after
  }

  /** Value after `id:`, ignoring values containing U+0000 per WHATWG SSE §9.2.6. */
  private def parseIdField(line: String, colon: Int): Option[String] =
    if colon < 0 then Some("")
    else {
      val start = fieldValueStart(line, colon)
      if line.indexOf('\u0000', start) >= 0 then None
      else Some(if start >= line.length then "" else line.substring(start))
    }

  /** Value after `name:`, removing the single optional leading space per the SSE grammar. */
  private def extractFieldValue(line: String, colon: Int): String =
    if colon < 0 then ""
    else {
      val start = fieldValueStart(line, colon)
      if start >= line.length then "" else line.substring(start)
    }

  /** A `data:` payload that is not JSON is kept as a JSON string rather than dropped: an event that cannot be
    * parsed is still an event that happened, and losing it silently would be worse than forwarding it in a
    * shape the browser can at least see.
    */
  private def payload(raw: String): Json = parseJson(raw).getOrElse(Json.fromString(raw))
}
