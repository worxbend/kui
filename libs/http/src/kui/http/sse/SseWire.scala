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
  * Comment lines beginning with `:` are ignored, and it is [[field]] that ignores them rather than a filter
  * of their own: a `:`-leading line has an empty field name, which none of the three `collect` patterns below
  * matches. There was a `filterNot(_.startsWith(":"))` in [[parseFrame]] saying so twice; it was removed
  * after a mutation proved it inert — deleting it left `SseWireSuite`'s two comment cases green, because they
  * assert the behaviour rather than the line.
  */
object SseWire {

  private val DefaultEventName: String = "message"
  private val Utf8Bom: Char = '\uFEFF'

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

  private enum StepResult {
    case Done(state: FrameState, emitted: List[List[String]])
    case Exceeded(emitted: List[List[String]], limitChars: Int)
  }

  private enum ChunkOutcome {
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

  @tailrec
  private def processString(
      s: String,
      idx: Int,
      segStart: Int,
      isFirstChar: Boolean,
      skipNextLf: Boolean,
      pendingLineParts: List[String],
      pendingLineChars: Int,
      acc: List[String],
      frameChars: Int,
      emitted: List[List[String]],
      maxFrameChars: Option[Int]
  ): StepResult =
    if idx >= s.length then {
      val tailLen = s.length - segStart
      val nextState =
        if tailLen == 0 then
          FrameState(isFirstChar, skipNextLf, pendingLineParts, pendingLineChars, acc, frameChars)
        else {
          val fragment = if segStart == 0 then s else s.substring(segStart)
          FrameState(
            isFirstChar,
            skipNextLf,
            fragment :: pendingLineParts,
            pendingLineChars + tailLen,
            acc,
            frameChars
          )
        }
      StepResult.Done(nextState, emitted)
    } else {
      val c = s.charAt(idx)
      if isFirstChar && c == Utf8Bom then
        processString(
          s,
          idx + 1,
          idx + 1,
          isFirstChar = false,
          skipNextLf = false,
          pendingLineParts,
          pendingLineChars,
          acc,
          frameChars,
          emitted,
          maxFrameChars
        )
      else if skipNextLf && c == '\n' then
        processString(
          s,
          idx + 1,
          idx + 1,
          isFirstChar = false,
          skipNextLf = false,
          pendingLineParts,
          pendingLineChars,
          acc,
          frameChars,
          emitted,
          maxFrameChars
        )
      else if c == '\n' || c == '\r' then {
        val nextSkipLf = c == '\r'
        val segLen = idx - segStart
        val lineChars = pendingLineChars + segLen
        if lineChars == 0 then {
          val nextEmitted = if acc.nonEmpty then acc.reverse :: emitted else emitted
          processString(
            s,
            idx + 1,
            idx + 1,
            isFirstChar = false,
            nextSkipLf,
            Nil,
            0,
            Nil,
            0,
            nextEmitted,
            maxFrameChars
          )
        } else {
          val tailPart = if segLen == 0 then "" else s.substring(segStart, idx)
          val line = assembleLine(pendingLineParts, tailPart, lineChars)
          processString(
            s,
            idx + 1,
            idx + 1,
            isFirstChar = false,
            nextSkipLf,
            Nil,
            0,
            line :: acc,
            frameChars + lineChars,
            emitted,
            maxFrameChars
          )
        }
      } else
        maxFrameChars match {
          case Some(limit)
              if frameChars.toLong + pendingLineChars.toLong + (idx - segStart).toLong + 1L > limit.toLong =>
            StepResult.Exceeded(emitted, limit)
          case _ =>
            processString(
              s,
              idx + 1,
              segStart,
              isFirstChar = false,
              skipNextLf = false,
              pendingLineParts,
              pendingLineChars,
              acc,
              frameChars,
              emitted,
              maxFrameChars
            )
        }
    }

  private def stepChunk(
      chunk: Chunk[String],
      initialState: FrameState,
      maxFrameChars: Option[Int]
  ): ChunkOutcome = {
    @tailrec
    def processChunk(
        chunkIdx: Int,
        state: FrameState,
        emitted: List[List[String]]
    ): ChunkOutcome =
      if chunkIdx >= chunk.size then ChunkOutcome.Continue(state, emitted.reverse)
      else {
        val s = chunk(chunkIdx)
        if s.isEmpty then processChunk(chunkIdx + 1, state, emitted)
        else
          processString(
            s,
            idx = 0,
            segStart = 0,
            state.isFirstChar,
            state.skipNextLf,
            state.pendingLineParts,
            state.pendingLineChars,
            state.acc,
            state.frameChars,
            emitted,
            maxFrameChars
          ) match {
            case StepResult.Done(nextState, nextEmitted) =>
              processChunk(chunkIdx + 1, nextState, nextEmitted)
            case StepResult.Exceeded(emittedSoFar, limit) =>
              ChunkOutcome.Exceeded(emittedSoFar.reverse, limit)
          }
      }

    processChunk(0, initialState, Nil)
  }

  /** Splits decoded text into frames terminated by an empty line (`\n`, `\r\n`, or `\r`), discarding any
    * incomplete trailing line or frame at EOF and stripping a single optional leading UTF-8 BOM (WHATWG SSE
    * §9.2.6).
    */
  private def frames[F[_]]: Pipe[F, String, List[String]] = {
    def go(remaining: Stream[F, String], state: FrameState): Pull[F, List[String], Unit] =
      remaining.pull.uncons.flatMap {
        case None => Pull.done
        case Some((chunk, rest)) =>
          stepChunk(chunk, state, maxFrameChars = None) match {
            case ChunkOutcome.Continue(nextState, completed) =>
              if completed.isEmpty then go(rest, nextState)
              else Pull.output(Chunk.from(completed)) >> go(rest, nextState)
            case ChunkOutcome.Exceeded(completed, _) =>
              if completed.isEmpty then Pull.done
              else Pull.output(Chunk.from(completed))
          }
      }

    text => go(text, InitialFrameState).stream
  }

  private def framesBounded[F[_]: RaiseThrowable](maxFrameChars: Int): Pipe[F, String, List[String]] = {
    def go(remaining: Stream[F, String], state: FrameState): Pull[F, List[String], Unit] =
      remaining.pull.uncons.flatMap {
        case None => Pull.done
        case Some((chunk, rest)) =>
          stepChunk(chunk, state, maxFrameChars = Some(maxFrameChars)) match {
            case ChunkOutcome.Continue(nextState, completed) =>
              if completed.isEmpty then go(rest, nextState)
              else Pull.output(Chunk.from(completed)) >> go(rest, nextState)
            case ChunkOutcome.Exceeded(completed, limit) =>
              val fail = Pull.raiseError[F](FrameLimitExceeded(limit))
              if completed.isEmpty then fail
              else Pull.output(Chunk.from(completed)) >> fail
          }
      }

    text => go(text, InitialFrameState).stream
  }

  /** One frame's field lines into an event, or `None` when the frame carries no `data:` at all. */
  def parseFrame(lines: List[String]): Option[SseEvent] = {
    val fields = lines.flatMap(field)
    val data = fields.collect { case ("data", value) => value }

    Option.when(data.nonEmpty) {
      SseEvent(
        name = fields.collect { case ("event", value) => value }.lastOption.getOrElse(DefaultEventName),
        data = payload(data.mkString("\n")),
        id = fields.collect { case ("id", value) if !value.contains('\u0000') => value }.lastOption
      )
    }
  }

  /** `name: value`, with the single optional space after the colon removed, per the SSE grammar. */
  private def field(line: String): Option[(String, String)] =
    line.indexOf(':') match {
      case -1 => Some((line, ""))
      case at =>
        val value = line.substring(at + 1)
        Some((line.substring(0, at), if value.startsWith(" ") then value.drop(1) else value))
    }

  /** A `data:` payload that is not JSON is kept as a JSON string rather than dropped: an event that cannot be
    * parsed is still an event that happened, and losing it silently would be worse than forwarding it in a
    * shape the browser can at least see.
    */
  private def payload(raw: String): Json = parseJson(raw).getOrElse(Json.fromString(raw))
}
