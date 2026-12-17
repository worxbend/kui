package kui.http.sse

import scala.annotation.tailrec

import fs2.{Chunk, Pipe, Pull, Stream}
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

  /** Splits the byte stream into events on the blank line that terminates each one. */
  def parse[F[_]]: Pipe[F, Byte, SseEvent] =
    bytes =>
      bytes
        .through(fs2.text.utf8.decode)
        .through(frames)
        .map(parseFrame)
        .unNone

  final private case class FrameState(
      isFirstChar: Boolean,
      skipNextLf: Boolean,
      pendingLine: String,
      acc: List[String]
  )

  private val InitialFrameState: FrameState =
    FrameState(isFirstChar = true, skipNextLf = false, pendingLine = "", acc = Nil)

  /** Splits decoded text into frames terminated by an empty line (`\n`, `\r\n`, or `\r`), discarding any
    * incomplete trailing line or frame at EOF and stripping a single optional leading UTF-8 BOM (WHATWG SSE
    * §9.2.6).
    */
  private def frames[F[_]]: Pipe[F, String, List[String]] = {
    @tailrec
    def processString(
        s: String,
        idx: Int,
        isFirstChar: Boolean,
        skipNextLf: Boolean,
        lineBuf: java.lang.StringBuilder,
        acc: List[String],
        emitted: List[List[String]]
    ): (FrameState, List[List[String]]) =
      if idx >= s.length then (FrameState(isFirstChar, skipNextLf, lineBuf.toString, acc), emitted)
      else {
        val c = s.charAt(idx)
        if isFirstChar && c == Utf8Bom then
          processString(s, idx + 1, isFirstChar = false, skipNextLf = false, lineBuf, acc, emitted)
        else if skipNextLf && c == '\n' then
          processString(s, idx + 1, isFirstChar = false, skipNextLf = false, lineBuf, acc, emitted)
        else if c == '\n' || c == '\r' then {
          val nextSkipLf = c == '\r'
          if lineBuf.length == 0 then {
            val nextEmitted = if acc.nonEmpty then acc.reverse :: emitted else emitted
            processString(s, idx + 1, isFirstChar = false, nextSkipLf, lineBuf, Nil, nextEmitted)
          } else {
            val line = lineBuf.toString
            lineBuf.setLength(0)
            processString(s, idx + 1, isFirstChar = false, nextSkipLf, lineBuf, line :: acc, emitted)
          }
        } else {
          val _ = lineBuf.append(c)
          processString(s, idx + 1, isFirstChar = false, skipNextLf = false, lineBuf, acc, emitted)
        }
      }

    @tailrec
    def processChunk(
        chunk: Chunk[String],
        chunkIdx: Int,
        state: FrameState,
        emitted: List[List[String]]
    ): (FrameState, List[List[String]]) =
      if chunkIdx >= chunk.size then (state, emitted.reverse)
      else {
        val s = chunk(chunkIdx)
        if s.isEmpty then processChunk(chunk, chunkIdx + 1, state, emitted)
        else {
          val lineBuf = new java.lang.StringBuilder(state.pendingLine)
          val step =
            processString(s, 0, state.isFirstChar, state.skipNextLf, lineBuf, state.acc, emitted)
          processChunk(chunk, chunkIdx + 1, step._1, step._2)
        }
      }

    def go(remaining: Stream[F, String], state: FrameState): Pull[F, List[String], Unit] =
      remaining.pull.uncons.flatMap {
        case None => Pull.done
        case Some((chunk, rest)) =>
          val result = processChunk(chunk, 0, state, Nil)
          val nextState = result._1
          val completed = result._2
          if completed.isEmpty then go(rest, nextState)
          else Pull.output(Chunk.from(completed)) >> go(rest, nextState)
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
