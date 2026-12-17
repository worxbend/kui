package kui.http.sse

import java.nio.charset.StandardCharsets

import io.circe.Json

import kui.contracts.ErrorEnvelope
import kui.contracts.sse.{DoneReason, SseEventName}

/** One frame of a server-sent-events stream, before it becomes bytes.
  *
  * @param name
  *   the event name, from `SseEventName` in `contracts-core`. Named events are what let the browser route
  *   with `addEventListener` instead of switching on a field inside the payload (ADR-035).
  * @param data
  *   the JSON payload
  * @param id
  *   the signed cursor, when the stream has one (ADR-026). It reaches the browser as the SSE `id:` field,
  *   which is what `Last-Event-ID` sends back on a reconnect.
  */
final case class SseEvent(name: String, data: Json, id: Option[String] = None) {

  /** Whether this event ends the stream. Exactly one of these may be sent (ADR-035). */
  def isTerminal: Boolean = name == SseEventName.Done || name == SseEventName.Error

  def withId(cursor: String): SseEvent = copy(id = Some(cursor))
}

object SseEvent {

  /** The stream finished on purpose, and why. */
  def done(reason: DoneReason, cursor: Option[String]): SseEvent =
    SseEvent(
      SseEventName.Done,
      Json.obj(
        "reason" -> Json.fromString(reason.wire),
        "cursor" -> cursor.fold(Json.Null)(Json.fromString)
      ),
      cursor
    )

  /** The stream failed after it had started.
    *
    * It carries the same envelope an ordinary HTTP failure would (ADR-034), so the browser renders a
    * mid-stream failure with the code it already knows. A failure *before* the stream starts is an ordinary
    * HTTP error response and never reaches here.
    */
  def error(envelope: ErrorEnvelope): SseEvent =
    SseEvent(SseEventName.Error, ErrorEnvelope.given_Codec_ErrorEnvelope.apply(envelope))

  /** Sent while the stream is idle, to keep proxies and `EventSource` from giving up on it.
    *
    * An empty object rather than a comment: a comment is invisible to `EventSource`'s listeners, so a browser
    * could not tell "the connection is alive" from "nothing has happened yet", and the frontend's own parser
    * would have nothing to swallow.
    */
  val heartbeat: SseEvent = SseEvent(SseEventName.Heartbeat, Json.obj())

  /** A domain event: whatever the stream is actually about. */
  def data(name: String, payload: Json, id: Option[String] = None): SseEvent =
    SseEvent(name, payload, id)

  /** The bytes of one frame, exactly as they go on the wire.
    *
    * The field order — `event:`, then `id:` when present, then `data:` last, then a blank line — is a
    * contract, not a preference: `frontend/ui-kernel`'s parser is tested against these exact bytes, and
    * `SseSuite` asserts them here, so the two halves cannot drift apart.
    *
    * `data` is split on newlines and written as one `data:` line each, which is what the SSE format requires
    * and what the browser rejoins with a newline. `payload` is `noSpaces`, which never contains a newline, so
    * **the multi-line branch and the `case Nil` arm are both unreachable today** — there is no caller that
    * hands over pretty-printed JSON and there cannot be one while this line renders compactly. They are kept
    * as the correct handling of a payload that did contain one, not described as behaviour KUI relies on. The
    * rule that keeps them unreachable is gated: `noSpaces` -> `spaces2` reddens six cases, of which
    * `SseSuite`'s "a payload is always one data: line, because it is written compactly" is the one named for
    * it.
    */
  def render(event: SseEvent): String = {
    val name = sanitizeEventName(event.name)
    val sanitizedId = event.id.map(sanitizeEventId)
    val payload = event.data.noSpaces
    val idExtra = sanitizedId.fold(0)(cursor => cursor.length + 5)
    val sb = new java.lang.StringBuilder(name.length + idExtra + payload.length + 16)

    val _ = sb.append("event: ").append(name).append('\n')
    sanitizedId.foreach { cursor =>
      val _ = sb.append("id: ").append(cursor).append('\n')
    }

    if payload.indexOf('\n') < 0 then {
      val _ = sb.append("data: ").append(payload).append("\n\n")
    } else {
      val lines = payload.split('\n')
      if lines.isEmpty then {
        val _ = sb.append("data: \n\n")
      } else {
        lines.foreach { line =>
          val _ = sb.append("data: ").append(line).append('\n')
        }
        val _ = sb.append('\n')
      }
    }

    sb.toString
  }

  private def sanitizeEventName(name: String): String =
    if name.indexOf('\n') < 0 && name.indexOf('\r') < 0 then name
    else name.filterNot(c => c == '\n' || c == '\r')

  private def sanitizeEventId(id: String): String =
    if id.indexOf('\n') < 0 && id.indexOf('\r') < 0 && id.indexOf('\u0000') < 0 then id
    else id.filterNot(c => c == '\n' || c == '\r' || c == '\u0000')

  /** UTF-8, with no byte-order mark: the SSE specification fixes the encoding, and a BOM would be delivered
    * to the browser as part of the first field name.
    */
  def bytes(event: SseEvent): Array[Byte] = render(event).getBytes(StandardCharsets.UTF_8)

  given CanEqual[SseEvent, SseEvent] = CanEqual.derived
}
