package kui.contracts.sse

import java.time.Instant

import io.circe.parser.decode
import io.circe.syntax.*
import munit.FunSuite

import kui.contracts.{ErrorEnvelope, GoldenDocuments}
import kui.kernel.CorrelationId
import kui.kernel.error.InfrastructureError

/** The events every KUI stream shares (ADR-035).
  *
  * The names are asserted as literals because they are used on both sides of the wire as strings:
  * `addEventListener("done", ...)` in the browser, `event: done` on the server. Nothing converts them, so
  * nothing would catch a rename.
  */
final class SseEventsSuite extends FunSuite {

  private val prettyJson = io.circe.Printer.spaces2

  test("the shared event names are the ones ADR-035 fixes") {
    assertEquals(SseEventName.Phase, "phase")
    assertEquals(SseEventName.Done, "done")
    assertEquals(SseEventName.Error, "error")
    assertEquals(SseEventName.Heartbeat, "heartbeat")
    assertEquals(SseEventName.Capabilities, "capabilities")
  }

  test("a row is 'row', and it is a data event rather than one every stream sends") {
    // The literal, because it is an `addEventListener` argument in the browser and an `event:` line on the
    // server and nothing converts it. `services/ksql`'s golden stream frame carries the same string in its
    // `event` field, which is what stops the two ends drifting the way the alerts wire's name can.
    assertEquals(SseEventName.Row, "row")

    // Not shared: a client that registered a `row` listener on the capability stream would wait for ever,
    // and `shared` is the set a suite asserts a stream emits *nothing else* from.
    assert(!SseEventName.shared.contains(SseEventName.Row), clue = SseEventName.shared)
    assertEquals(SseEventName.shared, List("phase", "done", "error", "heartbeat"))
  }

  test("alerts, message, and consumed are centralized data event names excluded from shared") {
    assertEquals(SseEventName.Alerts, "alerts")
    assertEquals(SseEventName.Message, "message")
    assertEquals(SseEventName.Consumed, "consumed")
    List(SseEventName.Alerts, SseEventName.Message, SseEventName.Consumed).foreach { name =>
      assert(!SseEventName.shared.contains(name), clue = s"$name must not be in SseEventName.shared")
    }
    assertEquals(SseEventName.shared, List("phase", "done", "error", "heartbeat"))
  }

  test("SseEventName.all lists every event name in canonical order with unique keys and wire values") {
    assertEquals(
      SseEventName.all,
      List(
        "Phase" -> "phase",
        "Done" -> "done",
        "Error" -> "error",
        "Heartbeat" -> "heartbeat",
        "Capabilities" -> "capabilities",
        "Row" -> "row",
        "Alerts" -> "alerts",
        "Message" -> "message",
        "Consumed" -> "consumed"
      )
    )
    assertEquals(SseEventName.all.map(_._1).distinct.size, SseEventName.all.size)
    assertEquals(SseEventName.all.map(_._2).distinct.size, SseEventName.all.size)
    val allWire = SseEventName.all.map(_._2).toSet
    SseEventName.shared.foreach(wire => assert(allWire.contains(wire), wire))
  }

  test("a done event encodes to the golden document and round-trips") {
    val done = DoneEvent(DoneReason.Limit, Some("eyJ2IjoxfQ.c2ln"))
    assertEquals(prettyJson.print(done.asJson), GoldenDocuments.sseDone)
    assertEquals(decode[DoneEvent](GoldenDocuments.sseDone), Right(done))
  }

  test("a done event with nothing more to fetch carries a null cursor, not a missing field") {
    val done = DoneEvent(DoneReason.Exhausted, None)
    assertEquals(done.asJson.noSpaces, """{"reason":"exhausted","cursor":null}""")
    assertEquals(decode[DoneEvent](done.asJson.noSpaces), Right(done))
  }

  test("done reasons are lowercase, and all four are distinguishable") {
    assertEquals(DoneReason.values.map(_.wire).toList, List("limit", "exhausted", "budget", "cancelled"))
    DoneReason.values.foreach(reason => assertEquals(DoneReason.fromWire(reason.wire), Some(reason)))
    assertEquals(DoneReason.fromWire("LIMIT"), None)
  }

  test("invalid DoneReason decoding failures bound oversized values and escape control characters") {
    val oversized = "d" * 4096
    decode[DoneReason](io.circe.Json.fromString(oversized).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, s"'${"d" * 128}... (4096 chars)' is not a done reason")
      case other => fail(s"expected DecodingFailure for oversized DoneReason, got $other")
    }

    val withControls = "bad\r\n\u001breason"
    decode[DoneReason](io.circe.Json.fromString(withControls).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, "'bad\\r\\n\\u001breason' is not a done reason")
      case other => fail(s"expected DecodingFailure for control-char DoneReason, got $other")
    }
  }

  test("a heartbeat is an empty object, so a client parses every event the same way") {
    assertEquals(HeartbeatEvent().asJson.noSpaces, "{}")
    assertEquals(decode[HeartbeatEvent]("{}"), Right(HeartbeatEvent()))
    assertEquals(decode[HeartbeatEvent]("""{"ts":123}"""), Right(HeartbeatEvent()))
  }

  test("HeartbeatEvent rejects non-object JSON with DecodingFailure") {
    List("null", "42", "true", "false", "[]", """""""", """"heartbeat"""").foreach { nonObject =>
      decode[HeartbeatEvent](nonObject) match {
        case Left(_: io.circe.DecodingFailure) => ()
        case other =>
          fail(s"expected DecodingFailure for non-object heartbeat '$nonObject', got $other")
      }
    }
  }

  test("the error event is the ordinary error envelope, not a second error shape") {
    val event: ErrorEvent = ErrorEnvelope.of(
      InfrastructureError.Unreachable("schema-registry", "connection refused"),
      CorrelationId.unsafe("3b1fa9c2e4d54f0b"),
      Instant.parse("2026-09-03T10:11:12Z")
    )

    assertEquals(prettyJson.print(event.asJson), GoldenDocuments.sseError)
    assertEquals(decode[ErrorEnvelope](GoldenDocuments.sseError), Right(event))
    assertEquals(event.retryable, true)
  }
}
