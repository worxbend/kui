package kui.http.sse

import java.nio.charset.StandardCharsets

import fs2.{Chunk, Fallible, Pure, Stream}
import io.circe.Json
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Parsing `text/event-stream` back into events, which two JVM consumers depend on.
  *
  * The gateway parses a service's stream so it can re-frame it with its own correlation id, and
  * `services/cluster/client` parses the cluster service's change stream. Nothing in this module asserted the
  * parser: dropping `filterNot(_.startsWith(":"))` from `parseFrame` — so a heartbeat comment becomes a field
  * — left every module green, and `Sse.stream` writes a comment line as its heartbeat, so the shape this
  * misparses is one that arrives every few seconds on every stream in the product.
  */
final class SseWireSuite extends ScalaCheckSuite {

  private val genSingleLineString: Gen[String] = {
    val chars = Gen.oneOf(
      Gen.alphaNumChar,
      Gen.oneOf('.', '-', '_', '/', ' ', 'é', 'ü', '日', '本', '語')
    )
    Gen.chooseNum(1, 24).flatMap(n => Gen.listOfN(n, chars).map(_.mkString))
  }

  private val genEventName: Gen[String] =
    Gen.oneOf(
      Gen.const("row"),
      Gen.const("heartbeat"),
      Gen.const("done"),
      Gen.const("cluster.changed"),
      genSingleLineString
    )

  private val genUtf8String: Gen[String] =
    Gen.oneOf(
      Gen.const(""),
      Gen.const("hello"),
      Gen.const("héllo 🚀 日本語"),
      Gen.const("line1\nline2\r\nline3"),
      Gen.const("""quoted "value" \ with : colons"""),
      genSingleLineString
    )

  private val genJsonLeaf: Gen[Json] =
    Gen.oneOf(
      Gen.const(Json.Null),
      Gen.oneOf(true, false).map(Json.fromBoolean),
      Gen.chooseNum(-100000L, 100000L).map(Json.fromLong),
      genUtf8String.map(Json.fromString)
    )

  private val genJsonPayload: Gen[Json] =
    Gen.oneOf(
      genJsonLeaf,
      Gen.chooseNum(0, 4).flatMap(n => Gen.listOfN(n, genJsonLeaf).map(Json.arr(_*))),
      Gen
        .chooseNum(0, 4)
        .flatMap(n =>
          Gen
            .listOfN(
              n,
              for {
                k <- Gen.nonEmptyListOf(Gen.alphaNumChar).map(_.take(10).mkString)
                v <- genJsonLeaf
              } yield k -> v
            )
            .map(fields => Json.obj(fields*))
        )
    )

  private val genSseEvent: Gen[SseEvent] =
    for {
      name <- genEventName
      data <- genJsonPayload
      id <- Gen.option(genSingleLineString)
    } yield SseEvent(name, data, id)

  private val genChunkSizes: Gen[List[Int]] =
    Gen.nonEmptyListOf(Gen.frequency(3 -> Gen.const(1), 2 -> Gen.chooseNum(2, 7), 1 -> Gen.chooseNum(8, 32)))

  private def splitIntoChunks(bytes: Array[Byte], sizes: List[Int]): Stream[Pure, Byte] = {
    def loop(offset: Int, remaining: List[Int], acc: List[Chunk[Byte]]): List[Chunk[Byte]] =
      if offset >= bytes.length then acc.reverse
      else {
        val nextSizes = if remaining.isEmpty then sizes else remaining
        val size = math.max(1, nextSizes.head)
        val end = math.min(bytes.length, offset + size)
        loop(end, nextSizes.tail, Chunk.array(bytes, offset, end - offset) :: acc)
      }

    Stream.emits(loop(0, sizes, Nil)).flatMap(Stream.chunk)
  }

  // These two cases are what makes the class's claim about comment lines true. They assert the behaviour
  // and not the implementation, which is why they stayed green when the `filterNot(_.startsWith(":"))` that
  // appeared to deliver it was removed as inert: a `:`-leading line has an empty field name, and no
  // `collect` pattern in `parseFrame` matches one. Re-adding a filter for them would be a second statement
  // of a rule the field grammar already makes.
  test("a comment line is skipped rather than read as a field") {
    // `:` with no name is the SSE grammar's comment, and it is what a heartbeat looks like on the wire.
    // Parsed as a field it becomes the name `""`, which is not a field this parser knows — but a comment
    // spelled `:event: ping` would become an `event` field and rename somebody else's event.
    val frame = List(":", ":event: heartbeat", "event: cluster.changed", "data: {\"id\":\"local\"}")

    assertEquals(
      SseWire.parseFrame(frame),
      Some(SseEvent("cluster.changed", Json.obj("id" -> Json.fromString("local")), None))
    )
  }

  test("a frame that is only a comment is not an event at all") {
    assertEquals(SseWire.parseFrame(List(":", ":keep-alive")), None)
  }

  test("a frame with no data is not an event, whatever else it carries") {
    assertEquals(SseWire.parseFrame(List("event: cluster.changed", "id: 7")), None)
  }

  test("the single optional space after the colon is removed and no more") {
    val parsed = SseWire.parseFrame(List("event:  spaced", "data:  x", "id: 7"))

    assertEquals(parsed.map(_.name), Some(" spaced"))
    assertEquals(parsed.flatMap(_.id), Some("7"))
    assertEquals(parsed.map(_.data), Some(Json.fromString(" x")))
  }

  test("a data payload that is not JSON survives as a JSON string rather than being dropped") {
    // The file argues this at length: an event that cannot be parsed is still an event that happened.
    assertEquals(
      SseWire.parseFrame(List("data: not json at all")),
      Some(SseEvent("message", Json.fromString("not json at all"), None))
    )
  }

  test("a frame with no event name is `message`, which is the SSE default and not an invention") {
    assertEquals(SseWire.parseFrame(List("data: 1")).map(_.name), Some("message"))
  }

  test("multiple data lines in a frame are joined with newlines before JSON parsing") {
    val multiLineJson = List("event: row", "data: {", "data:   \"count\": 42", "data: }")
    assertEquals(
      SseWire.parseFrame(multiLineJson),
      Some(SseEvent("row", Json.obj("count" -> Json.fromInt(42)), None))
    )

    val multiLineText = List("event: note", "data: first line", "data: second line")
    assertEquals(
      SseWire.parseFrame(multiLineText),
      Some(SseEvent("note", Json.fromString("first line\nsecond line"), None))
    )
  }

  test("colonless lines are treated as fields with an empty value per the SSE grammar") {
    assertEquals(
      SseWire.parseFrame(List("data")),
      Some(SseEvent("message", Json.fromString(""), None))
    )
    assertEquals(
      SseWire.parseFrame(List("event", "data: 1")),
      Some(SseEvent("", Json.fromInt(1), None))
    )
    assertEquals(
      SseWire.parseFrame(List("unknown-field", "data: {\"ok\":true}")),
      Some(SseEvent("message", Json.obj("ok" -> Json.fromBoolean(true)), None))
    )
  }

  test("SseWire.parse skips comment-only frames and decodes multi-byte UTF-8 and CRLF in 1-byte chunks") {
    val wire =
      ": keep-alive\r\n\r\n" +
        "event: row\r\n" +
        "id: cur-🚀\r\n" +
        "data: {\"msg\":\"héllo 日本語\"}\r\n\r\n" +
        ": another-comment\r\n" +
        "event: done\r\n" +
        "data: {\"reason\":\"exhausted\",\"cursor\":null}\r\n\r\n"

    val bytes = wire.getBytes(StandardCharsets.UTF_8)
    val parsed = splitIntoChunks(bytes, List(1)).through(SseWire.parse).compile.toList

    assertEquals(
      parsed,
      List(
        SseEvent("row", Json.obj("msg" -> Json.fromString("héllo 日本語")), Some("cur-🚀")),
        SseEvent(
          "done",
          Json.obj("reason" -> Json.fromString("exhausted"), "cursor" -> Json.Null),
          None
        )
      )
    )
  }

  property("Sse.encode followed by SseWire.parse round-trips across arbitrary byte chunk boundaries") {
    forAll(Gen.chooseNum(0, 12).flatMap(Gen.listOfN(_, genSseEvent)), genChunkSizes) { (events, chunkSizes) =>
      val encoded = Stream.emits(events).through(Sse.encode).compile.to(Array)
      val parsed = splitIntoChunks(encoded, chunkSizes).through(SseWire.parse).compile.toList
      assertEquals(parsed, events)
    }
  }

  property("SseWire.parse round-trips encoded events with 1-byte chunks and CRLF line endings") {
    forAll(Gen.chooseNum(1, 8).flatMap(Gen.listOfN(_, genSseEvent))) { events =>
      val crlfBytes = events
        .map(event => SseEvent.render(event).replace("\n", "\r\n"))
        .mkString
        .getBytes(StandardCharsets.UTF_8)
      val parsed = splitIntoChunks(crlfBytes, List(1)).through(SseWire.parse).compile.toList
      assertEquals(parsed, events)
    }
  }

  test("truncated trailing frame at EOF without blank line is discarded rather than fabricated") {
    val completePlusTruncated =
      "event: row\ndata: {\"n\":1}\n\n" +
        "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n"
    val truncatedMidLine =
      "event: done\ndata: {\"reason\":\"exhausted\"}"

    val parsed1 =
      Stream
        .emits(completePlusTruncated.getBytes(StandardCharsets.UTF_8))
        .through(SseWire.parse)
        .compile
        .toList
    val parsed2 =
      Stream
        .emits(truncatedMidLine.getBytes(StandardCharsets.UTF_8))
        .through(SseWire.parse)
        .compile
        .toList

    assertEquals(parsed1, List(SseEvent("row", Json.obj("n" -> Json.fromInt(1)), None)))
    assertEquals(parsed2, Nil)
  }

  test("parseFrame applies WHATWG last-wins semantics for repeated event and id fields and ignores NUL ids") {
    assertEquals(
      SseWire.parseFrame(List("event: first", "event: second", "id: 1", "id: 2", "data: 42")),
      Some(SseEvent("second", Json.fromInt(42), Some("2")))
    )
    assertEquals(
      SseWire.parseFrame(List("event: row", "id: good", "id: bad\u0000id", "data: 1")),
      Some(SseEvent("row", Json.fromInt(1), Some("good")))
    )
    assertEquals(
      SseWire.parseFrame(List("event: row", "id: bad\u0000only", "data: 1")),
      Some(SseEvent("row", Json.fromInt(1), None))
    )
  }

  test("SseWire.parse strips a single optional leading UTF-8 BOM on the first line") {
    val withBom = "\uFEFFevent: row\ndata: {\"ok\":true}\n\n".getBytes(StandardCharsets.UTF_8)
    val parsed = splitIntoChunks(withBom, List(1)).through(SseWire.parse).compile.toList

    assertEquals(
      parsed,
      List(SseEvent("row", Json.obj("ok" -> Json.fromBoolean(true)), None))
    )
  }

  test("SseWire.parse handles long lines across many 1-byte chunks linearly") {
    val payload = "x" * 20000
    val wire = s"data: $payload\n\n".getBytes(StandardCharsets.UTF_8)
    val parsed = splitIntoChunks(wire, List(1)).through(SseWire.parse).compile.toList

    assertEquals(parsed, List(SseEvent("message", Json.fromString(payload), None)))
  }

  test("SseWire.parseBounded fails fast with FrameLimitExceeded on an oversized unterminated line") {
    val bytes = ("data: " + ("a" * 64)).getBytes(StandardCharsets.UTF_8)
    val result = splitIntoChunks(bytes, List(1))
      .covary[Fallible]
      .through(SseWire.parseBounded[Fallible](maxFrameChars = 32))
      .compile
      .toList

    assertEquals(result, Left(SseWire.FrameLimitExceeded(32)))
  }

  test("SseWire.parseBounded fails fast when multiple lines in one frame exceed maxFrameChars") {
    val bytes = ("data: 12345678\n" * 6 + "\n").getBytes(StandardCharsets.UTF_8)
    val result = splitIntoChunks(bytes, List(3))
      .covary[Fallible]
      .through(SseWire.parseBounded[Fallible](maxFrameChars = 40))
      .compile
      .toList

    assertEquals(result, Left(SseWire.FrameLimitExceeded(40)))
  }

  test("SseWire.parseBounded resets its buffer accounting after every completed frame") {
    val singleFrame = "event: row\ndata: 1234567890\n\n" // 26 chars excluding newlines
    val wire = (singleFrame * 20).getBytes(StandardCharsets.UTF_8)
    val parsed = splitIntoChunks(wire, List(2))
      .covary[Fallible]
      .through(SseWire.parseBounded[Fallible](maxFrameChars = 32))
      .compile
      .toList

    assertEquals(parsed, Right(List.fill(20)(SseEvent("row", Json.fromInt(1234567890), None))))
  }

  test("SseWire.parseBounded emits completed events preceding an oversized frame before failing") {
    val wire = ("event: ok\ndata: 1\n\ndata: " + ("z" * 64)).getBytes(StandardCharsets.UTF_8)
    val result = Stream
      .emits(wire)
      .covary[Fallible]
      .through(SseWire.parseBounded[Fallible](maxFrameChars = 32))
      .attempt
      .compile
      .toList

    assertEquals(
      result,
      Right(
        List(
          Right(SseEvent("ok", Json.fromInt(1), None)),
          Left(SseWire.FrameLimitExceeded(32))
        )
      )
    )
  }

  test("parseFrame handles empty values, colonless id, and unknown fields sharing known key lengths") {
    assertEquals(
      SseWire.parseFrame(List("id", "data:")),
      Some(SseEvent("message", Json.fromString(""), Some("")))
    )
    assertEquals(
      SseWire.parseFrame(List("event:", "id: ", "data: ")),
      Some(SseEvent("", Json.fromString(""), Some("")))
    )
    assertEquals(
      SseWire.parseFrame(List("event: ", "data:  ")),
      Some(SseEvent("", Json.fromString(" "), None))
    )
    // Unknown fields with lengths 2, 4, and 5 must not match id, data, or event.
    assertEquals(
      SseWire.parseFrame(List("ix: wrong-id", "date: wrong-data", "evens: wrong-event", "data: 7")),
      Some(SseEvent("message", Json.fromInt(7), None))
    )
  }

  test("SseWire.parseBounded enforces a zero-character limit immediately") {
    val result = Stream
      .emits("data: 1\n\n".getBytes(StandardCharsets.UTF_8))
      .covary[Fallible]
      .through(SseWire.parseBounded[Fallible](maxFrameChars = 0))
      .compile
      .toList

    assertEquals(result, Left(SseWire.FrameLimitExceeded(0)))
  }
}
