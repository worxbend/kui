package kui.serde.builtin

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction, StandardCharsets}
import java.util.UUID

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.kernel.TopicName
import kui.serde.*
import kui.testkit.KuiSuite

/** The eight built-in formats, and the rule that binds them: a serde says `Left` rather than rendering
  * something that is nearly right.
  */
final class BuiltinSerdesSuite extends KuiSuite {

  private val topic: TopicName = TopicName.unsafe("orders")

  private def decode(serde: Serde[IO], bytes: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
    serde.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, bytes)).unsafeRunSync()

  private def encode(serde: Serde[IO], text: String): Either[SerializeFailure, Array[Byte]] =
    serde.serializer(topic, Target.Value, Map.empty).flatMap(_.serialize(text, Nil)).unsafeRunSync()

  private def roundTrip(serde: Serde[IO], text: String): Either[String, String] =
    encode(serde, text).left
      .map(_.cause)
      .flatMap(bytes => decode(serde, bytes).left.map(_.cause).map(_.text))

  private def int32Bytes(value: Int): Array[Byte] = ByteBuffer.allocate(4).putInt(value).array()
  private def int64Bytes(value: Long): Array[Byte] = ByteBuffer.allocate(8).putLong(value).array()

  private val jsonStringGen: Gen[String] =
    Gen
      .choose(0, 12)
      .flatMap(n =>
        Gen.listOfN(
          n,
          Gen.oneOf(
            Gen.alphaNumChar.map(_.toString),
            Gen.oneOf("\"", "\\", "/", "\n", "\r", "\t", "\b", "\f", "\u0000", " ", "ł", "€", "中", "🚀")
          )
        )
      )
      .map(_.mkString)

  private val jsonNumberGen: Gen[Json] =
    Gen.oneOf(
      Arbitrary.arbitrary[Int].map(Json.fromInt),
      Arbitrary.arbitrary[Long].map(Json.fromLong),
      Gen.choose(-1e6, 1e6).map(Json.fromDoubleOrNull)
    )

  private def jsonValueGen(depth: Int): Gen[Json] = {
    val leaf: Gen[Json] = Gen.oneOf(
      Gen.const(Json.Null),
      Gen.oneOf(Json.True, Json.False),
      jsonNumberGen,
      jsonStringGen.map(Json.fromString)
    )
    if depth <= 0 then leaf
    else
      Gen.frequency(
        4 -> leaf,
        2 -> jsonArrayGen(depth - 1),
        2 -> jsonObjectGen(depth - 1)
      )
  }

  private def jsonArrayGen(depth: Int): Gen[Json] =
    Gen.choose(0, 4).flatMap(n => Gen.listOfN(n, jsonValueGen(depth))).map(Json.fromValues)

  private def jsonObjectGen(depth: Int): Gen[Json] =
    Gen
      .choose(0, 4)
      .flatMap(n => Gen.listOfN(n, Gen.zip(jsonStringGen, jsonValueGen(depth))))
      .map(fields => Json.obj(fields*))

  private val jsonDocumentGen: Gen[String] =
    Gen
      .frequency(
        1 -> Gen.const(Json.obj()),
        1 -> Gen.const(Json.arr()),
        4 -> jsonObjectGen(depth = 2),
        4 -> jsonArrayGen(depth = 2)
      )
      .map(_.noSpaces)

  // ---------------------------------------------------------------- round trips

  private val cases: List[(Serde[IO], Gen[String])] = List(
    NumberSerdes.int32[IO] -> Arbitrary.arbitrary[Int].map(_.toString),
    NumberSerdes.int64[IO] -> Arbitrary.arbitrary[Long].map(_.toString),
    NumberSerdes.uint32[IO] -> Arbitrary.arbitrary[Int].map(java.lang.Integer.toUnsignedString),
    NumberSerdes.uint64[IO] -> Arbitrary.arbitrary[Long].map(java.lang.Long.toUnsignedString),
    UuidSerde[IO] -> Gen.uuid.map(_.toString),
    JsonSerde[IO] -> jsonDocumentGen,
    StringSerde[IO] -> Arbitrary.arbitrary[String],
    Base64Serde[IO] -> Gen
      .listOf(Arbitrary.arbitrary[Byte])
      .map(bs => java.util.Base64.getEncoder.encodeToString(bs.toArray)),
    HexSerde[IO] -> Gen.listOf(Arbitrary.arbitrary[Byte]).map(bs => HexSerde.toHex(bs.toArray))
  )

  cases.foreach { (serde, valid) =>
    property(s"${serde.name.value} round-trips every value it accepts") {
      forAll(valid)(text => roundTrip(serde, text) == Right(text))
    }
  }

  // ---------------------------------------------------------------- the numbers

  private val numbers: List[(Serde[IO], Int)] = List(
    NumberSerdes.int32[IO] -> 4,
    NumberSerdes.uint32[IO] -> 4,
    NumberSerdes.int64[IO] -> 8,
    NumberSerdes.uint64[IO] -> 8
  )

  numbers.foreach { (serde, width) =>
    property(s"${serde.name.value} refuses any length but $width rather than truncating") {
      forAll(Gen.choose(0, 32).suchThat(_ != width)) { length =>
        decode(serde, Array.fill(length)(0.toByte)).isLeft
      }
    }
  }

  test("a four-byte serde handed eight bytes fails rather than reading half a number") {
    // The failure is the feature. Reading the first four bytes would render a plausible value that is
    // simply wrong, with nothing on screen to say so.
    assertEquals(decode(NumberSerdes.int32[IO], Array.fill(8)(0.toByte)).isLeft, true)
  }

  test("uint64 renders values above Long.MaxValue as themselves, not as negative numbers") {
    val aboveSignedMax = int64Bytes(-1L) // 0xFFFF… — the largest unsigned 64-bit value
    assertEquals(decode(NumberSerdes.uint64[IO], aboveSignedMax).map(_.text), Right("18446744073709551615"))
    assertEquals(decode(NumberSerdes.int64[IO], aboveSignedMax).map(_.text), Right("-1"))
  }

  test("uint32 does the same at 32 bits") {
    assertEquals(decode(NumberSerdes.uint32[IO], int32Bytes(-1)).map(_.text), Right("4294967295"))
  }

  test("a number that does not fit its width is a serialize failure naming the width") {
    val failed = encode(NumberSerdes.int32[IO], "99999999999")
    assert(failed.swap.exists(_.cause.contains("32-bit")), failed.toString)
  }

  // ---------------------------------------------------------------- JSON

  test("the JSON serde marks its result as JSON and sends it compact") {
    val result = decode(JsonSerde[IO], """{ "a" :  1 }""".getBytes(StandardCharsets.UTF_8))
    assertEquals(result.map(_.kind), Right(PayloadKind.Json))
    // Compact, not pretty: pretty-printing on the server triples the bytes on the wire, and the browser
    // re-formats for display anyway because only the browser knows how wide the window is.
    assertEquals(result.map(_.text), Right("""{"a":1}"""))
  }

  test("the JSON serde refuses a bare number and a bare string, which are valid JSON but not documents") {
    val bareNumber = decode(JsonSerde[IO], "123".getBytes(StandardCharsets.UTF_8))
    assert(bareNumber.left.exists(_.cause.contains("not a JSON document")), bareNumber.toString)
    assert(bareNumber.left.exists(_.cause.contains("only an object")), bareNumber.toString)

    val bareString = decode(JsonSerde[IO], "\"hello\"".getBytes(StandardCharsets.UTF_8))
    assert(bareString.left.exists(_.cause.contains("not a JSON document")), bareString.toString)
    assert(bareString.left.exists(_.cause.contains("only an object")), bareString.toString)

    val plainText = decode(JsonSerde[IO], "not json at all".getBytes(StandardCharsets.UTF_8))
    assert(plainText.left.exists(_.cause.contains("has to start with `{` or `[`")), plainText.toString)
    assert(plainText.left.exists(_.cause.contains("starts with `n`")), plainText.toString)
  }

  test("the JSON serde accepts an array as well as an object") {
    assertEquals(
      decode(JsonSerde[IO], "[1,2]".getBytes(StandardCharsets.UTF_8)).map(_.kind),
      Right(PayloadKind.Json)
    )
  }

  test("producing a bare number to a JSON topic is refused, so KUI can always read back what it sent") {
    val refused = encode(JsonSerde[IO], "123")
    assert(refused.left.exists(_.cause.contains("only an object")), refused.toString)
  }

  // The refusal a person reads. The publish drawer shows `cause` verbatim beside the field, and it used to
  // show circe's own words — `expected null got 'not js...' (line 1, column 1)`, which describes one branch
  // the parser tried and reads as though KUI had wanted `null`. These cases pin the sentences instead.

  private def refusal(text: String): String =
    encode(JsonSerde[IO], text).fold(_.cause, bytes => fail(s"expected a refusal, got ${bytes.length} bytes"))

  test("plain text typed into a JSON field is refused in words, and names the serde to use instead") {
    val cause = refusal("not json at all")
    assert(cause.contains("has to start with `{` or `[`"), cause)
    assert(cause.contains("starts with `n`"), cause)
    assert(cause.contains("choose the String serde instead"), cause)
    assert(!cause.contains("expected null"), s"the parser's own wording leaked through: $cause")
  }

  test("JSON that starts right and breaks inside keeps the parser's position and suggests what to look for") {
    val cause = refusal("""{"a": 1,}""")
    assert(cause.startsWith("this starts like JSON but does not parse"), cause)
    assert(cause.contains("line 1, column"), cause)
    assert(cause.contains("comma left before"), cause)
  }

  test("an empty payload says it is empty rather than reporting a parse error at column 1") {
    assert(refusal("   ").contains("nothing here to send"), refusal("   "))
  }

  test("a bare value is refused with what this serde accepts and where else to send it") {
    val cause = refusal("123")
    assert(cause.contains("only an object"), cause)
    assert(cause.contains("choose a different serde"), cause)
  }

  test("the JSON serde refuses invalid UTF-8 bytes with a clear UTF-8 diagnostic") {
    assertEquals(
      decode(JsonSerde[IO], Array[Byte](0xc3.toByte, 0x28.toByte)),
      Left(DeserializeFailure(SerdeName.Json, "the payload is not valid UTF-8, so it cannot be JSON"))
    )
  }

  test("the JSON serde explains leading single quotes, XML/HTML tags, and control characters") {
    val singleQuote = refusal("'hello'")
    assert(singleQuote.contains("starts with a single quote"), singleQuote)
    assert(singleQuote.contains("choose the String serde instead"), singleQuote)

    val xml = refusal("<order><id>1</id></order>")
    assert(xml.contains("starts with `<`, which looks like XML or HTML rather than JSON"), xml)
    assert(xml.contains("choose the String serde instead"), xml)

    val delControl = refusal("\u007fpayload")
    assert(delControl.contains("starts with a control character"), delControl)
    assert(delControl.contains("choose the String serde instead"), delControl)

    val nelControl = refusal("\u0085payload")
    assert(nelControl.contains("starts with a control character"), nelControl)
    assert(nelControl.contains("choose the String serde instead"), nelControl)
  }

  test("deeply nested JSON fails safely on decode and encode instead of crashing with StackOverflowError") {
    val deepArray = "[" * 20000 + "]" * 20000
    val deepObject = "{\"a\":" * 20000 + "1" + "}" * 20000

    val decodedArray = decode(JsonSerde[IO], deepArray.getBytes(StandardCharsets.UTF_8))
    assert(decodedArray.left.exists(_.cause.contains("nesting depth")), s"got $decodedArray")

    val encodedArray = encode(JsonSerde[IO], deepArray)
    assert(encodedArray.left.exists(_.cause.contains("nesting depth")), s"got $encodedArray")

    val decodedObject = decode(JsonSerde[IO], deepObject.getBytes(StandardCharsets.UTF_8))
    assert(decodedObject.left.exists(_.cause.contains("nesting depth")), s"got $decodedObject")

    val encodedObject = encode(JsonSerde[IO], deepObject)
    assert(encodedObject.left.exists(_.cause.contains("nesting depth")), s"got $encodedObject")
  }

  test("brackets inside JSON string literals do not trigger the nesting depth guard") {
    val manyBracketsInString = """{"note":"""" + ("[" * 2000) + """"}"""
    assertEquals(roundTrip(JsonSerde[IO], manyBracketsInString), Right(manyBracketsInString))
  }

  test("JSON nested within the safety depth limit still round-trips compactly") {
    val nested = "[" * 100 + "{\"k\":\"v\"}" + "]" * 100
    assertEquals(roundTrip(JsonSerde[IO], nested), Right(nested))
  }

  // ---------------------------------------------------------------- UUID

  test("sixteen bytes with no RFC 4122 version and variant are refused") {
    val notAUuid = Array.fill(16)(0x7f.toByte)
    assert(decode(UuidSerde[IO], notAUuid).isLeft, "0x7f repeated has version 7 but variant 01, not 10")
  }

  test("the nil UUID is admitted explicitly: it is legal and fails both structural checks") {
    val nilText = "00000000-0000-0000-0000-000000000000"
    val nilBytes = Array.fill(16)(0.toByte)
    assertEquals(decode(UuidSerde[IO], nilBytes).map(_.text), Right(nilText))
    assertEquals(encode(UuidSerde[IO], nilText).map(_.toSeq), Right(nilBytes.toSeq))
    assertEquals(roundTrip(UuidSerde[IO], nilText), Right(nilText))
  }

  test("the RFC 9562 Max UUID is admitted alongside the nil UUID and round-trips") {
    val maxText = "ffffffff-ffff-ffff-ffff-ffffffffffff"
    val maxBytes = Array.fill(16)(0xff.toByte)
    assertEquals(decode(UuidSerde[IO], maxBytes).map(_.text), Right(maxText))
    assertEquals(encode(UuidSerde[IO], maxText).map(_.toSeq), Right(maxBytes.toSeq))
    assertEquals(roundTrip(UuidSerde[IO], maxText), Right(maxText))
  }

  test("UUID encode refuses non-canonical shorthand and non-RFC-4122/9562 variants") {
    assert(encode(UuidSerde[IO], "1-2-3-4-5").isLeft, "shorthand must be rejected")
    assert(
      encode(UuidSerde[IO], "7f7f7f7f-7f7f-7f7f-7f7f-7f7f7f7f7f7f").isLeft,
      "variant 01 is not RFC 4122 / RFC 9562"
    )
    assert(
      encode(UuidSerde[IO], "00000000-0000-4000-0000-000000000001").isLeft,
      "variant 00 (NCS) is not RFC 4122 / RFC 9562"
    )
    assert(
      encode(UuidSerde[IO], "00000000-0000-0000-8000-000000000001").isLeft,
      "version 0 non-nil UUID is not RFC 4122 / RFC 9562"
    )
  }

  test("UUID encode accepts uppercase canonical hex and decodes to lowercase canonical form") {
    val upper = "550E8400-E29B-41D4-A716-446655440000"
    assertEquals(roundTrip(UuidSerde[IO], upper), Right(upper.toLowerCase(java.util.Locale.ROOT)))
  }

  property("every random UUID decodes to its own canonical form") {
    forAll(Gen.uuid) { (uuid: UUID) =>
      val bytes = ByteBuffer
        .allocate(16)
        .putLong(uuid.getMostSignificantBits)
        .putLong(uuid.getLeastSignificantBits)
        .array()
      decode(UuidSerde[IO], bytes).map(_.text) == Right(uuid.toString)
    }
  }

  property("every string UuidSerde encodes round-trips through decode") {
    val anyHexUuid = Gen
      .listOfN(16, Arbitrary.arbitrary[Byte])
      .map { bs =>
        val buf = ByteBuffer.wrap(bs.toArray)
        new UUID(buf.getLong, buf.getLong).toString
      }
    val candidates = Gen.oneOf(
      Gen.uuid.map(_.toString),
      Gen.const("00000000-0000-0000-0000-000000000000"),
      Gen.const("ffffffff-ffff-ffff-ffff-ffffffffffff"),
      Gen.const("1-2-3-4-5"),
      anyHexUuid,
      Arbitrary.arbitrary[String]
    )

    forAll(candidates) { input =>
      encode(UuidSerde[IO], input) match {
        case Left(_) => true
        case Right(bytes) =>
          decode(UuidSerde[IO], bytes).map(_.text) == Right(input.trim.toLowerCase(java.util.Locale.ROOT))
      }
    }
  }

  property("every 16-byte array UuidSerde decodes re-encodes to the exact same bytes") {
    val sixteenBytes = Gen.oneOf(
      Gen.const(Array.fill(16)(0.toByte)),
      Gen.const(Array.fill(16)(0xff.toByte)),
      Gen.uuid.map(u =>
        ByteBuffer.allocate(16).putLong(u.getMostSignificantBits).putLong(u.getLeastSignificantBits).array()
      ),
      Gen.listOfN(16, Arbitrary.arbitrary[Byte]).map(_.toArray)
    )

    forAll(sixteenBytes) { bytes =>
      decode(UuidSerde[IO], bytes) match {
        case Left(_) => true
        case Right(result) => encode(UuidSerde[IO], result.text).map(_.toSeq) == Right(bytes.toSeq)
      }
    }
  }

  // ---------------------------------------------------------------- hex and base64

  property("hex is lowercase, unseparated and exactly two characters per byte") {
    forAll { (bytes: Array[Byte]) =>
      val text = decode(HexSerde[IO], bytes).map(_.text)
      text.exists(t =>
        t.length == bytes.length * 2 && t == t.toLowerCase && t.forall("0123456789abcdef".contains(_))
      )
    }
  }

  property("hex parses either case back to the same bytes") {
    forAll { (bytes: Array[Byte]) =>
      val hex = HexSerde.toHex(bytes)
      encode(HexSerde[IO], hex.toUpperCase).map(_.toSeq) == Right(bytes.toSeq)
    }
  }

  test("hex refuses an odd number of characters and a non-hex character") {
    val odd = encode(HexSerde[IO], "abc")
    assert(odd.left.exists(_.cause.contains("even number of characters")), odd.toString)

    val nonHex = encode(HexSerde[IO], "zz")
    assert(nonHex.left.exists(_.cause.contains("0-9, a-f and A-F")), nonHex.toString)
  }

  property("base64 is standard and padded, and parses back to the same bytes") {
    forAll { (bytes: Array[Byte]) =>
      val text = decode(Base64Serde[IO], bytes).map(_.text)
      text.exists(t => t == java.util.Base64.getEncoder.encodeToString(bytes)) &&
      text.flatMap(t => encode(Base64Serde[IO], t).left.map(_.cause)).map(_.toSeq) == Right(bytes.toSeq)
    }
  }

  // ---------------------------------------------------------------- the String serde

  test("the String serde refuses bytes that are not valid UTF-8, which is what the fallback is for") {
    assertEquals(
      decode(StringSerde[IO], Array[Byte](0xc3.toByte, 0x28.toByte)),
      Left(DeserializeFailure(SerdeName.String, "the payload is not valid UTF-8"))
    )
  }

  // ---------------------------------------------------------------- everything, together

  property("no serde throws on any input: every decode returns a decision") {
    forAll(Gen.oneOf(BuiltinSerdes.all[IO]), Arbitrary.arbitrary[Array[Byte]]) { (serde, bytes) =>
      serde
        .deserializer(topic, Target.Value)
        .flatMap(_.deserialize(Nil, bytes))
        .attempt
        .unsafeRunSync()
        .isRight
    }
  }

  test("the empty payload is handled by every serde: a decision, never a crash") {
    BuiltinSerdes.all[IO].foreach { serde =>
      val outcome = serde
        .deserializer(topic, Target.Value)
        .flatMap(_.deserialize(Nil, Array.emptyByteArray))
        .attempt
        .unsafeRunSync()
      assert(outcome.isRight, clue = serde.name.value)
    }
  }

  test("every built-in describes itself, and the list of names matches the list of serdes") {
    assertEquals(BuiltinSerdes.all[IO].map(_.name), BuiltinSerdes.names)
    BuiltinSerdes.all[IO].foreach { serde =>
      assertEquals(serde.describe.name, serde.name)
      assert(serde.describe.description.length > 40, clue = serde.name.value)
    }
  }

  test("the fallback is not one of the built-ins: it is where resolution ends, not a candidate in it") {
    assert(!BuiltinSerdes.names.contains(SerdeName.Fallback))
  }

  test("no built-in serializer reflects secret or oversized invalid payloads into SerializeFailure.cause") {
    val canary = "kUiS3cr3t-produce-canary-98765"
    val invalidSecret = s"!not-valid-$canary!"
    val oversizedInvalid = "!" + (canary * 200)
    val invalidUuidVersion = "7f7f7f7f-7f7f-7f7f-7f7f-7f7f7f7f7f7f"
    val brokenJson = s"""{"secret":"$canary","""

    val inputs = List(invalidSecret, oversizedInvalid, invalidUuidVersion, brokenJson)

    BuiltinSerdes.all[IO].foreach { serde =>
      inputs.foreach { payload =>
        encode(serde, payload) match {
          case Right(_) => () // e.g. StringSerde accepts any text
          case Left(failure) =>
            assert(
              !failure.cause.contains(canary),
              s"${serde.name.value} leaked secret canary in SerializeFailure.cause: ${failure.cause}"
            )
            assert(
              !failure.cause.contains(invalidUuidVersion),
              s"${serde.name.value} reflected UUID input in SerializeFailure.cause: ${failure.cause}"
            )
            assert(
              failure.cause.length < 300,
              s"${serde.name.value} produced unbounded SerializeFailure.cause (${failure.cause.length} chars)"
            )
        }
      }
    }

    // Explicitly verify each of the previously reflecting serdes rejects with a clean bounded diagnostic.
    val base64Failure = encode(Base64Serde[IO], invalidSecret).swap.getOrElse(fail("expected failure"))
    assertEquals(base64Failure.cause, "the value is not standard Base64 with padding")

    val int32Failure = encode(NumberSerdes.int32[IO], invalidSecret).swap.getOrElse(fail("expected failure"))
    assertEquals(int32Failure.cause, "the value is not a signed 32-bit integer")

    val uint64Failure =
      encode(NumberSerdes.uint64[IO], invalidSecret).swap.getOrElse(fail("expected failure"))
    assertEquals(uint64Failure.cause, "the value is not a unsigned 64-bit integer")

    val uuidFormFailure = encode(UuidSerde[IO], invalidSecret).swap.getOrElse(fail("expected failure"))
    assertEquals(uuidFormFailure.cause, "the value is not a UUID in the canonical dashed form")

    val uuidVariantFailure =
      encode(UuidSerde[IO], invalidUuidVersion).swap.getOrElse(fail("expected failure"))
    assertEquals(
      uuidVariantFailure.cause,
      "the value carries no RFC 4122 / RFC 9562 version and variant, so it is not a supported UUID"
    )
  }

  test("SimpleSerde caches stateless Deserializer and Serializer instances across calls") {
    val serde = StringSerde[IO]
    val d1 = serde.deserializer(topic, Target.Value).unsafeRunSync()
    val d2 = serde.deserializer(TopicName.unsafe("other"), Target.Key).unsafeRunSync()
    val s1 = serde.serializer(topic, Target.Value, Map.empty).unsafeRunSync()
    val s2 = serde.serializer(TopicName.unsafe("other"), Target.Key, Map("k" -> "v")).unsafeRunSync()
    assert(d1 eq d2, "expected cached Deserializer instance")
    assert(s1 eq s2, "expected cached Serializer instance")
  }

  private def referenceAsUtf8(bytes: Array[Byte]): Option[String] = {
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Some(decoder.decode(ByteBuffer.wrap(bytes)).toString)
    catch { case _: CharacterCodingException => None }
  }

  private def referenceAsPrintableText(bytes: Array[Byte]): Option[String] =
    referenceAsUtf8(bytes).filter(_.forall(c => !c.isControl || c == '\t' || c == '\n' || c == '\r'))

  private val payloadSamplesGen: Gen[Array[Byte]] = Gen.oneOf(
    Arbitrary.arbitrary[Array[Byte]],
    Arbitrary.arbitrary[String].map(_.getBytes(StandardCharsets.UTF_8)),
    Gen.listOf(Gen.choose(0, 127).map(_.toByte)).map(_.toArray),
    // Valid multi-byte UTF-8 including C1 control characters U+0080..U+009F and mixed ASCII controls.
    Gen
      .listOf(
        Gen.oneOf(
          Gen.choose(0x00, 0x1f).map(_.toChar),
          Gen.choose(0x20, 0x7f).map(_.toChar),
          Gen.choose(0x80, 0x9f).map(_.toChar),
          Gen.oneOf('ł', 'ą', '€', '中', '\t', '\n', '\r')
        )
      )
      .map(chars => new String(chars.toArray).getBytes(StandardCharsets.UTF_8)),
    // Invalid UTF-8 sequences mixed with printable ASCII and control bytes.
    Gen.oneOf(
      Gen.const(Array[Byte](0xc3.toByte, 0x28.toByte)),
      Gen.const(Array[Byte]('a'.toByte, 0x80.toByte, 'b'.toByte)),
      Gen.const(Array[Byte](0xc2.toByte, 0x85.toByte)),
      Gen.const(Array[Byte](0xc2.toByte, 0x85.toByte, 0x00.toByte)),
      Gen.const(Array[Byte]('o'.toByte, 'k'.toByte, 0x7f.toByte)),
      Gen.const(Array.emptyByteArray)
    )
  )

  property("Payloads.asUtf8, looksLikeText, and asPrintableText match CharsetDecoder on all byte arrays") {
    forAll(payloadSamplesGen) { bytes =>
      val expectedUtf8 = referenceAsUtf8(bytes)
      val expectedPrintable = referenceAsPrintableText(bytes)
      Payloads.asUtf8(bytes) == expectedUtf8 &&
      Payloads.asPrintableText(bytes) == expectedPrintable &&
      Payloads.looksLikeText(bytes) == expectedPrintable.isDefined
    }
  }

  property(
    "Payloads.asUtf8Slice and asPrintableTextSlice ignore surrounding bytes and match full-array calls"
  ) {
    forAll(payloadSamplesGen, payloadSamplesGen, payloadSamplesGen) { (prefix, body, suffix) =>
      val framed = prefix ++ body ++ suffix
      Payloads.asUtf8Slice(framed, prefix.length, body.length) == Payloads.asUtf8(body) &&
      Payloads.asPrintableTextSlice(framed, prefix.length, body.length) == Payloads.asPrintableText(body)
    }
  }
}
