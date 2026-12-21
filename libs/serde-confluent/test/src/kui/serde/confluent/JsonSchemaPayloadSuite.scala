package kui.serde.confluent

import java.nio.charset.StandardCharsets

import io.circe.{parser as circeParser, Json}
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.testkit.KuiSuite

/** JSON Schema payloads: decode passes plain JSON through unjudged, encode refuses whatever the schema
  * refuses and explains every violation, not just the first.
  */
final class JsonSchemaPayloadSuite extends KuiSuite {

  private val definition: String =
    """{
      |  "$schema": "https://json-schema.org/draft/2020-12/schema",
      |  "type": "object",
      |  "properties": {
      |    "id": {"type": "string"},
      |    "quantity": {"type": "integer", "minimum": 1},
      |    "items": {
      |      "type": "array",
      |      "items": {
      |        "type": "object",
      |        "properties": {
      |          "sku": {"type": "string"},
      |          "price": {"type": "number"}
      |        },
      |        "required": ["sku", "price"]
      |      }
      |    }
      |  },
      |  "required": ["id", "quantity", "items"]
      |}""".stripMargin

  private val schema = JsonSchemaPayload.parse(definition).fold(why => fail(why), identity)

  test("well-formed JSON decodes unchanged, whether or not it matches the schema") {
    val json = """{"id":"o-1","quantity":2,"items":[{"sku":"A1","price":9.99}]}"""
    assertEquals(JsonSchemaPayload.decode(json.getBytes("UTF-8")), Right(json))

    // Decoding does not validate: bytes already in the topic are shown as they are, matching schema or not.
    val notMatchingTheSchema = """{"id":42}"""
    assertEquals(
      JsonSchemaPayload.decode(notMatchingTheSchema.getBytes("UTF-8")),
      Right(notMatchingTheSchema)
    )
  }

  test("bytes that are not JSON at all are rejected with a clear message, not thrown") {
    val decoded = JsonSchemaPayload.decode("not json at all".getBytes("UTF-8"))
    assert(decoded.isLeft, decoded)
    assert(decoded.left.exists(_.contains("not valid JSON")), decoded)
  }

  test("invalid UTF-8 bytes inside a JSON string fail decoding rather than silently substituting U+FFFD") {
    val invalidInString =
      """{"name":"""".getBytes("UTF-8") ++ Array[Byte](0xc3.toByte, 0x28.toByte) ++ """"}""".getBytes("UTF-8")
    val truncatedMultibyte =
      """{"name":"""".getBytes("UTF-8") ++ Array[Byte](0xe2.toByte, 0x82.toByte) ++ """"}""".getBytes("UTF-8")

    List(invalidInString, truncatedMultibyte).foreach { payload =>
      val decoded = JsonSchemaPayload.decode(payload)
      assertEquals(
        decoded,
        Left(
          "the payload after the Schema Registry header is not valid UTF-8, although the record claims a " +
            "JSON Schema"
        )
      )
    }
  }

  test("valid multi-byte UTF-8 and valid UTF-8-encoded U+FFFD decode cleanly") {
    val multibyteJson = """{"name":"Łódź € 中 🚀"}"""
    assertEquals(JsonSchemaPayload.decode(multibyteJson.getBytes("UTF-8")), Right(multibyteJson))

    // Valid 3-byte UTF-8 encoding of U+FFFD (0xEF 0xBF 0xBD) inside a JSON string is valid UTF-8.
    val validReplacementBytes =
      """{"name":"""".getBytes("UTF-8") ++
        Array[Byte](0xef.toByte, 0xbf.toByte, 0xbd.toByte) ++
        """"}""".getBytes("UTF-8")
    assertEquals(JsonSchemaPayload.decode(validReplacementBytes), Right("{\"name\":\"\uFFFD\"}"))
  }

  test("decodeSlice only inspects the body slice and ignores non-UTF-8 prefix bytes") {
    val nonUtf8Prefix = Array[Byte](0x00, 0x00, 0x00, 0x00, 0x80.toByte)
    val body = """{"name":"Łódź"}""".getBytes("UTF-8")
    val framed = nonUtf8Prefix ++ body

    assertEquals(
      JsonSchemaPayload.decodeSlice(framed, nonUtf8Prefix.length, body.length),
      Right("""{"name":"Łódź"}""")
    )
  }

  test("a payload matching a nested schema is accepted, and a CEL filter could address its nested paths") {
    val json = """{"id":"o-2","quantity":3,"items":[{"sku":"A1","price":9.99},{"sku":"B2","price":4.5}]}"""
    val encoded = JsonSchemaPayload.encode(schema, json).fold(why => fail(why), identity)
    assertEquals(new String(encoded, "UTF-8"), json)

    // The same text is exactly what `record.value.items[0].sku` and `record.value.items.exists(i, i.price >
    // 5)` would see once the message service parses it for filtering: proof that a schema-validated payload
    // is field-filterable JSON, not just "some bytes that happened to pass".
    val parsed = io.circe.parser.parse(json).toOption.get
    assertEquals(parsed.hcursor.downField("items").downArray.get[String]("sku"), Right("A1"))
  }

  test("a payload violating the schema in several ways is refused, and every violation is reported") {
    val json = """{"id":"o-3","quantity":"two","items":[{"sku":"A1"}]}"""
    val refused = JsonSchemaPayload.encode(schema, json)
    assert(refused.isLeft, refused)

    val problems = refused.left.getOrElse("").split("; ").toList
    // `quantity` is a string rather than an integer, and `items[0]` is missing its required `price` — two
    // independent violations from two different parts of the schema, both of which must survive together.
    assert(problems.size >= 2, refused)
    assert(refused.left.exists(_.contains("integer expected")), refused)
    assert(refused.left.exists(_.contains("'price' not found")), refused)
  }

  test("a payload that does match the schema is accepted and round trips through decode unchanged") {
    val json = """{"id":"o-4","quantity":1,"items":[]}"""
    val encoded = JsonSchemaPayload.encode(schema, json).fold(why => fail(why), identity)
    assertEquals(JsonSchemaPayload.decode(encoded), Right(json))
  }

  test("schema text that is not a schema fails at parse time with a message naming the failure") {
    assert(JsonSchemaPayload.parse("not a schema").left.exists(_.contains("could not be parsed")))
  }

  test("untrusted schemas cannot load classpath: or resource: $refs or leak classpath file contents") {
    val blockedRefs = List(
      "classpath:META-INF/MANIFEST.MF",
      "classpath:/META-INF/MANIFEST.MF",
      "CLASSPATH:META-INF/MANIFEST.MF",
      "resource:META-INF/MANIFEST.MF",
      "RESOURCE:META-INF/MANIFEST.MF",
      "classpath:draft/2020-12/schema",
      "resource:draft/2020-12/schema",
      "https://json-schema.org/META-INF/MANIFEST.MF",
      "http://json-schema.org/META-INF/MANIFEST.MF",
      "https://json-schema.org/jsv-messages.properties",
      "https://json-schema.org/ucd/RFC5892-appendix-B.txt",
      "https://json-schema.org/draft/2020-12/../../META-INF/MANIFEST.MF",
      "https://json-schema.org/draft/2020-12/schema?foo=bar",
      "https://user@json-schema.org/draft/2020-12/schema",
      "https://json-schema.org/draft/2020-12/schema/extra",
      "file:///etc/passwd"
    )

    blockedRefs.foreach { ref =>
      val maliciousRef = s"""{"$$ref":"$ref"}"""
      val outcome = JsonSchemaPayload.parse(maliciousRef).flatMap(JsonSchemaPayload.encode(_, """{"a":1}"""))
      outcome match {
        case Right(_) => fail(s"expected $ref to be blocked, but validation succeeded")
        case Left(error) =>
          assert(error.contains("not allowed to be loaded"), s"ref=$ref, error=$error")
          assert(!error.contains("Manifest-Version"), s"classpath content leaked for $ref: $error")
          assert(!error.contains("Unrecognized token"), s"Jackson excerpt leaked for $ref: $error")
      }
    }

    // Attempting to bypass via `$schema` pointing at a non-meta-schema classpath resource also fails closed.
    val maliciousDialect = """{"$schema":"https://json-schema.org/META-INF/MANIFEST.MF","type":"object"}"""
    val dialectOutcome =
      JsonSchemaPayload.parse(maliciousDialect).flatMap(JsonSchemaPayload.encode(_, """{"a":1}"""))
    dialectOutcome match {
      case Right(_) => fail("expected non-allowlisted $schema to be rejected")
      case Left(error) =>
        assert(!error.contains("Manifest-Version"), s"classpath content leaked via $$schema: $error")
        assert(!error.contains("Unrecognized token"), s"Jackson excerpt leaked via $$schema: $error")
    }
  }

  test("allowlist permits only the 19 bundled JSON Schema meta-schema IRIs and all 5 drafts validate") {
    val allowedSamples = List(
      "http://json-schema.org/draft-04/schema",
      "http://json-schema.org/draft-04/schema#",
      "https://json-schema.org/draft-06/schema",
      "http://json-schema.org/draft-07/schema#",
      "https://json-schema.org/draft/2019-09/schema",
      "https://json-schema.org/draft/2019-09/meta/core",
      "https://json-schema.org/draft/2020-12/schema",
      "https://json-schema.org/draft/2020-12/meta/unevaluated"
    )
    allowedSamples.foreach { iri =>
      assert(JsonSchemaPayload.isAllowedBuiltInMetaSchema(iri), s"expected $iri to be allowed")
    }

    val disallowedSamples = List(
      "classpath:draft/2020-12/schema",
      "resource:draft/2020-12/schema",
      "https://json-schema.org/META-INF/MANIFEST.MF",
      "https://json-schema.org/draft/2020-12/../../META-INF/MANIFEST.MF",
      "https://json-schema.org/draft/2020-12/schema?x=1",
      "https://user:pass@json-schema.org/draft/2020-12/schema",
      "https://json-schema.org:443/draft/2020-12/schema",
      "https://example.com/draft/2020-12/schema",
      "https://json-schema.org/draft/2020-12/schema#foo"
    )
    disallowedSamples.foreach { iri =>
      assert(!JsonSchemaPayload.isAllowedBuiltInMetaSchema(iri), s"expected $iri to be disallowed")
    }

    val draftSchemas = List(
      "http://json-schema.org/draft-04/schema#",
      "http://json-schema.org/draft-06/schema#",
      "http://json-schema.org/draft-07/schema#",
      "https://json-schema.org/draft/2019-09/schema",
      "https://json-schema.org/draft/2020-12/schema"
    )
    draftSchemas.foreach { dialect =>
      val defn =
        s"""{"$$schema":"$dialect","type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}"""
      val parsed = JsonSchemaPayload.parse(defn).fold(why => fail(s"$dialect failed parse: $why"), identity)
      assertEquals(
        JsonSchemaPayload.encode(parsed, """{"n":1}""").map(new String(_, StandardCharsets.UTF_8)),
        Right("""{"n":1}""")
      )
      assert(JsonSchemaPayload.encode(parsed, """{"n":"bad"}""").isLeft, s"$dialect accepted invalid value")
    }
  }

  test("unresolvable local $ref and invalid schema definitions do not echo raw Jackson excerpts") {
    val canary = "kUiS3cr3tSchemaCanary"
    val unparseable = JsonSchemaPayload.parse(s"""{ "$canary": """)
    assert(unparseable.isLeft, unparseable)
    assert(!unparseable.left.getOrElse("").contains(canary), s"canary leaked in parse error: $unparseable")

    val badRefSchema = JsonSchemaPayload
      .parse(s"""{"$$ref":"#/$$defs/$canary"}""")
      .fold(why => fail(why), identity)
    val badRefOutcome = JsonSchemaPayload.encode(badRefSchema, """{"a":1}""")
    assert(badRefOutcome.isLeft, badRefOutcome)
    assert(
      !badRefOutcome.left.getOrElse("").contains(canary),
      s"canary leaked in encode error: $badRefOutcome"
    )
  }

  test("untrusted schemas do not fetch remote HTTP/HTTPS $refs") {
    val remote = """{"$ref":"http://127.0.0.1:1/nonexistent-remote-schema.json"}"""
    val outcome = JsonSchemaPayload.parse(remote).flatMap(JsonSchemaPayload.encode(_, """{"a":1}"""))
    assert(outcome.isLeft, s"expected remote $$ref to fail without fetching, got $outcome")
  }

  test("built-in dialects, local $defs references, and distinct $id schemas still validate") {
    val draft07WithDefs =
      """{
        |  "$schema": "http://json-schema.org/draft-07/schema#",
        |  "$id": "https://example.test/schemas/order-v1.json",
        |  "type": "object",
        |  "definitions": {
        |    "sku": {"type": "string", "minLength": 2}
        |  },
        |  "properties": {
        |    "sku": {"$ref": "#/definitions/sku"}
        |  },
        |  "required": ["sku"]
        |}""".stripMargin

    val bareSchemaWithDefs =
      """{
        |  "$id": "https://example.test/schemas/order-v2.json",
        |  "type": "object",
        |  "$defs": {
        |    "count": {"type": "integer", "minimum": 1}
        |  },
        |  "properties": {
        |    "count": {"$ref": "#/$defs/count"}
        |  },
        |  "required": ["count"]
        |}""".stripMargin

    val parsed07 = JsonSchemaPayload.parse(draft07WithDefs).fold(why => fail(why), identity)
    assertEquals(
      JsonSchemaPayload.encode(parsed07, """{"sku":"AB"}""").map(new String(_, StandardCharsets.UTF_8)),
      Right("""{"sku":"AB"}""")
    )
    val shortSku = JsonSchemaPayload.encode(parsed07, """{"sku":"A"}""")
    assertEquals(
      shortSku,
      Left("this does not match the topic's JSON Schema: must be at least 2 characters long")
    )

    val parsedBare = JsonSchemaPayload.parse(bareSchemaWithDefs).fold(why => fail(why), identity)
    assertEquals(
      JsonSchemaPayload.encode(parsedBare, """{"count":3}""").map(new String(_, StandardCharsets.UTF_8)),
      Right("""{"count":3}""")
    )
    val zeroCount = JsonSchemaPayload.encode(parsedBare, """{"count":0}""")
    assertEquals(
      zeroCount,
      Left("this does not match the topic's JSON Schema: must have a minimum value of 1")
    )
  }

  test("encode rejects empty, whitespace, trailing-garbage, and concatenated JSON even on typeless schemas") {
    val typelessSchemas = List(
      "{}",
      """{"properties":{"id":{"type":"string"}}}"""
    ).map(defn => JsonSchemaPayload.parse(defn).fold(fail(_), identity))

    val invalidPayloads = List(
      "",
      "   ",
      "\n\t\r ",
      """{"id":"1"} garbage""",
      """{"id":"1"}{"id":"2"}""",
      """{"id":"1"},"""
    )

    typelessSchemas.foreach { typeless =>
      invalidPayloads.foreach { payload =>
        val outcome = JsonSchemaPayload.encode(typeless, payload)
        assert(outcome.isLeft, s"expected typeless schema encode to reject '$payload', got $outcome")
        assert(outcome.left.exists(_.contains("not valid JSON")), s"payload='$payload' -> $outcome")
      }
    }
  }

  test("encode rejects malformed JSON with bounded non-reflecting errors that never echo raw tokens") {
    val canary = "kUiS3cr3tJsonToken"
    val malformedPayloads = List(
      canary,
      s"""{$canary: 1}""",
      s"""{"id":"o-1"} $canary"""
    )

    malformedPayloads.foreach { payload =>
      val outcome = JsonSchemaPayload.encode(schema, payload)
      assert(outcome.isLeft, s"expected malformed payload '$payload' to fail, got $outcome")
      val error = outcome.left.getOrElse("")
      assert(error.contains("not valid JSON"), s"unexpected error for '$payload': $error")
      assert(error.contains("line 1, column"), s"expected line/column position in error: $error")
      assert(!error.contains(canary), s"canary token leaked into JSON Schema encode error: $error")
    }
  }

  test("large JSON document decodes and validates cleanly via streaming syntax check") {
    val items = (1 to 2000).map(i => s"""{"sku":"SKU-$i","price":${i % 97}.5}""").mkString(",")
    val largeJson = s"""{"id":"large-order","quantity":2000,"items":[$items]}"""
    val bytes = largeJson.getBytes("UTF-8")

    assertEquals(JsonSchemaPayload.decode(bytes), Right(largeJson))
    assertEquals(JsonSchemaPayload.encode(schema, largeJson).map(new String(_, "UTF-8")), Right(largeJson))

    val withTrailing = s"$largeJson trailing"
    val decodedBad = JsonSchemaPayload.decode(withTrailing.getBytes("UTF-8"))
    assert(decodedBad.left.exists(_.contains("not valid JSON")), decodedBad)
    val encodedBad = JsonSchemaPayload.encode(schema, withTrailing)
    assert(encodedBad.left.exists(_.contains("unexpected trailing content")), encodedBad)
  }

  // ---------------------------------------------------------------- ScalaCheck properties

  private val validUtf8StringGen: Gen[String] =
    Gen
      .choose(0, 20)
      .flatMap(n =>
        Gen.listOfN(
          n,
          Gen.oneOf(
            Gen.alphaNumChar.map(_.toString),
            Gen.oneOf("\"", "\\", "/", "\n", "\r", "\t", " ", "-", "ł", "€", "中", "🚀")
          )
        )
      )
      .map(_.mkString)

  private val validOrderJsonGen: Gen[String] =
    for {
      id <- validUtf8StringGen
      quantity <- Gen.choose(1, 100000)
      itemCount <- Gen.choose(0, 5)
      items <- Gen.listOfN(
        itemCount,
        for {
          sku <- validUtf8StringGen
          price <- Gen.choose(0.0, 10000.0)
        } yield Json.obj(
          "sku" -> Json.fromString(sku),
          "price" -> Json.fromDoubleOrNull(price)
        )
      )
    } yield Json
      .obj(
        "id" -> Json.fromString(id),
        "quantity" -> Json.fromInt(quantity),
        "items" -> Json.fromValues(items)
      )
      .noSpaces

  private val framingBytesGen: Gen[Array[Byte]] =
    Gen.choose(0, 16).flatMap(n => Gen.listOfN(n, Arbitrary.arbitrary[Byte])).map(_.toArray)

  private val bodySamplesGen: Gen[Array[Byte]] = Gen.oneOf(
    validOrderJsonGen.map(_.getBytes(StandardCharsets.UTF_8)),
    Arbitrary.arbitrary[Array[Byte]],
    validUtf8StringGen.map(_.getBytes(StandardCharsets.UTF_8)),
    Gen.const(Array[Byte](0xc3.toByte, 0x28.toByte)),
    Gen.const("""{"unclosed": 1""".getBytes(StandardCharsets.UTF_8)),
    Gen.const(Array.emptyByteArray)
  )

  property("decodeSlice ignores surrounding prefix and suffix bytes and matches decode") {
    forAll(framingBytesGen, bodySamplesGen, framingBytesGen) { (prefix, body, suffix) =>
      val framed = prefix ++ body ++ suffix
      JsonSchemaPayload.decodeSlice(framed, prefix.length, body.length) == JsonSchemaPayload.decode(body)
    }
  }

  property("decode is total on arbitrary byte arrays and only accepts valid UTF-8 RFC 8259 JSON") {
    forAll(bodySamplesGen) { bytes =>
      JsonSchemaPayload.decode(bytes) match {
        case Left(message) => message.nonEmpty
        case Right(text) =>
          text.getBytes(StandardCharsets.UTF_8).sameElements(bytes) &&
          circeParser.parse(text).isRight
      }
    }
  }

  property("encode and decode round-trip generated schema-valid payloads across framed slices") {
    forAll(validOrderJsonGen, framingBytesGen, framingBytesGen) { (json, prefix, suffix) =>
      JsonSchemaPayload.encode(schema, json) match {
        case Left(_) => false
        case Right(encoded) =>
          val framed = prefix ++ encoded ++ suffix
          encoded.sameElements(json.getBytes(StandardCharsets.UTF_8)) &&
          JsonSchemaPayload.decode(encoded) == Right(json) &&
          JsonSchemaPayload.decodeSlice(framed, prefix.length, encoded.length) == Right(json)
      }
    }
  }
}
