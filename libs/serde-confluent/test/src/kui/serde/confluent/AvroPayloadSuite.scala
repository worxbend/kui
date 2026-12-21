package kui.serde.confluent

import java.io.{ByteArrayOutputStream, OutputStream}
import java.util.concurrent.{Callable, Executors}

import scala.jdk.CollectionConverters.*

import io.circe.{parser as circeParser, Json}
import org.apache.avro.io.EncoderFactory
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.testkit.KuiSuite

/** Avro binary in, Avro JSON out, and back again. */
final class AvroPayloadSuite extends KuiSuite {

  private val definition: String =
    """{
      |  "type": "record",
      |  "name": "OrderPlaced",
      |  "fields": [
      |    {"name": "id", "type": "string"},
      |    {"name": "quantity", "type": "int"},
      |    {"name": "note", "type": ["null", "string"], "default": null}
      |  ]
      |}""".stripMargin

  private val schema: org.apache.avro.Schema =
    AvroPayload.parse(definition).fold(why => fail(why), identity)

  test("a record encodes and decodes back to the same JSON") {
    val json = """{"id":"o-1","quantity":3,"note":{"string":"gift"}}"""
    val bytes = AvroPayload.encode(schema, json).fold(why => fail(why), identity)
    assertEquals(AvroPayload.decode(schema, bytes), Right(json))
  }

  test("a null branch of a union round trips as null") {
    val json = """{"id":"o-2","quantity":0,"note":null}"""
    val bytes = AvroPayload.encode(schema, json).fold(why => fail(why), identity)
    assertEquals(AvroPayload.decode(schema, bytes), Right(json))
  }

  test("bytes that are not this schema's fail with a sentence rather than an exception") {
    val decoded = AvroPayload.decode(schema, Array[Byte](1, 2, 3, 4, 5, 6, 7, 8))
    assert(decoded.isLeft, decoded)
    assert(decoded.left.exists(_.contains("do not match the schema")), decoded)
  }

  test("a union written the way a person would write it is refused, and the message explains the shape") {
    // `"gift"` rather than `{"string": "gift"}`: the single most common mistake at a produce form, and the
    // one place where Avro's JSON encoding surprises everybody the first time.
    val refused = AvroPayload.encode(schema, """{"id":"o-3","quantity":1,"note":"gift"}""")
    assert(refused.left.exists(_.contains("names the branch of a union")), refused)
  }

  test("schema text that is not a schema fails at parse time, not at decode time") {
    assert(AvroPayload.parse("not a schema").left.exists(_.contains("could not be parsed")))
  }

  private val nestedDefinition: String =
    """{
      |  "type": "record",
      |  "name": "OrderPlacedWithShipping",
      |  "fields": [
      |    {"name": "id", "type": "string"},
      |    {"name": "tags", "type": {"type": "array", "items": "string"}},
      |    {
      |      "name": "shipping",
      |      "type": {
      |        "type": "record",
      |        "name": "Shipping",
      |        "fields": [
      |          {"name": "city", "type": "string"},
      |          {"name": "cost", "type": "double"}
      |        ]
      |      }
      |    }
      |  ]
      |}""".stripMargin

  private val nestedSchema: org.apache.avro.Schema =
    AvroPayload.parse(nestedDefinition).fold(why => fail(why), identity)

  test("a nested record field and an array field decode to real nested-object and array JSON shapes") {
    val json =
      """{"id":"o-4","tags":["fragile","express"],"shipping":{"city":"Prague","cost":9.5}}"""
    val bytes = AvroPayload.encode(nestedSchema, json).fold(why => fail(why), identity)
    val decoded = AvroPayload.decode(nestedSchema, bytes).fold(why => fail(why), identity)
    assertEquals(decoded, json)

    val parsed = io.circe.parser.parse(decoded).fold(why => fail(why.getMessage), identity)
    val cursor = parsed.hcursor
    assertEquals(cursor.downField("tags").focus.flatMap(_.asArray).map(_.size), Some(2))
    assertEquals(cursor.downField("tags").downArray.as[String], Right("fragile"))
    assertEquals(cursor.downField("shipping").downField("city").as[String], Right("Prague"))
    assertEquals(cursor.downField("shipping").downField("cost").as[Double], Right(9.5))
  }

  test("Compiled.decode decodes from a non-zero offset and survives concurrent valid and malformed records") {
    val compiled = AvroPayload.compile(nestedSchema)
    val expectedJsons = (1 to 32).map { i =>
      s"""{"id":"o-$i","tags":["t$i","shared"],"shipping":{"city":"City-$i","cost":${i.toDouble + 0.25}}}"""
    }.toVector
    val framedValid = expectedJsons.map { json =>
      val body = AvroPayload.encode(nestedSchema, json).fold(why => fail(why), identity)
      WireFormat.frame(42, body)
    }
    val framedMalformed = WireFormat.frame(42, Array[Byte](1, 2, 3, 4, 5, 6, 7, 8))

    val executor = Executors.newFixedThreadPool(8)
    try {
      val tasks = (0 until 256).map { i =>
        val callable: Callable[Either[String, Unit]] = () =>
          if i % 4 == 0 then
            compiled.decode(
              framedMalformed,
              WireFormat.HeaderSize,
              framedMalformed.length - WireFormat.HeaderSize
            ) match {
              case Left(err) if err.contains("do not match the schema") => Right(())
              case other => Left(s"expected malformed failure at $i, got $other")
            }
          else {
            val idx = i % framedValid.size
            val framed = framedValid(idx)
            val actual = compiled.decode(framed, WireFormat.HeaderSize, framed.length - WireFormat.HeaderSize)
            if actual == Right(expectedJsons(idx)) then Right(())
            else Left(s"mismatch at $i: expected ${expectedJsons(idx)}, got $actual")
          }
        callable
      }

      val outcomes = executor.invokeAll(tasks.asJava).asScala.map(_.get())
      outcomes.foreach {
        case Right(()) => ()
        case Left(err) => fail(err)
      }
    } finally executor.shutdownNow(): Unit

    // Oversized payload (> 64 KiB) followed by a normal payload still decodes cleanly after buffer detachment.
    val largeTag = "x" * 70000
    val largeJson = s"""{"id":"big","tags":["$largeTag"],"shipping":{"city":"Prague","cost":1.0}}"""
    val largeFramed =
      WireFormat.frame(42, AvroPayload.encode(nestedSchema, largeJson).fold(why => fail(why), identity))
    assertEquals(
      compiled.decode(largeFramed, WireFormat.HeaderSize, largeFramed.length - WireFormat.HeaderSize),
      Right(largeJson)
    )
    assertEquals(
      compiled.decode(framedValid(0), WireFormat.HeaderSize, framedValid(0).length - WireFormat.HeaderSize),
      Right(expectedJsons(0))
    )
  }

  private def zigzagVarint(value: Long): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val enc = EncoderFactory.get().binaryEncoder(out, null)
    enc.writeLong(value)
    enc.flush()
    out.toByteArray
  }

  test("5-byte array-of-nulls OOM bomb is rejected immediately in both decode and Compiled.decode") {
    val arrayOfNulls = AvroPayload.parse("""{"type":"array","items":"null"}""").fold(fail(_), identity)
    // 5-byte Avro binary array block declaring 50,000,000 null elements followed by terminating 0 block.
    val bomb = zigzagVarint(50_000_000L) ++ Array[Byte](0)
    assert(bomb.length <= 6, s"expected tiny bomb payload, got ${bomb.length} bytes")

    val direct = AvroPayload.decode(arrayOfNulls, bomb)
    assert(direct.left.exists(_.contains("collection limit")), direct.toString)

    val compiled = AvroPayload.compile(arrayOfNulls)
    val pooled = compiled.decode(bomb, 0, bomb.length)
    assert(pooled.left.exists(_.contains("collection limit")), pooled.toString)

    // A normal array-of-nulls within the bound still decodes cleanly.
    val valid = zigzagVarint(3L) ++ Array[Byte](0)
    assertEquals(AvroPayload.decode(arrayOfNulls, valid), Right("[null,null,null]"))
    assertEquals(compiled.decode(valid, 0, valid.length), Right("[null,null,null]"))
  }

  test("nested array-of-nulls multiplication bomb is rejected by cumulative collection element budget") {
    val nestedNulls =
      AvroPayload
        .parse("""{"type":"array","items":{"type":"array","items":"null"}}""")
        .fold(fail(_), identity)
    // 20 outer elements, each declaring 100,000 null elements = 2,000,000 > MaxCollectionElements (1,000,000).
    val out = new ByteArrayOutputStream()
    val enc = EncoderFactory.get().binaryEncoder(out, null)
    enc.writeArrayStart()
    enc.setItemCount(20L)
    (1 to 20).foreach { _ =>
      enc.startItem()
      enc.writeLong(100_000L)
      enc.writeLong(0L)
    }
    enc.writeArrayEnd()
    enc.flush()
    val bomb = out.toByteArray

    assert(AvroPayload.decode(nestedNulls, bomb).left.exists(_.contains("collection limit")))
    assert(
      AvroPayload
        .compile(nestedNulls)
        .decode(bomb, 0, bomb.length)
        .left
        .exists(_.contains("collection limit"))
    )
  }

  test(
    "decode, Compiled.decode, and encode enforce exact collection and output byte limits for arrays and maps"
  ) {
    val mapSchema = AvroPayload.parse("""{"type":"map","values":"string"}""").fold(fail(_), identity)
    val mapJson = """{"a":"one","b":"two","c":"three"}"""
    val mapBytes = AvroPayload.encode(mapSchema, mapJson).fold(fail(_), identity)
    assertEquals(AvroPayload.decode(mapSchema, mapBytes), Right(mapJson))

    // Exact collection element boundary: 3 entries pass at limit=3, fail at limit=2.
    assertEquals(
      AvroPayload.decodeBounded(mapSchema, mapBytes, maxDecodedBytes = 1024, maxCollectionElements = 3L),
      Right(mapJson)
    )
    assert(
      AvroPayload
        .decodeBounded(mapSchema, mapBytes, maxDecodedBytes = 1024, maxCollectionElements = 2L)
        .left
        .exists(_.contains("collection limit"))
    )
    assert(
      AvroPayload
        .compileBounded(mapSchema, maxDecodedBytes = 1024, maxCollectionElements = 2L)
        .decode(mapBytes, 0, mapBytes.length)
        .left
        .exists(_.contains("collection limit"))
    )
    assert(
      AvroPayload
        .encodeBounded(mapSchema, mapJson, maxEncodedBytes = 1024, maxCollectionElements = 2L)
        .left
        .exists(_.contains("collection limit"))
    )

    // Exact output byte boundary: decoded JSON passes at exact length, fails at length - 1.
    val exactJsonLen = mapJson.getBytes("UTF-8").length
    assertEquals(
      AvroPayload
        .decodeBounded(mapSchema, mapBytes, maxDecodedBytes = exactJsonLen, maxCollectionElements = 10L),
      Right(mapJson)
    )
    assert(
      AvroPayload
        .decodeBounded(mapSchema, mapBytes, maxDecodedBytes = exactJsonLen - 1, maxCollectionElements = 10L)
        .left
        .exists(_.contains("output limit"))
    )
    assert(
      AvroPayload
        .compileBounded(mapSchema, maxDecodedBytes = exactJsonLen - 1, maxCollectionElements = 10L)
        .decode(mapBytes, 0, mapBytes.length)
        .left
        .exists(_.contains("output limit"))
    )

    // Encoded payload output byte boundary.
    assert(
      AvroPayload
        .encodeBounded(mapSchema, mapJson, maxEncodedBytes = mapBytes.length - 1, maxCollectionElements = 10L)
        .left
        .exists(_.contains("output limit"))
    )
    assertEquals(
      AvroPayload
        .encodeBounded(mapSchema, mapJson, maxEncodedBytes = mapBytes.length, maxCollectionElements = 10L)
        .map(_.toSeq),
      Right(mapBytes.toSeq)
    )
  }

  test(
    "Compiled.decode unconditionally detaches input and output buffers from pooled slots even for small payloads"
  ) {
    val compiled = AvroPayload.compile(schema)
    val smallId = "a" * 4096
    val smallJson = s"""{"id":"$smallId","quantity":1,"note":null}"""
    val smallBody = AvroPayload.encode(schema, smallJson).fold(fail(_), identity)
    assert(smallBody.length > 4096 && smallBody.length < 64 * 1024, s"unexpected size ${smallBody.length}")

    assertEquals(compiled.decode(smallBody, 0, smallBody.length), Right(smallJson))

    val slot = compiled.peekSlotForTest.getOrElse(fail("expected a pooled slot after decode"))
    val decoder = slot._1
    val encoder = slot._2

    // Verify BinaryDecoder no longer references the caller's `smallBody` array (Avro's ByteArrayByteSource
    // pads empty arrays to its 16-byte MIN_SIZE scratch array rather than retaining the 4 KiB payload).
    val bufField = classOf[org.apache.avro.io.BinaryDecoder].getDeclaredField("buf")
    bufField.setAccessible(true)
    val retainedBuf = bufField.get(decoder).asInstanceOf[Array[Byte]]
    assert(!(retainedBuf eq smallBody), "pooled BinaryDecoder still pins caller input byte[]")
    assert(
      retainedBuf.length <= 16,
      s"pooled BinaryDecoder retained ${retainedBuf.length}-byte buffer instead of detaching"
    )

    // Verify JsonEncoder's underlying JsonGenerator is bound to OutputStream.nullOutputStream(), not a BAOS.
    val outField = classOf[org.apache.avro.io.JsonEncoder].getDeclaredField("out")
    outField.setAccessible(true)
    val generator = outField.get(encoder).asInstanceOf[com.fasterxml.jackson.core.JsonGenerator]
    val target = generator.getOutputTarget
    assert(
      !target.isInstanceOf[ByteArrayOutputStream],
      s"pooled JsonEncoder still pins ByteArrayOutputStream: $target"
    )
    assertEquals(target.getClass, OutputStream.nullOutputStream().getClass)

    // Slot remains reusable for subsequent decodes after detachment.
    val secondJson = """{"id":"small-2","quantity":2,"note":{"string":"ok"}}"""
    val secondBody = AvroPayload.encode(schema, secondJson).fold(fail(_), identity)
    assertEquals(compiled.decode(secondBody, 0, secondBody.length), Right(secondJson))
  }

  test("encode rejects empty input, trailing tokens, and concatenated JSON documents") {
    val invalidInputs = List(
      "",
      "   \n\t  ",
      """{"id":"o-1","quantity":1,"note":null} garbage""",
      """{"id":"o-1","quantity":1,"note":null}{"id":"o-2","quantity":2,"note":null}""",
      """{"id":"o-1","quantity":1,"note":null},"""
    )

    invalidInputs.foreach { input =>
      val outcome = AvroPayload.encode(schema, input)
      assert(outcome.isLeft, s"expected encode to reject '$input', got $outcome")
      assert(outcome.left.exists(_.contains("not valid JSON")), s"input='$input' -> $outcome")
    }
  }

  test("encode never reflects raw payload tokens, unknown branches, or enum values in errors") {
    val canary = "kUiS3cr3tToken98765"

    val malformedInputs = List(
      canary,
      s"""{"id":"o-1","quantity":1,"note":null} $canary""",
      s"""{"$canary": }""",
      s"""{"id":"o-1","quantity":1,"note":{"$canary":"x"}}""",
      """{"id":"o-1","quantity":9999999999999999999999999999999999,"note":null}"""
    )

    malformedInputs.foreach { input =>
      val outcome = AvroPayload.encode(schema, input)
      assert(outcome.isLeft, s"expected failure for '$input', got $outcome")
      val error = outcome.left.getOrElse("")
      assert(!error.contains(canary), s"canary leaked into Avro encode error: $error")
      assert(!error.contains("99999999999999999999"), s"raw numeric token leaked into error: $error")
    }

    val enumSchema = AvroPayload
      .parse("""{"type":"enum","name":"Status","symbols":["OPEN","CLOSED"]}""")
      .fold(fail(_), identity)
    val badEnum = AvroPayload.encode(enumSchema, s""""$canary"""")
    assert(badEnum.isLeft, badEnum)
    assert(!badEnum.left.getOrElse("").contains(canary), s"enum value leaked into error: $badEnum")
    assert(badEnum.left.exists(_.contains("Unknown symbol in enum")), badEnum)

    // Safe structural diagnostics (missing schema field, union-branch guidance) remain preserved.
    val missingField = AvroPayload.encode(schema, """{"quantity":1,"note":null}""")
    assert(missingField.left.exists(_.contains("Expected field name not found: id")), missingField)
    val wrongUnion = AvroPayload.encode(schema, """{"id":"o-3","quantity":1,"note":"gift"}""")
    assert(wrongUnion.left.exists(_.contains("names the branch of a union")), wrongUnion)
    assert(wrongUnion.left.exists(_.contains("Expected start-union")), wrongUnion)
  }

  private val recursiveNodeSchema: org.apache.avro.Schema =
    AvroPayload
      .parse(
        """{
          |  "type": "record",
          |  "name": "Node",
          |  "fields": [
          |    {"name": "next", "type": ["null", "Node"], "default": null}
          |  ]
          |}""".stripMargin
      )
      .fold(why => fail(why), identity)

  /** Encodes a recursive `Node` chain of `hops` non-null links (total `hops + 1` records).
    *
    * In Avro binary encoding, union branch 1 (`Node`) is zigzag-varint `0x02` and branch 0 (`null`) is
    * `0x00`, so each nesting level takes just 1 byte.
    */
  private def recursiveNodeBinary(hops: Int): Array[Byte] = {
    val bytes = new Array[Byte](hops + 1)
    java.util.Arrays.fill(bytes, 0, hops, 0x02.toByte)
    bytes(hops) = 0x00.toByte
    bytes
  }

  private def recursiveNodeJson(hops: Int): String = {
    val sb = new java.lang.StringBuilder(hops * 18 + 16)
    (0 until hops).foreach { _ =>
      val _ = sb.append("""{"next":{"Node":""")
    }
    val _ = sb.append("""{"next":null}""")
    (0 until hops).foreach { _ =>
      val _ = sb.append("}}")
    }
    sb.toString
  }

  test("deep recursive binary Avro bomb fails cleanly with nesting limit instead of StackOverflowError") {
    // 20,000 nesting levels = ~20 KB binary payload; without a recursion limit this throws StackOverflowError.
    val deepBomb = recursiveNodeBinary(20_000)

    val direct = AvroPayload.decode(recursiveNodeSchema, deepBomb)
    assertEquals(
      direct,
      Left(s"Avro payload exceeded the ${AvroPayload.MaxRecursionDepth}-level nesting limit")
    )

    val compiled = AvroPayload.compile(recursiveNodeSchema)
    val pooled = compiled.decode(deepBomb, 0, deepBomb.length)
    assertEquals(
      pooled,
      Left(s"Avro payload exceeded the ${AvroPayload.MaxRecursionDepth}-level nesting limit")
    )

    // Subsequent valid shallow recursive payloads still round-trip cleanly on the same Compiled instance.
    val shallowJson = recursiveNodeJson(10)
    val shallowBytes = AvroPayload.encode(recursiveNodeSchema, shallowJson).fold(fail(_), identity)
    assertEquals(shallowBytes.toSeq, recursiveNodeBinary(10).toSeq)
    assertEquals(AvroPayload.decode(recursiveNodeSchema, shallowBytes), Right(shallowJson))
    assertEquals(compiled.decode(shallowBytes, 0, shallowBytes.length), Right(shallowJson))
  }

  test("deep recursive JSON in AvroPayload.encode fails cleanly with nesting limit") {
    val deepJson = recursiveNodeJson(120)
    val outcome = AvroPayload.encode(recursiveNodeSchema, deepJson)
    assertEquals(
      outcome,
      Left(s"Avro payload exceeded the ${AvroPayload.MaxRecursionDepth}-level nesting limit")
    )
  }

  test("decodeBounded, compileBounded, and encodeBounded enforce exact recursion depth boundaries") {
    // Each `Node` hop adds 2 `read` levels (union + record); the root record + terminal union + null add 3:
    // total `read` depth for `hops` links = 2 * hops + 3.
    val hops = 4
    val exactDepth = 2 * hops + 3
    val json = recursiveNodeJson(hops)
    val binary = recursiveNodeBinary(hops)

    assertEquals(
      AvroPayload.decodeBounded(
        recursiveNodeSchema,
        binary,
        maxDecodedBytes = 4096,
        maxCollectionElements = 100L,
        maxDepth = exactDepth
      ),
      Right(json)
    )
    assertEquals(
      AvroPayload.decodeBounded(
        recursiveNodeSchema,
        binary,
        maxDecodedBytes = 4096,
        maxCollectionElements = 100L,
        maxDepth = exactDepth - 1
      ),
      Left(s"Avro payload exceeded the ${exactDepth - 1}-level nesting limit")
    )

    val compiledExact = AvroPayload.compileBounded(
      recursiveNodeSchema,
      maxDecodedBytes = 4096,
      maxCollectionElements = 100L,
      maxDepth = exactDepth
    )
    assertEquals(compiledExact.decode(binary, 0, binary.length), Right(json))

    val compiledTooSmall = AvroPayload.compileBounded(
      recursiveNodeSchema,
      maxDecodedBytes = 4096,
      maxCollectionElements = 100L,
      maxDepth = exactDepth - 1
    )
    assertEquals(
      compiledTooSmall.decode(binary, 0, binary.length),
      Left(s"Avro payload exceeded the ${exactDepth - 1}-level nesting limit")
    )

    assertEquals(
      AvroPayload
        .encodeBounded(
          recursiveNodeSchema,
          json,
          maxEncodedBytes = 4096,
          maxCollectionElements = 100L,
          maxDepth = exactDepth
        )
        .map(_.toSeq),
      Right(binary.toSeq)
    )
    assertEquals(
      AvroPayload.encodeBounded(
        recursiveNodeSchema,
        json,
        maxEncodedBytes = 4096,
        maxCollectionElements = 100L,
        maxDepth = exactDepth - 1
      ),
      Left(s"Avro payload exceeded the ${exactDepth - 1}-level nesting limit")
    )
  }

  // ---------------------------------------------------------------- ScalaCheck properties

  private val validUtf8StringGen: Gen[String] =
    Gen
      .choose(0, 24)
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

  private val orderRecordJsonGen: Gen[Json] =
    for {
      id <- validUtf8StringGen
      quantity <- Arbitrary.arbitrary[Int]
      note <- Gen.option(validUtf8StringGen)
    } yield Json.obj(
      "id" -> Json.fromString(id),
      "quantity" -> Json.fromInt(quantity),
      "note" -> note.fold(Json.Null)(s => Json.obj("string" -> Json.fromString(s)))
    )

  private val nestedRecordJsonGen: Gen[Json] =
    for {
      id <- validUtf8StringGen
      tags <- Gen.choose(0, 5).flatMap(n => Gen.listOfN(n, validUtf8StringGen))
      city <- validUtf8StringGen
      cost <- Gen.choose(-1e6, 1e6)
    } yield Json.obj(
      "id" -> Json.fromString(id),
      "tags" -> Json.fromValues(tags.map(Json.fromString)),
      "shipping" -> Json.obj(
        "city" -> Json.fromString(city),
        "cost" -> Json.fromDoubleOrNull(cost)
      )
    )

  private val framingBytesGen: Gen[Array[Byte]] =
    Gen.choose(0, 16).flatMap(n => Gen.listOfN(n, Arbitrary.arbitrary[Byte])).map(_.toArray)

  property(
    "encode, decode, and Compiled.decode round-trip generated records across arbitrary framing slices"
  ) {
    val compiled = AvroPayload.compile(schema)
    forAll(orderRecordJsonGen, framingBytesGen, framingBytesGen) { (record, prefix, suffix) =>
      val encoded = AvroPayload.encode(schema, record.noSpaces)
      encoded match {
        case Left(_) => false
        case Right(body) =>
          val framed = prefix ++ body ++ suffix
          val direct = AvroPayload.decode(schema, body)
          val sliced = compiled.decode(framed, prefix.length, body.length)
          direct == sliced &&
          direct.exists { decodedJson =>
            circeParser.parse(decodedJson) == Right(record) &&
            AvroPayload.encode(schema, decodedJson).flatMap(AvroPayload.decode(schema, _)) == Right(
              decodedJson
            )
          }
      }
    }
  }

  property("encode, decode, and Compiled.decode round-trip nested records with arrays and doubles") {
    val compiled = AvroPayload.compile(nestedSchema)
    forAll(nestedRecordJsonGen, framingBytesGen, framingBytesGen) { (record, prefix, suffix) =>
      val encoded = AvroPayload.encode(nestedSchema, record.noSpaces)
      encoded match {
        case Left(_) => false
        case Right(body) =>
          val framed = prefix ++ body ++ suffix
          val direct = AvroPayload.decode(nestedSchema, body)
          val sliced = compiled.decode(framed, prefix.length, body.length)
          direct == sliced &&
          direct.exists(decodedJson => circeParser.parse(decodedJson) == Right(record))
      }
    }
  }

  property("decode and Compiled.decode are total and equivalent across arbitrary byte arrays") {
    val compiled = AvroPayload.compile(schema)
    forAll(Arbitrary.arbitrary[Array[Byte]], framingBytesGen, framingBytesGen) { (body, prefix, suffix) =>
      val framed = prefix ++ body ++ suffix
      AvroPayload.decode(schema, body) == compiled.decode(framed, prefix.length, body.length)
    }
  }

  property("decode and Compiled.decode reject every strict prefix of an encoded record consistently") {
    val compiled = AvroPayload.compile(schema)
    val truncatedCaseGen = for {
      record <- orderRecordJsonGen
      body = AvroPayload.encode(schema, record.noSpaces).fold(why => fail(why), identity)
      cut <- Gen.choose(0, body.length - 1)
      prefix <- framingBytesGen
      suffix <- framingBytesGen
    } yield (body.take(cut), prefix, suffix)

    forAll(truncatedCaseGen) { case (truncated, prefix, suffix) =>
      val framed = prefix ++ truncated ++ suffix
      val direct = AvroPayload.decode(schema, truncated)
      val sliced = compiled.decode(framed, prefix.length, truncated.length)
      direct.isLeft && direct == sliced
    }
  }
}
