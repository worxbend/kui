package kui.serde.confluent

import java.util.concurrent.{Callable, Executors}

import scala.jdk.CollectionConverters.*

import munit.FunSuite

/** Avro binary in, Avro JSON out, and back again. */
final class AvroPayloadSuite extends FunSuite {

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
}
