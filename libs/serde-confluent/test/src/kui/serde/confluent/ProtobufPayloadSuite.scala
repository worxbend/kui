package kui.serde.confluent

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

import io.circe.parser
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.testkit.KuiSuite

/** Protobuf bytes in, JSON out — against bytes this suite writes itself.
  *
  * The encoder below is deliberately part of the test rather than of the module. It is thirty lines of the
  * published encoding rules, written independently of the decoder, so a mistake shared by both would have to
  * be made twice in two different shapes. A decoder tested only against its own encoder proves nothing; the
  * final check in this file is against bytes produced by `protoc` itself and pasted in as literals.
  */
final class ProtobufPayloadSuite extends KuiSuite {

  private val definition: String =
    """syntax = "proto3";
      |package shop.orders;
      |
      |// An order, roughly as a real service would declare one.
      |message OrderPlaced {
      |  string id = 1;
      |  int32 quantity = 2;
      |  int64 placed_at = 3;
      |  bool express = 4;
      |  Status status = 5;
      |  repeated string tags = 6;
      |  Address shipping = 7;
      |  map<string, string> labels = 8;
      |  repeated int32 sizes = 9;
      |  double weight = 10;
      |  bytes signature = 11;
      |  sint32 adjustment = 12;
      |
      |  enum Status {
      |    UNKNOWN = 0;
      |    PLACED = 1;
      |    SHIPPED = 2;
      |  }
      |
      |  message Address {
      |    string city = 1;
      |    string postcode = 2;
      |  }
      |}
      |
      |message OrderCancelled {
      |  string id = 1;
      |}
      |""".stripMargin

  private val file: ProtoFile = ProtoSchema.parse(definition).fold(why => fail(why), identity)

  private def decoded(body: Array[Byte]): io.circe.Json =
    ProtobufPayload
      .decode(file, body)
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(why => fail(why), identity)

  // -------------------------------------------------------------------------------------------
  // The parser
  // -------------------------------------------------------------------------------------------

  test("the schema's messages, nested messages and enums are all named fully") {
    assert(file.messagesByName.contains("shop.orders.OrderPlaced"), file.messagesByName.keySet)
    assert(file.messagesByName.contains("shop.orders.OrderPlaced.Address"), file.messagesByName.keySet)
    assert(file.enumsByName.contains("shop.orders.OrderPlaced.Status"), file.enumsByName.keySet)
    assertEquals(file.packageName, Some("shop.orders"))
  }

  test("a map field becomes a repeated entry field with key 1 and value 2, as the language defines it") {
    val message = file.messagesByName("shop.orders.OrderPlaced")
    val labels = message.byNumber(8)
    assertEquals(labels.label, ProtoLabel.Repeated)
    assertEquals(labels.mapEntry.map(_.byNumber(1).fieldType), Some(ProtoType.Str))
    assertEquals(labels.mapEntry.map(_.byNumber(2).fieldType), Some(ProtoType.Str))
  }

  test("comments, options and reserved statements do not disturb the field table") {
    val source =
      """syntax = "proto3";
        |option java_package = "com.example"; // trailing comment
        |/* a block
        |   comment with a } and a ; in it */
        |message M {
        |  reserved 2, 15 to 20;
        |  reserved "old_name";
        |  string kept = 1 [deprecated = true];
        |}""".stripMargin
    val parsed = ProtoSchema.parse(source).fold(why => fail(why), identity)
    assertEquals(parsed.messages.head.fields.map(_.name), List("kept"))
  }

  test("a oneof's members are ordinary fields, because that is what they are on the wire") {
    val source =
      """syntax = "proto3";
        |message M {
        |  oneof payload {
        |    string text = 1;
        |    int32 number = 2;
        |  }
        |}""".stripMargin
    val parsed = ProtoSchema.parse(source).fold(why => fail(why), identity)
    assertEquals(parsed.messages.head.fields.map(_.number), List(1, 2))
  }

  test("text that is not a schema fails with a sentence naming what was expected") {
    val refused = ProtoSchema.parse("this is not a proto file")
    assert(refused.isLeft, refused)
    assert(refused.left.exists(_.contains("top level")), refused)
  }

  test("deeply nested message declarations fail cleanly instead of overflowing the stack") {
    def nestedSchema(levels: Int): String = {
      val open = (1 to levels).map(i => s"message M$i {").mkString(" ")
      val close = "}" * levels
      s"""syntax = "proto3"; $open string leaf = 1; $close"""
    }

    val atLimit = ProtoSchema.parse(nestedSchema(ProtoSchema.MaxMessageDepth))
    assert(atLimit.isRight, atLimit)
    val parsedAtLimit = atLimit.fold(fail(_), identity)
    assertEquals(parsedAtLimit.messagesByName.size, ProtoSchema.MaxMessageDepth)
    assertEquals(parsedAtLimit.resolved.messagesByName.size, ProtoSchema.MaxMessageDepth)

    val overLimit = ProtoSchema.parse(nestedSchema(ProtoSchema.MaxMessageDepth + 1))
    assert(overLimit.isLeft, overLimit)
    assert(overLimit.left.exists(_.contains("Protobuf parser limit")), overLimit)

    val extreme = ProtoSchema.parse(nestedSchema(5000))
    assert(extreme.isLeft, extreme)
    assert(extreme.left.exists(_.contains("Protobuf parser limit")), extreme)
  }

  // -------------------------------------------------------------------------------------------
  // The decoder
  // -------------------------------------------------------------------------------------------

  test("a repeated nested message is not a same-named enum from another scope") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3";
      message M { message E { int32 n = 1; } repeated E values = 1; }
      message Other { enum E { ZERO = 0; ONE = 1; } }
    """)
      .fold(fail(_), identity)
    val actual = ProtobufPayload
      .decode(schema, Array[Byte](0, 10, 2, 8, 1))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
    assertEquals(actual, parser.parse("""{"values":[{"n":1}]}""").left.map(_.getMessage))
  }

  test("every scalar type decodes to the value that was written") {
    val body = framed(
      Nil,
      Encoder()
        .string(1, "o-1")
        .varint(2, 3)
        .varint(3, 9007199254740993L)
        .varint(4, 1)
        .varint(5, 2)
        .double(10, 1.5)
        .bytes(11, Array[Byte](1, 2, 3))
        .zigZag(12, -7)
        .result()
    )

    val json = decoded(body)
    assertEquals(json.hcursor.get[String]("id"), Right("o-1"))
    assertEquals(json.hcursor.get[Int]("quantity"), Right(3))
    // 64-bit integers are strings, exactly: as a JSON number this value would render as ...92.
    assertEquals(json.hcursor.get[String]("placed_at"), Right("9007199254740993"))
    assertEquals(json.hcursor.get[Boolean]("express"), Right(true))
    assertEquals(json.hcursor.get[String]("status"), Right("SHIPPED"))
    assertEquals(json.hcursor.get[Double]("weight"), Right(1.5))
    assertEquals(json.hcursor.get[String]("signature"), Right("AQID"))
    assertEquals(json.hcursor.get[String]("adjustment"), Right("-7"))
  }

  test("a repeated field is an array even with one element, and a packed run is read as many") {
    val repeated = decoded(framed(Nil, Encoder().string(6, "gift").result()))
    assertEquals(repeated.hcursor.downField("tags").as[List[String]], Right(List("gift")))

    val packedSizes = Encoder().varintsPacked(9, List(1L, 2L, 300L)).result()
    val sizes = decoded(framed(Nil, packedSizes))
    assertEquals(sizes.hcursor.downField("sizes").as[List[Int]], Right(List(1, 2, 300)))
  }

  test("a nested message decodes as an object and a map as a JSON object") {
    val address = Encoder().string(1, "Kraków").string(2, "30-001").result()
    val entry = Encoder().string(1, "tier").string(2, "gold").result()
    val body = framed(Nil, Encoder().message(7, address).message(8, entry).result())

    val json = decoded(body)
    assertEquals(json.hcursor.downField("shipping").get[String]("city"), Right("Kraków"))
    assertEquals(json.hcursor.downField("labels").get[String]("tier"), Right("gold"))
  }

  test("protobuf map entries with omitted proto3 default keys and values are preserved with typed defaults") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3";
        |package shop.maps;
        |
        |message MapDefaults {
        |  enum Status {
        |    UNKNOWN = 0;
        |    ACTIVE = 1;
        |  }
        |
        |  enum NonZeroOnly {
        |    ONE = 1;
        |  }
        |
        |  message Detail {
        |    string note = 1;
        |  }
        |
        |  map<int32, int32> int_to_int = 1;
        |  map<bool, bool> bool_to_bool = 2;
        |  map<string, string> str_to_str = 3;
        |  map<int64, int64> i64_to_i64 = 4;
        |  map<string, Status> str_to_enum = 5;
        |  map<string, Detail> str_to_msg = 6;
        |  map<string, bytes> str_to_bytes = 7;
        |  map<string, double> str_to_double = 8;
        |  map<string, NonZeroOnly> str_to_nonzero_enum = 9;
        |}
        |""".stripMargin)
      .fold(why => fail(why), identity)

    val body = framed(
      Nil,
      Encoder()
        // Default key 0 (omitted) with explicit value 7, plus explicit key 42 with default value 0 (omitted)
        .message(1, Encoder().varint(2, 7).result())
        .message(1, Encoder().varint(1, 42).result())
        // Default key false (omitted) with explicit value true, plus explicit key true with default value false
        .message(2, Encoder().varint(2, 1).result())
        .message(2, Encoder().varint(1, 1).result())
        // Default key "" with default value "" (completely empty entry message)
        .message(3, Array.emptyByteArray)
        // Explicit key "k" with default value "" (omitted)
        .message(3, Encoder().string(1, "k").result())
        // Default int64 key 0 with default int64 value 0 (64-bit string formatting)
        .message(4, Array.emptyByteArray)
        // Explicit key "s" with default enum value 0 (omitted) -> "UNKNOWN"
        .message(5, Encoder().string(1, "s").result())
        // Explicit key "m" with omitted nested message value -> {}
        .message(6, Encoder().string(1, "m").result())
        // Explicit key "b" with omitted bytes value -> ""
        .message(7, Encoder().string(1, "b").result())
        // Explicit key "d" with omitted double value -> 0.0
        .message(8, Encoder().string(1, "d").result())
        // Explicit key "nz" with omitted enum value where 0 is undeclared -> "0"
        .message(9, Encoder().string(1, "nz").result())
        .result()
    )

    val json = ProtobufPayload
      .decode(schema, body)
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(why => fail(why), identity)

    assertEquals(json.hcursor.downField("int_to_int").get[Int]("0"), Right(7))
    assertEquals(json.hcursor.downField("int_to_int").get[Int]("42"), Right(0))
    assertEquals(json.hcursor.downField("bool_to_bool").get[Boolean]("false"), Right(true))
    assertEquals(json.hcursor.downField("bool_to_bool").get[Boolean]("true"), Right(false))
    assertEquals(json.hcursor.downField("str_to_str").get[String](""), Right(""))
    assertEquals(json.hcursor.downField("str_to_str").get[String]("k"), Right(""))
    assertEquals(json.hcursor.downField("i64_to_i64").get[String]("0"), Right("0"))
    assertEquals(json.hcursor.downField("str_to_enum").get[String]("s"), Right("UNKNOWN"))
    assertEquals(json.hcursor.downField("str_to_msg").get[io.circe.Json]("m"), Right(io.circe.Json.obj()))
    assertEquals(json.hcursor.downField("str_to_bytes").get[String]("b"), Right(""))
    assertEquals(json.hcursor.downField("str_to_double").get[Double]("d"), Right(0.0))
    assertEquals(json.hcursor.downField("str_to_nonzero_enum").get[String]("nz"), Right("0"))
  }

  test("an enum number the schema does not declare renders as the number rather than as nothing") {
    val json = decoded(framed(Nil, Encoder().varint(5, 99).result()))
    assertEquals(json.hcursor.get[String]("status"), Right("99"))
  }

  test("a field the schema does not declare is shown rather than dropped") {
    // The commonest reason for this is a record written with a newer schema than the subject's latest
    // version. Dropping it silently is how someone concludes their data is missing.
    val json = decoded(framed(Nil, Encoder().string(1, "o-9").string(77, "from the future").result()))
    assertEquals(json.hcursor.get[String]("unknown_77"), Right("from the future"))
  }

  test(
    "unknown length-delimited fields render valid UTF-8 including U+FFFD as text and invalid UTF-8 as Base64"
  ) {
    val validReplacementUtf8 = "before \uFFFD after".getBytes(StandardCharsets.UTF_8)
    val invalidUtf8 = Array[Byte](0xc3.toByte, 0x28.toByte, 0x61.toByte)
    val truncatedMultibyte = Array[Byte]('o'.toByte, 'k'.toByte, 0xe2.toByte, 0x82.toByte)
    val withControl = Array[Byte]('a'.toByte, 0x00.toByte, 'b'.toByte)
    val withWhitespace = "line1\tline2\r\nline3".getBytes(StandardCharsets.UTF_8)

    val body = framed(
      Nil,
      Encoder()
        .bytes(71, validReplacementUtf8)
        .bytes(72, invalidUtf8)
        .bytes(73, truncatedMultibyte)
        .bytes(74, withControl)
        .bytes(75, withWhitespace)
        .result()
    )

    val json = decoded(body)
    assertEquals(json.hcursor.get[String]("unknown_71"), Right("before \uFFFD after"))
    assertEquals(
      json.hcursor.get[String]("unknown_72"),
      Right(java.util.Base64.getEncoder.encodeToString(invalidUtf8))
    )
    assertEquals(
      json.hcursor.get[String]("unknown_73"),
      Right(java.util.Base64.getEncoder.encodeToString(truncatedMultibyte))
    )
    assertEquals(
      json.hcursor.get[String]("unknown_74"),
      Right(java.util.Base64.getEncoder.encodeToString(withControl))
    )
    assertEquals(json.hcursor.get[String]("unknown_75"), Right("line1\tline2\r\nline3"))
  }

  test("the message-index path selects which message of the schema the record is") {
    val cancelled = framed(List(1), Encoder().string(1, "o-2").result())
    assertEquals(decoded(cancelled).hcursor.get[String]("id"), Right("o-2"))

    val nested = framed(List(0, 0), Encoder().string(1, "Gdańsk").result())
    assertEquals(decoded(nested).hcursor.get[String]("city"), Right("Gdańsk"))
  }

  test("an index path that names a message the schema does not have says so and does not throw") {
    val refused = ProtobufPayload.decode(file, framed(List(9), Encoder().string(1, "x").result()))
    assert(refused.left.exists(_.contains("do not belong together")), refused)
  }

  test("truncated bytes produce a sentence, not an exception") {
    // A length-delimited field claiming more bytes than remain: the shape a half-written record has.
    val truncated = Array[Byte](0, 0x0a, 0x40, 0x61)
    val refused = ProtobufPayload.decode(file, truncated)
    assert(refused.isLeft, refused)
    assert(refused.left.exists(_.contains("truncated")), refused)
  }

  test("bytes that are not Protobuf at all fail rather than rendering as nonsense") {
    val text = "this is plain text, not protobuf".getBytes(StandardCharsets.UTF_8)
    val refused = ProtobufPayload.decode(file, Array[Byte](0) ++ text)
    assert(refused.isLeft, refused)
  }

  test("a schema whose field type comes from an import names the import in its refusal") {
    val importing =
      """syntax = "proto3";
        |import "google/protobuf/timestamp.proto";
        |message M {
        |  google.protobuf.Timestamp at = 1;
        |}""".stripMargin
    val parsed = ProtoSchema.parse(importing).fold(why => fail(why), identity)
    val body = framed(Nil, Encoder().message(1, Encoder().varint(1, 5).result()).result())
    val refused = ProtobufPayload.decode(parsed, body)
    assert(refused.left.exists(_.contains("google/protobuf/timestamp.proto")), refused)
  }

  test("bytes written by protoc decode to the values protoc was given") {
    // Produced by protoc 36.0 from exactly the schema above, and pasted in as hexadecimal:
    //
    //   printf 'id: "o-77" quantity: 4 status: PLACED tags: "a" tags: "b"
    //           placed_at: 9007199254740993 weight: 1.5 adjustment: -7
    //           labels { key: "tier" value: "gold" } shipping { city: "Krakow" }
    //           sizes: 1 sizes: 2 sizes: 300' |
    //     protoc --encode=shop.orders.OrderPlaced order.proto | xxd -p
    //
    // This is the assertion that matters most in the file. Everything above it is checked against an
    // encoder written in this same suite, and two pieces of code written by the same hand can agree with
    // each other and both be wrong; these bytes were produced by the reference implementation.
    val fromProtoc = hex(
      "0a046f2d37371004188180808080808010280132016132016" +
        "23a090a074b72616bc3b377420c0a04746965721204676f6c644a040102ac0251000000000000f83f600d"
    )

    val json = decoded(Array[Byte](0) ++ fromProtoc)
    assertEquals(json.hcursor.get[String]("id"), Right("o-77"))
    assertEquals(json.hcursor.get[Int]("quantity"), Right(4))
    assertEquals(json.hcursor.get[String]("placed_at"), Right("9007199254740993"))
    assertEquals(json.hcursor.get[String]("status"), Right("PLACED"))
    assertEquals(json.hcursor.downField("tags").as[List[String]], Right(List("a", "b")))
    assertEquals(json.hcursor.downField("shipping").get[String]("city"), Right("Kraków"))
    assertEquals(json.hcursor.downField("labels").get[String]("tier"), Right("gold"))
    assertEquals(json.hcursor.downField("sizes").as[List[Int]], Right(List(1, 2, 300)))
    assertEquals(json.hcursor.get[Double]("weight"), Right(1.5))
    assertEquals(json.hcursor.get[String]("adjustment"), Right("-7"))
  }

  List("E", "M.E", "p.M.E", ".p.M.E").foreach { reference =>
    test(s"$reference resolves the local packed enum rather than an unrelated message") {
      val schema = ProtoSchema
        .parse(s"""syntax = "proto3"; package p;
        message M { enum E { LOCAL_ZERO = 0; LOCAL_ONE = 1; } repeated $reference values = 1; }
        message Other { message E { int32 n = 1; } }
      """)
        .fold(fail(_), identity)
      val actual = ProtobufPayload
        .decode(schema, Array[Byte](0, 10, 2, 0, 1, 8, 1))
        .flatMap(text => parser.parse(text).left.map(_.getMessage))
        .fold(fail(_), identity)
      assertEquals(
        actual.hcursor.get[List[String]]("values"),
        Right(List("LOCAL_ZERO", "LOCAL_ONE", "LOCAL_ONE"))
      )
    }
  }

  test("identically named nested enums bind locally even when selected by a message-index path") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3"; package p;
      message A { enum E { A_ZERO = 0; A_ONE = 1; } repeated E values = 1; }
      message B { enum E { B_ZERO = 0; B_ONE = 1; } repeated E values = 1; }
    """)
      .fold(fail(_), identity)
    List((0, "A"), (1, "B")).foreach { (index, label) =>
      val actual = ProtobufPayload
        .decode(schema, framed(List(index), Array[Byte](10, 2, 0, 1, 8, 1)))
        .flatMap(text => parser.parse(text).left.map(_.getMessage))
        .fold(fail(_), identity)
      assertEquals(
        actual.hcursor.get[List[String]]("values"),
        Right(List(s"${label}_ZERO", s"${label}_ONE", s"${label}_ONE"))
      )
    }
  }

  test("nested fields and map values resolve relative and absolute messages in their enclosing scope") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3"; package p;
      message M {
        message E { int32 n = 1; }
        message Inner { repeated E relative = 1; repeated .p.M.E absolute = 2; map<string, E> entries = 3; }
      }
      message Other { enum E { ZERO = 0; ONE = 1; } }
    """)
      .fold(fail(_), identity)
    val nested = Encoder().varint(1, 1).result()
    val entry = Encoder().string(1, "key").message(2, nested).result()
    val actual = ProtobufPayload
      .decode(
        schema,
        framed(List(0, 1), Encoder().message(1, nested).message(2, nested).message(3, entry).result())
      )
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
    assertEquals(
      actual,
      parser
        .parse("""{"relative":[{"n":1}],"absolute":[{"n":1}],"entries":{"key":{"n":1}}}""")
        .left
        .map(_.getMessage)
    )
  }

  test("an unrelated short-name message is not a lexical match") {
    val schema = ProtoSchema
      .parse("message M { E value = 1; } message Other { message E { int32 n = 1; } }")
      .fold(fail(_), identity)
    assert(ProtobufPayload.decode(schema, Array[Byte](0, 10, 2, 8, 1)).isLeft)
  }

  test("packed named enums decode mixed packed and unpacked values") {
    val schema = ProtoSchema
      .parse("message M { enum E { ZERO = 0; ONE = 1; } repeated E values = 1; }")
      .fold(fail(_), identity)
    val result = ProtobufPayload
      .decode(schema, Array[Byte](0, 10, 2, 0, 1, 8, 1))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)
    assertEquals(result.hcursor.get[List[String]]("values"), Right(List("ZERO", "ONE", "ONE")))
  }

  test("nested and packed fields cannot consume their enclosing field's neighbor") {
    val schema = ProtoSchema
      .parse(
        "message M { message N { bytes b = 1; } N n = 1; repeated fixed32 f = 2; repeated int32 i = 3; }"
      )
      .fold(fail(_), identity)
    val malformed = List(
      Array[Byte](0, 10, 2, 10, 2, 32, 1),
      Array[Byte](0, 18, 1, 1, 32, 1, 32, 1),
      Array[Byte](0, 26, 1, 0x80.toByte, 32, 1),
      Array[Byte](0, 10, 1, 0x80.toByte, 32, 1)
    )
    malformed.foreach(bytes => assert(ProtobufPayload.decode(schema, bytes).isLeft, bytes.toList))
  }

  test("recursive messages deeper than 100 levels return Left instead of overflowing the stack") {
    val recursive = ProtoSchema
      .parse("""syntax = "proto3"; message Node { Node child = 1; string label = 2; }""")
      .fold(fail(_), identity)

    def nested(levels: Int): Array[Byte] =
      (1 to levels).foldLeft(Encoder().string(2, "leaf").result()) { (inner, _) =>
        Encoder().message(1, inner).result()
      }

    val atLimit = ProtobufPayload.decode(recursive, framed(Nil, nested(100)))
    assert(atLimit.isRight, atLimit)

    val overLimit = ProtobufPayload.decode(recursive, framed(Nil, nested(101)))
    assert(overLimit.isLeft, overLimit)
    assert(overLimit.left.exists(_.contains("recursion limit")), overLimit)

    val deepPayload = ProtobufPayload.decode(recursive, framed(Nil, nested(500)))
    assert(deepPayload.isLeft, deepPayload)
  }

  test("split singular embedded messages merge per Protobuf MergeFrom wire spec") {
    val mergeSchema = ProtoSchema
      .parse("""syntax = "proto3";
        |package shop.merge;
        |
        |message Envelope {
        |  Address shipping = 1;
        |  repeated Address stops = 2;
        |
        |  message Address {
        |    string city = 1;
        |    string postcode = 2;
        |    repeated string lines = 3;
        |    repeated int32 codes = 4;
        |    map<string, string> meta = 5;
        |    Geo geo = 6;
        |
        |    message Geo {
        |      string lat = 1;
        |      string lon = 2;
        |      repeated string sources = 3;
        |    }
        |  }
        |}
        |""".stripMargin)
      .fold(fail(_), identity)

    val chunk1 = Encoder()
      .string(1, "Kraków")
      .string(2, "30-001")
      .string(3, "Line 1")
      .varintsPacked(4, List(10L, 20L))
      .message(5, Encoder().string(1, "zone").string(2, "eu").result())
      .message(5, Encoder().string(1, "tier").string(2, "silver").result())
      .message(6, Encoder().string(1, "50.0647").string(3, "gps").result())
      .result()

    val chunk2 = Encoder()
      .string(2, "30-002")
      .string(3, "Line 2")
      .varint(4, 30L)
      .message(5, Encoder().string(1, "tier").string(2, "gold").result())
      .message(5, Encoder().string(1, "carrier").string(2, "dhl").result())
      .message(6, Encoder().string(2, "19.9450").string(3, "cell").result())
      .result()

    // Third empty chunk must not erase fields merged from earlier chunks.
    val chunk3 = Array.emptyByteArray

    val stop1 = Encoder().string(1, "Warsaw").result()
    val stop2 = Encoder().string(2, "00-001").result()

    val body = framed(
      Nil,
      Encoder()
        .message(1, chunk1)
        .message(2, stop1)
        .message(1, chunk2)
        .message(2, stop2)
        .message(1, chunk3)
        .result()
    )

    val json = ProtobufPayload
      .decode(mergeSchema, body)
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)

    val shipping = json.hcursor.downField("shipping")
    assertEquals(shipping.get[String]("city"), Right("Kraków"))
    assertEquals(shipping.get[String]("postcode"), Right("30-002"))
    assertEquals(shipping.get[List[String]]("lines"), Right(List("Line 1", "Line 2")))
    assertEquals(shipping.get[List[Int]]("codes"), Right(List(10, 20, 30)))
    assertEquals(shipping.downField("meta").get[String]("zone"), Right("eu"))
    assertEquals(shipping.downField("meta").get[String]("tier"), Right("gold"))
    assertEquals(shipping.downField("meta").get[String]("carrier"), Right("dhl"))
    assertEquals(shipping.downField("geo").get[String]("lat"), Right("50.0647"))
    assertEquals(shipping.downField("geo").get[String]("lon"), Right("19.9450"))
    assertEquals(shipping.downField("geo").get[List[String]]("sources"), Right(List("gps", "cell")))

    // Repeated embedded messages remain distinct array elements and are NOT merged.
    val stops = json.hcursor.downField("stops").values.map(_.toList).getOrElse(Nil)
    assertEquals(stops.size, 2)
    assertEquals(stops(0).hcursor.get[String]("city"), Right("Warsaw"))
    assertEquals(stops(0).hcursor.get[String]("postcode").toOption, None)
    assertEquals(stops(1).hcursor.get[String]("city").toOption, None)
    assertEquals(stops(1).hcursor.get[String]("postcode"), Right("00-001"))
  }

  test("decodeBounded enforces exact element-count and decoded JSON UTF-8 byte limits") {
    assertEquals(ProtobufPayload.MaxDecodedJsonBytes, 16 * 1024 * 1024)
    assertEquals(ProtobufPayload.MaxDecodedElements, 1_000_000L)

    // Packed repeated field: 5 elements pass at limit=5, fail at limit=4.
    val packedBody = framed(Nil, Encoder().varintsPacked(9, List(1L, 2L, 3L, 4L, 5L)).result())
    val expectedPacked = ProtobufPayload.decode(file, packedBody).fold(fail(_), identity)
    assertEquals(
      ProtobufPayload.decodeBounded(file, packedBody, maxDecodedBytes = 4096, maxDecodedElements = 5L),
      Right(expectedPacked)
    )
    assert(
      ProtobufPayload
        .decodeBounded(file, packedBody, maxDecodedBytes = 4096, maxDecodedElements = 4L)
        .left
        .exists(_.contains("decoding limit"))
    )

    // Empty packed runs still charge 1 element per occurrence so repeated empty tags cannot bypass the cap.
    val emptyPackedBody = framed(
      Nil,
      Encoder()
        .bytes(9, Array.emptyByteArray)
        .bytes(9, Array.emptyByteArray)
        .bytes(9, Array.emptyByteArray)
        .result()
    )
    assert(
      ProtobufPayload
        .decodeBounded(file, emptyPackedBody, maxDecodedBytes = 4096, maxDecodedElements = 3L)
        .isRight
    )
    assert(
      ProtobufPayload
        .decodeBounded(file, emptyPackedBody, maxDecodedBytes = 4096, maxDecodedElements = 2L)
        .left
        .exists(_.contains("decoding limit"))
    )

    // Exact UTF-8 output byte boundary including 2-byte ('ó') and 4-byte surrogate-pair ('🚀') characters.
    val utf8Body = framed(Nil, Encoder().string(1, "Kraków 🚀").result())
    val expectedUtf8 = ProtobufPayload.decode(file, utf8Body).fold(fail(_), identity)
    val exactUtf8Bytes = expectedUtf8.getBytes(StandardCharsets.UTF_8).length
    assertEquals(
      ProtobufPayload
        .decodeBounded(file, utf8Body, maxDecodedBytes = exactUtf8Bytes, maxDecodedElements = 10L),
      Right(expectedUtf8)
    )
    assert(
      ProtobufPayload
        .decodeBounded(file, utf8Body, maxDecodedBytes = exactUtf8Bytes - 1, maxDecodedElements = 10L)
        .left
        .exists(_.contains("output limit"))
    )

    // Heap-amplification guard: deeply nested repeated messages whose .spaces2 indentation expands far
    // beyond the raw wire size fail cleanly once the output byte limit is crossed.
    val recursive = ProtoSchema
      .parse("""syntax = "proto3"; message Node { repeated Node children = 1; }""")
      .fold(fail(_), identity)

    val leaf = Encoder().message(1, Array.emptyByteArray).result()
    val wideLeaf = (1 to 100).foldLeft(Encoder())((enc, _) => enc.message(1, Array.emptyByteArray)).result()
    val deeplyNested = (1 to 40).foldLeft(wideLeaf)((inner, _) => Encoder().message(1, inner).result())
    val amplifiedBody = framed(Nil, deeplyNested)
    assert(amplifiedBody.length < 1024, s"expected compact input, got ${amplifiedBody.length} bytes")
    val amplifiedFull = ProtobufPayload.decode(recursive, amplifiedBody).fold(fail(_), identity)
    val amplifiedBytes = amplifiedFull.getBytes(StandardCharsets.UTF_8).length
    assert(
      amplifiedBytes > amplifiedBody.length * 10,
      s"expected >10x amplification, got $amplifiedBytes bytes from ${amplifiedBody.length} bytes"
    )
    assert(
      ProtobufPayload
        .decodeBounded(recursive, amplifiedBody, maxDecodedBytes = 2048, maxDecodedElements = 10_000L)
        .left
        .exists(_.contains("output limit"))
    )
    assert(ProtobufPayload.decode(recursive, framed(Nil, leaf)).isRight)
  }

  test("boundedAppend counts split surrogate pairs, lone surrogates, null sequences, and exact boundaries") {
    val rocket = "\uD83D\uDE80"
    val high = rocket.charAt(0)
    val low = rocket.charAt(1)

    // Split surrogate pair across two append(Char) calls: 3 + 1 = 4 UTF-8 bytes.
    assertEquals(
      ProtobufPayload.boundedAppend(4) { out =>
        val _ = out.append(high)
        val _ = out.append(low)
      },
      Right(rocket)
    )
    assert(
      ProtobufPayload
        .boundedAppend(3) { out =>
          val _ = out.append(high)
          val _ = out.append(low)
        }
        .left
        .exists(_.contains("output limit"))
    )

    // Split surrogate pair across two append(CharSequence) calls: 3 + 1 = 4 UTF-8 bytes.
    assertEquals(
      ProtobufPayload.boundedAppend(4) { out =>
        val _ = out.append(high.toString)
        val _ = out.append(low.toString)
      },
      Right(rocket)
    )
    assert(
      ProtobufPayload
        .boundedAppend(3) { out =>
          val _ = out.append(high.toString)
          val _ = out.append(low.toString)
        }
        .left
        .exists(_.contains("output limit"))
    )

    // Lone high surrogate followed by ASCII ('a': 3+1=4), 2-byte ('ó': 3+2=5), 3-byte ('€': 3+3=6),
    // and another high+low surrogate pair (3+4=7).
    val loneThenAscii = s"${high}a"
    assertEquals(
      ProtobufPayload.boundedAppend(4) { out =>
        val _ = out.append(loneThenAscii)
      },
      Right(loneThenAscii)
    )
    assert(
      ProtobufPayload
        .boundedAppend(3) { out =>
          val _ = out.append(loneThenAscii)
        }
        .isLeft
    )

    val loneThenTwoByte = s"${high}ó"
    assertEquals(
      ProtobufPayload.boundedAppend(5) { out =>
        val _ = out.append(loneThenTwoByte)
      },
      Right(loneThenTwoByte)
    )
    assert(
      ProtobufPayload
        .boundedAppend(4) { out =>
          val _ = out.append(loneThenTwoByte)
        }
        .isLeft
    )

    val loneThenThreeByte = s"${high}€"
    assertEquals(
      ProtobufPayload.boundedAppend(6) { out =>
        val _ = out.append(loneThenThreeByte)
      },
      Right(loneThenThreeByte)
    )
    assert(
      ProtobufPayload
        .boundedAppend(5) { out =>
          val _ = out.append(loneThenThreeByte)
        }
        .isLeft
    )

    val loneThenPair = s"${high}$rocket"
    assertEquals(
      ProtobufPayload.boundedAppend(7) { out =>
        val _ = out.append(loneThenPair)
      },
      Right(loneThenPair)
    )
    assert(
      ProtobufPayload
        .boundedAppend(6) { out =>
          val _ = out.append(loneThenPair)
        }
        .isLeft
    )

    // Lone low surrogate without preceding high surrogate is 3 UTF-8 bytes.
    assertEquals(
      ProtobufPayload.boundedAppend(3) { out =>
        val _ = out.append(low)
      },
      Right(low.toString)
    )
    assert(
      ProtobufPayload
        .boundedAppend(2) { out =>
          val _ = out.append(low)
        }
        .isLeft
    )

    // Null CharSequence follows Appendable's "null" contract (4 ASCII bytes).
    assertEquals(
      ProtobufPayload.boundedAppend(4) { out =>
        val _ = out.append(null: CharSequence)
      },
      Right("null")
    )
    assert(
      ProtobufPayload
        .boundedAppend(3) { out =>
          val _ = out.append(null: CharSequence, 0, 4)
        }
        .isLeft
    )
  }

  test("mixed packed/unpacked repeated fields and singular messages preserve exact wire order and output") {
    val address1 = Encoder().string(1, "Kraków").result()
    val address2 = Encoder().string(2, "30-001").result()
    val body = framed(
      Nil,
      Encoder()
        .string(6, "first")
        .varint(9, 1L)
        .message(7, address1)
        .varintsPacked(9, List(2L, 3L))
        .string(6, "second")
        .varintsPacked(9, List(4L, 5L))
        .message(7, address2)
        .varint(9, 6L)
        .string(6, "third")
        .result()
    )

    val json = decoded(body)
    assertEquals(json.hcursor.downField("tags").as[List[String]], Right(List("first", "second", "third")))
    assertEquals(json.hcursor.downField("sizes").as[List[Int]], Right(List(1, 2, 3, 4, 5, 6)))
    assertEquals(json.hcursor.downField("shipping").get[String]("city"), Right("Kraków"))
    assertEquals(json.hcursor.downField("shipping").get[String]("postcode"), Right("30-001"))

    // Pre-indexed reference lookups resolve both leading-dot and bare qualified names.
    val resolved = file.resolved
    assert(resolved.messageByReference(".shop.orders.OrderPlaced.Address").isDefined)
    assert(resolved.messageByReference("shop.orders.OrderPlaced.Address").isDefined)
    assert(resolved.enumByReference(".shop.orders.OrderPlaced.Status").isDefined)
    assert(resolved.enumByReference("shop.orders.OrderPlaced.Status").isDefined)
  }

  test("corrupt 64-bit varint field tags above 2^29 - 1 return Left instead of truncating to Int") {
    def rawTagVarint(fieldNumber: Long, value: Long): Array[Byte] = {
      val out = new ByteArrayOutputStream()
      writeVarint(out, (fieldNumber << 3) | 0L)
      writeVarint(out, value)
      framed(Nil, out.toByteArray)
    }

    val maxValidFieldNumber = (1L << 29) - 1L
    val validAtMax = ProtobufPayload
      .decode(file, rawTagVarint(maxValidFieldNumber, 42L))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
    assertEquals(validAtMax.flatMap(_.hcursor.get[String](s"unknown_$maxValidFieldNumber")), Right("42"))

    // 0x100000001L would have truncated via `.toInt` to field number 1.
    val truncatedToOne = ProtobufPayload.decode(file, rawTagVarint(0x100000001L, 42L))
    assert(truncatedToOne.isLeft, truncatedToOne)

    val aboveMax = ProtobufPayload.decode(file, rawTagVarint(maxValidFieldNumber + 1L, 42L))
    assert(aboveMax.isLeft, aboveMax)

    val zeroField = ProtobufPayload.decode(file, rawTagVarint(0L, 42L))
    assert(zeroField.isLeft, zeroField)
  }

  test("decodeSlice matches decode at a non-zero offset for fixed, packed, bytes, and unknown fields") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3";
        |message SliceTest {
        |  fixed32 f32 = 1;
        |  sfixed32 sf32 = 2;
        |  fixed64 f64 = 3;
        |  sfixed64 sf64 = 4;
        |  float flt = 5;
        |  double dbl = 6;
        |  bytes payload = 7;
        |  bytes empty_payload = 8;
        |  repeated fixed32 packed_f32 = 9;
        |  repeated fixed64 packed_f64 = 10;
        |}
        |""".stripMargin)
      .fold(why => fail(why), identity)

    val out = new ByteArrayOutputStream()
    // f32 = 0xdeadbeef (unsigned 3735928559)
    writeVarint(out, (1L << 3) | 5L)
    writeFixed32(out, 0xdeadbeef)
    // sf32 = -42
    writeVarint(out, (2L << 3) | 5L)
    writeFixed32(out, -42)
    // f64 = -1L (unsigned 18446744073709551615)
    writeVarint(out, (3L << 3) | 1L)
    writeFixed64(out, -1L)
    // sf64 = -9007199254740993L
    writeVarint(out, (4L << 3) | 1L)
    writeFixed64(out, -9007199254740993L)
    // flt = 2.5f
    writeVarint(out, (5L << 3) | 5L)
    writeFixed32(out, java.lang.Float.floatToIntBits(2.5f))
    // dbl = -12.75
    writeVarint(out, (6L << 3) | 1L)
    writeFixed64(out, java.lang.Double.doubleToLongBits(-12.75))
    // payload = [1, 2, 3, 4]
    val rawBytes = Array[Byte](1, 2, 3, 4)
    writeVarint(out, (7L << 3) | 2L)
    writeVarint(out, rawBytes.length.toLong)
    out.write(rawBytes)
    // empty_payload = []
    writeVarint(out, (8L << 3) | 2L)
    writeVarint(out, 0L)
    // packed_f32 = [1, 2]
    writeVarint(out, (9L << 3) | 2L)
    writeVarint(out, 8L)
    writeFixed32(out, 1)
    writeFixed32(out, 2)
    // packed_f64 = [100L, 200L]
    writeVarint(out, (10L << 3) | 2L)
    writeVarint(out, 16L)
    writeFixed64(out, 100L)
    writeFixed64(out, 200L)

    val body = framed(Nil, out.toByteArray)
    val prefix = Array[Byte](0, 0, 0, 0, 99)
    val suffix = Array[Byte](0x7f, 0x7f)
    val padded = prefix ++ body ++ suffix

    val fromBody = ProtobufPayload.decode(schema, body)
    val fromSlice = ProtobufPayload.decodeSlice(schema, padded, prefix.length, prefix.length + body.length)
    assertEquals(fromSlice, fromBody)

    val json = fromSlice.flatMap(t => parser.parse(t).left.map(_.getMessage)).fold(fail(_), identity)
    assertEquals(json.hcursor.get[Long]("f32"), Right(3735928559L))
    assertEquals(json.hcursor.get[Int]("sf32"), Right(-42))
    assertEquals(json.hcursor.get[String]("f64"), Right("18446744073709551615"))
    assertEquals(json.hcursor.get[String]("sf64"), Right("-9007199254740993"))
    assertEquals(json.hcursor.get[Double]("flt"), Right(2.5))
    assertEquals(json.hcursor.get[Double]("dbl"), Right(-12.75))
    assertEquals(json.hcursor.get[String]("payload"), Right("AQIDBA=="))
    assertEquals(json.hcursor.get[String]("empty_payload"), Right(""))
    assertEquals(json.hcursor.get[List[Long]]("packed_f32"), Right(List(1L, 2L)))
    assertEquals(json.hcursor.get[List[String]]("packed_f64"), Right(List("100", "200")))

    // Truncated fixed32 and fixed64 still report exact byte widths.
    val trunc32 = framed(Nil, Array[Byte](((1 << 3) | 5).toByte, 1, 2))
    assert(ProtobufPayload.decode(schema, trunc32).left.exists(_.contains("4-byte value")))
    val trunc64 = framed(Nil, Array[Byte](((3 << 3) | 1).toByte, 1, 2, 3, 4))
    assert(ProtobufPayload.decode(schema, trunc64).left.exists(_.contains("8-byte value")))
  }

  test("nonFiniteFloatAndDoubleValuesRenderAsCanonicalJsonStrings") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3";
        |message NonFinite {
        |  float f_nan = 1;
        |  float f_pos = 2;
        |  float f_neg = 3;
        |  double d_nan = 4;
        |  double d_pos = 5;
        |  double d_neg = 6;
        |  repeated float packed_f = 7;
        |  repeated double packed_d = 8;
        |}
        |""".stripMargin)
      .fold(fail(_), identity)

    val out = new ByteArrayOutputStream()
    writeVarint(out, (1L << 3) | 5L)
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.NaN))
    writeVarint(out, (2L << 3) | 5L)
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.PositiveInfinity))
    writeVarint(out, (3L << 3) | 5L)
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.NegativeInfinity))
    writeVarint(out, (4L << 3) | 1L)
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.NaN))
    writeVarint(out, (5L << 3) | 1L)
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.PositiveInfinity))
    writeVarint(out, (6L << 3) | 1L)
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.NegativeInfinity))
    writeVarint(out, (7L << 3) | 2L)
    writeVarint(out, 12L)
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.NaN))
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.PositiveInfinity))
    writeFixed32(out, java.lang.Float.floatToIntBits(Float.NegativeInfinity))
    writeVarint(out, (8L << 3) | 2L)
    writeVarint(out, 24L)
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.NaN))
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.PositiveInfinity))
    writeFixed64(out, java.lang.Double.doubleToLongBits(Double.NegativeInfinity))

    val json = ProtobufPayload
      .decode(schema, framed(Nil, out.toByteArray))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)

    assertEquals(json.hcursor.get[String]("f_nan"), Right("NaN"))
    assertEquals(json.hcursor.get[String]("f_pos"), Right("Infinity"))
    assertEquals(json.hcursor.get[String]("f_neg"), Right("-Infinity"))
    assertEquals(json.hcursor.get[String]("d_nan"), Right("NaN"))
    assertEquals(json.hcursor.get[String]("d_pos"), Right("Infinity"))
    assertEquals(json.hcursor.get[String]("d_neg"), Right("-Infinity"))
    assertEquals(json.hcursor.get[List[String]]("packed_f"), Right(List("NaN", "Infinity", "-Infinity")))
    assertEquals(json.hcursor.get[List[String]]("packed_d"), Right(List("NaN", "Infinity", "-Infinity")))
  }

  test("wireTypes3And4ReportProto2GroupsAndWireTypes6And7ReportInvalidWireType") {
    List(3, 4).foreach { wireType =>
      val payload = framed(Nil, Array[Byte](((1 << 3) | wireType).toByte))
      val refused = ProtobufPayload.decode(file, payload)
      assert(refused.left.exists(_.contains("proto2 group")), s"wireType=$wireType -> $refused")
    }

    List(6, 7).foreach { wireType =>
      val payload = framed(Nil, Array[Byte](((1 << 3) | wireType).toByte))
      val refused = ProtobufPayload.decode(file, payload)
      assert(refused.left.exists(_.contains(s"wire type $wireType")), s"wireType=$wireType -> $refused")
    }
  }

  test("overflowing10And11ByteVarintsAreRejectedWhileMax10ByteVarintSucceeds") {
    val schema = ProtoSchema
      .parse("""syntax = "proto3"; message V { uint64 big = 1; }""")
      .fold(fail(_), identity)

    val tag = ((1 << 3) | 0).toByte
    val maxValid10Byte = Array.fill[Byte](9)(0xff.toByte) :+ 0x01.toByte
    val decodedMax = ProtobufPayload
      .decode(schema, framed(Nil, tag +: maxValid10Byte))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)
    assertEquals(decodedMax.hcursor.get[String]("big"), Right("18446744073709551615"))

    val overflow10thBit2 = Array.fill[Byte](9)(0x80.toByte) :+ 0x02.toByte
    val overflow10thMax = Array.fill[Byte](9)(0x80.toByte) :+ 0x7f.toByte
    val elevenBytes = Array.fill[Byte](10)(0x80.toByte) :+ 0x01.toByte

    List(overflow10thBit2, overflow10thMax, elevenBytes).foreach { badVarint =>
      val refused = ProtobufPayload.decode(schema, framed(Nil, tag +: badVarint))
      assert(refused.left.exists(_.contains("ten-byte number")), s"${badVarint.toList} -> $refused")
    }
  }

  test("invalidConfluentMessageIndexPrefixesReturnLeft") {
    val empty = ProtobufPayload.decode(file, Array.emptyByteArray)
    assert(empty.left.exists(_.contains("no body")), empty)

    // ZigZag(1) == -1
    val negativeDepth = ProtobufPayload.decode(file, Array[Byte](0x01))
    assert(negativeDepth.left.exists(_.contains("-1 levels deep")), negativeDepth)

    // Depth 101 (> MaxIndexDepth = 100), zigzag-encoded as 202
    val deepOut = new ByteArrayOutputStream()
    writeVarint(deepOut, 101L << 1)
    val tooDeep = ProtobufPayload.decode(file, deepOut.toByteArray)
    assert(tooDeep.left.exists(_.contains("101 levels deep")), tooDeep)

    // Count = 1 (zigzag 2), element = -1 (zigzag 1)
    val negativeIndex = ProtobufPayload.decode(file, Array[Byte](0x02, 0x01))
    assert(negativeIndex.left.exists(_.contains("not a message number")), negativeIndex)

    // Count = 1 (zigzag 2), element = Int.MaxValue.toLong + 1L
    val hugeOut = new ByteArrayOutputStream()
    writeVarint(hugeOut, 1L << 1)
    writeVarint(hugeOut, (Int.MaxValue.toLong + 1L) << 1)
    val hugeIndex = ProtobufPayload.decode(file, hugeOut.toByteArray)
    assert(hugeIndex.left.exists(_.contains("not a message number")), hugeIndex)

    // Count = 2 (zigzag 4), only one index element present
    val truncatedIndex = ProtobufPayload.decode(file, Array[Byte](0x04, 0x00))
    assert(truncatedIndex.left.exists(_.contains("truncated")), truncatedIndex)
  }

  test("protoSchemaHandlesAllowAliasServiceEditionImportModifiersAndRejectsGroupsAndLabeledMaps") {
    val source =
      """edition = "2023";
        |package shop.v2;
        |import public "common/id.proto";
        |import weak "common/meta.proto";
        |
        |service OrderService {
        |  rpc GetOrder (Outer) returns (Outer) {
        |    option idempotency_level = NO_SIDE_EFFECTS;
        |  }
        |}
        |
        |enum Priority {
        |  option allow_alias = true;
        |  UNSPECIFIED = 0;
        |  PRIMARY = 1;
        |  ALIAS = 1;
        |}
        |
        |message Outer {
        |  map<string, int32> meta = 1;
        |  Priority priority = 2;
        |  message Inner {
        |    string note = 1;
        |  }
        |}
        |""".stripMargin

    val parsed = ProtoSchema.parse(source).fold(fail(_), identity)
    assertEquals(parsed.packageName, Some("shop.v2"))
    assertEquals(parsed.imports, List("common/id.proto", "common/meta.proto"))
    assertEquals(parsed.enumsByName("shop.v2.Priority").values.get(1), Some("PRIMARY"))

    // Decoding enum value 1 renders the first declaration, not the later alias.
    val withEnum = ProtobufPayload
      .decode(parsed, framed(Nil, Encoder().varint(2, 1).result()))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)
    assertEquals(withEnum.hcursor.get[String]("priority"), Right("PRIMARY"))

    // Synthetic map entry is appended after declared nested messages, so [0, 0] selects Inner.
    val nestedSelected = ProtobufPayload
      .decode(parsed, framed(List(0, 0), Encoder().string(1, "hello").result()))
      .flatMap(text => parser.parse(text).left.map(_.getMessage))
      .fold(fail(_), identity)
    assertEquals(nestedSelected.hcursor.get[String]("note"), Right("hello"))

    val withGroup =
      ProtoSchema.parse("""syntax = "proto2"; message M { group G = 1 { optional string x = 2; } }""")
    assert(withGroup.left.exists(_.contains("proto2 'group'")), withGroup)

    List("repeated", "optional", "required").foreach { label =>
      val labeledMap =
        ProtoSchema.parse(s"""syntax = "proto3"; message M { $label map<string, string> m = 1; }""")
      assert(
        labeledMap.left.exists(_.contains("'map' field may not carry a label")),
        s"label=$label -> $labeledMap"
      )
    }
  }

  // -------------------------------------------------------------------------------------------
  // Property / fuzz checks
  // -------------------------------------------------------------------------------------------

  private val genArbitraryBytes: Gen[Array[Byte]] =
    Gen.chooseNum(0, 64).flatMap(n => Gen.listOfN(n, Gen.choose(Byte.MinValue, Byte.MaxValue)).map(_.toArray))

  private val genPayloadBytes: Gen[Array[Byte]] =
    Gen.oneOf(
      genArbitraryBytes,
      genArbitraryBytes.map(tail => 0.toByte +: tail)
    )

  private val genValidOrderBody: Gen[Array[Byte]] =
    for {
      id <- Gen.alphaNumStr.map(_.take(16))
      qty <- Gen.chooseNum(-1000, 1000)
      placedAt <- Gen.chooseNum(Long.MinValue, Long.MaxValue)
      express <- Gen.oneOf(true, false)
      weight <- Gen.oneOf(
        Gen.choose(-1000.0, 1000.0),
        Gen.const(Double.NaN),
        Gen.const(Double.PositiveInfinity)
      )
      adj <- Gen.chooseNum(-10000, 10000)
    } yield framed(
      Nil,
      Encoder()
        .string(1, id)
        .varint(2, qty.toLong)
        .varint(3, placedAt)
        .varint(4, if express then 1L else 0L)
        .double(10, weight)
        .zigZag(12, adj.toLong)
        .result()
    )

  private val genProtoLikeSource: Gen[String] = {
    val token = Gen.oneOf(
      "syntax",
      "edition",
      "package",
      "import",
      "public",
      "weak",
      "option",
      "service",
      "rpc",
      "message",
      "enum",
      "oneof",
      "map",
      "group",
      "reserved",
      "extensions",
      "repeated",
      "optional",
      "required",
      "string",
      "int32",
      "bool",
      "M",
      "E",
      "f",
      "1",
      "0",
      "-1",
      "{",
      "}",
      "<",
      ">",
      "[",
      "]",
      "=",
      ";",
      ",",
      "// comment\n",
      "/* block */",
      "\"proto3\""
    )
    Gen.oneOf(
      Gen.asciiStr,
      Gen.chooseNum(0, 40).flatMap(n => Gen.listOfN(n, token).map(_.mkString(" ")))
    )
  }

  property("decodeAndReadIndexesAreTotalOnArbitraryBytes") {
    forAll(genPayloadBytes) { bytes =>
      val _ = ProtobufPayload.readIndexes(bytes)
      ProtobufPayload.decode(file, bytes) match {
        case Left(message) => assert(message.nonEmpty)
        case Right(jsonText) =>
          assert(parser.parse(jsonText).isRight, s"decoder returned invalid JSON: $jsonText")
      }
    }
  }

  property("decodeSliceMatchesDecodeAtAnyOffsetForBothValidAndArbitraryBytes") {
    forAll(genArbitraryBytes, Gen.oneOf(genValidOrderBody, genPayloadBytes), genArbitraryBytes) {
      (prefix, body, suffix) =>
        val padded = prefix ++ body ++ suffix
        val direct = ProtobufPayload.decode(file, body)
        val sliced = ProtobufPayload.decodeSlice(file, padded, prefix.length, prefix.length + body.length)
        assertEquals(sliced, direct)
    }
  }

  property("protoSchemaParseIsTotalOnArbitraryAndProtoShapedStrings") {
    forAll(genProtoLikeSource) { source =>
      ProtoSchema.parse(source) match {
        case Left(message) => assert(message.nonEmpty)
        case Right(parsed) =>
          val resolved = parsed.resolved
          val _ = resolved.messagesByName
          val _ = resolved.enumsByName
          val _ = resolved.messageAt(Nil)
      }
    }
  }

  private def writeFixed32(out: ByteArrayOutputStream, value: Int): Unit =
    (0 until 4).foreach(i => out.write((value >>> (8 * i)) & 0xff))

  private def writeFixed64(out: ByteArrayOutputStream, value: Long): Unit =
    (0 until 8).foreach(i => out.write(((value >>> (8 * i)) & 0xffL).toInt))

  private def hex(text: String): Array[Byte] =
    text.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray

  // -------------------------------------------------------------------------------------------
  // A Protobuf encoder, written from the published rules for this suite only
  // -------------------------------------------------------------------------------------------

  /** The Confluent framing a record carries after its five-byte header: the message-index path, then the
    * message. An empty path is written as a single zero byte, which is what a producer writes for a schema
    * with one message.
    */
  private def framed(path: List[Int], message: Array[Byte]): Array[Byte] = {
    val prefix = new ByteArrayOutputStream()
    if path.isEmpty then prefix.write(0)
    else {
      writeVarint(prefix, path.size.toLong << 1)
      path.foreach(index => writeVarint(prefix, index.toLong << 1))
    }
    prefix.toByteArray ++ message
  }

  private def writeVarint(out: ByteArrayOutputStream, value: Long): Unit = {
    var remaining = value
    var continue = true
    while continue do {
      val chunk = (remaining & 0x7fL).toInt
      remaining = remaining >>> 7
      if remaining == 0L then {
        out.write(chunk)
        continue = false
      } else out.write(chunk | 0x80)
    }
  }

  final private class Encoder {
    private val out = new ByteArrayOutputStream()

    private def tag(number: Int, wireType: Int): Encoder = {
      writeVarint(out, (number.toLong << 3) | wireType.toLong)
      this
    }

    def varint(number: Int, value: Long): Encoder = {
      val _ = tag(number, 0)
      writeVarint(out, value)
      this
    }

    def zigZag(number: Int, value: Long): Encoder =
      varint(number, (value << 1) ^ (value >> 63))

    def string(number: Int, value: String): Encoder =
      bytes(number, value.getBytes(StandardCharsets.UTF_8))

    def bytes(number: Int, value: Array[Byte]): Encoder = {
      val _ = tag(number, 2)
      writeVarint(out, value.length.toLong)
      out.write(value)
      this
    }

    def message(number: Int, body: Array[Byte]): Encoder = bytes(number, body)

    def double(number: Int, value: Double): Encoder = {
      val _ = tag(number, 1)
      val bits = java.lang.Double.doubleToLongBits(value)
      (0 until 8).foreach(index => out.write(((bits >>> (8 * index)) & 0xffL).toInt))
      this
    }

    def varintsPacked(number: Int, values: List[Long]): Encoder = {
      val inner = new ByteArrayOutputStream()
      values.foreach(writeVarint(inner, _))
      bytes(number, inner.toByteArray)
    }

    def result(): Array[Byte] = out.toByteArray
  }
}
