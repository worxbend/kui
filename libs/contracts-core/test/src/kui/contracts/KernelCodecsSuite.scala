package kui.contracts

import io.circe.parser.decode
import io.circe.syntax.*
import io.circe.{Codec, Json}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import sttp.tapir.DecodeResult

import kui.contracts.KernelCodecs.given
import kui.contracts.KernelSchemas.given
import kui.kernel.*
import kui.kernel.browse.{Direction, IsolationLevel}
import kui.kernel.search.SearchMode
import kui.kernel.serde.SerdeName

/** That a kernel type survives the wire, and that an invalid one does not get on it.
  *
  * The properties are one per identifier because a shared helper would have proved that the helper works. The
  * interesting assertions are the negative ones: a decoder that accepts anything is worse than no decoder,
  * because it moves the failure from the edge to somewhere deep inside a service.
  */
final class KernelCodecsSuite extends ScalaCheckSuite {

  /** Round-trips a value through JSON and asserts it comes back unchanged. */
  private def roundTrips[A: Codec](value: A)(using munit.Location, CanEqual[A, A]): Unit =
    assertEquals(decode[A](value.asJson.noSpaces), Right(value))

  private val slugEdgeChar: Gen[Char] = Gen.oneOf(('a' to 'z') ++ ('0' to '9'))
  private val slugMidChar: Gen[Char] = Gen.frequency(8 -> slugEdgeChar, 2 -> Gen.const('-'))

  private val slug: Gen[String] = Gen.frequency(
    2 -> slugEdgeChar.map(_.toString),
    6 -> (for {
      len <- Gen.chooseNum(2, 63)
      first <- slugEdgeChar
      mid <- Gen.stringOfN(len - 2, slugMidChar)
      last <- slugEdgeChar
    } yield s"$first$mid$last"),
    2 -> (for {
      first <- slugEdgeChar
      mid <- Gen.stringOfN(62, slugMidChar)
      last <- slugEdgeChar
    } yield s"$first$mid$last")
  )

  private val topicChar: Gen[Char] =
    Gen.oneOf(('a' to 'z') ++ ('A' to 'Z') ++ ('0' to '9') ++ Seq('.', '_', '-'))

  private val name: Gen[String] = Gen.frequency(
    2 -> topicChar.suchThat(_ != '.').map(_.toString),
    6 -> Gen
      .chooseNum(2, 248)
      .flatMap(n => Gen.stringOfN(n, topicChar))
      .suchThat(s => s != "." && s != ".."),
    1 -> Gen.const("..."),
    2 -> Gen.stringOfN(249, topicChar)
  )

  property("cluster ids round-trip and encode as a bare string") {
    forAll(slug) { raw =>
      val id = ClusterId.unsafe(raw)
      roundTrips(id)
      assertEquals(id.asJson, Json.fromString(raw))
    }
  }

  property("topic names round-trip") {
    forAll(name)(raw => roundTrips(TopicName.unsafe(raw)))
  }

  property("numeric identifiers round-trip and encode as bare numbers") {
    forAll(Gen.chooseNum(0, 100000)) { raw =>
      roundTrips(PartitionId.unsafe(raw))
      roundTrips(BrokerId.unsafe(raw))
      roundTrips(SchemaId.unsafe(raw))
      roundTrips(TaskId.unsafe(raw))
      assertEquals(PartitionId.unsafe(raw).asJson, Json.fromInt(raw))
    }
  }

  /** The largest integer a browser's `JSON.parse` reproduces exactly: 2^53 - 1.
    *
    * Beyond it, a JavaScript number is a double and the last digits are lost — a fact about the platform, not
    * about circe. Kafka offsets and byte counts are far below it (2^53 records in one partition is not a
    * number that happens), so KUI keeps them as JSON numbers rather than stringifying every offset. The
    * boundary is asserted below so that the limit is a documented, tested property rather than a surprise
    * found in M3.
    */
  private val MaxExactJsonInteger: Long = 9007199254740991L

  property("offsets and byte sizes round-trip for every value either platform represents exactly") {
    forAll(Gen.chooseNum(0L, MaxExactJsonInteger)) { raw =>
      roundTrips(Offset.unsafe(raw))
      roundTrips(ByteSize.unsafe(raw))
      assertEquals(decode[Offset](raw.toString).map(_.value), Right(raw))
    }
  }

  test("the largest exactly representable offset round-trips on both platforms") {
    val edge = Offset.unsafe(MaxExactJsonInteger)
    assertEquals(decode[Offset](edge.asJson.noSpaces).map(_.value), Right(MaxExactJsonInteger))
  }

  test("every remaining identifier round-trips") {
    roundTrips(KafkaClusterId.unsafe("MkU3OEVBNTcwNTJENDM2Qg"))
    roundTrips(GroupId.unsafe("orders-consumer"))
    roundTrips(Subject.unsafe("orders-value"))
    roundTrips(ConnectName.unsafe("main"))
    roundTrips(ConnectorName.unsafe("s3-sink"))
    roundTrips(CorrelationId.unsafe("3b1fa9c2e4d54f0b"))
    roundTrips(ServiceId.unsafe("topic"))
    roundTrips(UserName.unsafe("ada"))
    roundTrips(RoleName.unsafe("viewer"))
    roundTrips(Host.unsafe("broker-1.internal"))
    roundTrips(Port.unsafe(9092))
    roundTrips(PositiveInt.unsafe(3))
    roundTrips(PageToken.unsafe("abc"))
    roundTrips(TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(2)))
  }

  /** Kafka's protocol `STRING` bound, the longest group id a broker can report. Declared before the
    * generators that use it, because a class initialises its fields in order.
    */
  private val GroupIdProtocolBound: Int = 32767

  /** Any character a UTF-8 wire can carry, with the URL- and JSON-significant ones made likely.
    *
    * Lone surrogates are left out. Kafka decodes ids as UTF-8, and a decoder replaces a malformed sequence
    * rather than producing half a pair, so no broker-reported id contains one.
    */
  private val wireChar: Gen[Char] = Gen.frequency(
    4 -> Gen.asciiPrintableChar,
    2 -> Gen.oneOf('/', '%', '?', '#', ' ', '"', '\\', '.', '\n', '\u0000'),
    2 -> Gen.choose('\u0080', '\uD7FF'),
    1 -> Gen.choose('\uE000', '\uFFFD')
  )

  /** Strings of every length the old 255-character cap refused or allowed, with the protocol bound itself and
    * the empty id thrown in.
    */
  private val groupIdCandidate: Gen[String] = Gen.frequency(
    6 -> Gen.chooseNum(1, 600).flatMap(n => Gen.stringOfN(n, wireChar)),
    1 -> Gen.const(""),
    1 -> Gen.const("g" * GroupIdProtocolBound),
    1 -> Gen.const("g" * (GroupIdProtocolBound + 1))
  )

  private val groupIdPath: sttp.tapir.Codec[String, GroupId, sttp.tapir.CodecFormat.TextPlain] =
    summon[sttp.tapir.Codec[String, GroupId, sttp.tapir.CodecFormat.TextPlain]]

  property("every group id the kernel accepts survives both the JSON and the path codec unchanged") {
    // The consumer service encodes the ids Kafka listed with `_.value`, and the gateway decodes them with
    // `GroupId.from`. If the two disagree, a single listed group fails the whole decode, and the gateway
    // reports the consumer service as unreachable.
    forAll(groupIdCandidate) { raw =>
      GroupId.from(raw) match {
        case Right(id) =>
          roundTrips(id)
          assertEquals(id.asJson, Json.fromString(raw))
          assertEquals(groupIdPath.decode(groupIdPath.encode(id)).map(_.value), DecodeResult.Value(raw))
        case Left(_) =>
          assert(
            decode[GroupId](Json.fromString(raw).noSpaces).isLeft,
            s"a refused id decoded: ${raw.length}"
          )
      }
    }
  }

  test("a group id longer than 255 characters decodes, because Kafka accepts and lists one") {
    val raw = "team.orders." + "x" * 288
    assertEquals(raw.length, 300)
    assertEquals(decode[GroupId](Json.fromString(raw).noSpaces).map(_.value), Right(raw))
    assertEquals(groupIdPath.decode(raw).map(_.value), DecodeResult.Value(raw))
  }

  test("a group id decodes up to the protocol's bound and is refused one character past it") {
    val atBound = "g" * GroupIdProtocolBound
    assertEquals(
      decode[GroupId](Json.fromString(atBound).noSpaces).map(_.value.length),
      Right(atBound.length)
    )
    assert(decode[GroupId](Json.fromString(atBound + "g").noSpaces).isLeft)
  }

  test("the empty group id is refused by both codecs, since no path segment can carry it") {
    assert(decode[GroupId](Json.fromString("").noSpaces).isLeft)
    groupIdPath.decode("") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "groupId")
      case other => fail(s"expected a decode error carrying a ValidationError, got $other")
    }
  }

  test("a value the kernel would refuse does not decode, and says why") {
    def assertDecodingFailureNaming[A: io.circe.Decoder](json: String, fieldName: String): Unit =
      decode[A](json) match {
        case Left(failure: io.circe.DecodingFailure) =>
          assert(
            failure.message.contains(fieldName),
            s"expected DecodingFailure naming '$fieldName', got '${failure.message}'"
          )
        case other =>
          fail(s"expected DecodingFailure naming '$fieldName' for $json, got $other")
      }

    assertDecodingFailureNaming[ClusterId](Json.fromString("Not A Slug").noSpaces, "clusterId")
    assert(decode[TopicName](Json.fromString("...").noSpaces).isRight)
    assertDecodingFailureNaming[TopicName](Json.fromString(".").noSpaces, "topicName")
    assertDecodingFailureNaming[TopicName](Json.fromString("..").noSpaces, "topicName")
    assertDecodingFailureNaming[TopicName](Json.fromString("x" * 250).noSpaces, "topicName")
    assertDecodingFailureNaming[Port]("0", "port")
    assertDecodingFailureNaming[Port]("65536", "port")
    assertDecodingFailureNaming[PositiveInt]("0", "positiveInt")
    assertDecodingFailureNaming[PositiveInt]("-1", "positiveInt")
  }

  test("a sort order is a lowercase string, not an ordinal") {
    assertEquals(SortOrder.Asc.asJson, Json.fromString("asc"))
    assertEquals(SortOrder.Desc.asJson, Json.fromString("desc"))
    assertEquals(decode[SortOrder](""""desc""""), Right(SortOrder.Desc))
    assert(decode[SortOrder](""""ASC"""").isLeft)
    assert(decode[SortOrder]("0").isLeft)
  }

  test("a page encodes its metadata, with absent values as null rather than missing") {
    val encoded = Page(List(1, 2, 3), 1, 25, Some(3L), None).asJson

    assertEquals(encoded.hcursor.get[Int]("page"), Right(1))
    assertEquals(encoded.hcursor.get[Int]("pageSize"), Right(25))
    assertEquals(encoded.hcursor.get[Option[Long]]("totalItems"), Right(Some(3L)))
    assert(encoded.hcursor.downField("nextPageToken").focus.exists(_.isNull))
    assertEquals(decode[Page[Int]](encoded.noSpaces), Right(Page(List(1, 2, 3), 1, 25, Some(3L), None)))
  }

  test("a page of identifiers uses the identifier's own wire form") {
    val page = Page(List(TopicName.unsafe("orders")), 1, 25, Some(1L), None)
    assertEquals(page.asJson.hcursor.downField("items").as[List[String]], Right(List("orders")))
  }

  test("a path codec turns a valid segment into an identifier") {
    val codec = summon[sttp.tapir.Codec[String, ClusterId, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(codec.decode("prod-eu").map(_.value), DecodeResult.Value("prod-eu"))
    assertEquals(codec.encode(ClusterId.unsafe("prod-eu")), "prod-eu")
  }

  test("a path codec refuses an invalid segment and carries the reason with it") {
    val codec = summon[sttp.tapir.Codec[String, ClusterId, sttp.tapir.CodecFormat.TextPlain]]

    codec.decode("Not A Slug") match {
      case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
        assertEquals(original, "Not A Slug")
        assertEquals(error.fieldName, "clusterId")
      case other => fail(s"expected a decode error carrying a ValidationError, got $other")
    }
  }

  test("a numeric path codec refuses a value outside its range with KernelDecodeFailure") {
    val codec = summon[sttp.tapir.Codec[String, Port, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(codec.decode("9092").map(_.value), DecodeResult.Value(9092))
    codec.decode("0") match {
      case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
        assertEquals(original, "0")
        assertEquals(error.fieldName, "port")
      case other => fail(s"expected KernelDecodeFailure for Port 0, got $other")
    }
    codec.decode("not-a-number") match {
      case DecodeResult.Error("not-a-number", _: NumberFormatException) => ()
      case other => fail(s"expected NumberFormatException decode error, got $other")
    }
  }

  test("the sort-order query codec accepts only the two wire strings and names 'sort' on error") {
    val codec = summon[sttp.tapir.Codec[String, SortOrder, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(codec.decode("asc"), DecodeResult.Value(SortOrder.Asc))
    assertEquals(codec.encode(SortOrder.Desc), "desc")
    codec.decode("ascending") match {
      case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
        assertEquals(original, "ascending")
        assertEquals(error.fieldName, "sort")
      case other => fail(s"expected KernelDecodeFailure for SortOrder, got $other")
    }
  }

  test("every KernelSchemas Tapir codec emits KernelDecodeFailure with its exact fieldName") {
    def assertKernelFailure[A](
        raw: String,
        expectedField: String
    )(using codec: sttp.tapir.Codec[String, A, sttp.tapir.CodecFormat.TextPlain]): Unit =
      codec.decode(raw) match {
        case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
          assertEquals(original, raw, clue = expectedField)
          assertEquals(error.fieldName, expectedField, clue = expectedField)
        case other =>
          fail(s"expected KernelDecodeFailure($expectedField) for '$raw', got $other")
      }

    assertKernelFailure[KafkaClusterId]("", "kafkaClusterId")
    assertKernelFailure[TopicName]("..", "topicName")
    assertKernelFailure[Subject]("", "subject")
    assertKernelFailure[ConnectName]("", "connectName")
    assertKernelFailure[ConnectorName]("", "connectorName")
    assertKernelFailure[CorrelationId]("bad id", "correlationId")
    assertKernelFailure[ServiceId]("BadService", "serviceId")
    assertKernelFailure[UserName]("", "userName")
    assertKernelFailure[RoleName]("", "roleName")
    assertKernelFailure[Host]("bad host", "host")
    assertKernelFailure[PartitionId]("-1", "partitionId")
    assertKernelFailure[BrokerId]("-1", "brokerId")
    assertKernelFailure[SchemaId]("-1", "schemaId")
    assertKernelFailure[TaskId]("-1", "taskId")
    assertKernelFailure[PositiveInt]("0", "positiveInt")
    assertKernelFailure[Offset]("-1", "offset")
    assertKernelFailure[ByteSize]("-1", "byteSize")
  }

  test(
    "SerdeName, SearchMode, Direction, IsolationLevel, and PageToken Tapir codecs emit KernelDecodeFailure"
  ) {
    val serdeCodec = summon[sttp.tapir.Codec[String, SerdeName, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(serdeCodec.decode("String"), DecodeResult.Value(SerdeName.String))
    assertEquals(serdeCodec.encode(SerdeName.Json), "Json")
    serdeCodec.decode("1invalid") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "serdeName")
      case other => fail(s"expected KernelDecodeFailure for SerdeName, got $other")
    }

    val modeCodec = summon[sttp.tapir.Codec[String, SearchMode, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(modeCodec.decode("plain"), DecodeResult.Value(SearchMode.Plain))
    assertEquals(modeCodec.decode("fts"), DecodeResult.Value(SearchMode.Fts))
    assertEquals(modeCodec.encode(SearchMode.Fts), "fts")
    modeCodec.decode("FTS") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "mode")
      case other => fail(s"expected KernelDecodeFailure for SearchMode, got $other")
    }

    val dirCodec = summon[sttp.tapir.Codec[String, Direction, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(dirCodec.decode("  backward  "), DecodeResult.Value(Direction.Backward))
    assertEquals(dirCodec.encode(Direction.Forward), "FORWARD")
    dirCodec.decode("sideways") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "direction")
      case other => fail(s"expected KernelDecodeFailure for Direction, got $other")
    }

    val isoCodec = summon[sttp.tapir.Codec[String, IsolationLevel, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(isoCodec.decode(" read_committed "), DecodeResult.Value(IsolationLevel.ReadCommitted))
    assertEquals(isoCodec.encode(IsolationLevel.ReadUncommitted), "READ_UNCOMMITTED")
    isoCodec.decode("read_all") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "isolation")
      case other => fail(s"expected KernelDecodeFailure for IsolationLevel, got $other")
    }

    val tokenCodec = summon[sttp.tapir.Codec[String, PageToken, sttp.tapir.CodecFormat.TextPlain]]
    assertEquals(tokenCodec.decode("cursor-1").map(_.value), DecodeResult.Value("cursor-1"))
    assertEquals(tokenCodec.encode(PageToken.unsafe("cursor-1")), "cursor-1")
    tokenCodec.decode("") match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) => assertEquals(error.fieldName, "pageToken")
      case other => fail(s"expected KernelDecodeFailure for PageToken, got $other")
    }
  }

  test(
    "SerdeName, SearchMode, Direction, and IsolationLevel Circe codecs round-trip and reject invalid input"
  ) {
    roundTrips(SerdeName.SchemaRegistry)
    roundTrips(SearchMode.Fts)
    roundTrips(Direction.Backward)
    roundTrips(IsolationLevel.ReadCommitted)
    assert(decode[SerdeName](""""1bad"""").isLeft)
    assert(decode[SearchMode](""""FTS"""").isLeft)
    assert(decode[Direction](""""sideways"""").isLeft)
    assert(decode[IsolationLevel](""""read_all"""").isLeft)
  }

  test("SearchMode and SortOrder Circe decoding failures bound oversized values and escape control chars") {
    val oversized = "m" * 4096
    val withControls = "bad\r\n\u001bvalue"

    decode[SearchMode](Json.fromString(oversized).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, s"'${"m" * 128}... (4096 chars)' is not a search mode")
      case other => fail(s"expected DecodingFailure for oversized SearchMode, got $other")
    }
    decode[SearchMode](Json.fromString(withControls).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, "'bad\\r\\n\\u001bvalue' is not a search mode")
      case other => fail(s"expected DecodingFailure for control-char SearchMode, got $other")
    }

    decode[SortOrder](Json.fromString(oversized).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, s"'${"m" * 128}... (4096 chars)' is not a sort order")
      case other => fail(s"expected DecodingFailure for oversized SortOrder, got $other")
    }
    decode[SortOrder](Json.fromString(withControls).noSpaces) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, "'bad\\r\\n\\u001bvalue' is not a sort order")
      case other => fail(s"expected DecodingFailure for control-char SortOrder, got $other")
    }
  }

  test("KernelSchemas helpers wrap validation errors and build computed/discriminated Tapir schemas") {
    import sttp.tapir.{FieldName, Schema, SchemaType}

    val err = ValidationError.Format("field", "expected", "bad")
    assertEquals(KernelSchemas.decodeResult("ok", Right(42)), DecodeResult.Value(42))
    assertEquals(
      KernelSchemas.decodeResult("bad", Left(err)),
      DecodeResult.Error("bad", KernelDecodeFailure(err))
    )

    // Non-product schemas pass through unchanged.
    val primitive = Schema.string
    assertEquals(
      KernelSchemas.withComputedField(primitive, FieldName("extra"), Schema.schemaForInt)(_ => Some(1)),
      primitive
    )
    assertEquals(
      KernelSchemas.withDiscriminatorField(primitive, FieldName("status"), "active"),
      primitive
    )

    // Discriminated coproduct builds mapping and required discriminator field.
    final case class VariantA(value: Int)
    val variantSchema = KernelSchemas.withDiscriminatorField(
      Schema.derived[VariantA].name(Schema.SName("kui.test.VariantA")),
      FieldName("kind"),
      "a"
    )
    val coproductSchema = KernelSchemas.discriminatedCoproduct[VariantA](
      name = "kui.test.Union",
      discriminatorField = FieldName("kind"),
      variants = List("a" -> variantSchema)
    )(v => Some(SchemaType.SchemaWithValue(variantSchema, v)))

    coproductSchema.schemaType match {
      case cp: SchemaType.SCoproduct[VariantA] =>
        val disc = cp.discriminator.getOrElse(fail("expected discriminator"))
        assertEquals(disc.name, FieldName("kind"))
        assertEquals(disc.mapping.keySet, Set("a"))
        assertEquals(
          cp.subtypeSchema(VariantA(1)).flatMap(_.schema.name),
          Some(Schema.SName("kui.test.VariantA"))
        )
      case other => fail(s"expected SCoproduct, got $other")
    }
  }
}
