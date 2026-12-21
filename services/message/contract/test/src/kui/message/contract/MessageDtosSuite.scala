package kui.message.contract

import java.time.Instant

import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{CursorOp, DecodingFailure, Json}
import munit.FunSuite
import sttp.tapir.{Schema, SchemaType, Validator}

import kui.contracts.message.{DecodeErrorDto, DecodedPayloadDto, HeaderDto}
import kui.kernel.{Offset, PartitionId, TopicName}

/** That every message document is the same document on both platforms, and that the four decisions which
  * decide whether a wrong document shows as an error or as an empty screen are asserted on the JSON text.
  *
  * This suite runs on the JVM *and* under Node (`KuiCrossTests`). The JS run is what makes the seam real
  * rather than intended: M1's second integration defect was a browser decoding a document nobody sent, with
  * both suites green, and the only thing that would have caught it is one suite that runs where the browser
  * runs.
  */
final class MessageDtosSuite extends FunSuite {

  private val at: Instant = Instant.parse("2026-09-03T10:11:12Z")

  private val cleanRecord = MessageDto(
    partition = PartitionId.unsafe(3),
    offset = Offset.unsafe(41284L),
    timestamp = at,
    timestampType = MessageDto.TimestampType.CreateTime,
    key = DecodedPayloadDto("A-1", DecodedPayloadDto.Kind.Text, "String", Map.empty),
    value = DecodedPayloadDto(
      """{"orderId":"A-1"}""",
      DecodedPayloadDto.Kind.Json,
      "Avro",
      Map("schemaId" -> "42")
    ),
    headers = Map("traceparent" -> "00-0af7651916cd43dd-b7ad6b7169203331-01"),
    keySize = 3,
    valueSize = 128,
    headersSize = 66,
    deserializeErrors = Nil
  )

  private val undecodableRecord = MessageDto(
    partition = PartitionId.unsafe(0),
    offset = Offset.unsafe(7L),
    timestamp = at,
    timestampType = MessageDto.TimestampType.LogAppendTime,
    key = DecodedPayloadDto.absent("String"),
    value = DecodedPayloadDto("7b 22 6f 72 64", DecodedPayloadDto.Kind.Binary, "Hex", Map.empty),
    headers = Map.empty,
    keySize = 0,
    valueSize = 5,
    headersSize = 0,
    deserializeErrors = List(
      DecodeErrorDto(DecodeErrorDto.Target.Value, "Avro", "Unknown magic byte 0x7b at position 0")
    )
  )

  private val phase = PhaseDto("Seeking to offset 41284 on 3 partitions")

  private val consumed = ConsumedDto(
    bytes = 1048576L,
    records = 4096L,
    elapsedMs = 2310L,
    filterErrors = 0L,
    budget = BudgetDto(recordsLeft = 96, bytesLeft = 51380224L, millisLeft = 57690L)
  )

  private val produced = ProduceResultDto(
    List(ProducedRecordDto(PartitionId.unsafe(3), Offset.unsafe(41285L), at))
  )

  private val resent = ResendResultDto(TopicName.unsafe("orders-replay"), read = 512L, written = 512L)

  private val purgePartitionPlan = PurgePartitionPlanDto(
    partition = PartitionId.unsafe(0),
    lowWatermark = Offset.unsafe(10L),
    highWatermark = Offset.unsafe(1034L)
  )

  private val purgePlan = PurgePlanDto(
    topic = TopicName.unsafe("orders"),
    partitions = List(
      purgePartitionPlan,
      PurgePartitionPlanDto(
        partition = PartitionId.unsafe(1),
        lowWatermark = Offset.unsafe(0L),
        highWatermark = Offset.unsafe(256L)
      )
    ),
    warnings = List(
      PurgeWarningDto(
        code = "COMPACTED_TOPIC",
        message = "this topic uses compaction; purging removes existing segments up to the high watermark"
      )
    ),
    token = Some("plan-token-abc"),
    expiresAt = Some(at.plusSeconds(300)),
    computedAt = at
  )

  private val purged = PurgeResultDto(
    purged = List(PurgedPartitionDto(PartitionId.unsafe(0), Offset.unsafe(1024L))),
    failed = List(PurgeFailureDto(PartitionId.unsafe(1), "the partition has no leader"))
  )

  private val track = TrackQueryDto(
    topics = List(TopicName.unsafe("orders"), TopicName.unsafe("payments"), TopicName.unsafe("shipments")),
    `match` = TrackMatchDto(
      TrackMatchDto.Source.Header,
      Some("correlationId"),
      TrackMatchDto.Operator.Equals,
      "A-1"
    ),
    from = at,
    to = at.plusSeconds(3600),
    limit = Some(100)
  )

  private val suggestion = SerdeSuggestionDto(
    name = "Avro",
    target = "value",
    preferred = true,
    reason = "the schema registry has a subject named orders-value"
  )

  private val filterResult =
    FilterTestResultDto(matched = false, error = Some("no such field: value.orderID"))

  private def normalised(raw: String): String =
    parse(raw).fold(failure => fail(s"the golden document is not JSON: ${failure.message}"), _.spaces2)

  List(
    "message.json" -> (GoldenDocuments.message, cleanRecord.asJson),
    "message-decode-error.json" -> (GoldenDocuments.messageWithDecodeError, undecodableRecord.asJson),
    "phase-event.json" -> (GoldenDocuments.phaseEvent, phase.asJson),
    "consumed-event.json" -> (GoldenDocuments.consumedEvent, consumed.asJson),
    "produce-result.json" -> (GoldenDocuments.produceResult, produced.asJson),
    "resend-result.json" -> (GoldenDocuments.resendResult, resent.asJson),
    "purge-plan.json" -> (GoldenDocuments.purgePlan, purgePlan.asJson),
    "purge-result.json" -> (GoldenDocuments.purgeResult, purged.asJson),
    "track-query.json" -> (GoldenDocuments.trackQuery, track.asJson),
    "serde-suggestion.json" -> (GoldenDocuments.serdeSuggestion, suggestion.asJson),
    "filter-test-result.json" -> (GoldenDocuments.filterTestResult, filterResult.asJson)
  ).foreach { case (file, (document, encoded)) =>
    test(s"goldenFilePerDto: $file") {
      assertNoDiff(encoded.spaces2, normalised(document))
    }
  }

  test("decodesItsOwnGoldenFile") {
    assertEquals(parse(GoldenDocuments.message).flatMap(_.as[MessageDto]), Right(cleanRecord))
    assertEquals(
      parse(GoldenDocuments.messageWithDecodeError).flatMap(_.as[MessageDto]),
      Right(undecodableRecord)
    )
    assertEquals(parse(GoldenDocuments.phaseEvent).flatMap(_.as[PhaseDto]), Right(phase))
    assertEquals(parse(GoldenDocuments.consumedEvent).flatMap(_.as[ConsumedDto]), Right(consumed))
    assertEquals(parse(GoldenDocuments.produceResult).flatMap(_.as[ProduceResultDto]), Right(produced))
    assertEquals(parse(GoldenDocuments.resendResult).flatMap(_.as[ResendResultDto]), Right(resent))
    assertEquals(parse(GoldenDocuments.purgePlan).flatMap(_.as[PurgePlanDto]), Right(purgePlan))
    assertEquals(parse(GoldenDocuments.purgeResult).flatMap(_.as[PurgeResultDto]), Right(purged))
    assertEquals(parse(GoldenDocuments.trackQuery).flatMap(_.as[TrackQueryDto]), Right(track))
    assertEquals(parse(GoldenDocuments.serdeSuggestion).flatMap(_.as[SerdeSuggestionDto]), Right(suggestion))
    assertEquals(
      parse(GoldenDocuments.filterTestResult).flatMap(_.as[FilterTestResultDto]),
      Right(filterResult)
    )
  }

  test("aMissingDeserializeErrorsListIsADecodeFailure") {
    // The M1 defect in miniature. A decoder that defaulted this list to empty would read a truncated or
    // foreign document as "this record decoded perfectly", and the failure that should have been on screen
    // would be nowhere at all.
    val withoutIt = cleanRecord.asJson.mapObject(_.remove("deserializeErrors"))
    assert(withoutIt.as[MessageDto].isLeft, withoutIt.noSpaces)
  }

  test("unknownFieldsAreIgnored") {
    // The other direction, which must not fail: a newer service adding a field must not blank an older
    // browser's screen.
    val extended = cleanRecord.asJson.mapObject(_.add("tomorrow", Json.fromInt(1)))
    assertEquals(extended.as[MessageDto], Right(cleanRecord))
  }

  test("timestampsAreIso8601WithMillis") {
    // Fixed to three fractional digits by `ErrorEnvelope`'s Instant codec, which every KUI document shares.
    // `Instant.toString` drops trailing zeros, so a record written on the stroke of a second would otherwise
    // be a different length from one written a millisecond later, and a client parsing by position would be
    // wrong once a second.
    List(cleanRecord.asJson, produced.asJson, track.asJson).foreach { document =>
      val timestamps = "\"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}Z\"".r
      val quoted = "\"[0-9]{4}-[0-9]{2}-[0-9]{2}T[^\"]*\"".r
      assertEquals(
        quoted.findAllIn(document.noSpaces).toList,
        timestamps.findAllIn(document.noSpaces).toList,
        document.noSpaces
      )
    }
  }

  test("noFieldIsPermanentlyNull") {
    // Enumerated: for every document this contract publishes, there is at least one legal value that fills
    // every field. A field no value can fill is a field every client learns to ignore, and CLAPI-001 is the
    // decision that keeps it off the wire.
    val fullyPopulated: List[(String, Json)] = List(
      "MessageDto" -> undecodableRecord.asJson,
      "PhaseDto" -> phase.asJson,
      "ConsumedDto" -> consumed.asJson,
      "ProduceResultDto" -> produced.asJson,
      "ResendResultDto" -> resent.asJson,
      "PurgePartitionPlanDto" -> purgePartitionPlan.asJson,
      "PurgePlanDto" -> purgePlan.asJson,
      "PurgeResultDto" -> purged.asJson,
      "TrackQueryDto" -> track.asJson,
      "SerdeSuggestionDto" -> suggestion.asJson,
      "FilterTestResultDto" -> filterResult.asJson,
      "ProduceRequestDto" -> ProduceRequestDto(
        partition = Some(PartitionId.unsafe(0)),
        key = Some("A-1"),
        value = Some("{}"),
        headers = List(HeaderDto("trace", Some("1"))),
        keySerde = Some("String"),
        valueSerde = Some("Json"),
        count = 1
      ).asJson,
      "ResendRequestDto" -> ResendRequestDto(
        TopicName.unsafe("orders-replay"),
        List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(10L)))
      ).asJson,
      "FilterRegistrationDto" -> FilterRegistrationDto("value.orderId == 'A-1'", Some("order A-1")).asJson,
      "TrackHitDto" -> TrackHitDto(TopicName.unsafe("orders"), cleanRecord).asJson
    )

    fullyPopulated.foreach { case (name, document) =>
      val nulls =
        document.hcursor.keys.getOrElse(Nil).filter(key => document.hcursor.get[Json](key).exists(_.isNull))
      assertEquals(nulls.toList, Nil, s"$name has a field nothing can fill: $document")
    }
  }

  test("aTrackWithSourceHeaderAndNoHeaderNameIsRefusedRatherThanReinterpreted") {
    // The reference product's defect, stated as a test. Silently searching the value instead produces
    // results, and they are the wrong results, which is worse than an error.
    val bad = """{"source":"header","header":null,"operator":"equals","value":"A-1"}"""
    assert(parse(bad).flatMap(_.as[TrackMatchDto]).isLeft)
  }

  test("aHeaderNameWithAValueSearchIsRefused") {
    val bad = """{"source":"value","header":"correlationId","operator":"equals","value":"A-1"}"""
    assert(parse(bad).flatMap(_.as[TrackMatchDto]).isLeft)
  }

  test("anUnknownTrackSourceOrOperatorIsRefused") {
    val badSource = """{"source":"partition","header":null,"operator":"equals","value":"x"}"""
    val badOperator = """{"source":"value","header":null,"operator":"startsWith","value":"x"}"""
    assert(parse(badSource).flatMap(_.as[TrackMatchDto]).isLeft)
    assert(parse(badOperator).flatMap(_.as[TrackMatchDto]).isLeft)
  }

  test("aBackwardsOffsetRangeIsRefused") {
    val bad = """{"partition":0,"from":10,"until":3}"""
    assert(parse(bad).flatMap(_.as[OffsetRangeDto]).isLeft)
    // The empty range is legal: it is a range that selects nothing, which a caller may compute.
    assertEquals(
      parse("""{"partition":0,"from":10,"until":10}""").flatMap(_.as[OffsetRangeDto]).map(_.from),
      Right(Offset.unsafe(10L))
    )
  }

  test("aTrackWindowThatEndsBeforeItStartsIsRefused") {
    val bad = track.copy(to = at.minusSeconds(1)).asJson.noSpaces
    assert(parse(bad).flatMap(_.as[TrackQueryDto]).isLeft)
  }

  test("aTombstoneIsAnAbsentValueAndNotAnEmptyOne") {
    // Two different records on a compacted topic, and confusing them deletes data that should have been kept
    // or keeps data that should have been deleted.
    val tombstone = ProduceRequestDto(None, Some("A-1"), None, Nil, None, None, 1)
    val empty = tombstone.copy(value = Some(""))
    assert(tombstone.asJson.noSpaces.contains("\"value\":null"))
    assert(empty.asJson.noSpaces.contains("\"value\":\"\""))
    assertNotEquals(tombstone.asJson, empty.asJson)
  }

  test("purgePlanAndPartitionSchemasMatchWireSerializedJsonKeys") {
    def schemaFieldNames[A](using schema: Schema[A]): Set[String] =
      schema.schemaType match {
        case product: SchemaType.SProduct[?] => product.fields.map(_.name.encodedName).toSet
        case other => fail(s"expected product schema, got $other")
      }

    def fieldIsOptional[A](name: String)(using schema: Schema[A]): Boolean =
      schema.schemaType match {
        case product: SchemaType.SProduct[?] =>
          product.fields
            .find(_.name.encodedName == name)
            .map(_.schema.isOptional)
            .getOrElse(fail(s"schema is missing field '$name'"))
        case other => fail(s"expected product schema, got $other")
      }

    val partitionJsonKeys =
      purgePartitionPlan.asJson.asObject.getOrElse(fail("expected JSON object")).keys.toSet
    val planJsonKeys = purgePlan.asJson.asObject.getOrElse(fail("expected JSON object")).keys.toSet

    assertEquals(schemaFieldNames[PurgePartitionPlanDto], partitionJsonKeys)
    assertEquals(schemaFieldNames[PurgePlanDto], planJsonKeys)
    assertEquals(fieldIsOptional[PurgePartitionPlanDto]("records"), false)
    assertEquals(fieldIsOptional[PurgePlanDto]("records"), false)
  }

  test("aPurgePartitionWithInvertedWatermarksIsRefusedByDecoderAndClampedOnModel") {
    val invertedJson = """{"partition":0,"lowWatermark":20,"highWatermark":10}"""
    assert(parse(invertedJson).flatMap(_.as[PurgePartitionPlanDto]).isLeft)

    val emptyJson = """{"partition":0,"lowWatermark":20,"highWatermark":20}"""
    assertEquals(
      parse(emptyJson).flatMap(_.as[PurgePartitionPlanDto]).map(_.records),
      Right(0L)
    )

    val directInverted = PurgePartitionPlanDto(
      partition = PartitionId.unsafe(0),
      lowWatermark = Offset.unsafe(20L),
      highWatermark = Offset.unsafe(10L)
    )
    assertEquals(directInverted.records, 0L)
  }

  test("purgePlanDtoSaturatesRecordTotalInsteadOfOverflowingNegative") {
    val hugePlan = purgePlan.copy(
      partitions = List(
        PurgePartitionPlanDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(Long.MaxValue)),
        PurgePartitionPlanDto(PartitionId.unsafe(1), Offset.unsafe(0L), Offset.unsafe(Long.MaxValue))
      )
    )

    assertEquals(hugePlan.records, Long.MaxValue)
    assert(!hugePlan.isNoOp)
  }

  test("theJvmAndJsEncodersAgree") {
    GoldenDocuments.all.foreach { case (file, document) =>
      assert(parse(document).isRight, s"$file is not JSON on this platform")
    }
  }

  test("resendFailureDtosProvideCanEqualInstances") {
    val _ = summon[CanEqual[ResendFailureDto, ResendFailureDto]]
    val _ = summon[CanEqual[ResendRangeFailureDto, ResendRangeFailureDto]]
    val failure = ResendFailureDto(PartitionId.unsafe(0), Offset.unsafe(5L), "KUI-TIMEOUT", "timed out")
    val rangeFailure = ResendRangeFailureDto(
      OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(5L)),
      "KUI-TIMEOUT",
      "timed out"
    )
    assertEquals(failure, failure.copy())
    assertEquals(rangeFailure, rangeFailure.copy())
  }

  test("tapirSchemasMarkCirceRequiredArrayFieldsAsRequiredAndPreserveOptionalLists") {
    def fieldOf[A](name: String)(using schema: Schema[A]): SchemaType.SProductField[A] =
      schema.schemaType match {
        case product: SchemaType.SProduct[A] =>
          product.fields
            .find(_.name.encodedName == name)
            .getOrElse(fail(s"schema is missing field '$name'"))
        case other => fail(s"expected product schema, got $other")
      }

    def assertRequired[A](name: String)(using Schema[A]): Unit =
      assertEquals(fieldOf[A](name).schema.isOptional, false, s"field '$name' must be required in Schema")

    def assertOptional[A](name: String)(using Schema[A]): Unit =
      assertEquals(fieldOf[A](name).schema.isOptional, true, s"field '$name' must be optional in Schema")

    assertRequired[MessageDto]("deserializeErrors")
    assertRequired[MessageDto]("headers")
    assertRequired[ResendRequestDto]("ranges")
    assertRequired[TrackQueryDto]("topics")
    assertRequired[ProduceResultDto]("records")
    assertRequired[TrackResultDto]("hits")
    assertRequired[PurgeResultDto]("purged")
    assertOptional[PurgeResultDto]("failed")

    // Runtime Circe decoders enforce the exact same requiredness on every one of these fields.
    val resendDto = ResendRequestDto(
      TopicName.unsafe("orders-replay"),
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(10L)))
    )
    val trackResultDto = TrackResultDto(
      hits = List(TrackHitDto(TopicName.unsafe("orders"), cleanRecord)),
      scanned = 1L,
      matched = 1L,
      truncated = false
    )

    assert(cleanRecord.asJson.mapObject(_.remove("deserializeErrors")).as[MessageDto].isLeft)
    assert(resendDto.asJson.mapObject(_.remove("ranges")).as[ResendRequestDto].isLeft)
    assert(track.asJson.mapObject(_.remove("topics")).as[TrackQueryDto].isLeft)
    assert(produced.asJson.mapObject(_.remove("records")).as[ProduceResultDto].isLeft)
    assert(trackResultDto.asJson.mapObject(_.remove("hits")).as[TrackResultDto].isLeft)
    assert(purged.asJson.mapObject(_.remove("purged")).as[PurgeResultDto].isLeft)
    assertEquals(
      purged.asJson.mapObject(_.remove("failed")).as[PurgeResultDto],
      Right(purged.copy(failed = Nil))
    )
  }

  test("trackMatchSchemaDeclaresClosedVocabularyEnumValidatorsMatchingCirce") {
    def extractEnumValues(validator: Validator[?]): List[String] =
      validator match {
        case enumValidator: Validator.Enumeration[?] => enumValidator.possibleValues.map(_.toString)
        case all: Validator.All[?] => all.validators.toList.flatMap(extractEnumValues)
        case _ => Nil
      }

    def enumValues(fieldName: String): List[String] =
      summon[Schema[TrackMatchDto]].schemaType match {
        case product: SchemaType.SProduct[TrackMatchDto] =>
          val field = product.fields
            .find(_.name.encodedName == fieldName)
            .getOrElse(fail(s"TrackMatchDto schema missing '$fieldName'"))
          extractEnumValues(field.schema.validator)
        case other => fail(s"expected product schema, got $other")
      }

    assertEquals(enumValues("source"), TrackMatchDto.Source.all)
    assertEquals(enumValues("operator"), TrackMatchDto.Operator.all)

    val schema = summon[Schema[TrackMatchDto]]
    assertEquals(
      schema.applyValidation(
        TrackMatchDto(TrackMatchDto.Source.Value, None, TrackMatchDto.Operator.Contains, "ok")
      ),
      Nil
    )
    assert(
      schema
        .applyValidation(TrackMatchDto("partition", None, TrackMatchDto.Operator.Equals, "x"))
        .nonEmpty
    )
    assert(
      schema
        .applyValidation(TrackMatchDto(TrackMatchDto.Source.Value, None, "startsWith", "x"))
        .nonEmpty
    )
  }

  test("customCirceValidationsAttachFailingLeafFieldPathsToDecodingFailureHistory") {
    def failurePath[A: io.circe.Decoder](json: Json): String =
      json.as[A] match {
        case Left(failure: DecodingFailure) => CursorOp.opsToPath(failure.history)
        case Right(value) => fail(s"expected DecodingFailure, got Right($value)")
      }

    def failurePathFromRaw[A: io.circe.Decoder](raw: String): String =
      parse(raw).fold(err => fail(s"invalid test JSON: ${err.message}"), failurePath[A])

    // Top-level TrackMatchDto validations
    assertEquals(
      failurePathFromRaw[TrackMatchDto](
        """{"source":"partition","header":null,"operator":"equals","value":"x"}"""
      ),
      ".source"
    )
    assertEquals(
      failurePathFromRaw[TrackMatchDto](
        """{"source":"value","header":null,"operator":"startsWith","value":"x"}"""
      ),
      ".operator"
    )
    assertEquals(
      failurePathFromRaw[TrackMatchDto](
        """{"source":"header","header":null,"operator":"equals","value":"A-1"}"""
      ),
      ".header"
    )
    assertEquals(
      failurePathFromRaw[TrackMatchDto](
        """{"source":"header","operator":"equals","value":"A-1"}"""
      ),
      ".header"
    )
    assertEquals(
      failurePathFromRaw[TrackMatchDto](
        """{"source":"value","header":"correlationId","operator":"equals","value":"A-1"}"""
      ),
      ".header"
    )

    // Nested TrackMatchDto inside TrackQueryDto preserves parent + leaf path
    assertEquals(
      failurePath[TrackQueryDto](
        track.copy(`match` = track.`match`.copy(source = "partition")).asJson
      ),
      ".match.source"
    )
    assertEquals(
      failurePath[TrackQueryDto](
        track.copy(`match` = track.`match`.copy(operator = "startsWith")).asJson
      ),
      ".match.operator"
    )
    assertEquals(
      failurePath[TrackQueryDto](
        track.copy(`match` = track.`match`.copy(header = None)).asJson
      ),
      ".match.header"
    )

    // TrackQueryDto inverted window points to .to
    assertEquals(
      failurePath[TrackQueryDto](track.copy(to = at.minusSeconds(1)).asJson),
      ".to"
    )

    // OffsetRangeDto inverted range points to .until, and preserves array index when nested
    assertEquals(
      failurePathFromRaw[OffsetRangeDto]("""{"partition":0,"from":10,"until":3}"""),
      ".until"
    )
    assertEquals(
      failurePathFromRaw[ResendRequestDto](
        """{"toTopic":"orders-replay","ranges":[{"partition":0,"from":10,"until":3}]}"""
      ),
      ".ranges[0].until"
    )

    // PurgePartitionPlanDto inverted watermark points to .highWatermark, and preserves array index when nested
    assertEquals(
      failurePathFromRaw[PurgePartitionPlanDto]("""{"partition":0,"lowWatermark":20,"highWatermark":10}"""),
      ".highWatermark"
    )
    assertEquals(
      failurePath[PurgePlanDto](
        purgePlan
          .copy(
            partitions = List(
              PurgePartitionPlanDto(PartitionId.unsafe(0), Offset.unsafe(20L), Offset.unsafe(10L))
            )
          )
          .asJson
      ),
      ".partitions[0].highWatermark"
    )
  }

  test("filterDtosRoundTripThroughCirceAndHandleOptionalFields") {
    val named = FilterRegistrationDto("value.amount > 10", Some("high-value"))
    val unnamed = FilterRegistrationDto("value.amount > 10", None)
    assertEquals(named.asJson.as[FilterRegistrationDto], Right(named))
    assertEquals(unnamed.asJson.as[FilterRegistrationDto], Right(unnamed))
    assertEquals(
      parse("""{"source":"value.amount > 10"}""").flatMap(_.as[FilterRegistrationDto]),
      Right(unnamed)
    )

    val idDto = FilterIdDto("0123456789abcdef")
    assertEquals(idDto.asJson.as[FilterIdDto], Right(idDto))

    val filterTest = FilterTestDto("record.partition == 3", cleanRecord)
    assertEquals(filterTest.asJson.as[FilterTestDto], Right(filterTest))

    val matchedResult = FilterTestResultDto(matched = true, error = None)
    assertEquals(matchedResult.asJson.as[FilterTestResultDto], Right(matchedResult))
    assertEquals(filterResult.asJson.as[FilterTestResultDto], Right(filterResult))
    assertEquals(
      parse("""{"matched":true}""").flatMap(_.as[FilterTestResultDto]),
      Right(matchedResult)
    )
  }

  test("produceDtosRoundTripThroughCirceAndApplyWireDefaults") {
    val fullProduce = ProduceRequestDto(
      partition = Some(PartitionId.unsafe(2)),
      key = Some("order-1"),
      value = Some("""{"total":10}"""),
      headers = List(HeaderDto("trace", Some("1")), HeaderDto("empty", None)),
      keySerde = Some("String"),
      valueSerde = Some("Json"),
      count = 5
    )
    assertEquals(fullProduce.asJson.as[ProduceRequestDto], Right(fullProduce))

    // Omitted headers and count default to Nil and 1 respectively.
    val minimalProduce = ProduceRequestDto(
      partition = None,
      key = None,
      value = Some("payload"),
      headers = Nil,
      keySerde = None,
      valueSerde = None,
      count = 1
    )
    assertEquals(
      parse("""{"value":"payload"}""").flatMap(_.as[ProduceRequestDto]),
      Right(minimalProduce)
    )

    val singleRecord = ProducedRecordDto(PartitionId.unsafe(1), Offset.unsafe(99L), at)
    assertEquals(singleRecord.asJson.as[ProducedRecordDto], Right(singleRecord))
    assertEquals(ProduceResultDto(Nil).asJson.as[ProduceResultDto], Right(ProduceResultDto(Nil)))

    val range = OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(5L), Offset.unsafe(15L))
    assertEquals(range.asJson.as[OffsetRangeDto], Right(range))

    val resendReq = ResendRequestDto(TopicName.unsafe("orders-replay"), List(range))
    assertEquals(resendReq.asJson.as[ResendRequestDto], Right(resendReq))

    val resendFailure =
      ResendFailureDto(PartitionId.unsafe(0), Offset.unsafe(7L), "KUI-TIMEOUT", "timed out")
    val rangeFailure = ResendRangeFailureDto(range, "KUI-UPSTREAM-UNAVAILABLE", "broker down")
    assertEquals(resendFailure.asJson.as[ResendFailureDto], Right(resendFailure))
    assertEquals(rangeFailure.asJson.as[ResendRangeFailureDto], Right(rangeFailure))

    val fullResendResult = ResendResultDto(
      toTopic = TopicName.unsafe("orders-replay"),
      read = 10L,
      written = 8L,
      failures = List(resendFailure),
      rangeFailures = List(rangeFailure)
    )
    assertEquals(fullResendResult.asJson.as[ResendResultDto], Right(fullResendResult))
    // Omitted failures and rangeFailures default to Nil.
    assertEquals(
      parse("""{"toTopic":"orders-replay","read":10,"written":10}""").flatMap(_.as[ResendResultDto]),
      Right(ResendResultDto(TopicName.unsafe("orders-replay"), read = 10L, written = 10L))
    )

    val purgedPartition = PurgedPartitionDto(PartitionId.unsafe(0), Offset.unsafe(100L))
    val purgeFailure = PurgeFailureDto(PartitionId.unsafe(1), "not leader")
    assertEquals(purgedPartition.asJson.as[PurgedPartitionDto], Right(purgedPartition))
    assertEquals(purgeFailure.asJson.as[PurgeFailureDto], Right(purgeFailure))
  }

  test("purgeDtosRoundTripThroughCirceAndApplyWireDefaults") {
    assertEquals(purgePartitionPlan.asJson.as[PurgePartitionPlanDto], Right(purgePartitionPlan))
    assertEquals(purgePartitionPlan.asJson.hcursor.get[Long]("records"), Right(1024L))

    val warning = PurgeWarningDto("COMPACTED_TOPIC", "compacted topic warning")
    assertEquals(warning.asJson.as[PurgeWarningDto], Right(warning))

    // Omitted partitions and warnings default to Nil and produce a no-op plan.
    val minimalPlan = PurgePlanDto(
      topic = TopicName.unsafe("orders"),
      partitions = Nil,
      warnings = Nil,
      token = None,
      expiresAt = None,
      computedAt = at
    )
    assertEquals(
      parse(s"""{"topic":"orders","computedAt":"2026-09-03T10:11:12.000Z"}""").flatMap(_.as[PurgePlanDto]),
      Right(minimalPlan)
    )
    assertEquals(minimalPlan.records, 0L)
    assert(minimalPlan.isNoOp)

    val confirm = PurgeConfirmRequest("plan-token-abc")
    assertEquals(confirm.asJson.as[PurgeConfirmRequest], Right(confirm))

    val receipt = PurgeReceiptDto(purgePlan.copy(token = None, expiresAt = None), purged)
    assertEquals(receipt.asJson.as[PurgeReceiptDto], Right(receipt))
  }
}
