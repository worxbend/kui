package kui.topic.contract

import java.time.Instant

import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{Decoder, Encoder, Json}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import sttp.tapir.{FieldName, Schema as TapirSchema, SchemaType}

import kui.contracts.ErrorEnvelope.given
import kui.contracts.Section
import kui.contracts.capability.ReasonCode
import kui.contracts.paging.{PageDto, PageInfo}
import kui.contracts.topic.*
import kui.kernel.{BrokerId, ClusterId, PartitionId, TopicName, ValidationError}
import kui.topic.contract.dto.*

/** That each response envelope is exactly the document committed beside it, and that the failure shapes a
  * real cluster produces are among those documents rather than only the happy one.
  *
  * Cross-compiled: the same assertions run under Node, which is what makes "the browser decodes what the
  * service encodes" a fact rather than a hope.
  */
final class TopicResponsesSuite extends ScalaCheckSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")

  private val ordersRow = TopicRowDto(
    name = TopicName.unsafe("orders"),
    internal = false,
    partitionCount = 12,
    replicationFactor = Some(3),
    outOfSyncReplicas = 0,
    offlinePartitions = 0,
    messageCount = Some(1234567L),
    sizeBytes = Some(9483264L),
    produceRate = Some(1204.5d),
    cleanupPolicy = Some("delete")
  )

  /** A topic with a partition that has no leader. Its message count is absent, not zero and not the sum of
    * the partitions that did answer: "empty" ends an investigation and "unknown" starts one.
    *
    * Its rate is absent for the same reason one level along — a leaderless partition reports no end offset,
    * so there is no total to difference — and its cleanup policy is absent for an unrelated one: the batched
    * `describeConfigs` behind the scrape did not cover it. Two absences with two causes on one row is the
    * shape the list has to be able to render, which is why the golden carries it.
    */
  private val dlqRow = TopicRowDto(
    name = TopicName.unsafe("payments.dlq"),
    internal = false,
    partitionCount = 3,
    replicationFactor = Some(3),
    outOfSyncReplicas = 2,
    offlinePartitions = 1,
    messageCount = None,
    sizeBytes = Some(41984L),
    produceRate = None,
    cleanupPolicy = None
  )

  private val topics =
    TopicsResponse(
      Section.Ok(PageDto(List(ordersRow, dlqRow), PageInfo(1, 25, Some(2L), None)), at),
      incompleteTopics = 1
    )

  private val staleTopics =
    TopicsResponse(
      Section.Stale(
        PageDto(List(ordersRow), PageInfo(1, 25, Some(1L), None)),
        at,
        ReasonCode.UpstreamTimeout
      ),
      incompleteTopics = 0
    )

  private val unavailableTopics =
    TopicsResponse(
      Section.Unavailable(
        ReasonCode.UpstreamUnavailable,
        "no snapshot of prod-eu has been taken yet",
        Some(Instant.parse("2026-09-03T10:10:00Z"))
      ),
      incompleteTopics = 0
    )

  private val healthyPartition = PartitionDto(
    partition = PartitionId.unsafe(0),
    leader = Some(BrokerId.unsafe(1)),
    replicas = List(
      ReplicaDto(BrokerId.unsafe(1), leader = true, inSync = true),
      ReplicaDto(BrokerId.unsafe(2), leader = false, inSync = true)
    ),
    earliestOffset = Some(0L),
    latestOffset = Some(617283L),
    messageCount = Some(617283L),
    sizeBytes = Some(4741632L)
  )

  private val offlinePartition = PartitionDto(
    partition = PartitionId.unsafe(1),
    leader = None,
    replicas = List(ReplicaDto(BrokerId.unsafe(3), leader = false, inSync = false)),
    earliestOffset = None,
    latestOffset = None,
    messageCount = None,
    sizeBytes = Some(4741632L)
  )

  private val detail = TopicDetailResponse(
    Section.Ok(
      TopicDetailDto(
        row = ordersRow.copy(
          partitionCount = 2,
          outOfSyncReplicas = 1,
          offlinePartitions = 1,
          messageCount = None,
          // One partition of this topic has no leader, so there is no end-offset total to difference and
          // the rate refuses with the count. The policy does not: it comes from `describeConfigs`, which
          // answered, and losing a field a cluster gave you is a choice with no upside.
          produceRate = None
        ),
        partitions = List(healthyPartition, offlinePartition),
        cleanupPolicy = Some("delete"),
        segmentCount = Some(24)
      ),
      at
    ),
    partitionsTruncated = false
  )

  private val config = TopicConfigResponse(
    Section.Ok(
      TopicConfigViewDto.Entries(
        List(
          TopicConfigEntryDto(
            name = "cleanup.policy",
            value = Some("delete"),
            defaultValue = Some("delete"),
            source = "default",
            sensitive = false,
            readOnly = false,
            documentation = None
          ),
          TopicConfigEntryDto(
            name = "retention.ms",
            value = Some("604800000"),
            defaultValue = Some("-1"),
            source = "dynamic-topic",
            sensitive = false,
            readOnly = false,
            documentation = Some("How long a log segment is kept before being discarded")
          )
        )
      ),
      at
    )
  )

  private val configNotPermitted = TopicConfigResponse(
    Section.Ok(
      TopicConfigViewDto.NotPermitted(
        "the cluster refused describeConfigs for topic 'orders': TopicAuthorizationException"
      ),
      at
    )
  )

  private val partitions = PartitionsResponse(Section.Ok(List(healthyPartition), at))

  /** The statistics of a cluster with one topic the scrape could not describe.
    *
    * The count is the whole cluster's, because `listTopics` answered and being unable to describe a topic is
    * not being unable to see it. The two sums are absent, because KUI does not know how many partitions or
    * bytes that topic has and a sum over the rest is a number that looks measured and is too small.
    */
  private val statistics = TopicStatisticsResponse(
    Section.Ok(
      TopicStatisticsDto(
        topicCount = 128,
        partitionCount = None,
        sizeBytes = None,
        incompleteTopics = 1
      ),
      at
    )
  )

  private val names = TopicNamesResponse(
    Section.Ok(
      List("__consumer_offsets", "orders", "payments.dlq").map(TopicName.unsafe),
      at
    )
  )

  private val refresh = RefreshAcceptedDto(ClusterId.unsafe("prod-eu"), at)

  private def assertGolden(name: String, document: String, encoded: Json): Unit =
    assertNoDiff(
      encoded.spaces2,
      parse(document).fold(failure => fail(s"$name is not JSON: ${failure.message}"), _.spaces2)
    )

  test("the topic list is exactly its golden document, unknown message count and all") {
    assertGolden("topics-response.json", GoldenDocuments.topicsResponse, topics.asJson)
    assertEquals(parse(GoldenDocuments.topicsResponse).flatMap(_.as[TopicsResponse]), Right(topics))
  }

  test("a stale list carries its rows, the time they were fetched and the real reason") {
    // TIMEOUT, not UPSTREAM_UNAVAILABLE. A slow cluster and a gone cluster get different remedies, and
    // M1's cluster service collapsed the two into one code (CLAPI-004 deviation 2).
    assertGolden("topics-response-stale.json", GoldenDocuments.topicsResponseStale, staleTopics.asJson)
    assertEquals(
      parse(GoldenDocuments.topicsResponseStale).flatMap(_.as[TopicsResponse]),
      Right(staleTopics)
    )
    assertEquals(staleTopics.topics.toOption.map(_.items.size), Some(1))
  }

  test("a never-scraped cluster is an unavailable section, not an empty page") {
    assertGolden(
      "topics-response-unavailable.json",
      GoldenDocuments.topicsResponseUnavailable,
      unavailableTopics.asJson
    )
    assertEquals(
      parse(GoldenDocuments.topicsResponseUnavailable).flatMap(_.as[TopicsResponse]),
      Right(unavailableTopics)
    )
    assertEquals(unavailableTopics.topics.toOption, None)
  }

  test("incompleteTopics is outside the section, so a stale page still reports it") {
    // It describes the data being shown, and the data being shown is the stale snapshot.
    val stale = staleTopics.copy(incompleteTopics = 7)

    assertEquals(stale.asJson.hcursor.get[Int]("incompleteTopics"), Right(7))
    assertEquals(stale.asJson.as[TopicsResponse], Right(stale))
  }

  test("a leaderless partition has a null leader and no count, on the row and on the partition") {
    assertGolden("topic-detail-response.json", GoldenDocuments.topicDetailResponse, detail.asJson)
    assertEquals(parse(GoldenDocuments.topicDetailResponse).flatMap(_.as[TopicDetailResponse]), Right(detail))

    val decoded = detail.topic.toOption.getOrElse(fail("the detail section should carry data"))
    assertEquals(decoded.partitions.map(_.leader), List(Some(BrokerId.unsafe(1)), None))
    assertEquals(decoded.partitions.map(_.messageCount), List(Some(617283L), None))
    assertEquals(decoded.row.messageCount, None)
  }

  test("partitionsTruncated is sent, not derived from the number of partitions") {
    // A topic with exactly the embedded limit is not truncated, and a reader deriving the flag from the
    // list's length would say that it was.
    val truncated = detail.copy(partitionsTruncated = true)

    assertEquals(truncated.asJson.hcursor.get[Boolean]("partitionsTruncated"), Right(true))
    assertEquals(truncated.asJson.as[TopicDetailResponse], Right(truncated))
    assertEquals(TopicDetailResponse.EmbeddedPartitionLimit, 500)
  }

  test("a settings view carries its entries") {
    assertGolden("topic-config-response.json", GoldenDocuments.topicConfigResponse, config.asJson)
    assertEquals(parse(GoldenDocuments.topicConfigResponse).flatMap(_.as[TopicConfigResponse]), Right(config))
  }

  test("a caller who may not read the settings gets a not_permitted view, not an empty table") {
    assertGolden(
      "topic-config-not-permitted.json",
      GoldenDocuments.topicConfigNotPermitted,
      configNotPermitted.asJson
    )
    assertEquals(
      parse(GoldenDocuments.topicConfigNotPermitted).flatMap(_.as[TopicConfigResponse]),
      Right(configNotPermitted)
    )

    // The distinction the type exists for: an empty entries view and a refusal are different documents.
    val empty = TopicConfigResponse(Section.Ok(TopicConfigViewDto.Entries(Nil), at))
    assertNotEquals(empty.asJson, configNotPermitted.asJson)
    assertEquals(empty.config.toOption.map(_.status), Some("entries"))
    assertEquals(configNotPermitted.config.toOption.map(_.status), Some("not_permitted"))
  }

  test("an unknown settings status is a decode failure, not an empty table") {
    val unknown = Json.obj(
      "config" -> Json.obj(
        "status" -> Json.fromString("ok"),
        "data" -> Json.obj("status" -> Json.fromString("someday")),
        "fetchedAt" -> at.asJson
      )
    )

    assert(unknown.as[TopicConfigResponse].isLeft, unknown.as[TopicConfigResponse].toString)
  }

  test("unknown TopicConfigViewDto status bounds oversized input and escapes control characters") {
    val oversized = "z" * 512
    val oversizedResult = Json.obj("status" -> Json.fromString(oversized)).as[TopicConfigViewDto]
    oversizedResult match {
      case Left(failure) =>
        assert(failure.message.contains(ValidationError.preview(oversized)), failure.message)
        assert(!failure.message.contains(oversized), failure.message)
      case Right(other) =>
        fail(s"expected decoding failure for oversized status, got $other")
    }

    val control = "bad\r\n\t\u001b[31mred"
    val controlResult = Json.obj("status" -> Json.fromString(control)).as[TopicConfigViewDto]
    controlResult match {
      case Left(failure) =>
        assert(failure.message.contains(ValidationError.preview(control)), failure.message)
        assert(!failure.message.contains("\r"), failure.message)
        assert(!failure.message.contains("\n"), failure.message)
        assert(!failure.message.contains("\u001b"), failure.message)
      case Right(other) =>
        fail(s"expected decoding failure for control-char status, got $other")
    }
  }

  test("a sensitive settings key never carries its value, whatever the producer put in the field") {
    // Enforced by `TopicConfigEntryDto`'s own encoder, asserted here on the text because this is the
    // document that leaves the process.
    val secret = TopicConfigResponse(
      Section.Ok(
        TopicConfigViewDto.Entries(
          List(
            TopicConfigEntryDto(
              name = "ssl.key.password",
              value = Some("SENTINEL-c0ffee"),
              defaultValue = None,
              source = "dynamic-topic",
              sensitive = true,
              readOnly = true,
              documentation = None
            )
          )
        ),
        at
      )
    )

    assert(!secret.asJson.noSpaces.contains("SENTINEL-c0ffee"), secret.asJson.noSpaces)
  }

  test("every partition of a topic is one section, so a failed read is not an empty table") {
    assertGolden("partitions-response.json", GoldenDocuments.partitionsResponse, partitions.asJson)
    assertEquals(
      parse(GoldenDocuments.partitionsResponse).flatMap(_.as[PartitionsResponse]),
      Right(partitions)
    )
  }

  test("the statistics count every topic and refuse the sums the scrape could not complete") {
    assertGolden("topic-statistics.json", GoldenDocuments.topicStatistics, statistics.asJson)
    assertEquals(
      parse(GoldenDocuments.topicStatistics).flatMap(_.as[TopicStatisticsResponse]),
      Right(statistics)
    )

    // On the text, because this is the pair a screen renders as "128 topics" over two em dashes rather than
    // as "128 topics, 0 partitions" — and a zero here would be the reassuring wrong number.
    val json = statistics.asJson.noSpaces
    assert(json.contains("\"partitionCount\":null"), json)
    assert(!json.contains("\"partitionCount\":0"), json)
  }

  test("the names index carries internal topics, because the browser's fold is what hides them") {
    assertGolden("topic-names.json", GoldenDocuments.topicNames, names.asJson)
    assertEquals(parse(GoldenDocuments.topicNames).flatMap(_.as[TopicNamesResponse]), Right(names))
    assertEquals(names.names.toOption.map(_.size), Some(3))
  }

  test("a refresh acceptance carries the time the request was taken") {
    assertGolden("refresh-accepted.json", GoldenDocuments.refreshAccepted, refresh.asJson)
    assertEquals(parse(GoldenDocuments.refreshAccepted).flatMap(_.as[RefreshAcceptedDto]), Right(refresh))
  }

  test("every response round-trips") {
    assertEquals(topics.asJson.as[TopicsResponse], Right(topics))
    assertEquals(staleTopics.asJson.as[TopicsResponse], Right(staleTopics))
    assertEquals(unavailableTopics.asJson.as[TopicsResponse], Right(unavailableTopics))
    assertEquals(detail.asJson.as[TopicDetailResponse], Right(detail))
    assertEquals(config.asJson.as[TopicConfigResponse], Right(config))
    assertEquals(configNotPermitted.asJson.as[TopicConfigResponse], Right(configNotPermitted))
    assertEquals(partitions.asJson.as[PartitionsResponse], Right(partitions))
    assertEquals(statistics.asJson.as[TopicStatisticsResponse], Right(statistics))
    assertEquals(names.asJson.as[TopicNamesResponse], Right(names))
    assertEquals(refresh.asJson.as[RefreshAcceptedDto], Right(refresh))
  }

  test("the page total is what the producer counted, and pageCount is derived from it") {
    // The reference product's defect, at the wire level: it computes its page count before its
    // internal-topic filter, so hiding internal topics leaves "Page 1 of 3" over one page of rows.
    // `PageInfo` has no pageCount field to disagree with the total (`research/kafbat/api-analysis.md` §3.3).
    val page = topics.topics.toOption.getOrElse(fail("the list section should carry a page")).page

    assertEquals(page.totalItems, Some(2L))
    assertEquals(page.pageCount, Some(1))
    assertEquals(
      topics.asJson.hcursor.downField("topics").downField("data").downField("page").keys.map(_.toList),
      Some(List("page", "pageSize", "totalItems", "pageCount", "nextPageToken"))
    )
  }

  // ------------------------------------------------------------------------------------- schema alignment

  private def productOf[A](schema: TapirSchema[A]): SchemaType.SProduct[A] =
    schema.schemaType match {
      case product: SchemaType.SProduct[A] @unchecked => product
      case other => fail(s"expected a product schema, got $other")
    }

  private def assertFieldsAlign[A: Encoder](value: A)(using schema: TapirSchema[A]): Unit = {
    val written = value.asJson.asObject.map(_.keys.toSet).getOrElse(fail("expected a JSON object"))
    val described = productOf(schema).fields.map(_.name.name).toSet
    assertEquals(described, written)
  }

  test("TopicConfigViewDto publishes a discriminated coproduct schema aligned with its codec") {
    val schema = summon[TapirSchema[TopicConfigViewDto]]
    assertEquals(schema.name, Some(TapirSchema.SName("kui.topic.contract.dto.TopicConfigViewDto")))

    schema.schemaType match {
      case cp: SchemaType.SCoproduct[TopicConfigViewDto] @unchecked =>
        val disc = cp.discriminator.getOrElse(fail("expected discriminator on TopicConfigViewDto schema"))
        assertEquals(disc.name, FieldName("status"))
        assertEquals(disc.mapping.keySet, Set("entries", "not_permitted"))

        val byName = cp.subtypes.flatMap(sub => sub.name.map(_.fullName -> sub)).toMap
        val entriesSchema =
          byName.getOrElse(
            "kui.topic.contract.dto.TopicConfigViewDto.Entries",
            fail("missing Entries subtype")
          )
        val notPermittedSchema =
          byName.getOrElse(
            "kui.topic.contract.dto.TopicConfigViewDto.NotPermitted",
            fail("missing NotPermitted subtype")
          )

        val entriesProduct = productOf(entriesSchema)
        val entriesWritten =
          (TopicConfigViewDto.Entries(Nil): TopicConfigViewDto).asJson.asObject.get.keys.toSet
        assertEquals(entriesProduct.fields.map(_.name.name).toSet, entriesWritten)
        assertEquals(
          entriesProduct.fields.find(_.name.name == "status").map(_.schema.isOptional),
          Some(false)
        )
        assertEquals(entriesProduct.fields.find(_.name.name == "values").map(_.schema.isOptional), Some(true))

        val notPermittedProduct = productOf(notPermittedSchema)
        val notPermittedWritten =
          (TopicConfigViewDto.NotPermitted("denied"): TopicConfigViewDto).asJson.asObject.get.keys.toSet
        assertEquals(notPermittedProduct.fields.map(_.name.name).toSet, notPermittedWritten)
        assertEquals(
          notPermittedProduct.fields.find(_.name.name == "status").map(_.schema.isOptional),
          Some(false)
        )
        assertEquals(
          notPermittedProduct.fields.find(_.name.name == "detail").map(_.schema.isOptional),
          Some(false)
        )

        assertEquals(
          cp.subtypeSchema(TopicConfigViewDto.Entries(Nil)).flatMap(_.schema.name),
          entriesSchema.name
        )
        assertEquals(
          cp.subtypeSchema(TopicConfigViewDto.NotPermitted("denied")).flatMap(_.schema.name),
          notPermittedSchema.name
        )

      case other =>
        fail(s"expected SCoproduct for TopicConfigViewDto, got $other")
    }
  }

  test("every response product DTO schema describes exactly the fields its codec writes") {
    assertFieldsAlign(topics)
    assertFieldsAlign(detail)
    assertFieldsAlign(config)
    assertFieldsAlign(partitions)
    assertFieldsAlign(
      TopicStatisticsDto(topicCount = 128, partitionCount = None, sizeBytes = None, incompleteTopics = 1)
    )
    assertFieldsAlign(statistics)
    assertFieldsAlign(names)
    assertFieldsAlign(refresh)
  }

  // ----------------------------------------------------------------------------- ScalaCheck round-trips

  private val instantGen: Gen[Instant] =
    Gen.choose(0L, 4_000_000_000_000L).map(Instant.ofEpochMilli)

  private val slugGen: Gen[ClusterId] =
    for {
      first <- Gen.alphaLowerChar
      middle <- Gen.listOfN(5, Gen.oneOf(Gen.alphaLowerChar, Gen.numChar, Gen.const('-')))
      last <- Gen.alphaLowerChar
    } yield ClusterId.unsafe((first :: middle ::: List(last)).mkString)

  private val topicNameGen: Gen[TopicName] =
    for {
      head <- Gen.alphaChar
      tail <- Gen.listOfN(6, Gen.oneOf(Gen.alphaNumChar, Gen.const('.'), Gen.const('_'), Gen.const('-')))
    } yield TopicName.unsafe((head :: tail).mkString)

  private val reasonCodeGen: Gen[ReasonCode] =
    Gen.oneOf(ReasonCode.values.toSeq)

  private def sectionGen[A](dataGen: Gen[A]): Gen[Section[A]] =
    Gen.oneOf(
      for {
        data <- dataGen
        fetchedAt <- instantGen
      } yield Section.Ok(data, fetchedAt),
      for {
        data <- dataGen
        fetchedAt <- instantGen
        reason <- reasonCodeGen
      } yield Section.Stale(data, fetchedAt, reason),
      for {
        reason <- reasonCodeGen
        msg <- Gen.alphaNumStr
        since <- Gen.option(instantGen)
      } yield Section.Unavailable(reason, msg, since),
      Gen.const(Section.Forbidden),
      Gen.const(Section.NotConfigured)
    )

  private val configEntryGen: Gen[TopicConfigEntryDto] =
    for {
      name <- Gen.nonEmptyListOf(Gen.alphaLowerChar).map(_.take(12).mkString)
      sensitive <- Gen.oneOf(true, false)
      // Sensitive entries redact both `value` and `defaultValue` to None on encode by design.
      value <- if sensitive then Gen.const(None) else Gen.option(Gen.alphaNumStr)
      defaultValue <- if sensitive then Gen.const(None) else Gen.option(Gen.alphaNumStr)
      source <- Gen.oneOf("default", "dynamic-topic", "static-broker")
      readOnly <- Gen.oneOf(true, false)
      doc <- Gen.option(Gen.alphaNumStr)
    } yield TopicConfigEntryDto(name, value, defaultValue, source, sensitive, readOnly, doc)

  private val configViewGen: Gen[TopicConfigViewDto] =
    Gen.oneOf(
      Gen.listOfN(3, configEntryGen).map(TopicConfigViewDto.Entries(_)),
      Gen.alphaNumStr.map(TopicConfigViewDto.NotPermitted(_))
    )

  private val replicaGen: Gen[ReplicaDto] =
    for {
      broker <- Gen.choose(0, 100).map(BrokerId.unsafe)
      leader <- Gen.oneOf(true, false)
      inSync <- Gen.oneOf(true, false)
    } yield ReplicaDto(broker, leader, inSync)

  private val partitionGen: Gen[PartitionDto] =
    for {
      id <- Gen.choose(0, 128).map(PartitionId.unsafe)
      leader <- Gen.option(Gen.choose(0, 100).map(BrokerId.unsafe))
      replicas <- Gen.listOfN(2, replicaGen)
      earliest <- Gen.option(Gen.choose(0L, 1_000_000L))
      latest <- Gen.option(Gen.choose(0L, 1_000_000L))
      count <- Gen.option(Gen.choose(0L, 1_000_000L))
      size <- Gen.option(Gen.choose(0L, 1_000_000L))
    } yield PartitionDto(id, leader, replicas, earliest, latest, count, size)

  private val rowGen: Gen[TopicRowDto] =
    for {
      name <- topicNameGen
      internal <- Gen.oneOf(true, false)
      partitions <- Gen.choose(1, 100)
      rf <- Gen.option(Gen.choose(1, 5))
      oos <- Gen.choose(0, 10)
      offline <- Gen.choose(0, 10)
      msgs <- Gen.option(Gen.choose(0L, 1_000_000L))
      size <- Gen.option(Gen.choose(0L, 1_000_000L))
      rate <- Gen.option(Gen.choose(0, 100_000).map(_.toDouble / 10.0))
      policy <- Gen.option(Gen.oneOf("delete", "compact", "compact,delete"))
    } yield TopicRowDto(name, internal, partitions, rf, oos, offline, msgs, size, rate, policy)

  private val statisticsDtoGen: Gen[TopicStatisticsDto] =
    for {
      topicCount <- Gen.choose(0, 10_000)
      partitionCount <- Gen.option(Gen.choose(0L, 1_000_000L))
      sizeBytes <- Gen.option(Gen.choose(0L, 1_000_000_000L))
      incomplete <- Gen.choose(0, 100)
    } yield TopicStatisticsDto(topicCount, partitionCount, sizeBytes, incomplete)

  private def assertRoundTrip[A: {Encoder, Decoder}](value: A): Unit =
    assertEquals(value.asJson.as[A], Right(value))

  property("TopicConfigViewDto and TopicConfigResponse round-trip through Circe") {
    forAll(configViewGen, sectionGen(configViewGen)) { (view, section) =>
      assertRoundTrip(view)
      assertRoundTrip(TopicConfigResponse(section))
    }
  }

  property("TopicsResponse, TopicDetailResponse, and PartitionsResponse round-trip through Circe") {
    val pageGen = for {
      rows <- Gen.listOfN(2, rowGen)
      page <- Gen.choose(1, 20)
      pageSize <- Gen.choose(1, 100)
      total <- Gen.option(Gen.choose(0L, 10_000L))
    } yield PageDto(rows, PageInfo(page, pageSize, total, None))

    val detailGen = for {
      row <- rowGen
      parts <- Gen.listOfN(2, partitionGen)
      policy <- Gen.option(Gen.oneOf("delete", "compact"))
      segments <- Gen.option(Gen.choose(0, 10_000))
    } yield TopicDetailDto(row, parts, policy, segments)

    forAll(
      sectionGen(pageGen),
      Gen.choose(0, 50),
      sectionGen(detailGen),
      Gen.oneOf(true, false),
      sectionGen(Gen.listOfN(2, partitionGen))
    ) { (topicsSection, incomplete, detailSection, truncated, partsSection) =>
      assertRoundTrip(TopicsResponse(topicsSection, incomplete))
      assertRoundTrip(TopicDetailResponse(detailSection, truncated))
      assertRoundTrip(PartitionsResponse(partsSection))
    }
  }

  property("TopicStatisticsResponse, TopicNamesResponse, and RefreshAcceptedDto round-trip through Circe") {
    forAll(
      sectionGen(statisticsDtoGen),
      sectionGen(Gen.listOfN(3, topicNameGen)),
      slugGen,
      instantGen
    ) { (statsSection, namesSection, clusterId, requestedAt) =>
      assertRoundTrip(TopicStatisticsResponse(statsSection))
      assertRoundTrip(TopicNamesResponse(namesSection))
      assertRoundTrip(RefreshAcceptedDto(clusterId, requestedAt))
    }
  }
}
