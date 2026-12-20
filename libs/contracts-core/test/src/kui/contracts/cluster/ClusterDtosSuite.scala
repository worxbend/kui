package kui.contracts.cluster

import java.time.Instant

import io.circe.parser.parse
import io.circe.syntax.*
import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.contracts.Section
import kui.contracts.capability.ReasonCode
import kui.kernel.{BrokerId, ClusterId, KafkaClusterId}

/** That the cluster wire shapes are the same on both platforms, decode what a real cluster produces, and
  * carry no secret.
  *
  * The suite is cross-compiled: it runs unchanged under Node, which is the only way to be sure the browser
  * decodes what the server encodes rather than something that merely looks similar.
  */
final class ClusterDtosSuite extends ScalaCheckSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")

  private val security = ClusterSecurityDto(
    protocol = "SASL_SSL",
    mechanism = Some("SCRAM-SHA-512"),
    truststoreConfigured = true,
    keystoreConfigured = false
  )

  private val summary = ClusterSummaryDto(
    kafkaClusterId = Some(KafkaClusterId.unsafe("MkU3OEVBNTcwNTJENDM2Qk")),
    version = Some("4.0.0"),
    controllerId = Some(BrokerId.unsafe(1)),
    controllerKind = ClusterSummaryDto.KRaft,
    brokerCount = 3,
    onlinePartitionCount = None,
    offlinePartitionCount = None,
    underReplicatedPartitionCount = None,
    totalDiskUsageBytes = Some(549755813888L),
    features = List("DESCRIBE_LOG_DIRS", "DESCRIBE_QUORUM"),
    scrapedAt = at
  )

  private val row = ClusterRowDto(
    id = ClusterId.unsafe("prod-eu"),
    name = "Production EU",
    readOnly = false,
    bootstrapServers = "broker-1.example.com:9093,broker-2.example.com:9093",
    security = security,
    summary = Section.Ok(summary, at)
  )

  private val broker = BrokerDto(
    id = BrokerId.unsafe(1),
    host = "broker-1.example.com",
    port = 9093,
    rack = Some("eu-west-1a"),
    isController = true,
    partitionCount = None,
    leaderCount = None,
    replicaCount = Some(42),
    replicaSkewPercent = Some(3.5d),
    leaderSkewPercent = None,
    diskUsageBytes = Some(183251937970L),
    segmentCount = Some(128)
  )

  private val configEntry = BrokerConfigEntryDto(
    name = "log.retention.hours",
    value = Some("168"),
    source = "STATIC_BROKER_CONFIG",
    isSensitive = false,
    isReadOnly = true,
    documentation = Some("The number of hours to keep a log file before deleting it"),
    synonyms = List("log.retention.hours", "log.retention.ms")
  )

  private val logDir = LogDirDto(
    brokerId = BrokerId.unsafe(1),
    path = "/var/lib/kafka/data",
    error = None,
    totalBytes = Some(549755813888L),
    usableBytes = Some(366503875925L),
    topicCount = 12,
    partitionCount = 48,
    replicas = List(
      LogDirReplicaDto("orders", 0, 128849018880L, 0L, isFuture = false),
      LogDirReplicaDto("orders", 1, 64424509440L, 512L, isFuture = false),
      LogDirReplicaDto("payments", 3, 1073741824L, 0L, isFuture = true)
    )
  )

  private val quorum = QuorumDto(
    leaderId = BrokerId.unsafe(1),
    leaderEpoch = 7L,
    highWatermark = 4096L,
    voters = List(
      QuorumMemberDto(
        replicaId = BrokerId.unsafe(1),
        logEndOffset = 4096L,
        lag = 0L,
        isLeader = true,
        isVoter = true,
        lastFetch = None,
        lastCaughtUp = Some(at)
      ),
      QuorumMemberDto(
        replicaId = BrokerId.unsafe(2),
        logEndOffset = 4094L,
        lag = 2L,
        isLeader = false,
        isVoter = true,
        lastFetch = Some(Instant.parse("2026-09-03T10:11:12.250Z")),
        lastCaughtUp = Some(at)
      )
    ),
    observers = List(
      QuorumMemberDto(
        replicaId = BrokerId.unsafe(3),
        logEndOffset = 4090L,
        lag = 6L,
        isLeader = false,
        isVoter = false,
        lastFetch = Some(at),
        lastCaughtUp = None
      )
    )
  )

  private def normalised(raw: String): String =
    parse(raw).fold(failure => fail(s"the golden document is not JSON: ${failure.message}"), _.spaces2)

  // `everyGoldenDocumentDecodes`, one case per file: a failure names the file it came from.
  List(
    "cluster-security.json" -> (ClusterGoldenDocuments.clusterSecurity, security.asJson),
    "cluster-summary.json" -> (ClusterGoldenDocuments.clusterSummary, summary.asJson),
    "cluster-row.json" -> (ClusterGoldenDocuments.clusterRow, row.asJson),
    "broker.json" -> (ClusterGoldenDocuments.broker, broker.asJson),
    "broker-config-entry.json" -> (ClusterGoldenDocuments.brokerConfigEntry, configEntry.asJson),
    "log-dir.json" -> (ClusterGoldenDocuments.logDir, logDir.asJson),
    "quorum.json" -> (ClusterGoldenDocuments.quorum, quorum.asJson)
  ).foreach { case (file, (document, encoded)) =>
    test(s"everyGoldenDocumentDecodes: $file is exactly what the encoder writes") {
      assertNoDiff(encoded.spaces2, normalised(document))
    }
  }

  test("everyGoldenDocumentDecodes: each document decodes back to the value it was written from") {
    assertEquals(
      parse(ClusterGoldenDocuments.clusterSecurity).flatMap(_.as[ClusterSecurityDto]),
      Right(security)
    )
    assertEquals(
      parse(ClusterGoldenDocuments.clusterSummary).flatMap(_.as[ClusterSummaryDto]),
      Right(summary)
    )
    assertEquals(parse(ClusterGoldenDocuments.clusterRow).flatMap(_.as[ClusterRowDto]), Right(row))
    assertEquals(parse(ClusterGoldenDocuments.broker).flatMap(_.as[BrokerDto]), Right(broker))
    assertEquals(
      parse(ClusterGoldenDocuments.brokerConfigEntry).flatMap(_.as[BrokerConfigEntryDto]),
      Right(configEntry)
    )
    assertEquals(parse(ClusterGoldenDocuments.logDir).flatMap(_.as[LogDirDto]), Right(logDir))
    assertEquals(parse(ClusterGoldenDocuments.quorum).flatMap(_.as[QuorumDto]), Right(quorum))
  }

  private val instants: Gen[Instant] =
    Gen.choose(0L, 4102444800000L).map(millis => Instant.ofEpochMilli(millis))

  private val securities: Gen[ClusterSecurityDto] = for {
    protocol <- Gen.oneOf("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
    mechanism <- Gen.option(Gen.oneOf("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER", "GSSAPI"))
    truststore <- Arbitrary.arbitrary[Boolean]
    keystore <- Arbitrary.arbitrary[Boolean]
  } yield ClusterSecurityDto(protocol, mechanism, truststore, keystore)

  private val controllerUptimes: Gen[ControllerUptimeDto] = for {
    percent <- Gen.option(Gen.choose(0.0d, 100.0d))
    windowSeconds <- Gen.choose(1L, 86400L)
    coverageSeconds <- Gen.choose(0L, windowSeconds)
  } yield ControllerUptimeDto(percent, windowSeconds, coverageSeconds)

  private val summaries: Gen[ClusterSummaryDto] = for {
    kafkaClusterId <- Gen.option(Gen.identifier.map(KafkaClusterId.unsafe(_)))
    version <- Gen.option(Gen.oneOf("2.8.2", "3.7.0", "4.0.0"))
    controllerId <- Gen.option(Gen.choose(0, 5000).map(BrokerId.unsafe(_)))
    kind <- Gen
      .oneOf(ClusterSummaryDto.KRaft, ClusterSummaryDto.ZooKeeper, ClusterSummaryDto.UnknownController)
    brokerCount <- Gen.choose(0, 500)
    online <- Gen.option(Gen.choose(0, 100000))
    offline <- Gen.option(Gen.choose(0, 100000))
    underReplicated <- Gen.option(Gen.choose(0, 100000))
    disk <- Gen.option(Gen.choose(0L, 1L << 46))
    features <- Gen.listOf(Gen.identifier).map(_.distinct.sorted)
    scrapedAt <- instants
    controllerUptime <- Gen.option(controllerUptimes)
  } yield ClusterSummaryDto(
    kafkaClusterId,
    version,
    controllerId,
    kind,
    brokerCount,
    online,
    offline,
    underReplicated,
    disk,
    features,
    scrapedAt,
    controllerUptime
  )

  private val sections: Gen[Section[ClusterSummaryDto]] = Gen.oneOf(
    for {
      summary <- summaries
      fetchedAt <- instants
    } yield Section.Ok(summary, fetchedAt),
    for {
      summary <- summaries
      fetchedAt <- instants
    } yield Section.Stale(summary, fetchedAt, ReasonCode.UpstreamTimeout),
    for {
      message <- Gen.alphaNumStr
      since <- Gen.option(instants)
    } yield Section.Unavailable(ReasonCode.UpstreamUnavailable, message, since),
    Gen.const(Section.Forbidden),
    Gen.const(Section.NotConfigured)
  )

  private val rows: Gen[ClusterRowDto] = for {
    id <- Gen.oneOf("prod-eu", "staging", "local")
    name <- Gen.alphaNumStr
    readOnly <- Arbitrary.arbitrary[Boolean]
    bootstrap <- Gen.oneOf("localhost:9092", "a.example.com:9093,b.example.com:9093")
    security <- securities
    summary <- sections
    version <- Gen.option(Gen.choose(1L, 1000L))
    origin <- Gen.oneOf(
      ClusterRowDto.OriginStatic,
      ClusterRowDto.OriginStored,
      ClusterRowDto.OriginStaticThenStored
    )
  } yield ClusterRowDto(ClusterId.unsafe(id), name, readOnly, bootstrap, security, summary, version, origin)

  private val brokers: Gen[BrokerDto] = for {
    id <- Gen.choose(0, 5000)
    host <- Gen.oneOf("localhost", "broker-1.example.com", "10.0.0.7")
    port <- Gen.choose(1, 65535)
    rack <- Gen.option(Gen.identifier)
    isController <- Arbitrary.arbitrary[Boolean]
    partitions <- Gen.option(Gen.choose(0, 100000))
    leaders <- Gen.option(Gen.choose(0, 100000))
    isr <- Gen.option(Gen.choose(0, 100000))
    replicaSkew <- Gen.option(Gen.choose(-100.0d, 100.0d))
    leaderSkew <- Gen.option(Gen.choose(-100.0d, 100.0d))
    disk <- Gen.option(Gen.choose(0L, 1L << 46))
    segments <- Gen.option(Gen.choose(0, 1000000))
  } yield BrokerDto(
    BrokerId.unsafe(id),
    host,
    port,
    rack,
    isController,
    partitions,
    leaders,
    isr,
    replicaSkew,
    leaderSkew,
    disk,
    segments
  )

  private val configEntries: Gen[BrokerConfigEntryDto] = for {
    name <- Gen.identifier
    sensitive <- Arbitrary.arbitrary[Boolean]
    value <- if sensitive then Gen.const(None) else Gen.option(Gen.alphaNumStr)
    source <- Gen.oneOf("DYNAMIC_BROKER_CONFIG", "STATIC_BROKER_CONFIG", "DEFAULT_CONFIG")
    readOnly <- Arbitrary.arbitrary[Boolean]
    documentation <- Gen.option(Gen.alphaNumStr)
    synonyms <- Gen.listOf(Gen.identifier)
  } yield BrokerConfigEntryDto(name, value, source, sensitive, readOnly, documentation, synonyms)

  private val logDirs: Gen[LogDirDto] = for {
    brokerId <- Gen.choose(0, 5000)
    path <- Gen.oneOf("/var/lib/kafka/data", "/mnt/disk1", "/mnt/disk2")
    error <- Gen.option(Gen.oneOf("KafkaStorageException", "ClusterAuthorizationException"))
    total <- Gen.option(Gen.choose(0L, 1L << 46))
    usable <- Gen.option(Gen.choose(0L, 1L << 46))
    topics <- Gen.choose(0, 10000)
    partitions <- Gen.choose(0, 100000)
    replicas <- Gen.listOf(replicaEntries)
  } yield LogDirDto(BrokerId.unsafe(brokerId), path, error, total, usable, topics, partitions, replicas)

  private val replicaEntries: Gen[LogDirReplicaDto] = for {
    topic <- Gen.oneOf("orders", "payments", "__consumer_offsets")
    partition <- Gen.choose(0, 999)
    size <- Gen.choose(0L, 1L << 42)
    lag <- Gen.choose(0L, 1L << 20)
    isFuture <- Gen.oneOf(true, false)
  } yield LogDirReplicaDto(topic, partition, size, lag, isFuture)

  private val quorumMembers: Gen[QuorumMemberDto] = for {
    replicaId <- Gen.choose(0, 5000)
    leo <- Gen.choose(0L, 1L << 40)
    lag <- Gen.choose(0L, 1L << 20)
    isLeader <- Arbitrary.arbitrary[Boolean]
    isVoter <- Arbitrary.arbitrary[Boolean]
    lastFetch <- Gen.option(instants)
    lastCaughtUp <- Gen.option(instants)
  } yield QuorumMemberDto(BrokerId.unsafe(replicaId), leo, lag, isLeader, isVoter, lastFetch, lastCaughtUp)

  private val quorums: Gen[QuorumDto] = for {
    leaderId <- Gen.choose(0, 5000)
    epoch <- Gen.choose(0L, 100000L)
    hw <- Gen.choose(0L, 1L << 40)
    voters <- Gen.listOf(quorumMembers)
    observers <- Gen.listOf(quorumMembers)
  } yield QuorumDto(BrokerId.unsafe(leaderId), epoch, hw, voters, observers)

  property("everyDtoRoundTrips: a controller uptime survives the wire") {
    forAll(controllerUptimes)(dto => assertEquals(dto.asJson.as[ControllerUptimeDto], Right(dto)))
  }

  test("ControllerUptimeDto defaults omitted coverageSeconds to 0 and rejects missing windowSeconds") {
    assertEquals(
      parse("""{"percent":null,"windowSeconds":21600}""").flatMap(_.as[ControllerUptimeDto]),
      Right(ControllerUptimeDto(None, 21600L, 0L))
    )
    assert(parse("""{"percent":99.5}""").flatMap(_.as[ControllerUptimeDto]).isLeft)
    assert(ControllerUptimeDto(None, 21600L, 600L).asJson.noSpaces.contains("\"percent\":null"))
  }

  test("ClusterRowDto.isEditable and isRemovable enforce the origin matrix") {
    val staticRow = row.copy(origin = ClusterRowDto.OriginStatic)
    val storedRow = row.copy(origin = ClusterRowDto.OriginStored)
    val mergedRow = row.copy(origin = ClusterRowDto.OriginStaticThenStored)
    val unknownRow = row.copy(origin = "future-origin")

    assertEquals(ClusterRowDto.isEditable(staticRow), false)
    assertEquals(ClusterRowDto.isRemovable(staticRow), false)

    assertEquals(ClusterRowDto.isEditable(storedRow), true)
    assertEquals(ClusterRowDto.isRemovable(storedRow), true)

    assertEquals(ClusterRowDto.isEditable(mergedRow), true)
    assertEquals(ClusterRowDto.isRemovable(mergedRow), false)

    assertEquals(ClusterRowDto.isEditable(unknownRow), true)
    assertEquals(ClusterRowDto.isRemovable(unknownRow), false)
  }

  test("omitted version, origin, and controllerUptime decode to safe defaults") {
    val rowWithoutVersionOrOrigin = row.asJson.mapObject(_.remove("version").remove("origin"))
    assertEquals(
      rowWithoutVersionOrOrigin.as[ClusterRowDto],
      Right(row.copy(version = None, origin = ClusterRowDto.OriginStatic))
    )

    val summaryWithoutUptime = summary.asJson.mapObject(_.remove("controllerUptime"))
    assertEquals(
      summaryWithoutUptime.as[ClusterSummaryDto],
      Right(summary.copy(controllerUptime = None))
    )
  }

  property("everyDtoRoundTrips: a security shape survives the wire") {
    forAll(securities)(dto => assertEquals(dto.asJson.as[ClusterSecurityDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a summary survives the wire") {
    forAll(summaries)(dto => assertEquals(dto.asJson.as[ClusterSummaryDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a row and its section survive the wire") {
    forAll(rows)(dto => assertEquals(dto.asJson.as[ClusterRowDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a broker survives the wire") {
    forAll(brokers)(dto => assertEquals(dto.asJson.as[BrokerDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a config entry survives the wire") {
    forAll(configEntries)(dto => assertEquals(dto.asJson.as[BrokerConfigEntryDto], Right(dto)))
  }

  test("aSensitiveConfigEntryHasNoValueOnTheWireAndRedactsToStringAndDecode") {
    // Mirrors `TopicDtosSuite.aSensitiveConfigEntryHasNoValueOnTheWireAndRedactsToString`: a sensitive
    // broker setting never leaks its plaintext value onto the wire, in `toString`, or on JSON decode.
    val sensitive = configEntry.copy(
      name = "ssl.key.password",
      value = Some("hunter2"),
      isSensitive = true
    )
    val json = sensitive.asJson.noSpaces
    assert(json.contains("\"value\":null"), json)
    assert(!json.contains("hunter2"), json)
    assertEquals(parse(json).flatMap(_.as[BrokerConfigEntryDto]).map(_.value), Right(None))

    val rendered = sensitive.toString
    assert(!rendered.contains("hunter2"), s"toString leaked sensitive value: $rendered")
    assert(rendered.contains(kui.kernel.Secret.Redacted), rendered)
    assert(configEntry.toString.contains("168"), configEntry.toString)

    val rogueJson =
      """{"name":"ssl.key.password","value":"hunter2","source":"DYNAMIC_BROKER_CONFIG",
        |"isSensitive":true,"isReadOnly":true,"documentation":null,"synonyms":[]}""".stripMargin
    val decoded = parse(rogueJson).flatMap(_.as[BrokerConfigEntryDto])
    assertEquals(decoded.map(_.value), Right(None))
    assertEquals(decoded.map(_.isSensitive), Right(true))
  }

  property("everyDtoRoundTrips: a log directory survives the wire") {
    forAll(logDirs)(dto => assertEquals(dto.asJson.as[LogDirDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a log directory's per-partition entry survives the wire") {
    forAll(replicaEntries)(dto => assertEquals(dto.asJson.as[LogDirReplicaDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a quorum member survives the wire") {
    forAll(quorumMembers)(dto => assertEquals(dto.asJson.as[QuorumMemberDto], Right(dto)))
  }

  property("everyDtoRoundTrips: a quorum survives the wire") {
    forAll(quorums)(dto => assertEquals(dto.asJson.as[QuorumDto], Right(dto)))
  }

  test("aLogDirDecodesWithoutTheReplicaBreakdown") {
    // `replicas` arrived after the field it sits beside, so a document written by an older KUI has no such
    // key at all. Decoding that as an empty breakdown rather than as a failure is what stops one added field
    // turning every stored or cached broker response into an error.
    val withoutReplicas = logDir.asJson.mapObject(_.remove("replicas"))

    assertEquals(withoutReplicas.as[LogDirDto], Right(logDir.copy(replicas = Nil)))
  }

  test("anUnknownControllerKindDecodesRatherThanFailing") {
    // A browser meeting a controller kind a newer KUI invented must render the word it was given. A
    // decode failure here would blank the whole dashboard over one unfamiliar string.
    val decoded = parse(ClusterGoldenDocuments.clusterSummary)
      .map(_.deepMerge(io.circe.Json.obj("controllerKind" -> "quorum-thing".asJson)))
      .flatMap(_.as[ClusterSummaryDto])

    assertEquals(decoded.map(_.controllerKind), Right("quorum-thing"))
  }

  test("absentOptionalFieldsDecodeAsNone") {
    val minimal = parse(
      """{"controllerKind":"unknown","brokerCount":0,"scrapedAt":"2026-09-03T10:11:12.000Z"}"""
    ).flatMap(_.as[ClusterSummaryDto])

    assertEquals(
      minimal,
      Right(
        ClusterSummaryDto(None, None, None, "unknown", 0, None, None, None, None, Nil, at)
      )
    )
  }

  test("absentOptionalFieldsDecodeAsNone: a broker with no rack is None, never an empty string") {
    val minimal = parse("""{"id":1,"host":"h","port":9092}""").flatMap(_.as[BrokerDto])

    assertEquals(minimal.map(_.rack), Right(None))
    assertEquals(minimal.map(_.isController), Right(false))
  }

  test("sectionOkAndSectionUnavailableBothDecodeInAClusterRow") {
    val unavailable = row.copy(
      summary = Section.Unavailable(ReasonCode.UpstreamUnavailable, "connection refused", Some(at))
    )

    assertEquals(row.asJson.as[ClusterRowDto], Right(row))
    assertEquals(unavailable.asJson.as[ClusterRowDto], Right(unavailable))

    // The identity half is outside the section, which is what lets an unavailable row still be a link.
    val encoded = unavailable.asJson
    assertEquals(encoded.hcursor.get[String]("name"), Right("Production EU"))
    assertEquals(encoded.hcursor.downField("summary").get[String]("status"), Right("unavailable"))
  }

  test("noSecretFieldExistsOnAnyClusterDto") {
    // R-12's first of three assertions. Every string a profile could carry a credential in is set to one
    // distinctive token; if any DTO grows a field that can hold one, this fails.
    val canary = "kui-secret-canary"
    val documents = List(
      ClusterSecurityDto(canary, Some(canary), truststoreConfigured = true, keystoreConfigured = true).asJson,
      row.copy(security = security.copy(protocol = "SASL_SSL", mechanism = Some("PLAIN"))).asJson,
      summary.asJson,
      broker.asJson,
      logDir.asJson,
      quorum.asJson
    )

    // The shape fields are the only strings `ClusterSecurityDto` has, so the canary can appear exactly
    // where a protocol and a mechanism name go and nowhere else.
    assertEquals(documents.head.hcursor.get[String]("protocol"), Right(canary))
    assertEquals(
      documents.head.asObject.map(_.keys.toList),
      Some(List("protocol", "mechanism", "truststoreConfigured", "keystoreConfigured"))
    )
    documents.tail.foreach(document => assert(!document.noSpaces.contains(canary), document.noSpaces))
  }

  test("noSecretFieldExistsOnAnyClusterDto: no DTO has a field whose name suggests a credential") {
    val forbidden = List("password", "jaas", "keystore\"", "truststore\"", "secret", "credential", "username")
    val encoded =
      List(row.asJson, summary.asJson, broker.asJson, configEntry.asJson, logDir.asJson, quorum.asJson)
        .map(_.noSpaces.toLowerCase(java.util.Locale.ROOT))

    encoded.foreach(document =>
      forbidden.foreach(word => assert(!document.contains(word), s"'$word' in $document"))
    )
  }

  test("instantsAreRfc3339WithExactlyThreeFractionalDigits") {
    // The golden files are only reproducible because the formatter is fixed: `Instant.toString` drops
    // trailing zeros, so a whole second would otherwise render differently from a millisecond.
    val whole = summary.copy(scrapedAt = Instant.parse("2026-09-03T10:11:12Z"))
    val fractional = summary.copy(scrapedAt = Instant.parse("2026-09-03T10:11:12.500Z"))

    assertEquals(whole.asJson.hcursor.get[String]("scrapedAt"), Right("2026-09-03T10:11:12.000Z"))
    assertEquals(fractional.asJson.hcursor.get[String]("scrapedAt"), Right("2026-09-03T10:11:12.500Z"))

    val member = QuorumMemberDto(
      replicaId = BrokerId.unsafe(2),
      logEndOffset = 100L,
      lag = 0L,
      isLeader = false,
      isVoter = true,
      lastFetch = Some(Instant.parse("2026-09-03T10:11:12Z")),
      lastCaughtUp = Some(Instant.parse("2026-09-03T10:11:12.500123456Z"))
    )
    val encodedMember = member.asJson.hcursor
    assertEquals(encodedMember.get[String]("lastFetch"), Right("2026-09-03T10:11:12.000Z"))
    assertEquals(encodedMember.get[String]("lastCaughtUp"), Right("2026-09-03T10:11:12.500Z"))
  }
}
