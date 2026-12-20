package kui.contracts.capability

import java.time.Instant

import io.circe.parser.decode
import io.circe.syntax.*
import munit.FunSuite
import sttp.tapir.{FieldName, Schema, SchemaType, Validator}

import kui.contracts.GoldenDocuments
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, ServiceId}

/** The capability contract: the strings a browser switches on, and what happens when it meets a value from a
  * newer gateway.
  */
final class CapabilityDtosSuite extends FunSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val laterOn = Instant.parse("2026-09-03T10:11:13Z")
  private val prettyJson = io.circe.Printer.spaces2

  private val key = CapabilityKey(ServiceId.unsafe("cluster"), None)

  test("available and not-configured encode as nothing but their status") {
    assertEquals(CapabilityState.Available.asJson.noSpaces, """{"status":"available"}""")
    assertEquals(CapabilityState.NotConfigured.asJson.noSpaces, """{"status":"not_configured"}""")
  }

  test("degraded carries a reason a client can pace itself with") {
    val degraded = CapabilityState.Degraded(
      DegradedReason(ReasonCode.UpstreamTimeout, "slow", Some(30000L), Some(1200L))
    )
    assertEquals(
      degraded.asJson.noSpaces,
      """{"status":"degraded","reason":{"code":"UPSTREAM_TIMEOUT","message":"slow","suggestedPollIntervalMs":30000,"p95Ms":1200}}"""
    )
    assertEquals(decode[CapabilityState](degraded.asJson.noSpaces), Right(degraded))
  }

  test("unavailable says why, in words, and since when") {
    val state =
      CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, "readiness probe failed", at)
    assertEquals(
      state.asJson.noSpaces,
      """{"status":"unavailable","reason":"UPSTREAM_UNAVAILABLE","message":"readiness probe failed","since":"2026-09-03T10:11:12.000Z"}"""
    )
    assertEquals(decode[CapabilityState](state.asJson.noSpaces), Right(state))
  }

  /** The literal table. It exists to fail loudly when someone renames a wire string, because the browser and
    * the metric labels are both built on these exact five words.
    */
  test("the discriminator and reason strings are the ones the contract fixes") {
    assertEquals(CapabilityState.Available.status, "available")
    assertEquals(CapabilityState.NotConfigured.status, "not_configured")
    assertEquals(
      CapabilityState.Degraded(DegradedReason(ReasonCode.Starting, "", None, None)).status,
      "degraded"
    )
    assertEquals(CapabilityState.Unavailable(ReasonCode.Unknown, "", at).status, "unavailable")

    assertEquals(
      ReasonCode.values.map(_.wire).toList,
      List(
        "UPSTREAM_UNAVAILABLE",
        "UPSTREAM_TIMEOUT",
        "CIRCUIT_OPEN",
        "UPSTREAM_AUTH",
        "NOT_CONFIGURED",
        "FORBIDDEN",
        "STARTING",
        "UNKNOWN"
      )
    )

    val sentences = ReasonCode.values.toList.map(_.sentence)
    assertEquals(sentences.distinct.size, sentences.size)
    sentences.foreach { sentence =>
      assert(sentence.nonEmpty, "ReasonCode.sentence must be non-empty")
      assert(!sentence.contains("\n"), s"ReasonCode.sentence must be single-line: $sentence")
    }
  }

  test("a reason code from a newer gateway decodes as Unknown rather than failing") {
    assertEquals(decode[ReasonCode](""""QUOTA_EXCEEDED""""), Right(ReasonCode.Unknown))
    assertEquals(decode[ReasonCode](""""UPSTREAM_TIMEOUT""""), Right(ReasonCode.UpstreamTimeout))
    ReasonCode.values.foreach { code =>
      assertEquals(ReasonCode.fromWire(code.wire), code)
    }
    assertEquals(ReasonCode.fromWire(""), ReasonCode.Unknown)
    assertEquals(ReasonCode.fromWire("upstream_timeout"), ReasonCode.Unknown)
  }

  test("a status this build does not know is a decode failure, not a silent Available") {
    assert(decode[CapabilityState]("""{"status":"rebooting"}""").isLeft)
  }

  test("invalid CapabilityState status decoding failures bound oversized values and escape control chars") {
    val oversized = "c" * 4096
    io.circe.Json.obj("status" -> oversized.asJson).as[CapabilityState] match {
      case Left(failure) =>
        assertEquals(failure.message, s"'${"c" * 128}... (4096 chars)' is not a capability status")
      case other => fail(s"expected DecodingFailure for oversized capability status, got $other")
    }

    val withControls = "bad\r\n\u001bstatus"
    io.circe.Json.obj("status" -> withControls.asJson).as[CapabilityState] match {
      case Left(failure) =>
        assertEquals(failure.message, "'bad\\r\\n\\u001bstatus' is not a capability status")
      case other => fail(s"expected DecodingFailure for control-char capability status, got $other")
    }
  }

  test("a change encodes to the golden document, byte for byte") {
    val change = CapabilityChange(
      CapabilityEntry(
        key,
        CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, "readiness probe failed", at),
        laterOn
      ),
      previous = Some(CapabilityState.Available)
    )

    assertEquals(prettyJson.print(change.asJson), GoldenDocuments.capabilityChangeUnavailable)
    assertEquals(decode[CapabilityChange](GoldenDocuments.capabilityChangeUnavailable), Right(change))
  }

  test("a snapshot encodes to the golden document and round-trips") {
    val snapshot = CapabilitySnapshot(
      List(
        CapabilityEntry(key, CapabilityState.Available, at),
        CapabilityEntry(
          CapabilityKey(ServiceId.unsafe("schema"), Some(ClusterId.unsafe("prod-eu"))),
          CapabilityState.NotConfigured,
          at
        )
      ),
      generatedAt = laterOn
    )

    assertEquals(prettyJson.print(snapshot.asJson), GoldenDocuments.capabilitiesSnapshot)
    assertEquals(decode[CapabilitySnapshot](GoldenDocuments.capabilitiesSnapshot), Right(snapshot))
  }

  test("a service's own capabilities document is the one ARCHITECTURE.md §6 prints") {
    val expected = ServiceCapabilities(
      ServiceId.unsafe("schema"),
      Map(
        ClusterId.unsafe("prod-eu") -> ClusterCapability(true, List("SCHEMA_REGISTRY"), "available"),
        ClusterId.unsafe("staging") -> ClusterCapability(false, Nil, "not_configured")
      )
    )

    assertEquals(prettyJson.print(expected.asJson), GoldenDocuments.serviceCapabilities)
    assertEquals(decode[ServiceCapabilities](expected.asJson.noSpaces), Right(expected))
    assertEquals(decode[ServiceCapabilities](GoldenDocuments.serviceCapabilities), Right(expected))
    assertEquals(
      decode[ServiceCapabilities](
        """{"service":"schema","clusters":{
          |  "prod-eu": {"configured": true,  "features": ["SCHEMA_REGISTRY"], "status": "available"},
          |  "staging": {"configured": false, "features": [], "status": "not_configured"}}}""".stripMargin
      ),
      Right(expected)
    )
  }

  test(
    "ServiceCapabilities, ClusterCapability, and CapabilityEntry round-trip optional fields and omit safely"
  ) {
    val populated = ServiceCapabilities(
      ServiceId.unsafe("cluster"),
      Map(
        ClusterId.unsafe("prod-eu") -> ClusterCapability(
          configured = true,
          features = List("DESCRIBE_QUORUM"),
          status = "degraded",
          name = Some("Production EU"),
          reason = Some("controller latency elevated")
        )
      )
    )
    val encoded = populated.asJson
    assertEquals(decode[ServiceCapabilities](encoded.noSpaces), Right(populated))
    assertEquals(
      encoded.hcursor.downField("clusters").downField("prod-eu").get[Option[String]]("name"),
      Right(Some("Production EU"))
    )
    assertEquals(
      encoded.hcursor.downField("clusters").downField("prod-eu").get[Option[String]]("reason"),
      Right(Some("controller latency elevated"))
    )

    // Backward-compatible decoding when optional fields are omitted by an older service.
    assertEquals(
      decode[ClusterCapability]("""{"status":"available"}"""),
      Right(ClusterCapability(configured = false, features = Nil, status = "available", None, None))
    )
    assertEquals(
      decode[ServiceCapabilities]("""{"service":"cluster"}"""),
      Right(ServiceCapabilities(ServiceId.unsafe("cluster"), Map.empty))
    )

    // CapabilityEntry with populated name round-trips and tolerates omission from older gateways.
    val namedEntry = CapabilityEntry(
      CapabilityKey(ServiceId.unsafe("cluster"), Some(ClusterId.unsafe("prod-eu"))),
      CapabilityState.Available,
      at,
      name = Some("Production EU")
    )
    assertEquals(decode[CapabilityEntry](namedEntry.asJson.noSpaces), Right(namedEntry))

    val withoutName = namedEntry.asJson.mapObject(_.remove("name"))
    assertEquals(withoutName.as[CapabilityEntry], Right(namedEntry.copy(name = None)))
  }

  test("a cluster id that is not a legal slug is not accepted as a map key") {
    assert(
      decode[ServiceCapabilities](
        """{"service":"schema","clusters":{"Not A Slug":{"configured":true,"features":[],"status":"available"}}}"""
      ).isLeft
    )
  }

  test("a capability key without a cluster keeps the field, as null") {
    assertEquals(key.asJson.noSpaces, """{"service":"cluster","cluster":null}""")
    assertEquals(decode[CapabilityKey](key.asJson.noSpaces), Right(key))
  }

  test("ReasonCode.of classifies proxied Remote, Refused, and SerdeUnavailable errors without collapsing") {
    assertEquals(ReasonCode.of(ApplicationError.Forbidden("no")), ReasonCode.Forbidden)
    assertEquals(ReasonCode.of(ApplicationError.Remote(ErrorCode.Forbidden, "no", Nil)), ReasonCode.Forbidden)
    assertEquals(ReasonCode.of(ApplicationError.Refused(ErrorCode.Forbidden, "no")), ReasonCode.Forbidden)
    assertEquals(ReasonCode.of(ApplicationError.Unsupported("x")), ReasonCode.NotConfigured)
    assertEquals(
      ReasonCode.of(ApplicationError.Remote(ErrorCode.Unsupported, "x", Nil)),
      ReasonCode.NotConfigured
    )
    assertEquals(
      ReasonCode.of(ApplicationError.Remote(ErrorCode.StoreNotConfigured, "no store", Nil)),
      ReasonCode.NotConfigured
    )
    assertEquals(
      ReasonCode.of(ApplicationError.Refused(ErrorCode.ConnectRebalancing, "rebalancing")),
      ReasonCode.Starting
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.CircuitOpen("kafka", at)),
      ReasonCode.CircuitOpen
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.Timeout, "slow", Nil)),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.StoreReplayTimeout, "replay", Nil)),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.UpstreamAuth, "auth", Nil)),
      ReasonCode.UpstreamAuth
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.SerdeUnavailable("avro", "down")),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "down", Nil)),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.StoreUnavailable, "down", Nil)),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      ReasonCode.of(InfrastructureError.Remote(ErrorCode.SerdeUnavailable, "down", Nil)),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      ReasonCode.of(DomainError.InvariantViolation("bad input")),
      ReasonCode.Unknown
    )
    assertEquals(ReasonCode.ofCode(ErrorCode.AuthRateLimited), ReasonCode.Unknown)
  }

  test("Schema[CapabilityState] declares a status discriminator and required status enum on every variant") {
    val schema = summon[Schema[CapabilityState]]
    val coproduct = schema.schemaType match {
      case cp: SchemaType.SCoproduct[CapabilityState] => cp
      case other => fail(s"expected SCoproduct for CapabilityState, got $other")
    }

    val discriminator = coproduct.discriminator.getOrElse(fail("expected SDiscriminator on CapabilityState"))
    assertEquals(discriminator.name, FieldName("status"))

    val expectedByStatus = Map(
      "available" -> Schema.SName("kui.contracts.capability.CapabilityState.Available"),
      "degraded" -> Schema.SName("kui.contracts.capability.CapabilityState.Degraded"),
      "not_configured" -> Schema.SName("kui.contracts.capability.CapabilityState.NotConfigured"),
      "unavailable" -> Schema.SName("kui.contracts.capability.CapabilityState.Unavailable")
    )
    assertEquals(discriminator.mapping.map((k, ref) => k -> ref.name), expectedByStatus)

    val subtypeByName = coproduct.subtypes.flatMap(s => s.name.map(_ -> s)).toMap
    expectedByStatus.foreach { (wireStatus, sname) =>
      val sub = subtypeByName.getOrElse(sname, fail(s"missing subtype $sname"))
      val product = sub.schemaType match {
        case p: SchemaType.SProduct[?] => p
        case other => fail(s"expected SProduct for $sname, got $other")
      }
      val statusField = product.fields
        .find(_.name == FieldName("status"))
        .getOrElse(fail(s"missing 'status' field on $sname"))
      assert(!statusField.schema.isOptional, s"'status' must be required on $sname")
      val enumValues = statusField.schema.validator match {
        case Validator.Enumeration(values, _, _) => values.map(_.toString)
        case other => fail(s"expected Enumeration validator for 'status' on $sname, got $other")
      }
      assertEquals(enumValues, List(wireStatus))
    }
  }
}
