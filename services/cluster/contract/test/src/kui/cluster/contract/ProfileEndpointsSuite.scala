package kui.cluster.contract

import java.time.Instant

import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import sttp.model.Header
import sttp.tapir.{EndpointIO, EndpointInput, EndpointOutput, Schema, SchemaType}

import kui.cluster.contract.dto.*
import kui.cluster.contract.dto.ClusterConnectionCodecs.given
import kui.contracts.KuiEndpoint
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterSecurity,
  KeyStoreRef,
  PropertyValue,
  SaslMechanism,
  SaslProtocol,
  StoreSource,
  StoreType,
  TlsConfig,
  TrustStoreRef
}
import kui.kernel.{ClusterId, Secret}

/** That the profile a service fetches carries exactly what a Kafka client is built from, and that its ETag is
  * the store version.
  *
  * M1's version of this suite asserted the opposite — that the document carried no credential — because M1
  * had no consumer that built a client from it. ADR-046 is the decision that changed that, and the
  * corresponding assertion moved rather than disappeared: `kui.cluster.api.SecretLeakSuite` now asserts, over
  * every declared endpoint, that this is the *only* one a credential can reach.
  */
final class ProfileEndpointsSuite extends ScalaCheckSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")

  /** A SCRAM-over-TLS cluster with one plain property override and one sensitive one: the shape that
    * exercises every kind of credential this document can carry.
    */
  private val profile = ClusterProfileDto(
    id = ClusterId.unsafe("prod-eu"),
    name = "Production EU",
    version = 7L,
    readOnly = false,
    bootstrapServers = BootstrapServers.unsafe("broker-1.example.com:9093,broker-2.example.com:9093"),
    security = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.ScramSha512("kui-service", Secret("hunter2")),
      Some(
        TlsConfig(
          truststore = Some(
            TrustStoreRef(
              StoreSource.FromPath("/etc/kui/truststore.p12"),
              Some(Secret("truststore-pass")),
              StoreType.Pkcs12
            )
          ),
          keystore = None,
          verifyHostname = true,
          enabledProtocols = None,
          cipherSuites = None
        )
      )
    ),
    properties = ClientProperties.fromRaw(
      Map(
        "ssl.endpoint.identification.algorithm" -> "https",
        "ssl.truststore.password" -> "truststore-pass"
      )
    ),
    admin = AdminTuning.default,
    updatedAt = at
  )

  private val change = ClusterChangeDto(ClusterId.unsafe("prod-eu"), 8L, ClusterChangeDto.Updated, at)

  private def leaves(input: EndpointInput[?]): List[EndpointInput[?]] =
    input match {
      case EndpointInput.Pair(left, right, _, _) => leaves(left) ++ leaves(right)
      case EndpointIO.Pair(left, right, _, _) => leaves(left) ++ leaves(right)
      case EndpointInput.MappedPair(wrapped, _) => leaves(wrapped)
      case EndpointIO.MappedPair(wrapped, _) => leaves(wrapped)
      case leaf => List(leaf)
    }

  test("theProfileGoldenDocumentDecodes") {
    assertNoDiff(
      profile.asJson.spaces2,
      parse(GoldenDocuments.clusterProfile).fold(failure => fail(failure.message), _.spaces2)
    )
    assertEquals(parse(GoldenDocuments.clusterProfile).flatMap(_.as[ClusterProfileDto]), Right(profile))
    assertEquals(profile.asJson.as[ClusterProfileDto], Right(profile))
  }

  test("theChangeGoldenDocumentDecodes") {
    assertNoDiff(
      change.asJson.spaces2,
      parse(GoldenDocuments.clusterChange).fold(failure => fail(failure.message), _.spaces2)
    )
    assertEquals(parse(GoldenDocuments.clusterChange).flatMap(_.as[ClusterChangeDto]), Right(change))
    assertEquals(change.asJson.as[ClusterChangeDto], Right(change))
  }

  test("theProfileCarriesTheSecurityMaterialItsConsumerNeeds") {
    // The inverse of the assertion this suite carried in M1, and the inversion is the point of ADR-046:
    // until M2 there was no consumer that built a Kafka client from this document, so it shipped with
    // every credential removed. There is one now, and a profile without the password is a profile that
    // cannot open a connection.
    val encoded = profile.asJson.noSpaces

    assert(encoded.contains("hunter2"), encoded)
    assert(encoded.contains("truststore-pass"), encoded)
    assert(encoded.contains("kui-service"), encoded)
  }

  test("everySecurityMechanismRoundTripsWithItsSecretsIntact") {
    // A consumer that decoded a mechanism into the wrong case, or lost a password on the way, would fail
    // to authenticate against a production cluster and nowhere else. One case per mechanism, because
    // that is the granularity at which this can be silently wrong.
    val mechanisms = List(
      SaslMechanism.Plain("user", Secret("p1")),
      SaslMechanism.ScramSha256("user", Secret("p2")),
      SaslMechanism.ScramSha512("user", Secret("p3")),
      SaslMechanism.Gssapi("kafka", "kui@EXAMPLE", Some("/etc/kui.keytab"), true, false),
      SaslMechanism.OAuthBearer("https://issuer/token", "kui", Secret("p4"), Some("kafka")),
      SaslMechanism.AwsMskIam(Some("default"), Some("arn:aws:iam::1:role/kui"), Some("eu-west-1")),
      SaslMechanism.AzureEntra("kui.servicebus.windows.net", None),
      SaslMechanism.GcpManagedKafka
    )

    mechanisms.foreach { mechanism =>
      val security = ClusterSecurity.Sasl(SaslProtocol.SaslSsl, mechanism, None)
      val candidate = profile.copy(security = security)
      assertEquals(candidate.asJson.as[ClusterProfileDto], Right(candidate), mechanism.toString)
    }
  }

  test("everySecurityModeRoundTrips") {
    List(
      ClusterSecurity.Plaintext,
      ClusterSecurity.Ssl(TlsConfig.default),
      ClusterSecurity.Ssl(
        TlsConfig(
          truststore = Some(TrustStoreRef(StoreSource.Inline(Secret("YmFzZTY0")), None, StoreType.Jks)),
          keystore = Some(
            KeyStoreRef(
              StoreSource.Inline(Secret("a2V5")),
              Some(Secret("store")),
              Some(Secret("key")),
              StoreType.Pem
            )
          ),
          verifyHostname = false,
          enabledProtocols = Some(List("TLSv1.3")),
          cipherSuites = Some(List("TLS_AES_256_GCM_SHA384"))
        )
      )
    ).foreach { security =>
      val candidate = profile.copy(security = security)
      assertEquals(candidate.asJson.as[ClusterProfileDto], Right(candidate), security.toString)
    }
  }

  test("aPropertyOverrideKeepsItsSensitivityAcrossTheWire") {
    // Losing the flag would mean the consuming service redacts nothing, which is how `sasl.jaas.config`
    // reaches a log line two services away from the one that was careful about it.
    val decoded = profile.asJson.as[ClusterProfileDto].fold(failure => fail(failure.message), identity)

    assertEquals(decoded.properties.redactedValues("ssl.truststore.password"), "***")
    assertEquals(decoded.properties.redactedValues("ssl.endpoint.identification.algorithm"), "https")
    assertEquals(decoded.properties.unsafeValues("ssl.truststore.password"), "truststore-pass")
  }

  test("theConnectionRebuiltFromTheProfileIsTheOneKafkaNeeds") {
    val connection = ClusterProfileDto.connectionOf(profile)

    assertEquals(connection.id, profile.id)
    assertEquals(connection.bootstrapServers, profile.bootstrapServers)
    assertEquals(connection.security.securityProtocol, "SASL_SSL")
    assertEquals(connection.security.saslMechanism.map(_.wireName), Some("SCRAM-SHA-512"))
    // And it still refuses to print itself.
    assert(!connection.toString.contains("hunter2"), connection.toString)
  }

  test("theProfilePathIsUnderInternalV1AndCarriesTheSignedPrincipal") {
    val segments = leaves(ProfileEndpoints.profile.input).collect {
      case EndpointInput.FixedPath(segment, _, _) => segment
    }
    val headers = leaves(ProfileEndpoints.profile.securityInput).collect {
      case EndpointIO.Header(name, _, _) => name
    }

    assertEquals(segments, List("internal", "v1", "clusters", "profile"))
    assertEquals(headers, List(KuiEndpoint.PrincipalHeader))
    assertEquals(
      ProfileEndpoints.profile.showPathTemplate().takeWhile(_ != '?'),
      "/internal/v1/clusters/{clusterId}/profile"
    )
  }

  test("theProfileOutputDeclaresCacheControlNoStore") {
    def outputLeaves(output: EndpointOutput[?]): List[EndpointOutput[?]] =
      output match {
        case EndpointOutput.Pair(left, right, _, _) => outputLeaves(left) ++ outputLeaves(right)
        case EndpointIO.Pair(left, right, _, _) => outputLeaves(left) ++ outputLeaves(right)
        case EndpointOutput.MappedPair(wrapped, _) => outputLeaves(wrapped)
        case EndpointIO.MappedPair(wrapped, _) => outputLeaves(wrapped)
        case leaf => List(leaf)
      }

    val fixedHeaders = outputLeaves(ProfileEndpoints.profile.output).collect {
      case EndpointIO.FixedHeader(header, _, _) => header
    }

    assert(
      fixedHeaders.contains(Header("Cache-Control", "no-store")),
      s"expected Cache-Control: no-store on profile output, got $fixedHeaders"
    )
  }

  test("anUnknownChangeKindDecodes") {
    // A future "renamed" must reach a consumer as a word it can log and ignore, not as a decode failure
    // that costs it the frame - and with it, the version bump that would have made it re-fetch.
    val decoded = parse("""{"id":"prod-eu","version":9,"change":"renamed","at":"2026-09-03T10:11:12.000Z"}""")
      .flatMap(_.as[ClusterChangeDto])

    assertEquals(decoded.map(_.change), Right("renamed"))
  }

  property("theEtagIsTheVersion") {
    forAll(Gen.choose(0L, Long.MaxValue)) { version =>
      val versioned = profile.copy(version = version)

      assertEquals(ProfileResult.current(versioned).entityTag, s""""$version"""")
      assertEquals(ProfileResult.notModified(version).entityTag, s""""$version"""")
    }
  }

  property("a caller holding the current version is told so, whatever a proxy did to the quotes") {
    forAll(Gen.choose(0L, 1000000L)) { version =>
      val tag = ClusterProfileDto.etagOf(version)

      assert(ProfileResult.isCurrent(Some(tag), version))
      assert(ProfileResult.isCurrent(Some(version.toString), version))
      assert(ProfileResult.isCurrent(Some(s"W/$tag"), version))
      assert(!ProfileResult.isCurrent(Some(tag), version + 1))
      // A wildcard is a request for the profile regardless: on a read, "unconditional" is the only
      // reading of `*` that is useful, and answering 304 to it would leave a caller with nothing.
      assert(!ProfileResult.isCurrent(Some(ProfileEndpoints.AnyEtag), version))
      assert(!ProfileResult.isCurrent(None, version))
    }
  }

  test("clusterProfileDecoderRequiresExplicitReadOnlyField") {
    val withoutReadOnly = profile.asJson.mapObject(_.remove("readOnly"))
    val decoded = withoutReadOnly.as[ClusterProfileDto]
    assert(decoded.isLeft, s"omitting readOnly must fail decoding, got $decoded")

    val readOnlyTrue = profile.copy(readOnly = true)
    assertEquals(readOnlyTrue.asJson.as[ClusterProfileDto], Right(readOnlyTrue))
  }

  test("clusterProfileAndChangeDecodersRejectNegativeVersionsAndAcceptZero") {
    val zeroProfile = profile.copy(version = 0L)
    assertEquals(zeroProfile.asJson.as[ClusterProfileDto], Right(zeroProfile))

    val zeroChange = change.copy(version = 0L)
    assertEquals(zeroChange.asJson.as[ClusterChangeDto], Right(zeroChange))

    List(-1L, -42L, Long.MinValue).foreach { negative =>
      val badProfile = profile.asJson.mapObject(_.add("version", Json.fromLong(negative)))
      assert(badProfile.as[ClusterProfileDto].isLeft, s"expected Left for profile version=$negative")

      val badChange = change.asJson.mapObject(_.add("version", Json.fromLong(negative)))
      assert(badChange.as[ClusterChangeDto].isLeft, s"expected Left for change version=$negative")
    }
  }

  test("isCurrentMatchesCommaSeparatedEtagListsAndRejectsMalformedOrWildcardHeaders") {
    assert(ProfileResult.isCurrent(Some("\"6\", \"7\""), 7L))
    assert(ProfileResult.isCurrent(Some("\"6\", \"7\""), 6L))
    assert(ProfileResult.isCurrent(Some("  \"5\" , W/\"7\" , \"8\"  "), 7L))
    assert(ProfileResult.isCurrent(Some("6, 7"), 7L))
    assert(ProfileResult.isCurrent(Some("W/7"), 7L))
    assert(!ProfileResult.isCurrent(Some("\"6\", \"8\""), 7L))

    val rejected = List(
      "",
      "   ",
      "*",
      " * ",
      "*, \"7\"",
      "\"7\", *",
      "\"\"",
      "\"",
      "\"7",
      "7\"",
      "\"\"7\"\"",
      "\"1\"2\"",
      "W/\"7",
      "W/\"\"7\"\"",
      "w/\"7\"",
      "W/W/\"7\"",
      "\"a,7,b\"",
      "\"1\"2\", \"7\""
    )
    rejected.foreach { header =>
      assert(!ProfileResult.isCurrent(Some(header), 7L), s"expected false for header '$header' on v7")
      assert(!ProfileResult.isCurrent(Some(header), 12L), s"expected false for header '$header' on v12")
    }
  }

  test("the profile endpoint is not in the list the gateway turns into public routes") {
    // ADR-043: a service calls another service's contract directly, one hop. Publishing the profile at
    // /api/v1 as well would add a browser-reachable surface with no browser consumer.
    assert(!ClusterEndpoints.all.exists(_.info.name.contains("cluster.profile")))
    assertEquals(ProfileEndpoints.all.flatMap(_.info.name), List("cluster.profile"))
  }

  List(
    "Long.MinValue" -> Long.MinValue,
    "Long.MaxValue" -> Long.MaxValue,
    "just above FiniteDuration ceiling" -> ((Long.MaxValue / 1_000_000L) + 1L),
    "zero" -> 0L,
    "negative" -> -1L
  ).foreach { case (label, badMs) =>
    List("requestTimeoutMs", "apiTimeoutMs", "metadataRefreshMs", "capabilityRefreshMs").foreach { field =>
      test(s"outOfRangeAdminDurationReturnsDecodingFailureInsteadOfThrowing-$field-$label") {
        val payload = AdminTuning.default.asJson.mapObject(_.add(field, Json.fromLong(badMs)))
        val decoded = payload.as[AdminTuning]
        assert(decoded.isLeft, s"expected Left for $field=$badMs, got $decoded")
      }
    }
  }

  test("adminTuningDecoderEnforcesDomainValidationInvariants") {
    val requestLongerThanApi = AdminTuning.default.asJson.mapObject(
      _.add("requestTimeoutMs", Json.fromLong(60_000L)).add("apiTimeoutMs", Json.fromLong(30_000L))
    )
    assert(requestLongerThanApi.as[AdminTuning].isLeft)

    val aboveKafkaIntMax = AdminTuning.default.asJson.mapObject(
      _.add("apiTimeoutMs", Json.fromLong(Int.MaxValue.toLong + 1L))
    )
    assert(aboveKafkaIntMax.as[AdminTuning].isLeft)

    val zeroParallelism = AdminTuning.default.asJson.mapObject(_.add("parallelism", Json.fromInt(0)))
    assert(zeroParallelism.as[AdminTuning].isLeft)
  }

  test("propertyValueDecoderRequiresExplicitSensitiveField") {
    val omitted = parse("""{"value":"top-secret"}""").flatMap(_.as[PropertyValue])
    assert(omitted.isLeft, s"omitting sensitive must fail decoding, got $omitted")
  }

  test("clientPropertiesDecoderPromotesSensitiveKeysEvenWhenMarkedPlainOnTheWire") {
    val downgraded = parse(
      """{
        |  "ssl.truststore.password": {"sensitive": false, "value": "hunter2"},
        |  " ssl.key.password ": {"sensitive": false, "value": "padded-secret"},
        |  "ssl.endpoint.identification.algorithm": {"sensitive": false, "value": "https"}
        |}""".stripMargin
    ).flatMap(_.as[ClientProperties])

    val props = downgraded.fold(failure => fail(failure.getMessage), identity)
    assertEquals(props.get("ssl.truststore.password"), Some(PropertyValue.Sensitive(Secret("hunter2"))))
    assertEquals(props.redactedValues("ssl.truststore.password"), PropertyValue.RedactedMarker)
    assertEquals(props.get(" ssl.key.password "), Some(PropertyValue.Sensitive(Secret("padded-secret"))))
    assertEquals(props.redactedValues(" ssl.key.password "), PropertyValue.RedactedMarker)
    assertEquals(props.get("ssl.endpoint.identification.algorithm"), Some(PropertyValue.Plain("https")))
  }

  test("tapirSchemasMatchHandWrittenDiscriminatedAndPropertyValueWireFormats") {
    val propertySchema = summon[Schema[PropertyValue]]
    propertySchema.schemaType match {
      case product: SchemaType.SProduct[?] =>
        assertEquals(product.fields.map(_.name.encodedName), List("sensitive", "value"))
      case other => fail(s"expected SProduct for PropertyValue, got $other")
    }

    def assertDiscriminated(schema: Schema[?], expectedKinds: Set[String]): Unit =
      schema.schemaType match {
        case coproduct: SchemaType.SCoproduct[?] =>
          val disc = coproduct.discriminator.getOrElse(fail(s"missing discriminator on ${schema.name}"))
          assertEquals(disc.name.encodedName, "kind")
          assertEquals(disc.mapping.keySet, expectedKinds)
          coproduct.subtypes.foreach { subtype =>
            subtype.schemaType match {
              case product: SchemaType.SProduct[?] =>
                assert(
                  product.fields.exists(_.name.encodedName == "kind"),
                  s"subtype ${subtype.name} is missing required 'kind' field"
                )
              case other => fail(s"expected SProduct subtype on ${schema.name}, got $other")
            }
          }
        case other => fail(s"expected SCoproduct for ${schema.name}, got $other")
      }

    assertDiscriminated(summon[Schema[StoreSource]], Set("inline", "path"))
    assertDiscriminated(
      summon[Schema[SaslMechanism]],
      Set(
        "plain",
        "scram-sha-256",
        "scram-sha-512",
        "gssapi",
        "oauthbearer",
        "aws-msk-iam",
        "azure-entra",
        "gcp-managed-kafka"
      )
    )
    assertDiscriminated(summon[Schema[ClusterSecurity]], Set("plaintext", "ssl", "sasl"))

    // Verify the golden clusterProfile document conforms structurally to these schemas' field shapes.
    val golden = parse(GoldenDocuments.clusterProfile).fold(failure => fail(failure.message), identity)
    val security = golden.hcursor.downField("security")
    assertEquals(security.get[String]("kind"), Right("sasl"))
    assertEquals(security.downField("mechanism").get[String]("kind"), Right("scram-sha-512"))
    assertEquals(
      security.downField("tls").downField("truststore").downField("source").get[String]("kind"),
      Right("path")
    )
    assertEquals(
      golden.hcursor
        .downField("properties")
        .downField("ssl.truststore.password")
        .keys
        .map(_.toSet),
      Some(Set("sensitive", "value"))
    )
  }
}
