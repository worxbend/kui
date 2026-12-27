package kui.cluster.api

import scala.concurrent.duration.*

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.cluster.contract.dto.{
  AdminTuningWrite,
  ClusterSecurityWrite,
  ClusterWriteRequest,
  StoreMaterialWrite
}
import kui.cluster.domain.{ProfileOrigin, ProfileVersion}
import kui.kernel.cluster.*
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, KuiError}
import kui.kernel.{ClusterId, Secret}

/** Direct unit and property coverage for `ClusterWriteMapping`: every security protocol and SASL mechanism
  * branch, inline TLS material, `If-Match` version parsing, `AdminTuning` timeout capping and bounds, slug
  * matching, and field-error accumulation.
  */
final class ClusterWriteMappingSuite extends ScalaCheckSuite {

  private val ProdId: ClusterId = ClusterId.unsafe("prod-eu")

  private val plainSecurity: ClusterSecurityWrite =
    ClusterSecurityWrite(
      protocol = "PLAINTEXT",
      mechanism = None,
      username = None,
      password = None,
      truststore = None,
      keystore = None,
      verifyHostname = true
    )

  private def validRequest(
      name: String = "Prod EU",
      readOnly: Boolean = false,
      bootstrapServers: String = "broker-1.example.com:9092",
      security: ClusterSecurityWrite = plainSecurity,
      properties: Map[String, String] = Map.empty,
      admin: AdminTuningWrite = AdminTuningWrite(timeoutMs = 15000L, batchSize = 200, parallelism = 4)
  ): ClusterWriteRequest =
    ClusterWriteRequest(
      name = name,
      readOnly = readOnly,
      bootstrapServers = bootstrapServers,
      security = security,
      properties = properties,
      admin = admin
    )

  private def invalidFields(result: Either[KuiError, ?]): List[FieldError] =
    result match {
      case Right(value) => fail(s"expected validation failure, got Right($value)")
      case Left(invalid: ApplicationError.Invalid) =>
        assertEquals(invalid.code, ErrorCode.Validation)
        invalid.details
      case Left(other) => fail(s"expected ApplicationError.Invalid, got $other")
    }

  // ---------------------------------------------------------------------------------------------
  // securityOf & mechanismOf
  // ---------------------------------------------------------------------------------------------

  test("securityOf accepts PLAINTEXT case-insensitively and marks the profile as Stored") {
    List("PLAINTEXT", "plaintext", "PlainText").foreach { protocol =>
      val req = validRequest(security = plainSecurity.copy(protocol = protocol))
      val profile = ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.unsafe(3L), req)
        .fold(error => fail(s"expected valid profile for $protocol, got $error"), identity)

      assertEquals(profile.security, ClusterSecurity.Plaintext)
      assertEquals(profile.origin, ProfileOrigin.Stored)
      assertEquals(profile.version, ProfileVersion.unsafe(3L))
      assertEquals(profile.displayName, "Prod EU")
    }
  }

  test("propertiesOf blocks raw inline PEM store keys and client.dns.lookup overrides (SEC-19)") {
    val forbidden = List(
      "ssl.keystore.key",
      "ssl.keystore.certificate.chain",
      "ssl.truststore.certificates",
      "client.dns.lookup"
    )
    forbidden.foreach { key =>
      val req = validRequest(properties = Map(key -> "injected"))
      val errors = invalidFields(ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, req))
      assert(errors.nonEmpty, s"expected $key to be rejected")
    }
  }

  test("securityOf builds SSL with inline truststore, keystore, and verifyHostname flag") {
    val trust = StoreMaterialWrite(Secret("dHJ1c3Q="), Some(Secret("trust-pw")))
    val key = StoreMaterialWrite(Secret("a2V5"), Some(Secret("key-pw")))

    List("SSL", "ssl", "sSl").foreach { protocol =>
      val req = validRequest(
        security = ClusterSecurityWrite(
          protocol = protocol,
          mechanism = None,
          username = None,
          password = None,
          truststore = Some(trust),
          keystore = Some(key),
          verifyHostname = false
        )
      )
      val profile = ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, req)
        .fold(error => fail(s"expected valid SSL profile for $protocol, got $error"), identity)

      assertEquals(
        profile.security,
        ClusterSecurity.Ssl(
          TlsConfig(
            truststore = Some(TrustStoreRef(StoreSource.Inline(trust.base64), trust.password, StoreType.Jks)),
            keystore = Some(KeyStoreRef(StoreSource.Inline(key.base64), key.password, None, StoreType.Jks)),
            verifyHostname = false,
            enabledProtocols = None,
            cipherSuites = None
          )
        )
      )
    }
  }

  test("securityOf builds SASL_PLAINTEXT without TLS for all supported mechanisms case-insensitively") {
    val cases = List(
      ("PLAIN", SaslMechanism.Plain("alice", Secret("pw"))),
      ("plain", SaslMechanism.Plain("alice", Secret("pw"))),
      ("SCRAM-SHA-256", SaslMechanism.ScramSha256("alice", Secret("pw"))),
      ("scram-sha-256", SaslMechanism.ScramSha256("alice", Secret("pw"))),
      ("SCRAM-SHA-512", SaslMechanism.ScramSha512("alice", Secret("pw"))),
      ("scram-sha-512", SaslMechanism.ScramSha512("alice", Secret("pw")))
    )

    cases.foreach { case (mechanism, expected) =>
      val req = validRequest(
        security = ClusterSecurityWrite(
          protocol = "sasl_plaintext",
          mechanism = Some(mechanism),
          username = Some("alice"),
          password = Some(Secret("pw")),
          truststore = Some(StoreMaterialWrite(Secret("ignored"), None)),
          keystore = None,
          verifyHostname = true
        )
      )
      val profile = ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, req)
        .fold(error => fail(s"expected valid SASL_PLAINTEXT for $mechanism, got $error"), identity)

      assertEquals(profile.security, ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, expected, None))
    }
  }

  test("securityOf builds SASL_SSL with inline TLS and supported mechanisms") {
    val trust = StoreMaterialWrite(Secret("Y2E="), None)
    val req = validRequest(
      security = ClusterSecurityWrite(
        protocol = "sasl_ssl",
        mechanism = Some("SCRAM-SHA-256"),
        username = Some("svc"),
        password = Some(Secret("secret")),
        truststore = Some(trust),
        keystore = None,
        verifyHostname = true
      )
    )

    val profile = ClusterWriteMapping
      .profileOf(ProdId, ProfileVersion.Static, req)
      .fold(error => fail(s"expected valid SASL_SSL profile, got $error"), identity)

    assertEquals(
      profile.security,
      ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.ScramSha256("svc", Secret("secret")),
        Some(
          TlsConfig(
            truststore = Some(TrustStoreRef(StoreSource.Inline(trust.base64), None, StoreType.Jks)),
            keystore = None,
            verifyHostname = true,
            enabledProtocols = None,
            cipherSuites = None
          )
        )
      )
    )
  }

  test("securityOf rejects unknown security protocols with security.protocol field error") {
    val fields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(security = plainSecurity.copy(protocol = "kerberos"))
      )
    )

    assertEquals(fields.flatMap(_.field), List("security.protocol"))
    assert(fields.head.restrictions.exists(_.contains("PLAINTEXT")), fields.toString)
  }

  test(
    "mechanismOf rejects missing username, missing password, missing mechanism, and unsupported OAUTHBEARER"
  ) {
    val missingUsername = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_PLAINTEXT",
            mechanism = Some("PLAIN"),
            username = None,
            password = Some(Secret("pw"))
          )
        )
      )
    )
    assertEquals(missingUsername.flatMap(_.field), List("security.username"))

    val missingPassword = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_SSL",
            mechanism = Some("SCRAM-SHA-256"),
            username = Some("alice"),
            password = None
          )
        )
      )
    )
    assertEquals(missingPassword.flatMap(_.field), List("security.username"))

    val missingMechanism = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_PLAINTEXT",
            mechanism = None,
            username = Some("alice"),
            password = Some(Secret("pw"))
          )
        )
      )
    )
    assertEquals(missingMechanism.flatMap(_.field), List("security.mechanism"))

    val unsupportedMechanism = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_SSL",
            mechanism = Some("OAUTHBEARER"),
            username = Some("alice"),
            password = Some(Secret("pw"))
          )
        )
      )
    )
    assertEquals(unsupportedMechanism.flatMap(_.field), List("security.mechanism"))
    assert(
      unsupportedMechanism.head.restrictions.exists(_.contains("SCRAM-SHA-512")),
      unsupportedMechanism.toString
    )
    assert(
      unsupportedMechanism.head.restrictions.forall(!_.contains("OAUTHBEARER")),
      unsupportedMechanism.toString
    )

    // Accumulates both missing credentials and missing mechanism in one failure.
    val bothMissing = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(security = plainSecurity.copy(protocol = "SASL_PLAINTEXT"))
      )
    )
    assertEquals(bothMissing.flatMap(_.field).toSet, Set("security.username", "security.mechanism"))
  }

  test("securityOf rejects non-blank mechanism on PLAINTEXT and SSL while allowing blank or absent") {
    List("PLAINTEXT", "SSL").foreach { protocol =>
      val rejected = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(security = plainSecurity.copy(protocol = protocol, mechanism = Some("SCRAM-SHA-512")))
        )
      )
      assertEquals(rejected.flatMap(_.field), List("security.mechanism"), protocol)
      assert(rejected.head.restrictions.exists(_.contains(protocol)), rejected.toString)
      assert(rejected.head.restrictions.forall(!_.contains("SCRAM-SHA-512")), rejected.toString)

      val blankAllowed = ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(security = plainSecurity.copy(protocol = protocol, mechanism = Some("   ")))
      )
      assert(blankAllowed.isRight, s"$protocol with blank mechanism must be accepted: $blankAllowed")
    }
  }

  test(
    "mechanismOf rejects blank username, empty password, and C0/DEL control characters without echoing secrets"
  ) {
    val blankUser = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_PLAINTEXT",
            mechanism = Some("PLAIN"),
            username = Some("   "),
            password = Some(Secret("valid-pw"))
          )
        )
      )
    )
    assertEquals(blankUser.flatMap(_.field), List("security.username"))

    val emptyPassword = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_SSL",
            mechanism = Some("SCRAM-SHA-256"),
            username = Some("alice"),
            password = Some(Secret(""))
          )
        )
      )
    )
    assertEquals(emptyPassword.flatMap(_.field), List("security.password"))

    List("alice\nbob", "alice\rbob", "alice\tbob", "alice\u0000bob", "alice\u007fbob").foreach { badUser =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(
            security = plainSecurity.copy(
              protocol = "SASL_PLAINTEXT",
              mechanism = Some("SCRAM-SHA-512"),
              username = Some(badUser),
              password = Some(Secret("valid-pw"))
            )
          )
        )
      )
      assertEquals(fields.flatMap(_.field), List("security.username"))
    }

    List("canary\nsecret", "canary\rsecret", "canary\tsecret", "canary\u0000secret", "canary\u007fsecret")
      .foreach { badPassword =>
        val result = ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(
            security = plainSecurity.copy(
              protocol = "SASL_SSL",
              mechanism = Some("SCRAM-SHA-512"),
              username = Some("alice"),
              password = Some(Secret(badPassword))
            )
          )
        )
        val fields = invalidFields(result)
        assertEquals(fields.flatMap(_.field), List("security.password"))
        assert(
          fields.forall(_.restrictions.forall(r => !r.contains("canary") && !r.contains("secret"))),
          s"password content must never be echoed: $fields"
        )
      }

    // Accumulates username, password, and mechanism failures together.
    val allBad = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_PLAINTEXT",
            mechanism = Some("OAUTHBEARER"),
            username = Some("  "),
            password = Some(Secret("bad\npw"))
          )
        )
      )
    )
    assertEquals(
      allBad.flatMap(_.field).toSet,
      Set("security.username", "security.password", "security.mechanism")
    )
  }

  // ---------------------------------------------------------------------------------------------
  // versionOf
  // ---------------------------------------------------------------------------------------------

  test("versionOf accepts quoted, unquoted, weak, and whitespace-padded If-Match values") {
    assertEquals(ClusterWriteMapping.versionOf("\"0\""), Right(ProfileVersion.Static))
    assertEquals(ClusterWriteMapping.versionOf("0"), Right(ProfileVersion.Static))
    assertEquals(ClusterWriteMapping.versionOf("\"7\""), Right(ProfileVersion.unsafe(7L)))
    assertEquals(ClusterWriteMapping.versionOf("42"), Right(ProfileVersion.unsafe(42L)))
    assertEquals(ClusterWriteMapping.versionOf("W/\"9\""), Right(ProfileVersion.unsafe(9L)))
    assertEquals(ClusterWriteMapping.versionOf("W/9"), Right(ProfileVersion.unsafe(9L)))
    assertEquals(ClusterWriteMapping.versionOf("  W/\"12\"  "), Right(ProfileVersion.unsafe(12L)))
  }

  test(
    "versionOf rejects negative, signed, leading-zero, and malformed If-Match values with If-Match FieldError"
  ) {
    List(
      "-1",
      "\"-1\"",
      "W/\"-5\"",
      "-0",
      "\"-0\"",
      "+0",
      "\"+0\"",
      "+7",
      "\"+7\"",
      "W/\"+7\"",
      "00",
      "007",
      "\"007\"",
      "W/\"007\"",
      "\" 7 \"",
      "",
      "   ",
      "*",
      "abc",
      "\"1.5\"",
      "W/\"\"",
      "\"1\"2\"",
      "\"1",
      "1\"",
      "W/\"1",
      "\"\"1\"\"",
      "1\"2",
      "\""
    ).foreach { raw =>
      ClusterWriteMapping.versionOf(raw) match {
        case Right(version) => fail(s"expected '$raw' to be rejected, got $version")
        case Left(invalid: ApplicationError.Invalid) =>
          assertEquals(invalid.code, ErrorCode.Validation, raw)
          assertEquals(
            invalid.details.flatMap(_.field),
            List("If-Match"),
            s"missing If-Match FieldError for '$raw'"
          )
        case Left(other) => fail(s"expected ApplicationError.Invalid for '$raw', got $other")
      }
    }
  }

  property("versionOf round-trips every non-negative Long across quoted, unquoted, and weak ETag forms") {
    forAll(Gen.chooseNum(0L, Long.MaxValue)) { (n: Long) =>
      val expected = Right(ProfileVersion.unsafe(n))
      assertEquals(ClusterWriteMapping.versionOf(s"\"$n\""), expected)
      assertEquals(ClusterWriteMapping.versionOf(n.toString), expected)
      assertEquals(ClusterWriteMapping.versionOf(s"W/\"$n\""), expected)
      assertEquals(ClusterWriteMapping.versionOf(s"W/$n"), expected)
    }
  }

  property("versionOf rejects every negative Long") {
    forAll(Gen.chooseNum(Long.MinValue, -1L)) { (n: Long) =>
      assert(ClusterWriteMapping.versionOf(s"\"$n\"").isLeft, s"negative version $n must fail")
      assert(ClusterWriteMapping.versionOf(s"W/\"$n\"").isLeft, s"weak negative version $n must fail")
    }
  }

  // ---------------------------------------------------------------------------------------------
  // tuningOf & idMatches & accumulation
  // ---------------------------------------------------------------------------------------------

  test("tuningOf caps requestTimeout to apiTimeout when timeoutMs is below default requestTimeout") {
    val shortTimeout = ClusterWriteMapping
      .profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(admin = AdminTuningWrite(timeoutMs = 5000L, batchSize = 100, parallelism = 2))
      )
      .fold(error => fail(s"expected valid tuning, got $error"), identity)

    assertEquals(shortTimeout.admin.apiTimeout, 5.seconds)
    assertEquals(shortTimeout.admin.requestTimeout, 5.seconds)
    assertEquals(shortTimeout.admin.topicChunkSize, 100)
    assertEquals(shortTimeout.admin.parallelism, 2)

    val longTimeout = ClusterWriteMapping
      .profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(admin = AdminTuningWrite(timeoutMs = 45000L, batchSize = 200, parallelism = 4))
      )
      .fold(error => fail(s"expected valid tuning, got $error"), identity)

    assertEquals(longTimeout.admin.apiTimeout, 45.seconds)
    assertEquals(longTimeout.admin.requestTimeout, AdminTuning.default.requestTimeout)
  }

  test(
    "tuningOf rejects zero, negative, and out-of-range timeoutMs and non-positive batchSize or parallelism"
  ) {
    List(0L, -10L, Int.MaxValue.toLong + 1L).foreach { badTimeout =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(admin = AdminTuningWrite(timeoutMs = badTimeout, batchSize = 200, parallelism = 4))
        )
      )
      assertEquals(fields.flatMap(_.field), List("admin.timeoutMs"))
    }

    val badCounts = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(admin = AdminTuningWrite(timeoutMs = 15000L, batchSize = 0, parallelism = -1))
      )
    )
    assert(badCounts.nonEmpty && badCounts.forall(_.field.contains("admin")), badCounts.toString)
    val countMessages = badCounts.flatMap(_.restrictions)
    assert(countMessages.exists(_.contains("admin.batchSize")), countMessages.toString)
    assert(countMessages.exists(_.contains("admin.parallelism")), countMessages.toString)
    assert(countMessages.forall(!_.contains("topicChunkSize")), countMessages.toString)
  }

  test("tuningOf enforces upper bounds on batchSize and parallelism and accepts boundary values") {
    val atBounds = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        admin = AdminTuningWrite(
          timeoutMs = 15000L,
          batchSize = ClusterWriteMapping.MaxBatchSize,
          parallelism = ClusterWriteMapping.MaxParallelism
        )
      )
    )
    assert(atBounds.isRight, atBounds.toString)

    val overBounds = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          admin = AdminTuningWrite(
            timeoutMs = 15000L,
            batchSize = ClusterWriteMapping.MaxBatchSize + 1,
            parallelism = Int.MaxValue
          )
        )
      )
    )
    assert(overBounds.size == 2 && overBounds.forall(_.field.contains("admin")), overBounds.toString)
    val messages = overBounds.flatMap(_.restrictions)
    assert(messages.exists(_.contains("admin.batchSize")), messages.toString)
    assert(messages.exists(_.contains("admin.parallelism")), messages.toString)
    assert(messages.forall(!_.contains("topicChunkSize")), messages.toString)
  }

  test("idMatches rejects names that slug to a different id or cannot be slugged at all") {
    val mismatched = invalidFields(
      ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(name = "Staging US"))
    )
    assertEquals(mismatched.flatMap(_.field), List("name"))
    assert(mismatched.head.restrictions.exists(_.contains("staging-us")), mismatched.toString)

    List("", "   ", "!!!", "***", "производство").foreach { unsluggable =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(name = unsluggable))
      )
      assertEquals(fields.flatMap(_.field), List("name"))
      assert(
        fields.forall(_.restrictions.forall(!_.contains("kui.clusters"))),
        s"HTTP validation error must not leak YAML config hints: $fields"
      )

      val probeFields = invalidFields(
        ClusterWriteMapping.profileForProbe(validRequest(name = unsluggable))
      )
      assertEquals(probeFields.flatMap(_.field), List("name"))
      assert(
        probeFields.forall(_.restrictions.forall(!_.contains("kui.clusters"))),
        s"probe HTTP validation error must not leak YAML config hints: $probeFields"
      )
    }
  }

  test("profileOf accumulates name length and control-char errors using wire field name") {
    val controlNameFields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          name = "prod\neu",
          bootstrapServers = "not-a-host"
        )
      )
    )
    assertEquals(controlNameFields.flatMap(_.field).toSet, Set("name", "bootstrapServers"))
    assert(!controlNameFields.flatMap(_.field).contains("displayName"), controlNameFields.toString)

    val longName = "a" * (kui.cluster.domain.ClusterProfile.MaxDisplayNameLength + 1)
    val longId = ClusterId.slug(longName).fold(err => fail(err), identity)
    val overlongFields = invalidFields(
      ClusterWriteMapping.profileOf(
        longId,
        ProfileVersion.Static,
        validRequest(
          name = longName,
          bootstrapServers = "not-a-host"
        )
      )
    )
    assertEquals(overlongFields.flatMap(_.field).toSet, Set("name", "bootstrapServers"))
    assert(!overlongFields.flatMap(_.field).contains("displayName"), overlongFields.toString)
  }

  test("profileOf accumulates bootstrap, security, admin, and name errors in a single response") {
    val fields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          name = "!!!",
          bootstrapServers = "not-a-host",
          security = plainSecurity.copy(protocol = "INVALID"),
          admin = AdminTuningWrite(timeoutMs = 0L, batchSize = 0, parallelism = 0)
        )
      )
    )

    val fieldNames = fields.flatMap(_.field).toSet
    assert(fieldNames.contains("bootstrapServers"), fields.toString)
    assert(fieldNames.contains("security.protocol"), fields.toString)
    assert(fieldNames.contains("admin.timeoutMs"), fields.toString)
    assert(fieldNames.contains("admin"), fields.toString)
    assert(fieldNames.contains("name"), fields.toString)
  }

  // ---------------------------------------------------------------------------------------------
  // Property override hardening & inline store size cap
  // ---------------------------------------------------------------------------------------------

  test("propertiesOf rejects class loading, command execution, SSRF, file path, and timeout overrides") {
    val dangerous = List(
      "sasl.login.callback.handler.class" -> "evil.Handler",
      "SSL.ENGINE.FACTORY.CLASS" -> "evil.Factory",
      "interceptor.classes" -> "evil.Interceptor",
      "metric.reporters" -> "evil.Reporter",
      "producer.override.metric.reporters" -> "evil.Reporter",
      "security.providers" -> "evil.SecurityProviderCreator",
      "producer.override.security.providers" -> "evil.SecurityProviderCreator",
      " SSL.SECURITY.PROVIDERS " -> "evil.SecurityProviderCreator",
      "ssl.provider" -> "evil.Provider",
      "ssl.keymanager.algorithm" -> "evil.Alg",
      "ssl.trustmanager.algorithm" -> "evil.Alg",
      "sasl.kerberos.kinit.cmd" -> "/bin/sh",
      "sasl.oauthbearer.token.endpoint.url" -> "http://169.254.169.254/latest/meta-data/",
      "sasl.oauthbearer.jwks.endpoint.url" -> "file:///etc/passwd",
      "ssl.keystore.location" -> "/etc/shadow",
      " ssl.truststore.location " -> "/etc/passwd",
      "request.timeout.ms" -> "999999",
      "default.api.timeout.ms" -> "999999",
      "sasl.jaas.config" -> "secret-jaas-override",
      "admin.override.sasl.jaas.config" -> "secret-jaas-override",
      "bootstrap.servers" -> "evil:9092",
      "producer.override.bootstrap.servers" -> "evil:9092",
      "security.protocol" -> "PLAINTEXT",
      "consumer.override.security.protocol" -> "PLAINTEXT",
      "sasl.mechanism" -> "PLAIN",
      "admin.override.sasl.mechanism" -> "PLAIN",
      "client.id" -> "spoofed-client",
      "producer.override.client.id" -> "spoofed-client"
    )

    dangerous.foreach { case (key, value) =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(properties = Map(key -> value))
        )
      )
      assertEquals(fields.flatMap(_.field), List("properties"), s"expected '$key' to be rejected")
      assert(fields.forall(_.restrictions.forall(!_.contains(value))), s"value must not be echoed: $fields")
    }
  }

  test("propertiesOf trims padded keys before sensitive classification and rejects post-trim collisions") {
    val canary = "padded-secret-canary-9876"
    val padded = ClusterWriteMapping
      .profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          properties = Map(
            " ssl.truststore.password " -> canary,
            " metadata.max.age.ms " -> "60000"
          )
        )
      )
      .fold(error => fail(s"expected valid profile with trimmed keys, got $error"), identity)

    assertEquals(padded.properties.keys, Set("ssl.truststore.password", "metadata.max.age.ms"))
    assertEquals(
      padded.properties.get("ssl.truststore.password"),
      Some(PropertyValue.Sensitive(Secret(canary)))
    )
    assertEquals(padded.properties.redactedValues("ssl.truststore.password"), PropertyValue.RedactedMarker)
    assert(!padded.properties.render.contains(canary), padded.properties.render)

    val colliding = List(
      Map("ssl.truststore.password" -> "first-secret", "ssl.truststore.password " -> "second-secret"),
      Map("metadata.max.age.ms" -> "1000", " metadata.max.age.ms " -> "2000")
    )

    colliding.foreach { props =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(properties = props)
        )
      )
      assertEquals(fields.flatMap(_.field), List("properties"), s"expected collision rejection for $props")
      props.values.foreach { v =>
        assert(
          fields.forall(_.restrictions.forall(!_.contains(v))),
          s"value '$v' must not be echoed: $fields"
        )
      }
    }
  }

  test("propertiesOf blocks blank ssl.endpoint.identification.algorithm when verifyHostname is true") {
    List("", "   ").foreach { blank =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(
            security = plainSecurity.copy(protocol = "SSL", verifyHostname = true),
            properties = Map("ssl.endpoint.identification.algorithm" -> blank)
          )
        )
      )
      assertEquals(fields.flatMap(_.field), List("properties"))
    }

    // Valid "https" override and password overrides remain accepted when verifyHostname is true.
    val valid = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        security = plainSecurity.copy(protocol = "SSL", verifyHostname = true),
        properties = Map(
          "ssl.endpoint.identification.algorithm" -> "https",
          "ssl.truststore.password" -> "safe-pw"
        )
      )
    )
    assert(valid.isRight, valid.toString)

    // Blank algorithm is permitted only when verifyHostname is explicitly false.
    val disabledHostname = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        security = plainSecurity.copy(protocol = "SSL", verifyHostname = false),
        properties = Map("ssl.endpoint.identification.algorithm" -> "")
      )
    )
    assert(disabledHostname.isRight, disabledHostname.toString)
  }

  test("inline truststore and keystore base64 payloads are capped at MaxInlineStoreBytes") {
    val exactBytes = new Array[Byte](ClusterWriteMapping.MaxInlineStoreBytes)
    val overBytes = new Array[Byte](ClusterWriteMapping.MaxInlineStoreBytes + 1)
    val exactBase64 = java.util.Base64.getEncoder.encodeToString(exactBytes)
    val overBase64 = java.util.Base64.getEncoder.encodeToString(overBytes)

    val ok = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        security = plainSecurity.copy(
          protocol = "SSL",
          truststore = Some(StoreMaterialWrite(Secret(exactBase64), None)),
          keystore = Some(StoreMaterialWrite(Secret(exactBase64), None))
        )
      )
    )
    assert(ok.isRight, ok.toString)

    val rejected = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SSL",
            truststore = Some(StoreMaterialWrite(Secret(overBase64), None)),
            keystore = Some(StoreMaterialWrite(Secret(overBase64), None))
          )
        )
      )
    )
    assertEquals(
      rejected.flatMap(_.field).toSet,
      Set("security.truststore.base64", "security.keystore.base64")
    )
  }

  test(
    "propertiesOf blocks Kafka 4.x class loading, config providers, .file/.path/.url/.uri/.dir, and TLS/timeout overrides"
  ) {
    val newlyBlocked = List(
      "partition.assignment.strategy" -> "evil.Assignor",
      "consumer.override.partition.assignment.strategy" -> "evil.Assignor",
      "config.providers" -> "file,env",
      "config.providers.file.class" -> "org.apache.kafka.common.config.provider.FileConfigProvider",
      "config.providers.file.param.allowed.paths" -> "/etc",
      "producer.override.config.providers.env.param.foo" -> "bar",
      "key.serializer" -> "evil.Serializer",
      "value.serializer" -> "evil.Serializer",
      "key.deserializer" -> "evil.Deserializer",
      "value.deserializer" -> "evil.Deserializer",
      "default.list.key.serde.inner" -> "evil.Serde",
      "default.list.value.serde.type" -> "evil.ListType",
      "ssl.secure.random.implementation" -> "evil.SecureRandom",
      "sasl.oauthbearer.assertion.file" -> "/etc/passwd",
      "sasl.oauthbearer.assertion.private.key.file" -> "/etc/shadow",
      "sasl.oauthbearer.assertion.template.file" -> "/tmp/tmpl",
      "custom.key.path" -> "/etc/passwd",
      "custom.endpoint.url" -> "http://169.254.169.254/",
      "custom.service.uri" -> "file:///etc/passwd",
      "custom.cache.dir" -> "/tmp",
      "custom.cache.directory" -> "/tmp",
      "bootstrap.controllers" -> "169.254.169.254:9093",
      "admin.override.bootstrap.controllers" -> "169.254.169.254:9093",
      "ssl.protocol" -> "SSLv3",
      "ssl.enabled.protocols" -> "TLSv1",
      "ssl.cipher.suites" -> "TLS_RSA_WITH_NULL_SHA",
      "ssl.keystore.type" -> "PKCS11",
      "ssl.truststore.type" -> "PKCS11",
      "delivery.timeout.ms" -> "99999999",
      "max.block.ms" -> "99999999",
      "socket.connection.setup.timeout.ms" -> "99999999",
      "socket.connection.setup.timeout.max.ms" -> "99999999"
    )

    newlyBlocked.foreach { case (key, value) =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(properties = Map(key -> value))
        )
      )
      assertEquals(fields.flatMap(_.field), List("properties"), s"expected '$key' to be rejected")
      assert(fields.forall(_.restrictions.forall(!_.contains(value))), s"value must not be echoed: $fields")
    }

    // Legitimate tuning overrides continue to be accepted.
    val legitimate = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        properties = Map(
          "metadata.max.age.ms" -> "60000",
          "reconnect.backoff.ms" -> "100",
          "reconnect.backoff.max.ms" -> "1000",
          "retries" -> "5"
        )
      )
    )
    assert(legitimate.isRight, legitimate.toString)
  }

  test(
    "propertiesOf bounds entry count, key length, value length, and rejects control characters without echoing raw text"
  ) {
    val maxOk = (1 to ClusterWriteMapping.MaxPropertyEntries).map(i => s"custom.key.$i" -> s"v$i").toMap
    assert(
      ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(properties = maxOk)).isRight
    )

    val tooMany =
      (1 to (ClusterWriteMapping.MaxPropertyEntries + 1)).map(i => s"custom.key.$i" -> s"v$i").toMap
    val countFields = invalidFields(
      ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(properties = tooMany))
    )
    assertEquals(countFields.flatMap(_.field), List("properties"))

    val okKeyLen = "k" * ClusterWriteMapping.MaxPropertyKeyLength
    val overKeyLen = "k" * (ClusterWriteMapping.MaxPropertyKeyLength + 1)
    assert(
      ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, validRequest(properties = Map(okKeyLen -> "1")))
        .isRight
    )
    val overKeyFields = invalidFields(
      ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, validRequest(properties = Map(overKeyLen -> "1")))
    )
    assertEquals(overKeyFields.flatMap(_.field), List("properties"))
    assert(overKeyFields.forall(_.restrictions.forall(!_.contains(overKeyLen))), overKeyFields.toString)

    val okValLen = "v" * ClusterWriteMapping.MaxPropertyValueLength
    val overValLen = "v" * (ClusterWriteMapping.MaxPropertyValueLength + 1)
    assert(
      ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, validRequest(properties = Map("custom.key" -> okValLen)))
        .isRight
    )
    val overValFields = invalidFields(
      ClusterWriteMapping
        .profileOf(ProdId, ProfileVersion.Static, validRequest(properties = Map("custom.key" -> overValLen)))
    )
    assertEquals(overValFields.flatMap(_.field), List("properties"))
    assert(overValFields.forall(_.restrictions.forall(!_.contains(overValLen))), overValFields.toString)

    List("bad\nkey", "bad\rkey", "bad\u0000key", "bad\u007fkey", "sasl.jaas.config\n").foreach { badKey =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(properties = Map(badKey -> "canary-value"))
        )
      )
      assertEquals(
        fields.flatMap(_.field).distinct,
        List("properties"),
        s"expected control key '$badKey' rejected"
      )
      assert(
        fields.forall(_.restrictions.forall(r => !r.contains(badKey) && !r.contains("canary-value"))),
        s"control key or value must never be echoed: $fields"
      )
    }

    List("val\nsecret", "val\rsecret", "val\tsecret", "val\u0000secret", "val\u007fsecret").foreach {
      badVal =>
        val fields = invalidFields(
          ClusterWriteMapping.profileOf(
            ProdId,
            ProfileVersion.Static,
            validRequest(properties = Map("metadata.max.age.ms" -> badVal))
          )
        )
        assertEquals(fields.flatMap(_.field), List("properties"))
        assert(
          fields.forall(_.restrictions.forall(!_.contains("secret"))),
          s"control value must never be echoed: $fields"
        )
    }
  }

  test(
    "tlsOf rejects empty, whitespace-only, and malformed base64 inline stores without echoing secret bytes"
  ) {
    val badPayloads = List("", "   \n\t  ", "not-valid-base64!", "kui-secret-canary", "====")

    badPayloads.foreach { bad =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(
            security = plainSecurity.copy(
              protocol = "SSL",
              truststore = Some(StoreMaterialWrite(Secret(bad), None)),
              keystore = Some(StoreMaterialWrite(Secret(bad), None))
            )
          )
        )
      )
      assertEquals(
        fields.flatMap(_.field).toSet,
        Set("security.truststore.base64", "security.keystore.base64"),
        s"expected invalid base64 rejection for '$bad'"
      )
      if bad.trim.nonEmpty then
        assert(
          fields.forall(_.restrictions.forall(!_.contains(bad))),
          s"inline store base64 must never be echoed: $fields"
        )
    }

    // Valid whitespace-wrapped (MIME/PEM) base64 remains accepted.
    val wrapped = "dHJ1\nc3Q=\n"
    val ok = ClusterWriteMapping.profileOf(
      ProdId,
      ProfileVersion.Static,
      validRequest(
        security = plainSecurity.copy(
          protocol = "SSL",
          truststore = Some(StoreMaterialWrite(Secret(wrapped), Some(Secret("valid-pw")))),
          keystore = Some(StoreMaterialWrite(Secret(wrapped), None))
        )
      )
    )
    assert(ok.isRight, ok.toString)
  }

  test(
    "tlsOf rejects empty and control-character truststore and keystore passwords without echoing secrets"
  ) {
    val badPasswords = List("", "canary\npw", "canary\rpw", "canary\tpw", "canary\u0000pw", "canary\u007fpw")

    badPasswords.foreach { badPw =>
      val fields = invalidFields(
        ClusterWriteMapping.profileOf(
          ProdId,
          ProfileVersion.Static,
          validRequest(
            security = plainSecurity.copy(
              protocol = "SSL",
              truststore = Some(StoreMaterialWrite(Secret("dHJ1c3Q="), Some(Secret(badPw)))),
              keystore = Some(StoreMaterialWrite(Secret("a2V5"), Some(Secret(badPw))))
            )
          )
        )
      )
      assertEquals(
        fields.flatMap(_.field).toSet,
        Set("security.truststore.password", "security.keystore.password"),
        s"expected bad store password rejected for '$badPw'"
      )
      assert(
        fields.forall(_.restrictions.forall(r => !r.contains("canary") && !r.contains("pw"))),
        s"store password must never be echoed: $fields"
      )
    }
  }

  test("nameOf and probeNameOf reject reserved route segments stream and connection-test") {
    val reservedCases = List(
      (ClusterId.unsafe("stream"), "stream"),
      (ClusterId.unsafe("stream"), "Stream"),
      (ClusterId.unsafe("stream"), "  STREAM  "),
      (ClusterId.unsafe("connection-test"), "connection-test"),
      (ClusterId.unsafe("connection-test"), "Connection Test")
    )

    reservedCases.foreach { case (id, name) =>
      val writeFields = invalidFields(
        ClusterWriteMapping.profileOf(id, ProfileVersion.Static, validRequest(name = name))
      )
      assertEquals(writeFields.flatMap(_.field), List("name"), s"PUT reserved id '$id' / '$name'")
      assert(
        writeFields.head.restrictions.exists(_.contains("reserved")),
        s"expected reserved segment message for '$name', got $writeFields"
      )

      val probeFields = invalidFields(
        ClusterWriteMapping.profileForProbe(validRequest(name = name))
      )
      assertEquals(probeFields.flatMap(_.field), List("name"), s"probe reserved name '$name'")
      assert(
        probeFields.head.restrictions.exists(_.contains("reserved")),
        s"expected reserved segment message on probe for '$name', got $probeFields"
      )
    }
  }

  test(
    "validation errors never echo raw oversized or control-character name, protocol, or mechanism inputs"
  ) {
    val longTag = "X" * 512
    val rawName = s"Other\r\nInjected-$longTag"
    val rawUnsluggable = s"!!!\r\n\u0000-$longTag"
    val rawProtocol = s"PROTO\r\nInjected-$longTag"
    val rawMechanism = s"MECH\r\nInjected-$longTag"

    val mismatchFields = invalidFields(
      ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(name = rawName))
    )
    assertEquals(mismatchFields.flatMap(_.field), List("name"))
    assert(
      mismatchFields.forall(
        _.restrictions.forall(r => !r.contains(longTag) && !r.contains("\r") && !r.contains("\n"))
      ),
      s"idMatches echoed raw name: $mismatchFields"
    )

    val unsluggableWriteFields = invalidFields(
      ClusterWriteMapping.profileOf(ProdId, ProfileVersion.Static, validRequest(name = rawUnsluggable))
    )
    assertEquals(unsluggableWriteFields.flatMap(_.field), List("name"))
    assert(
      unsluggableWriteFields.forall(_.restrictions.forall(r => !r.contains("!!!") && !r.contains(longTag))),
      s"unsluggable write echoed raw name: $unsluggableWriteFields"
    )

    val unsluggableProbeFields = invalidFields(
      ClusterWriteMapping.profileForProbe(validRequest(name = rawUnsluggable))
    )
    assertEquals(unsluggableProbeFields.flatMap(_.field), List("name"))
    assert(
      unsluggableProbeFields.forall(_.restrictions.forall(r => !r.contains("!!!") && !r.contains(longTag))),
      s"unsluggable probe echoed raw name: $unsluggableProbeFields"
    )

    val badProtocolFields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(security = plainSecurity.copy(protocol = rawProtocol))
      )
    )
    assertEquals(badProtocolFields.flatMap(_.field), List("security.protocol"))
    assert(
      badProtocolFields.forall(
        _.restrictions.forall(r => !r.contains(longTag) && !r.contains("\r") && !r.contains("\n"))
      ),
      s"securityOf echoed raw protocol: $badProtocolFields"
    )

    val plaintextMechFields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(security = plainSecurity.copy(protocol = "PLAINTEXT", mechanism = Some(rawMechanism)))
      )
    )
    assertEquals(plaintextMechFields.flatMap(_.field), List("security.mechanism"))
    assert(
      plaintextMechFields.forall(
        _.restrictions.forall(r => !r.contains(longTag) && !r.contains("\r") && !r.contains("\n"))
      ),
      s"rejectMechanism echoed raw mechanism: $plaintextMechFields"
    )

    val saslMechFields = invalidFields(
      ClusterWriteMapping.profileOf(
        ProdId,
        ProfileVersion.Static,
        validRequest(
          security = plainSecurity.copy(
            protocol = "SASL_SSL",
            mechanism = Some(rawMechanism),
            username = Some("alice"),
            password = Some(Secret("pw"))
          )
        )
      )
    )
    assertEquals(saslMechFields.flatMap(_.field), List("security.mechanism"))
    assert(
      saslMechFields.forall(
        _.restrictions.forall(r => !r.contains(longTag) && !r.contains("\r") && !r.contains("\n"))
      ),
      s"mechanismName echoed raw mechanism: $saslMechFields"
    )
  }
}
