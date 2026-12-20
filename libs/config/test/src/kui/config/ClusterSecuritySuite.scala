package kui.config

import java.util.Locale

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalacheck.{Gen, Prop}

import kui.kernel.cluster.{ClusterSecurity, SaslMechanism, SaslProtocol}
import kui.testkit.KuiSuite

/** The mechanism table of `docs/operations/configuration.md`, asserted one row at a time.
  *
  * Every row an operator can write down has to decode into the ADT case the renderer expects, and every row
  * with a field missing has to say which field — once, naming that field, and not naming the other seven. An
  * operator filling in a Kerberos cluster should learn about all three missing keys in one restart.
  */
final class ClusterSecuritySuite extends KuiSuite {

  private def load(yaml: String, env: Map[String, String] = Map.empty): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource
      .loadFrom[IO](Nil, List(ConfigFixtures.yaml(yaml)), env, UrlPolicy.Dev)
      .unsafeRunSync()

  /** One cluster whose `security` block is the indented text supplied. */
  private def cluster(security: String): String =
    s"""kui:
       |  clusters:
       |    - name: One
       |      bootstrapServers: broker:9092
       |${if security.isEmpty then "" else s"      security:\n$security"}
       |""".stripMargin

  private def securityOf(yaml: String, env: Map[String, String] = Map.empty): ClusterSecurity =
    load(yaml, env).fold(errors => fail(errors.render), _.clusters.head.security)

  private def problemKeys(yaml: String): List[String] =
    load(yaml) match {
      case Left(errors) => errors.problems.toList.map(_.key).sorted
      case Right(_) => fail("expected the load to fail, but it succeeded")
    }

  private def saslOf(security: ClusterSecurity): SaslMechanism =
    security match {
      case ClusterSecurity.Sasl(_, mechanism, _) => mechanism
      case other => fail(s"expected a SASL security model, got $other")
    }

  // -------------------------------------------------------------------------------------------
  // Every mechanism decodes
  // -------------------------------------------------------------------------------------------

  test("aClusterWithNoSecurityKeyIsPlaintext") {
    assertEquals(securityOf(cluster("")), ClusterSecurity.Plaintext)
  }

  test("plainDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_PLAINTEXT
                |        mechanism: PLAIN
                |        username: kui
                |        password: pw""".stripMargin)
    )

    assertEquals(saslOf(security), SaslMechanism.Plain("kui", kui.kernel.Secret("pw")))
    security match {
      case ClusterSecurity.Sasl(protocol, _, tls) =>
        assertEquals(protocol, SaslProtocol.SaslPlaintext)
        assertEquals(tls, None)
      case other => fail(s"expected SASL, got $other")
    }
  }

  test("securityTokensDecodeIndependentlyOfHostLocale") {
    val prefix = "kui.clusters.0.security"
    val values = Map(
      s"$prefix.protocol" -> "sasl_plaintext",
      s"$prefix.mechanism" -> "plain",
      s"$prefix.username" -> "kui",
      s"$prefix.password" -> "pw"
    )
    val decoded = LocaleGuard.withDefaultLocale(Locale.forLanguageTag("tr-TR")) {
      ClusterSecurityConfig.decode(
        prefix,
        key => values.get(key).map(value => ConfigSourceName.Default -> value)
      )
    }

    val security = decoded.toEither.map(
      _.assemble(Map(s"$prefix.password" -> kui.kernel.Secret("pw")))
    )
    assertEquals(
      security,
      Right(
        ClusterSecurity.Sasl(
          SaslProtocol.SaslPlaintext,
          SaslMechanism.Plain("kui", kui.kernel.Secret("pw")),
          None
        )
      )
    )
  }

  test("scramSha256Decodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_PLAINTEXT
                |        mechanism: SCRAM-SHA-256
                |        username: kui
                |        password: pw""".stripMargin)
    )
    assertEquals(saslOf(security), SaslMechanism.ScramSha256("kui", kui.kernel.Secret("pw")))
  }

  test("scramSha512Decodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_SSL
                |        mechanism: SCRAM-SHA-512
                |        username: kui
                |        password: pw""".stripMargin)
    )
    assertEquals(saslOf(security), SaslMechanism.ScramSha512("kui", kui.kernel.Secret("pw")))
  }

  test("gssapiDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_PLAINTEXT
                |        mechanism: GSSAPI
                |        serviceName: kafka
                |        principal: kui@EXAMPLE.COM
                |        keytab: /etc/kui/kui.keytab""".stripMargin)
    )
    assertEquals(
      saslOf(security),
      SaslMechanism.Gssapi("kafka", "kui@EXAMPLE.COM", Some("/etc/kui/kui.keytab"), false, true)
    )
  }

  test("oauthBearerDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_SSL
                |        mechanism: OAUTHBEARER
                |        tokenEndpoint: https://login.example.com/token
                |        clientId: kui
                |        clientSecret: env:OAUTH
                |        scope: kafka.read""".stripMargin),
      env = Map("OAUTH" -> "oauth-secret")
    )
    assertEquals(
      saslOf(security),
      SaslMechanism.OAuthBearer(
        "https://login.example.com/token",
        "kui",
        kui.kernel.Secret("oauth-secret"),
        Some("kafka.read")
      )
    )
  }

  test("awsMskIamDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_SSL
                |        mechanism: AWS_MSK_IAM
                |        profile: kui-readonly""".stripMargin)
    )
    assertEquals(saslOf(security), SaslMechanism.AwsMskIam(Some("kui-readonly"), None, None))
  }

  test("azureEntraDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_SSL
                |        mechanism: AZURE_ENTRA
                |        namespace: kui-namespace""".stripMargin)
    )
    assertEquals(saslOf(security), SaslMechanism.AzureEntra("kui-namespace", None))
  }

  test("gcpDecodes") {
    val security = securityOf(
      cluster("""        protocol: SASL_SSL
                |        mechanism: GCP""".stripMargin)
    )
    assertEquals(saslOf(security), SaslMechanism.GcpManagedKafka)
  }

  test("sslWithoutSaslDecodes") {
    val security = securityOf(
      cluster("""        protocol: SSL
                |        ssl:
                |          verifyHostname: false""".stripMargin)
    )
    security match {
      case ClusterSecurity.Ssl(tls) => assertEquals(tls.verifyHostname, false)
      case other => fail(s"expected SSL, got $other")
    }
  }

  // -------------------------------------------------------------------------------------------
  // Every mechanism says which field is missing
  // -------------------------------------------------------------------------------------------

  test("aMissingPasswordNamesThatKeyAndNoOther") {
    assertEquals(
      problemKeys(
        cluster("""        protocol: SASL_PLAINTEXT
                  |        mechanism: PLAIN
                  |        username: kui""".stripMargin)
      ),
      List("kui.clusters.0.security.password")
    )
  }

  test("everyMissingKerberosKeyIsNamedAtOnce") {
    assertEquals(
      problemKeys(
        cluster("""        protocol: SASL_PLAINTEXT
                  |        mechanism: GSSAPI""".stripMargin)
      ),
      List("kui.clusters.0.security.principal", "kui.clusters.0.security.serviceName")
    )
  }

  test("everyMissingOAuthKeyIsNamedAtOnce") {
    assertEquals(
      problemKeys(
        cluster("""        protocol: SASL_SSL
                  |        mechanism: OAUTHBEARER""".stripMargin)
      ),
      List(
        "kui.clusters.0.security.clientId",
        "kui.clusters.0.security.clientSecret",
        "kui.clusters.0.security.tokenEndpoint"
      )
    )
  }

  test("aMissingAzureNamespaceIsNamed") {
    assertEquals(
      problemKeys(
        cluster("""        protocol: SASL_SSL
                  |        mechanism: AZURE_ENTRA""".stripMargin)
      ),
      List("kui.clusters.0.security.namespace")
    )
  }

  // -------------------------------------------------------------------------------------------
  // The two cross-field rules
  // -------------------------------------------------------------------------------------------

  test("aSaslProtocolWithNoMechanismNamesMechanism") {
    val yaml = cluster("        protocol: SASL_SSL")
    assertEquals(problemKeys(yaml), List("kui.clusters.0.security.mechanism"))
  }

  test("aMechanismUnderANonSaslProtocolIsRefusedRatherThanIgnored") {
    val yaml = cluster("""        protocol: PLAINTEXT
                         |        mechanism: SCRAM-SHA-512
                         |        username: kui
                         |        password: pw""".stripMargin)

    assertEquals(problemKeys(yaml), List("kui.clusters.0.security.mechanism"))
    load(yaml) match {
      case Left(errors) =>
        assert(errors.render.contains("only meaningful for a SASL protocol"), errors.render)
      case Right(_) => fail("expected the load to fail")
    }
  }

  test("anUnknownMechanismNamesTheEightLegalValues") {
    val yaml = cluster("""        protocol: SASL_SSL
                         |        mechanism: scram512""".stripMargin)

    load(yaml) match {
      case Left(errors) =>
        val message = errors.render
        assert(message.contains("SCRAM-SHA-512"), message)
        assert(message.contains("AWS_MSK_IAM"), message)
        assert(message.contains("'SCRAM512'"), message)
      case Right(_) => fail("expected the load to fail")
    }
  }

  // -------------------------------------------------------------------------------------------
  // The loader does not mangle a password on the way in
  // -------------------------------------------------------------------------------------------

  /** Anything an operator might realistically paste into a password field, including the four characters that
    * break a naively assembled JAAS string (Kouncil's `String.format` injection,
    * `research/scala/security-research.md` §3). Rendering it is KAFKA-002's property test; this one asserts
    * the *loader* hands over exactly the bytes it was given, which is where the same bug would be invisible.
    */
  private val awkwardPassword: Gen[String] =
    Gen
      .nonEmptyListOf(
        Gen.oneOf(
          Gen.alphaNumChar,
          Gen.oneOf('"', '\\', ' ', '=', ';', '\'', '$', '{', '}', '\n', '\t', 'é')
        )
      )
      .map(_.mkString)

  property("aPasswordRoundTripsThroughTheEnvironmentUnchanged") {
    Prop.forAll(awkwardPassword) { password =>
      val security = securityOf(
        cluster("""        protocol: SASL_PLAINTEXT
                  |        mechanism: PLAIN
                  |        username: kui
                  |        password: env:KUI_PW""".stripMargin),
        env = Map("KUI_PW" -> password)
      )

      saslOf(security) match {
        case SaslMechanism.Plain(_, secret) => secret.value == password
        case other => fail(s"expected PLAIN, got $other")
      }
    }
  }

  // -------------------------------------------------------------------------------------------
  // The TLS passwords are secrets too
  // -------------------------------------------------------------------------------------------

  /** The failure these three cases pin, in full, because it cost a day to find.
    *
    * `deployment/examples/production.yaml` — the file a new operator copies first — writes the truststore
    * password as `password: "env:KUI_ANALYTICS_TRUSTSTORE_PASSWORD"`. The decoder used to wrap whatever it
    * found there in `Secret` verbatim, without parsing the `env:` prefix, so the password Kafka was given was
    * the fourteen-character string "env:KUI_ANALY…" rather than the value of that variable.
    *
    * Nothing said so. The configuration loaded, KUI started, and `Admin.create` then threw while opening the
    * PKCS12 store — which the cluster service reports as `KUI-UPSTREAM-UNAVAILABLE`, the same code a broker
    * that is simply switched off produces. The secured cluster sat on the dashboard saying "unavailable" for
    * ever, and the one place the real cause could have been read was the exception class name that nothing
    * logged.
    */
  private def tlsOf(security: ClusterSecurity): kui.kernel.cluster.TlsConfig =
    security match {
      case ClusterSecurity.Sasl(_, _, Some(tls)) => tls
      case ClusterSecurity.Ssl(tls) => tls
      case other => fail(s"expected a security model carrying TLS, got $other")
    }

  private def securedCluster(extra: String): String =
    cluster(
      s"""        protocol: SASL_SSL
         |        mechanism: SCRAM-SHA-512
         |        username: kui
         |        password: env:KUI_PW
         |        ssl:
         |$extra""".stripMargin
    )

  test("aTruststorePasswordIsReadFromTheEnvironmentLikeEveryOtherSecret") {
    val security = securityOf(
      securedCluster("""          truststore:
                       |            location: /etc/kui/certs/kafka-ca.p12
                       |            password: env:KUI_TRUSTSTORE_PW
                       |            type: PKCS12""".stripMargin),
      env = Map("KUI_PW" -> "scram", "KUI_TRUSTSTORE_PW" -> "the-real-store-password")
    )

    assertEquals(
      tlsOf(security).truststore.flatMap(_.password).map(_.value),
      Some("the-real-store-password")
    )
  }

  test("aKeystorePasswordComesFromTheEnvironmentAndAKeyPasswordFromAMountedFile") {
    // `file:` is how Kubernetes and Docker Compose deliver a secret, so it is checked with a real file
    // rather than asserted to be "the same code path" as `env:`.
    val keyFile = java.nio.file.Files.createTempFile("kui-key-password", ".txt")
    val _ = java.nio.file.Files.writeString(keyFile, "the-real-key-password\n")

    try {
      val security = securityOf(
        securedCluster(s"""          keystore:
                          |            location: /etc/kui/certs/client.p12
                          |            password: env:KUI_KEYSTORE_PW
                          |            type: PKCS12
                          |          keyPassword: file:$keyFile""".stripMargin),
        env = Map("KUI_PW" -> "scram", "KUI_KEYSTORE_PW" -> "the-real-keystore-password")
      )

      assertEquals(
        tlsOf(security).keystore.flatMap(_.password).map(_.value),
        Some("the-real-keystore-password")
      )
      assertEquals(
        tlsOf(security).keystore.flatMap(_.keyPassword).map(_.value),
        Some("the-real-key-password")
      )
    } finally {
      val _ = java.nio.file.Files.deleteIfExists(keyFile)
    }
  }

  test("aTlsPasswordThatNamesAnUnsetVariableIsAStartupFailureAndNotAWrongPassword") {
    val problems = load(
      securedCluster("""          truststore:
                       |            location: /etc/kui/certs/kafka-ca.p12
                       |            password: env:KUI_TRUSTSTORE_PW
                       |            type: PKCS12""".stripMargin),
      env = Map("KUI_PW" -> "scram")
    ) match {
      case Left(errors) => errors.problems.toList
      case Right(_) => fail("expected the load to fail because KUI_TRUSTSTORE_PW is not set")
    }

    assertEquals(problems.map(_.key), List("kui.clusters.0.security.ssl.truststore.password"))
    assert(
      problems.head.problem.contains("KUI_TRUSTSTORE_PW"),
      clue = s"the problem should name the variable: ${problems.head.problem}"
    )
  }

  test("inlineTruststoreAndKeystoreResolveSecretRefsAndPreserveLiteralBase64") {
    val keystoreFile = java.nio.file.Files.createTempFile("kui-inline-keystore", ".b64")
    val _ = java.nio.file.Files.writeString(keystoreFile, "a2V5c3RvcmUtYnl0ZXM=\n")

    try {
      val resolvedEnvAndFile = securityOf(
        securedCluster(s"""          truststore:
                          |            inline: env:KUI_TRUSTSTORE_B64
                          |            password: env:KUI_TRUSTSTORE_PW
                          |            type: PKCS12
                          |          keystore:
                          |            inline: file:$keystoreFile
                          |            password: env:KUI_KEYSTORE_PW
                          |            type: PKCS12""".stripMargin),
        env = Map(
          "KUI_PW" -> "scram",
          "KUI_TRUSTSTORE_B64" -> "dHJ1c3RzdG9yZS1ieXRlcw==",
          "KUI_TRUSTSTORE_PW" -> "trust-pw",
          "KUI_KEYSTORE_PW" -> "key-pw"
        )
      )

      assertEquals(
        tlsOf(resolvedEnvAndFile).truststore.map(_.source),
        Some(kui.kernel.cluster.StoreSource.Inline(kui.kernel.Secret("dHJ1c3RzdG9yZS1ieXRlcw==")))
      )
      assertEquals(
        tlsOf(resolvedEnvAndFile).keystore.map(_.source),
        Some(kui.kernel.cluster.StoreSource.Inline(kui.kernel.Secret("a2V5c3RvcmUtYnl0ZXM=")))
      )

      val literal = securityOf(
        securedCluster("""          truststore:
                         |            inline: bGl0ZXJhbC1iYXNlNjQ=
                         |            type: PEM""".stripMargin),
        env = Map("KUI_PW" -> "scram")
      )
      assertEquals(
        tlsOf(literal).truststore.map(_.source),
        Some(kui.kernel.cluster.StoreSource.Inline(kui.kernel.Secret("bGl0ZXJhbC1iYXNlNjQ=")))
      )

      val missing = load(
        securedCluster("""          truststore:
                         |            inline: env:MISSING_TRUSTSTORE_B64""".stripMargin),
        env = Map("KUI_PW" -> "scram")
      ) match {
        case Left(errors) => errors.problems.toList
        case Right(_) => fail("expected unset env: on ssl.truststore.inline to fail")
      }
      assertEquals(missing.map(_.key), List("kui.clusters.0.security.ssl.truststore.inline"))
      assert(missing.head.problem.contains("MISSING_TRUSTSTORE_B64"), missing.head.problem)
    } finally {
      val _ = java.nio.file.Files.deleteIfExists(keystoreFile)
    }
  }

  test("orphanedTlsPasswordsWithoutAStoreSourceAreRejectedAtDecodeTime") {
    val yaml = securedCluster("""          truststore:
                                |            password: env:TRUST_PW
                                |          keystore:
                                |            password: env:KEYSTORE_PW
                                |          keyPassword: env:KEY_PW""".stripMargin)

    assertEquals(
      problemKeys(yaml),
      List(
        "kui.clusters.0.security.ssl.keyPassword",
        "kui.clusters.0.security.ssl.keystore.password",
        "kui.clusters.0.security.ssl.truststore.password"
      )
    )
  }

  test("clusterSecurityDraftAssembleEitherReportsMissingSecretsWithoutThrowing") {
    val prefix = "kui.clusters.0.security"
    val oauthValues = Map(
      s"$prefix.protocol" -> "SASL_SSL",
      s"$prefix.mechanism" -> "OAUTHBEARER",
      s"$prefix.tokenEndpoint" -> "https://login.example.com/token",
      s"$prefix.clientId" -> "kui",
      s"$prefix.clientSecret" -> "env:OAUTH_SECRET",
      s"$prefix.ssl.truststore.inline" -> "env:TRUSTSTORE_B64"
    )
    val draft = ClusterSecurityConfig
      .decode(
        prefix,
        key => oauthValues.get(key).map(value => ConfigSourceName.File("/etc/kui.yaml") -> value),
        UrlPolicy.Dev
      )
      .toEither
      .fold(errs => fail(errs.toList.mkString(", ")), identity)

    draft.assembleEither(Map.empty) match {
      case Left(missing) =>
        assertEquals(
          missing.toList.map(_.key),
          List(s"$prefix.clientSecret", s"$prefix.ssl.truststore.inline")
        )
      case Right(built) => fail(s"expected Left for missing secrets, got $built")
    }

    val assembled = draft.assembleEither(
      Map(
        s"$prefix.clientSecret" -> kui.kernel.Secret("secret-token"),
        s"$prefix.ssl.truststore.inline" -> kui.kernel.Secret("dHJ1c3Q=")
      )
    )
    assert(assembled.isRight, assembled.toString)
  }

  // -------------------------------------------------------------------------------------------
  // OAUTHBEARER and AZURE_ENTRA tokenEndpoint UrlPolicy enforcement
  // -------------------------------------------------------------------------------------------

  private def loadWithPolicy(
      yaml: String,
      policy: UrlPolicy,
      env: Map[String, String] = Map.empty
  ): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource
      .loadFrom[IO](Nil, List(ConfigFixtures.yaml(yaml)), env, policy)
      .unsafeRunSync()

  test("oauthBearerTokenEndpointIsValidatedAgainstUrlPolicyAndRedactsCredentials") {
    def oauthYaml(endpoint: String): String =
      cluster(s"""        protocol: SASL_SSL
                 |        mechanism: OAUTHBEARER
                 |        tokenEndpoint: $endpoint
                 |        clientId: kui
                 |        clientSecret: env:OAUTH""".stripMargin)

    val env = Map("OAUTH" -> "oauth-secret")

    // Strict rejects metadata/loopback/private URLs; Dev accepts them.
    List("http://169.254.169.254/token", "http://127.0.0.1:8080/token", "http://10.0.0.5/token").foreach {
      endpoint =>
        loadWithPolicy(oauthYaml(endpoint), UrlPolicy.Strict, env) match {
          case Left(errors) =>
            assertEquals(errors.problems.toList.map(_.key), List("kui.clusters.0.security.tokenEndpoint"))
          case Right(_) => fail(s"Strict should have refused $endpoint")
        }
        assert(
          loadWithPolicy(oauthYaml(endpoint), UrlPolicy.Dev, env).isRight,
          s"Dev should have accepted $endpoint"
        )
    }

    // Non-HTTP(S) schemes and embedded credentials are refused even under Dev, and secrets are redacted.
    val secret = "oauth-url-secret-42"
    List(
      s"file:///etc/passwd",
      s"ftp://u:$secret@login.example.com/token",
      s"https://u:$secret@login.example.com/token"
    )
      .foreach { endpoint =>
        loadWithPolicy(oauthYaml(endpoint), UrlPolicy.Dev, env) match {
          case Left(errors) =>
            assertEquals(errors.problems.toList.map(_.key), List("kui.clusters.0.security.tokenEndpoint"))
            assert(!errors.render.contains(secret), errors.render)
          case Right(_) => fail(s"Dev should have refused $endpoint")
        }
      }
  }

  test("azureEntraOptionalTokenEndpointIsValidatedAgainstUrlPolicy") {
    def azureYaml(endpoint: String): String =
      cluster(s"""        protocol: SASL_SSL
                 |        mechanism: AZURE_ENTRA
                 |        namespace: kui-namespace
                 |        tokenEndpoint: $endpoint""".stripMargin)

    assert(
      loadWithPolicy(
        azureYaml("https://login.microsoftonline.com/tenant/oauth2/v2.0/token"),
        UrlPolicy.Strict
      ).isRight
    )
    loadWithPolicy(
      azureYaml("http://169.254.169.254/metadata/identity/oauth2/token"),
      UrlPolicy.Strict
    ) match {
      case Left(errors) =>
        assertEquals(errors.problems.toList.map(_.key), List("kui.clusters.0.security.tokenEndpoint"))
      case Right(_) => fail("Strict should have refused metadata endpoint")
    }
    assert(
      loadWithPolicy(
        azureYaml("http://169.254.169.254/metadata/identity/oauth2/token"),
        UrlPolicy.Dev
      ).isRight
    )
  }

  test("storeKafkaSecurityThreadsUrlPolicyForOAuthTokenEndpoint") {
    val yaml =
      """kui:
        |  store:
        |    kafka:
        |      bootstrapServers:
        |        - "kafka-store:9092"
        |      security:
        |        protocol: SASL_SSL
        |        mechanism: OAUTHBEARER
        |        tokenEndpoint: http://169.254.169.254/token
        |        clientId: kui
        |        clientSecret: env:OAUTH
        |    encryptionKey: "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
        |""".stripMargin
    val env = Map("OAUTH" -> "oauth-secret")

    loadWithPolicy(yaml, UrlPolicy.Strict, env) match {
      case Left(errors) =>
        assertEquals(errors.problems.toList.map(_.key), List("kui.store.kafka.security.tokenEndpoint"))
      case Right(_) => fail("Strict should have refused metadata tokenEndpoint on store kafka")
    }
    assert(loadWithPolicy(yaml, UrlPolicy.Dev, env).isRight)
  }

  test("oauthBearerAndAzureEntraTokenEndpointEnforceHttpsUnderStrictAndRejectFragments") {
    def oauthYaml(endpoint: String): String =
      cluster(s"""        protocol: SASL_SSL
                 |        mechanism: OAUTHBEARER
                 |        tokenEndpoint: $endpoint
                 |        clientId: kui
                 |        clientSecret: env:OAUTH""".stripMargin)

    def azureYaml(endpoint: String): String =
      cluster(s"""        protocol: SASL_SSL
                 |        mechanism: AZURE_ENTRA
                 |        namespace: kui-namespace
                 |        tokenEndpoint: $endpoint""".stripMargin)

    val env = Map("OAUTH" -> "oauth-secret")

    // Public plaintext HTTP is rejected under Strict, permitted under Dev.
    List(
      oauthYaml("http://login.example.com/oauth2/token"),
      azureYaml("http://login.example.com/oauth2/token")
    )
      .foreach { yaml =>
        loadWithPolicy(yaml, UrlPolicy.Strict, env) match {
          case Left(errors) =>
            assertEquals(errors.problems.toList.map(_.key), List("kui.clusters.0.security.tokenEndpoint"))
          case Right(_) => fail("Strict should have refused plaintext http:// tokenEndpoint")
        }
        assert(loadWithPolicy(yaml, UrlPolicy.Dev, env).isRight)
      }

    // Fragment components are rejected under both Strict and Dev (RFC 6749 §3.2).
    List(
      "https://login.example.com/oauth2/token#frag",
      "https://login.example.com/oauth2/token#"
    ).foreach { endpoint =>
      List(oauthYaml(endpoint), azureYaml(endpoint)).foreach { yaml =>
        List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
          loadWithPolicy(yaml, policy, env) match {
            case Left(errors) =>
              assertEquals(errors.problems.toList.map(_.key), List("kui.clusters.0.security.tokenEndpoint"))
            case Right(_) => fail(s"$policy should have refused fragment tokenEndpoint $endpoint")
          }
        }
      }
    }

    // HTTPS with query string remains valid under both policies (RFC 6749 §3.2).
    List(
      oauthYaml("https://login.example.com/oauth2/token?api-version=2024"),
      azureYaml("https://login.microsoftonline.com/tenant/oauth2/v2.0/token?api-version=2024")
    ).foreach { yaml =>
      assert(loadWithPolicy(yaml, UrlPolicy.Strict, env).isRight)
      assert(loadWithPolicy(yaml, UrlPolicy.Dev, env).isRight)
    }
  }

  test("sslSettingsUnderPlaintextAndSaslPlaintextAreRefusedWithoutLeakingSecrets") {
    val plaintextWithSsl = cluster(
      """        ssl:
        |          verifyHostname: false
        |          truststore:
        |            location: /etc/kui/ca.p12
        |            password: plaintext-trust-secret-canary
        |          keyPassword: plaintext-key-secret-canary""".stripMargin
    )
    load(plaintextWithSsl) match {
      case Left(errors) =>
        assertEquals(
          errors.problems.toList.map(_.key).sorted,
          List(
            "kui.clusters.0.security.ssl.keyPassword",
            "kui.clusters.0.security.ssl.truststore.location",
            "kui.clusters.0.security.ssl.truststore.password",
            "kui.clusters.0.security.ssl.verifyHostname"
          )
        )
        assert(!errors.render.contains("plaintext-trust-secret-canary"), errors.render)
        assert(!errors.render.contains("plaintext-key-secret-canary"), errors.render)
      case Right(_) => fail("expected PLAINTEXT with ssl.* settings to fail")
    }

    val saslPlaintextWithSslAndBadSasl = cluster(
      """        protocol: SASL_PLAINTEXT
        |        mechanism: PLAIN
        |        ssl:
        |          truststore:
        |            inline: sasl-plaintext-inline-secret-canary
        |          enabledProtocols: [TLSv1.3]""".stripMargin
    )
    load(saslPlaintextWithSslAndBadSasl) match {
      case Left(errors) =>
        assertEquals(
          errors.problems.toList.map(_.key).sorted,
          List(
            "kui.clusters.0.security.password",
            "kui.clusters.0.security.ssl.enabledProtocols",
            "kui.clusters.0.security.ssl.truststore.inline",
            "kui.clusters.0.security.username"
          )
        )
        assert(!errors.render.contains("sasl-plaintext-inline-secret-canary"), errors.render)
      case Right(_) => fail("expected SASL_PLAINTEXT with ssl.* and missing SASL fields to fail")
    }
  }

  test("saslSslAccumulatesTlsErrorsAlongsideUnknownOrIncompleteSaslMechanismErrors") {
    val unknownMechanismWithTlsError = cluster(
      """        protocol: SASL_SSL
        |        mechanism: BOGUS_MECH
        |        ssl:
        |          verifyHostname: maybe
        |          truststore:
        |            type: JKS""".stripMargin
    )
    assertEquals(
      problemKeys(unknownMechanismWithTlsError),
      List(
        "kui.clusters.0.security.mechanism",
        "kui.clusters.0.security.ssl.truststore.type",
        "kui.clusters.0.security.ssl.verifyHostname"
      )
    )

    val missingSaslFieldsWithTlsError = cluster(
      """        protocol: SASL_SSL
        |        mechanism: SCRAM-SHA-512
        |        ssl:
        |          keystore:
        |            password: env:ORPHAN_PW
        |            type: BOGUS""".stripMargin
    )
    assertEquals(
      problemKeys(missingSaslFieldsWithTlsError),
      List(
        "kui.clusters.0.security.password",
        "kui.clusters.0.security.ssl.keystore.password",
        "kui.clusters.0.security.ssl.keystore.type",
        "kui.clusters.0.security.username"
      )
    )
  }

  test("orphanedStoreTypeWithoutLocationOrInlineIsRejectedApplicativelyWithOrphanedPassword") {
    val yaml = securedCluster("""          truststore:
                                |            type: JKS
                                |          keystore:
                                |            type: BOGUS
                                |            password: env:KEYSTORE_PW""".stripMargin)

    assertEquals(
      problemKeys(yaml),
      List(
        "kui.clusters.0.security.ssl.keystore.password",
        "kui.clusters.0.security.ssl.keystore.type",
        "kui.clusters.0.security.ssl.truststore.type"
      )
    )
  }
}
