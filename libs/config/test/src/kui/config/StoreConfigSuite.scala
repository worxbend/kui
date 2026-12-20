package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalacheck.{Gen, Prop}

import kui.config.store.StoreClients
import kui.kernel.cluster.{ClusterSecurity, PropertyValue, SaslMechanism, SaslProtocol}
import kui.testkit.KuiSuite

/** That an operator pointing KUI at a store cluster is told everything that is wrong with their configuration
  * at once, and that nothing in that message is a key or a password.
  *
  * The presence of `kui.store.kafka.bootstrapServers` is the whole on/off switch. There is no `enabled` flag,
  * because two settings that must agree eventually disagree, and the disagreement here would read as "why is
  * nothing being saved" rather than as a startup error.
  */
final class StoreConfigSuite extends KuiSuite {

  private val keyMaterial = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="

  private def load(
      files: List[Path],
      env: Map[String, String] = Map.empty
  ): Either[ConfigErrors, KuiConfig] =
    KuiConfigSource.loadFrom[IO](Nil, files, env, UrlPolicy.Dev).unsafeRunSync()

  private def problems(result: Either[ConfigErrors, KuiConfig]): List[ConfigProblem] =
    result match {
      case Left(errors) => errors.problems.toList
      case Right(_) => fail("expected the load to fail, but it succeeded")
    }

  private def loaded(result: Either[ConfigErrors, KuiConfig]): KuiConfig =
    result.fold(errors => fail(errors.render), identity)

  private val validEnv = Map(
    "KUI_STORE_ENCRYPTION_KEY" -> keyMaterial,
    "KUI_STORE_PASSWORD" -> "store-password-canary"
  )

  test("storeValidYamlLoads") {
    val store = loaded(load(List(ConfigFixtures.fixture("store-valid.yaml")), validEnv)).store
    assertEquals(store.topicPrefix, "__kui_")
    assertEquals(store.replicationFactor, 3.toShort)
    assertEquals(store.minInSyncReplicas.value, 2)
    assertEquals(store.maxFileBytes, 4194304L)
    assertEquals(store.replayTimeout, 45.seconds)
    assertEquals(store.writeTimeout, 15.seconds)
    assertEquals(store.kafkaEnabled, true)
    assertEquals(store.configTopic, "__kui_config")

    val kafka = store.kafka.getOrElse(fail("the Kafka store should have been configured"))
    assertEquals(kafka.bootstrapServers.toString, "kafka-1:9092,kafka-2:9092")
    assertEquals(kafka.properties("client.dns.lookup"), "use_all_dns_ips")
    kafka.security match {
      case ClusterSecurity.Sasl(SaslProtocol.SaslSsl, SaslMechanism.ScramSha512(username, password), _) =>
        assertEquals(username, "kui")
        assertEquals(password.value, "store-password-canary")
      case other => fail(s"expected SASL_SSL/SCRAM-SHA-512, got $other")
    }

    val encryption = store.encryption.getOrElse(fail("the encryption key should have been configured"))
    assertEquals(encryption.activeKeyId, "k1")
    assertEquals(encryption.keys.keySet, Set("k1"))
    assertEquals(encryption.keys("k1").value, keyMaterial)
  }

  test("absentStoreSectionYieldsDefaultsAndNoKafka") {
    // The regression guard for "with kui.store.kafka.* unset, everything else in M1 still passes": an
    // M0-era file has no store section at all and must keep loading unchanged.
    val store = loaded(load(List(ConfigFixtures.fixture("valid.yaml")))).store
    assertEquals(store, StoreConfig.Default)
    assertEquals(store.kafkaEnabled, false)
    assertEquals(store.encryption, None)
  }

  test("envBeatsFileForEveryStoreKey") {
    val env = validEnv ++ Map(
      "KUI_STORE_TOPICPREFIX" -> "kui2_",
      "KUI_STORE_REPLICATIONFACTOR" -> "1",
      "KUI_STORE_MININSYNCREPLICAS" -> "1",
      "KUI_STORE_MAXFILEBYTES" -> "8388608",
      "KUI_STORE_REPLAYTIMEOUT" -> "90s",
      "KUI_STORE_WRITETIMEOUT" -> "20s",
      "KUI_STORE_KAFKA_BOOTSTRAPSERVERS" -> "elsewhere:9092"
    )
    val store = loaded(load(List(ConfigFixtures.fixture("store-valid.yaml")), env)).store
    assertEquals(store.topicPrefix, "kui2_")
    assertEquals(store.replicationFactor, 1.toShort)
    assertEquals(store.minInSyncReplicas.value, 1)
    assertEquals(store.maxFileBytes, 8388608L)
    assertEquals(store.replayTimeout, 90.seconds)
    assertEquals(store.writeTimeout, 20.seconds)
    assertEquals(store.kafka.map(_.bootstrapServers.toString), Some("elsewhere:9092"))
  }

  test("accumulatesEveryCrossFieldError") {
    val found = problems(load(List(ConfigFixtures.fixture("store-invalid.yaml")))).map(_.key).sorted
    assertEquals(
      found,
      List("kui.store.encryptionKey", "kui.store.minInSyncReplicas", "kui.store.replayTimeout")
    )
  }

  test("kafkaWithoutEncryptionKeyIsRejected") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    kafka:
         |      bootstrapServers: ["kafka-1:9092"]
         |""".stripMargin
    )
    val message = problems(load(List(yaml))).find(_.key == "kui.store.encryptionKey").map(_.problem)
    assert(message.exists(_.contains("openssl rand -base64 32")), message.toString)
  }

  test("encryptionKeyAndEncryptionKeysTogetherAreRejected") {
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |    encryptionKeys: "k1:$keyMaterial"
          |    encryptionKeyId: "k1"
          |""".stripMargin
    )
    val found = problems(load(List(yaml)))
    val message = found.find(_.key == "kui.store.encryptionKeys").map(_.problem)
    assert(message.exists(_.contains("kui.store.encryptionKey")), message.toString)
    assert(!found.map(_.problem).mkString.contains(keyMaterial), "a problem message echoed the key material")
  }

  test("encryptionKeyIdMustBeAmongTheKeys") {
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKeys: "k1:$keyMaterial,k2:$keyMaterial"
          |    encryptionKeyId: "k9"
          |""".stripMargin
    )
    val message = problems(load(List(yaml))).find(_.key == "kui.store.encryptionKeyId").map(_.problem)
    assert(message.exists(_.contains("k1, k2")), message.toString)
    assert(message.exists(!_.contains(keyMaterial)), "the message echoed the key material")
  }

  test("encryptionKeysWithoutAnIdIsRejected") {
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKeys: "k1:$keyMaterial,k2:$keyMaterial"
          |""".stripMargin
    )
    val message = problems(load(List(yaml))).find(_.key == "kui.store.encryptionKeyId").map(_.problem)
    assert(message.exists(_.contains("k1, k2")), message.toString)
  }

  test("minIsrAboveReplicationFactorIsRejected") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    replicationFactor: 1
         |    minInSyncReplicas: 2
         |""".stripMargin
    )
    val message = problems(load(List(yaml))).find(_.key == "kui.store.minInSyncReplicas").map(_.problem)
    assert(message.exists(_.contains("(1)")), message.toString)
    assert(message.exists(_.contains("2")), message.toString)
  }

  test("singleKeySugarGetsTheIdK1") {
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |""".stripMargin
    )
    val encryption = loaded(load(List(yaml))).store.encryption.getOrElse(fail("no encryption configured"))
    assertEquals(encryption.activeKeyId, StoreConfig.DefaultKeyId)
    assertEquals(encryption.keys.keySet, Set("k1"))
  }

  test("unknownStoreKeyIsRejected") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    topicPrefx: "__kui_"
         |""".stripMargin
    )
    assertEquals(problems(load(List(yaml))).map(_.key), List("kui.store.topicPrefx"))
  }

  test("replicationFactorOneLoads") {
    // Single-broker development is a supported mode (ADR-042 §7), so 1 is legal.
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    replicationFactor: 1
         |    minInSyncReplicas: 1
         |""".stripMargin
    )
    assertEquals(loaded(load(List(yaml))).store.replicationFactor, 1.toShort)
  }

  test("aDirectoryThatDoesNotExistIsNotAConfigurationError") {
    // A Kubernetes volume that mounts a moment after the process starts is a real thing, and the file
    // adapter treats a missing root as an empty store anyway.
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    dir: "/not/mounted/yet"
         |""".stripMargin
    )
    assertEquals(loaded(load(List(yaml))).store.dir, Some(Path.of("/not/mounted/yet")))
  }

  private val secretPropertyNames: Gen[String] =
    Gen.oneOf("ssl.keystore.password", "sasl.jaas.config", "some.api.token", "MY_SECRET", "x.credential.y")

  property("everyRenderingRedactsSecrets") {
    Prop.forAllNoShrink(secretPropertyNames, Gen.alphaNumStr.map(text => s"$text-canary-value")) {
      (name, value) =>
        val properties = Map(name -> value, "client.id" -> "kui")
        val redacted = ClientPropertyOverrides.redact(properties)
        val kafka = StoreKafkaConfig(
          kui.kernel.cluster.BootstrapServers.unsafe("kafka-1:9092"),
          ClusterSecurity.Plaintext,
          properties
        )
        !redacted.values.toList.contains(value) &&
        redacted("client.id") == "kui" &&
        !kafka.toString.contains(value) &&
        !ClientPropertyOverrides.render(properties).contains(value)
    }
  }

  test("theEncryptionConfigNeverPrintsMaterial") {
    val encryption = StoreEncryptionConfig(Map("k1" -> kui.kernel.Secret(keyMaterial)), "k1")
    assertEquals(encryption.toString, "StoreEncryptionConfig(keys=[k1], active=k1)")
    assert(!StoreConfig.Default.copy(encryption = Some(encryption)).toString.contains(keyMaterial))
  }

  test("unresolvedEncryptionKeysReportsExactKeyNameAndOriginatingSource") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    encryptionKeys: "k1:env:MISSING_ROTATION_KEY"
         |    encryptionKeyId: "k1"
         |""".stripMargin
    )
    val found = problems(load(List(yaml)))
    assertEquals(found.map(_.key), List("kui.store.encryptionKeys"))
    assertEquals(found.head.source, ConfigSourceName.File(yaml.toString))
    assert(found.head.problem.contains("MISSING_ROTATION_KEY"), found.head.problem)
  }

  test("duplicateEncryptionKeyIdsAreRejectedWithoutLeakingMaterial") {
    val otherMaterial = "Hx4dHBsaGRgXFhUUExIREA8ODQwLCgkIBwYFBAMCAQA="
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKeys: " k1 : $keyMaterial, k1:$otherMaterial"
          |    encryptionKeyId: "k1"
          |""".stripMargin
    )
    val found = problems(load(List(yaml)))
    assertEquals(found.map(_.key), List("kui.store.encryptionKeys"))
    assertEquals(found.head.source, ConfigSourceName.File(yaml.toString))
    assert(found.head.problem.contains("k1"), found.head.problem)
    assert(!found.head.problem.contains(keyMaterial), found.head.problem)
    assert(!found.head.problem.contains(otherMaterial), found.head.problem)
  }

  test("encryptionKeysTrimsWhitespaceAroundIds") {
    val otherMaterial = "Hx4dHBsaGRgXFhUUExIREA8ODQwLCgkIBwYFBAMCAQA="
    val yaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKeys: " k1 : $keyMaterial , k2 : $otherMaterial "
          |    encryptionKeyId: "k2"
          |""".stripMargin
    )
    val encryption = loaded(load(List(yaml))).store.encryption.getOrElse(fail("expected encryption config"))
    assertEquals(encryption.activeKeyId, "k2")
    assertEquals(encryption.keys.keySet, Set("k1", "k2"))
    assertEquals(encryption.keys("k1").value, keyMaterial)
    assertEquals(encryption.keys("k2").value, otherMaterial)
  }

  test("invalidReplicationFactorDoesNotEmitPhantomMinIsrProblem") {
    val unparseable = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    replicationFactor: bogus
         |    minInSyncReplicas: 5
         |""".stripMargin
    )
    assertEquals(problems(load(List(unparseable))).map(_.key), List("kui.store.replicationFactor"))

    val outOfBounds = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    replicationFactor: 0
         |    minInSyncReplicas: 1
         |""".stripMargin
    )
    assertEquals(problems(load(List(outOfBounds))).map(_.key), List("kui.store.replicationFactor"))
  }

  test("replicationFactorOneWithDefaultMinIsrIsRejected") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    replicationFactor: 1
         |""".stripMargin
    )
    assertEquals(problems(load(List(yaml))).map(_.key), List("kui.store.minInSyncReplicas"))
  }

  test("storeKafkaSecurityAcceptsYamlListsForEnabledProtocolsAndCipherSuites") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    kafka:
         |      bootstrapServers:
         |        - "kafka-1:9092"
         |      security:
         |        protocol: SSL
         |        ssl:
         |          enabledProtocols:
         |            - "TLSv1.3"
         |            - "TLSv1.2"
         |          cipherSuites:
         |            - "TLS_AES_256_GCM_SHA384"
         |            - "TLS_CHACHA20_POLY1305_SHA256"
         |  clusters:
         |    - name: Managed
         |      bootstrapServers:
         |        - "kafka-1:9092"
         |      security:
         |        protocol: SSL
         |        ssl:
         |          enabledProtocols:
         |            - "TLSv1.3"
         |            - "TLSv1.2"
         |          cipherSuites:
         |            - "TLS_AES_256_GCM_SHA384"
         |            - "TLS_CHACHA20_POLY1305_SHA256"
         |""".stripMargin
    )

    val config = loaded(load(List(yaml), Map("KUI_STORE_ENCRYPTIONKEY" -> keyMaterial)))
    val storeSecurity = config.store.kafka.map(_.security).getOrElse(fail("store kafka missing"))
    val clusterSecurity = config.clusters.head.security

    assertEquals(storeSecurity, clusterSecurity)
    storeSecurity match {
      case ClusterSecurity.Ssl(tls) =>
        assertEquals(tls.enabledProtocols, Some(List("TLSv1.3", "TLSv1.2")))
        assertEquals(
          tls.cipherSuites,
          Some(List("TLS_AES_256_GCM_SHA384", "TLS_CHACHA20_POLY1305_SHA256"))
        )
      case other => fail(s"expected SSL security, got $other")
    }
  }

  test("storeKafkaConfigRedactsPassphrasePasswdAndProxyAuthOverrides") {
    val properties = Map(
      "tls.passphrase" -> "passphrase-canary",
      "my.passwd" -> "passwd-canary",
      "proxy.auth" -> "auth-canary",
      "client.id" -> "kui-store"
    )
    val kafka = StoreKafkaConfig(
      kui.kernel.cluster.BootstrapServers.unsafe("kafka-1:9092"),
      ClusterSecurity.Plaintext,
      properties
    )

    assertEquals(ClientPropertyOverrides.isSecretKey("tls.passphrase"), true)
    assertEquals(ClientPropertyOverrides.isSecretKey("my.passwd"), true)
    assertEquals(ClientPropertyOverrides.isSecretKey("proxy.auth"), true)
    assertEquals(
      ClientPropertyOverrides.redact(properties),
      Map(
        "tls.passphrase" -> "***",
        "my.passwd" -> "***",
        "proxy.auth" -> "***",
        "client.id" -> "kui-store"
      )
    )
    assert(!kafka.toString.contains("passphrase-canary"), kafka.toString)
    assert(!kafka.toString.contains("passwd-canary"), kafka.toString)
    assert(!kafka.toString.contains("auth-canary"), kafka.toString)
    assert(kafka.toString.contains("tls.passphrase=***"), kafka.toString)
  }

  test("storeKafkaPropertiesFromEnvironmentAreRejectedByName") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    kafka:
         |      bootstrapServers: ["kafka-1:9092"]
         |""".stripMargin
    )

    val found = problems(
      load(
        List(yaml),
        env = Map(
          "KUI_STORE_ENCRYPTIONKEY" -> keyMaterial,
          "KUI_STORE_KAFKA_PROPERTIES_CLIENT_DNS_LOOKUP" -> "use_all_dns_ips",
          "KUI_STORE_KAFKA_PROPERTIES_SSL_CIPHER_SUITES" -> "TLS_AES_256_GCM_SHA384"
        )
      )
    )

    assertEquals(found.map(_.key), List("kui.store.kafka.properties"))
    assertEquals(found.head.source, ConfigSourceName.Env)
    assert(found.head.problem.contains("KUI_STORE_KAFKA_PROPERTIES_CLIENT_DNS_LOOKUP"), found.head.problem)
    assert(found.head.problem.contains("KUI_STORE_KAFKA_PROPERTIES_SSL_CIPHER_SUITES"), found.head.problem)
    assert(found.head.problem.contains("env:NAME"), found.head.problem)
  }

  test("storeKafkaRawPropertiesResolveEnvAndFileRefsReportMissingAndClassifySecretsInStoreClients") {
    val secretFile = Files.createTempFile("kui-store-prop-secret", ".txt")
    secretFile.toFile.deleteOnExit()
    val _ = Files.writeString(secretFile, "store-file-jaas-canary\n", StandardCharsets.UTF_8)

    val validYaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |    kafka:
          |      bootstrapServers: ["kafka-1:9092"]
          |      properties:
          |        ssl.truststore.password: "env:KUI_STORE_PROP_PW"
          |        sasl.jaas.config: "file:${secretFile.toString}"
          |        tls.passphrase: "passphrase-canary"
          |        my.passwd: "passwd-canary"
          |        proxy.auth: "auth-canary"
          |        client.dns.lookup: "use_all_dns_ips"
          |""".stripMargin
    )

    val kafka = loaded(
      load(List(validYaml), env = Map("KUI_STORE_PROP_PW" -> "store-env-pw-canary"))
    ).store.kafka.getOrElse(fail("store kafka missing"))

    assertEquals(kafka.properties("ssl.truststore.password"), "store-env-pw-canary")
    assertEquals(kafka.properties("sasl.jaas.config"), "store-file-jaas-canary")
    assertEquals(kafka.properties("client.dns.lookup"), "use_all_dns_ips")
    assert(!kafka.toString.contains("store-env-pw-canary"), kafka.toString)
    assert(!kafka.toString.contains("store-file-jaas-canary"), kafka.toString)

    // StoreClients.connection classifies overrides with ClientPropertyOverrides.isSecretKey so it never
    // drifts from ClusterConfigSection.
    val overrides = StoreClients.connection(kafka).overrides
    List(
      "ssl.truststore.password",
      "sasl.jaas.config",
      "tls.passphrase",
      "my.passwd",
      "proxy.auth"
    ).foreach { key =>
      assert(
        overrides.get(key).exists {
          case PropertyValue.Sensitive(_) => true
          case PropertyValue.Plain(_) => false
        },
        s"expected StoreClients.connection override '$key' to be Sensitive"
      )
      assertEquals(overrides.redactedValues(key), "***", clue = key)
    }
    assertEquals(overrides.get("client.dns.lookup"), Some(PropertyValue.Plain("use_all_dns_ips")))

    val missingYaml = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |    kafka:
          |      bootstrapServers: ["kafka-1:9092"]
          |      properties:
          |        ssl.truststore.password: "env:MISSING_STORE_PROP_PW"
          |        proxy.auth: "env:PRESENT_STORE_AUTH"
          |""".stripMargin
    )
    val found = problems(
      load(List(missingYaml), env = Map("PRESENT_STORE_AUTH" -> "present-store-auth-canary"))
    )
    assertEquals(found.map(_.key), List("kui.store.kafka.properties.ssl.truststore.password"))
    assertEquals(found.head.source, ConfigSourceName.File(missingYaml.toString))
    assert(found.head.problem.contains("MISSING_STORE_PROP_PW"), found.head.problem)
    assert(!found.head.render.contains("present-store-auth-canary"), found.head.render)
  }

  test("partial store.kafka blocks without bootstrapServers are rejected instead of ignored") {
    val securityOnly = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |    kafka:
          |      security:
          |        protocol: SASL_SSL
          |""".stripMargin
    )
    assertEquals(
      problems(load(List(securityOnly))).map(_.key).sorted,
      List("kui.store.kafka.bootstrapServers", "kui.store.kafka.security.mechanism")
    )

    val propertiesOnly = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKey: "$keyMaterial"
          |    kafka:
          |      properties:
          |        client.dns.lookup: "use_all_dns_ips"
          |""".stripMargin
    )
    assertEquals(
      problems(load(List(propertiesOnly))).map(_.key),
      List("kui.store.kafka.bootstrapServers")
    )

    val envPropertiesOnly = problems(
      load(
        Nil,
        env = Map(
          "KUI_STORE_ENCRYPTIONKEY" -> keyMaterial,
          "KUI_STORE_KAFKA_PROPERTIES_CLIENT_ID" -> "kui"
        )
      )
    )
    assertEquals(
      envPropertiesOnly.map(_.key).sorted,
      List("kui.store.kafka.bootstrapServers", "kui.store.kafka.properties")
    )
  }

  test("orphaned encryptionKeyId without encryptionKey or encryptionKeys is rejected with source") {
    val yaml = ConfigFixtures.yaml(
      """|kui:
         |  store:
         |    encryptionKeyId: "k1"
         |""".stripMargin
    )
    val fromFile = problems(load(List(yaml)))
    assertEquals(fromFile.map(_.key), List("kui.store.encryptionKeyId"))
    assertEquals(fromFile.head.source, ConfigSourceName.File(yaml.toString))

    val fromEnv = problems(load(Nil, env = Map("KUI_STORE_ENCRYPTIONKEYID" -> "k1")))
    assertEquals(fromEnv.map(_.key), List("kui.store.encryptionKeyId"))
    assertEquals(fromEnv.head.source, ConfigSourceName.Env)
  }

  test("store encryption keys are validated for key id pattern, base64, and 32-byte length at load time") {
    val badBase64 = "not-valid-base64-canary!!!"
    val shortKey = "AAECAwQFBgcICQoLDA0ODw==" // 16 bytes, not 32

    val badSingle = ConfigFixtures.yaml(
      s"""|kui:
          |  server:
          |    port: not-a-port
          |  store:
          |    encryptionKey: "$badBase64"
          |    encryptionKeyId: "BAD_ID"
          |""".stripMargin
    )
    val singleProblems = problems(load(List(badSingle)))
    assertEquals(
      singleProblems.map(_.key).sorted,
      List("kui.server.port", "kui.store.encryptionKey", "kui.store.encryptionKeyId")
    )
    assertEquals(
      singleProblems.find(_.key == "kui.store.encryptionKey").map(_.source),
      Some(ConfigSourceName.File(badSingle.toString))
    )
    assertEquals(
      singleProblems.find(_.key == "kui.store.encryptionKeyId").map(_.source),
      Some(ConfigSourceName.File(badSingle.toString))
    )
    assert(!singleProblems.map(_.render).mkString("\n").contains(badBase64))

    val shortEnvKey = problems(
      load(
        List(ConfigFixtures.yaml("kui:\n  store:\n    encryptionKey: \"env:SHORT_ENC_KEY\"\n")),
        env = Map("SHORT_ENC_KEY" -> shortKey)
      )
    )
    assertEquals(shortEnvKey.map(_.key), List("kui.store.encryptionKey"))
    assert(shortEnvKey.head.problem.contains("32 bytes"), shortEnvKey.head.problem)
    assert(!shortEnvKey.head.render.contains(shortKey), shortEnvKey.head.render)

    val badMany = ConfigFixtures.yaml(
      s"""|kui:
          |  store:
          |    encryptionKeys: "BAD_ID:$keyMaterial,k1:$badBase64,k2:$shortKey"
          |    encryptionKeyId: "k1"
          |""".stripMargin
    )
    val manyProblems = problems(load(List(badMany)))
    assertEquals(
      manyProblems.map(_.key),
      List("kui.store.encryptionKeys", "kui.store.encryptionKeys", "kui.store.encryptionKeys")
    )
    assert(manyProblems.forall(_.source == ConfigSourceName.File(badMany.toString)))
    val rendered = manyProblems.map(_.render).mkString("\n")
    assert(rendered.contains("BAD_ID"), rendered)
    assert(rendered.contains("k1"), rendered)
    assert(rendered.contains("k2"), rendered)
    assert(!rendered.contains(keyMaterial), rendered)
    assert(!rendered.contains(badBase64), rendered)
    assert(!rendered.contains(shortKey), rendered)
  }
}
