package kui.kernel.cluster

import org.scalacheck.Prop.forAll

import kui.kernel.Secret
import kui.testkit.{ClusterGenerators, KuiSuite, RedactionAssertions}

/** The override layer's precedence, and the classification that decides what may be printed. */
final class ClientPropertiesSuite extends KuiSuite {

  test("overrideLayerWins") {
    val base = ClientProperties.fromRaw(Map("a" -> "1", "b" -> "2"))
    val override0 = ClientProperties.fromRaw(Map("b" -> "override", "c" -> "3"))

    assertEquals(
      (base ++ override0).redactedValues,
      Map("a" -> "1", "b" -> "override", "c" -> "3")
    )
  }

  property("overrideLayerWinsForEveryGeneratedPair") {
    forAll(ClusterGenerators.genClientProperties, ClusterGenerators.genClientProperties) { (left, right) =>
      val merged = left ++ right

      right.keys.foreach { key =>
        assertEquals(merged.get(key), right.get(key))
        assertEquals(merged.unsafeValues.get(key), right.unsafeValues.get(key))
      }
      (left.keys -- right.keys).foreach { key =>
        assertEquals(merged.get(key), left.get(key))
        assertEquals(merged.unsafeValues.get(key), left.unsafeValues.get(key))
      }
      assertEquals(merged.size, (left.keys ++ right.keys).size)
      assertEquals(merged.nonEmpty, merged.size > 0)
    }
  }

  test("overrideLayerWinsForOverlappingSensitiveKeys") {
    val base = ClientProperties.fromRaw(
      Map(
        "ssl.key.password" -> "base-key-secret",
        "sasl.jaas.config" -> "BaseLoginModule required password=\"base\";",
        "some.vendor.secret" -> "base-only-secret",
        "bootstrap.servers" -> "base:9092"
      )
    )
    val overrideLayer = ClientProperties.fromRaw(
      Map(
        "ssl.key.password" -> "override-key-secret",
        "sasl.jaas.config" -> "OverrideLoginModule required password=\"override\";"
      )
    )

    val merged = base ++ overrideLayer

    assertEquals(merged.size, 4)
    assert(merged.nonEmpty)
    assertEquals(merged.get("ssl.key.password"), Some(PropertyValue.Sensitive(Secret("override-key-secret"))))
    assertEquals(
      merged.get("sasl.jaas.config"),
      Some(PropertyValue.Sensitive(Secret("OverrideLoginModule required password=\"override\";")))
    )
    assertEquals(merged.get("some.vendor.secret"), Some(PropertyValue.Sensitive(Secret("base-only-secret"))))
    assertEquals(merged.unsafeValues("ssl.key.password"), "override-key-secret")
    assertEquals(
      merged.unsafeValues("sasl.jaas.config"),
      "OverrideLoginModule required password=\"override\";"
    )
    assertEquals(merged.unsafeValues("some.vendor.secret"), "base-only-secret")
    assertEquals(merged.redactedValues("ssl.key.password"), PropertyValue.RedactedMarker)
    assertEquals(merged.redactedValues("sasl.jaas.config"), PropertyValue.RedactedMarker)
  }

  test("sensitiveKeysAreClassifiedFromRaw") {
    val sensitive = List(
      "sasl.jaas.config",
      "ssl.key.password",
      "ssl.keystore.password",
      "ssl.truststore.password",
      "some.vendor.secret",
      "vendor.credential.file",
      "sasl.oauthbearer.token.value"
    )

    val notSensitive = List(
      "ssl.truststore.location",
      "ssl.keystore.type",
      "bootstrap.servers",
      "client.dns.lookup",
      "metadata.max.age.ms",
      "security.protocol"
    )

    sensitive.foreach(key => assert(ClientProperties.isSensitiveKey(key), key))
    notSensitive.foreach(key => assert(!ClientProperties.isSensitiveKey(key), key))
  }

  test("pemKeyMaterialAndPrefixedSecretsAreNotPrintable") {
    val sensitive = List(
      "ssl.keystore.key",
      "ssl.keystore.certificate.chain",
      "producer.override.ssl.keystore.key",
      "producer.override.ssl.keystore.certificate.chain",
      "listener.name.internal.ssl.keystore.key",
      "producer.override.sasl.jaas.config",
      "sasl.oauthbearer.assertion.private.key.passphrase",
      "listener.name.internal.sasl.oauthbearer.assertion.private.key.passphrase"
    )
    val secret = "canary-not-a-real-secret"

    sensitive.foreach(key => assert(ClientProperties.isSensitiveKey(key), key))

    val properties = ClientProperties.fromRaw(sensitive.map(key => key -> secret).toMap)
    val connection = ClusterConnection(
      kui.kernel.ClusterId.unsafe("prod"),
      BootstrapServers.unsafe("broker:9092"),
      ClusterSecurity.Plaintext,
      properties,
      AdminTuning.default
    )
    val rendered = properties.render + properties.redactedValues.mkString(",") + connection.toString

    assert(!rendered.contains(secret), rendered)
    assert(rendered.contains(PropertyValue.RedactedMarker), rendered)
  }

  test("theClassificationRulesAreReadableAndNonEmpty") {
    assert(ClientProperties.sensitiveKeyRules.nonEmpty)
    assert(ClientProperties.sensitiveKeyRules.contains("*sasl.jaas.config"))
    assert(ClientProperties.sensitiveKeyRules.contains("*.passphrase"))
  }

  test("aSensitiveValueIsAvailableThroughUnsafeValuesAndNowhereElse") {
    val properties = ClientProperties.fromRaw(Map("sasl.jaas.config" -> "PlainLoginModule required;"))

    assertEquals(properties.redactedValues, Map("sasl.jaas.config" -> "***"))
    assertEquals(
      properties.unsafeValues,
      Map("sasl.jaas.config" -> "PlainLoginModule required;")
    )
  }

  property("redactedValuesNeverContainASensitiveValue") {
    forAll(ClusterGenerators.genClientProperties) { properties =>
      val secrets = properties.keys.toList.flatMap { key =>
        properties.get(key).collect { case PropertyValue.Sensitive(value) => value.value }
      }

      val rendered = properties.redactedValues.mkString(",") + properties.render

      secrets.foreach(secret => RedactionAssertions.assertNoLeak(rendered, secret))
    }
  }

  test("renderIsSortedAndStable") {
    val properties = ClientProperties(
      "z.key" -> PropertyValue.Plain("last"),
      "a.key" -> PropertyValue.Plain("first"),
      "m.password" -> PropertyValue.Sensitive(Secret("nope"))
    )

    assertEquals(properties.render, "a.key=first, m.password=***, z.key=last")
    assertEquals(properties.render, properties.render)
  }

  test("emptyIsEmpty") {
    assert(ClientProperties.empty.isEmpty)
    assert(!ClientProperties.empty.nonEmpty)
    assertEquals(ClientProperties.empty.size, 0)
    assertEquals(ClientProperties.empty.render, "")

    val populated = ClientProperties.fromRaw(Map("a" -> "1", "ssl.key.password" -> "secret"))
    assert(!populated.isEmpty)
    assert(populated.nonEmpty)
    assertEquals(populated.size, 2)
  }

  test("isSensitiveKeyTrimsWhitespaceAndCoversAdditionalSecretKeys") {
    val sensitive = List(
      " ssl.key.password ",
      "\tsasl.jaas.config\n",
      "basic.auth.user.info",
      "schema.registry.basic.auth.user.info",
      " basic.auth.user.info ",
      "password",
      "PASSWORD",
      "passphrase",
      "db_password",
      "signing_passphrase",
      "confluent.api.key",
      "vendor.apikey",
      "authorization",
      "http.authorization"
    )
    val notSensitive = List(
      " bootstrap.servers ",
      "ssl.truststore.location",
      "authorizer.class.name"
    )

    sensitive.foreach { key =>
      assert(ClientProperties.isSensitiveKey(key), key)
      val props = ClientProperties.fromRaw(Map(key -> "top-secret"))
      assertEquals(props.get(key).map(_.redacted), Some(PropertyValue.RedactedMarker), key)
      assertEquals(props.redactedValues(key), PropertyValue.RedactedMarker, key)
    }
    notSensitive.foreach(key => assert(!ClientProperties.isSensitiveKey(key), key))
  }

  test("redactedValuesAndRenderEnforceKeyRedactionEvenForPlainValues") {
    val secret = "leaked-plain-secret"
    val properties = ClientProperties.fromMap(
      Map(
        "ssl.key.password" -> PropertyValue.Plain(secret),
        " basic.auth.user.info " -> PropertyValue.Plain(secret),
        "password" -> PropertyValue.Plain(secret),
        "http.authorization" -> PropertyValue.Plain(secret),
        "bootstrap.servers" -> PropertyValue.Plain("broker:9092")
      )
    )
    val connection = ClusterConnection(
      kui.kernel.ClusterId.unsafe("prod"),
      BootstrapServers.unsafe("broker:9092"),
      ClusterSecurity.Plaintext,
      properties,
      AdminTuning.default
    )

    assertEquals(properties.redactedValues("ssl.key.password"), PropertyValue.RedactedMarker)
    assertEquals(properties.redactedValues(" basic.auth.user.info "), PropertyValue.RedactedMarker)
    assertEquals(properties.redactedValues("password"), PropertyValue.RedactedMarker)
    assertEquals(properties.redactedValues("http.authorization"), PropertyValue.RedactedMarker)
    assertEquals(properties.redactedValues("bootstrap.servers"), "broker:9092")

    val rendered = properties.render + properties.redactedValues.mkString(",") + connection.toString
    assert(!rendered.contains(secret), rendered)
    assert(properties.render.contains("bootstrap.servers=broker:9092"), properties.render)
  }

  test("apply and fromMap promote Plain values under sensitive keys to Sensitive by construction") {
    val secret = "constructed-plain-secret"
    val sensitiveKeys = List(
      "ssl.key.password",
      " basic.auth.user.info ",
      "PASSWORD",
      "http.authorization"
    )
    val plainEntry = "bootstrap.servers" -> PropertyValue.Plain("broker:9092")
    val sensitiveEntries = sensitiveKeys.map(k => k -> PropertyValue.Plain(secret))

    val fromApply = ClientProperties((plainEntry :: sensitiveEntries)*)
    val fromMap = ClientProperties.fromMap((plainEntry :: sensitiveEntries).toMap)

    List(fromApply, fromMap).foreach { props =>
      assert(!props.toString.contains(secret), props.toString)
      assertEquals(props.get("bootstrap.servers"), Some(PropertyValue.Plain("broker:9092")))
      assertEquals(props.entries("bootstrap.servers"), PropertyValue.Plain("broker:9092"))

      sensitiveKeys.foreach { key =>
        assertEquals(props.get(key), Some(PropertyValue.Sensitive(Secret(secret))), key)
        assertEquals(props.get(key).map(_.redacted), Some(PropertyValue.RedactedMarker), key)
        assertEquals(props.entries(key).redacted, PropertyValue.RedactedMarker, key)
        assertEquals(props.redactedValues(key), PropertyValue.RedactedMarker, key)
        assertEquals(props.unsafeValues(key), secret, key)
      }
    }
  }

  test(
    "bare and underscore API keys and inline private keys are classified as Sensitive while file paths stay plain"
  ) {
    val secret = "inline-secret-material-canary"
    val sensitiveKeys = List(
      "api.key",
      "apikey",
      "api_key",
      " API_KEY ",
      "confluent.api_key",
      "vendor_api_key",
      "vendor_apikey",
      "private.key",
      "private_key",
      "sasl.oauthbearer.assertion.private.key",
      "producer.override.sasl.oauthbearer.assertion.private.key",
      "signing_private_key"
    )
    val plainPathKeys = List(
      "sasl.oauthbearer.assertion.private.key.file",
      "ssl.truststore.location",
      "ssl.keystore.location",
      "vendor.private.key.path"
    )

    sensitiveKeys.foreach { key =>
      assert(ClientProperties.isSensitiveKey(key), s"expected '$key' to be sensitive")
      val fromRaw = ClientProperties.fromRaw(Map(key -> secret))
      val fromMap = ClientProperties.fromMap(Map(key -> PropertyValue.Plain(secret)))
      List(fromRaw, fromMap).foreach { props =>
        assertEquals(props.get(key), Some(PropertyValue.Sensitive(Secret(secret))), key)
        assertEquals(props.redactedValues(key), PropertyValue.RedactedMarker, key)
        assert(!props.render.contains(secret), props.render)
        assertEquals(props.unsafeValues(key), secret, key)
      }
    }

    plainPathKeys.foreach { key =>
      assert(!ClientProperties.isSensitiveKey(key), s"expected path property '$key' to stay plain")
      val pathValue = "/etc/kafka/certs/key.pem"
      val props = ClientProperties.fromRaw(Map(key -> pathValue))
      assertEquals(props.get(key), Some(PropertyValue.Plain(pathValue)), key)
      assertEquals(props.redactedValues(key), pathValue, key)
    }
  }

  test("++ monotonically preserves Sensitive classification even for keys not matched by isSensitiveKey") {
    val baseSecret = "base-cert-canary"
    val overrideSecret = "override-cert-canary"
    val key = "ssl.truststore.certificates"
    assert(!ClientProperties.isSensitiveKey(key), s"precondition: '$key' is not matched by isSensitiveKey")

    val left = ClientProperties(
      key -> PropertyValue.Sensitive(Secret(baseSecret)),
      "bootstrap.servers" -> PropertyValue.Plain("base:9092")
    )
    val right = ClientProperties(
      key -> PropertyValue.Plain(overrideSecret),
      "bootstrap.servers" -> PropertyValue.Plain("override:9092")
    )

    val merged = left ++ right
    val connection = ClusterConnection(
      kui.kernel.ClusterId.unsafe("prod"),
      BootstrapServers.unsafe("override:9092"),
      ClusterSecurity.Plaintext,
      merged,
      AdminTuning.default
    )

    assertEquals(merged.get(key), Some(PropertyValue.Sensitive(Secret(overrideSecret))))
    assertEquals(merged.unsafeValues(key), overrideSecret)
    assertEquals(merged.redactedValues(key), PropertyValue.RedactedMarker)
    assertEquals(merged.redactedValues("bootstrap.servers"), "override:9092")
    assert(!merged.render.contains(overrideSecret), merged.render)
    assert(!connection.toString.contains(overrideSecret), connection.toString)

    // Reverse direction: Plain on left overridden by Sensitive on right stays Sensitive.
    val promoted = right ++ left
    assertEquals(promoted.get(key), Some(PropertyValue.Sensitive(Secret(baseSecret))))
    assertEquals(promoted.redactedValues(key), PropertyValue.RedactedMarker)
  }

  test("sensitiveKeyRules covers hyphenated credentials, passwd variants, and non-suffix jaas keys") {
    val secret = "extended-credential-canary"
    val sensitiveKeys = List(
      "api-key",
      "x-api-key",
      "vendor.api-key",
      "vendor_api-key",
      "vendor-api-key",
      "vendor-apikey",
      "db-password",
      "tls-passphrase",
      "private-key",
      "signing-private-key",
      "passwd",
      "db.passwd",
      "db_passwd",
      "db-passwd",
      "jaas.config",
      "sasl.jaas.config.override",
      "custom.jaas.entry"
    )
    val plainKeys = List(
      "ssl.truststore.location",
      "ssl.keystore.location",
      "sasl.oauthbearer.assertion.private.key.file",
      "vendor.private-key.file",
      "vendor.private-key.path",
      "authorizer.class.name"
    )

    sensitiveKeys.foreach { key =>
      assert(ClientProperties.isSensitiveKey(key), s"expected '$key' to be sensitive")
      val props = ClientProperties.fromRaw(Map(key -> secret))
      assertEquals(props.get(key), Some(PropertyValue.Sensitive(Secret(secret))), key)
      assertEquals(props.redactedValues(key), PropertyValue.RedactedMarker, key)
      assert(!props.render.contains(secret), props.render)
    }

    plainKeys.foreach { key =>
      assert(!ClientProperties.isSensitiveKey(key), s"expected '$key' to stay plain")
    }
  }
}
