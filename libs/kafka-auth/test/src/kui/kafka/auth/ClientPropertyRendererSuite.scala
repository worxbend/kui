package kui.kafka.auth

import java.nio.charset.StandardCharsets
import java.util.Base64

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.cluster.*
import kui.kernel.{ClusterId, Secret, ValidationError}
import kui.testkit.{ClusterGenerators, KuiSuite, RedactionAssertions}

/** What the renderer promises about the map it builds.
  *
  * Three of these are the properties a reviewer would otherwise have to take on trust: the override layer
  * really does win over the keys KUI computes itself, hostname verification is rendered in both directions
  * rather than left to a client default, and no secret survives into either of the two renderings that are
  * safe to print.
  */
final class ClientPropertyRendererSuite extends KuiSuite {

  private val password: Secret[String] = Secret("kUiS3cr3t-password")

  private def connection(
      security: ClusterSecurity,
      overrides: ClientProperties = ClientProperties.empty
  ): ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9093"),
    security = security,
    overrides = overrides,
    admin = AdminTuning.default
  )

  private def render(
      security: ClusterSecurity,
      overrides: ClientProperties = ClientProperties.empty,
      purpose: ClientPurpose = ClientPurpose.Admin,
      clientId: String = "kui-admin-prod-1",
      materialized: Map[ClientPropertyRenderer.StoreRole, String] = Map.empty
  ): Either[List[String], ClientProperties] =
    ClientPropertyRenderer
      .render(connection(security, overrides), purpose, clientId, materialized)
      .left
      .map(_.toList.map(_.fieldName))

  private def values(
      security: ClusterSecurity,
      overrides: ClientProperties = ClientProperties.empty
  ): Map[String, String] =
    render(security, overrides).fold(errors => fail(errors.mkString(", ")), _.unsafeValues)

  private val sasl: ClusterSecurity =
    ClusterSecurity.Sasl(SaslProtocol.SaslSsl, SaslMechanism.ScramSha512("u", password), None)

  test("securityProtocolIsDerivedNotConfigured") {
    val table = List(
      ClusterSecurity.Plaintext -> "PLAINTEXT",
      ClusterSecurity.Ssl(TlsConfig.default) -> "SSL",
      ClusterSecurity
        .Sasl(SaslProtocol.SaslPlaintext, SaslMechanism.Plain("u", password), None) ->
        "SASL_PLAINTEXT",
      ClusterSecurity.Sasl(SaslProtocol.SaslSsl, SaslMechanism.Plain("u", password), None) ->
        "SASL_SSL"
    )

    table.foreach { (security, expected) =>
      assertEquals(values(security).get("security.protocol"), Some(expected))
    }
  }

  test("clientIdIsSetForEveryPurpose") {
    ClientPurpose.values.foreach { purpose =>
      val explicit = render(sasl, purpose = purpose, clientId = "explicit-id")
        .fold(errors => fail(errors.mkString(", ")), _.unsafeValues)

      assertEquals(explicit.get("client.id"), Some("explicit-id"))

      val derived = render(sasl, purpose = purpose, clientId = "  ")
        .fold(errors => fail(errors.mkString(", ")), _.unsafeValues)

      assertEquals(derived.get("client.id"), Some(s"${purpose.prefix}-prod"))
    }
  }

  test("hostnameVerificationOnRendersHttps") {
    val on = ClusterSecurity.Ssl(TlsConfig.default.copy(verifyHostname = true))

    assertEquals(values(on).get("ssl.endpoint.identification.algorithm"), Some("https"))
  }

  test("hostnameVerificationOffRendersTheEmptyAlgorithm") {
    val off = ClusterSecurity.Ssl(TlsConfig.default.copy(verifyHostname = false))

    assertEquals(values(off).get("ssl.endpoint.identification.algorithm"), Some(""))
  }

  test("inlineNonPemStoreWithoutAMaterializedPathIsAnError") {
    val inline = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(StoreSource.Inline(Secret("AAAA")), None, StoreType.Pkcs12)
        )
      )
    )

    assertEquals(render(inline), Left(List("ssl.truststore.location")))

    val withPath = render(
      inline,
      materialized = Map(ClientPropertyRenderer.StoreRole.TrustStore -> "/tmp/kui/truststore.p12")
    ).fold(errors => fail(errors.mkString(", ")), _.unsafeValues)

    assertEquals(withPath.get("ssl.truststore.location"), Some("/tmp/kui/truststore.p12"))
    assertEquals(withPath.get("ssl.truststore.type"), Some("PKCS12"))
  }

  test("bothStoresReportTheirMissingPathsTogether") {
    val inline = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.Inline(Secret("AAAA")), None, StoreType.Jks)),
        keystore = Some(KeyStoreRef(StoreSource.Inline(Secret("AAAA")), None, None, StoreType.Jks))
      )
    )

    assertEquals(render(inline), Left(List("ssl.truststore.location", "ssl.keystore.location")))
  }

  test("pemStoreRendersInlineAndNeedsNoPath") {
    val certificate = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val key = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"

    def inlineStore(text: String): StoreSource.Inline =
      StoreSource.Inline(
        Secret(Base64.getEncoder.encodeToString(text.getBytes(StandardCharsets.UTF_8)))
      )

    val pem = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(inlineStore(certificate), None, StoreType.Pem)),
        keystore = Some(KeyStoreRef(inlineStore(s"$key\n$certificate"), None, None, StoreType.Pem))
      )
    )

    val rendered = values(pem)

    assertEquals(rendered.get("ssl.truststore.type"), Some("PEM"))
    assertEquals(rendered.get("ssl.truststore.certificates"), Some(certificate))
    assertEquals(rendered.get("ssl.keystore.key"), Some(key))
    assertEquals(rendered.get("ssl.keystore.certificate.chain"), Some(certificate))
    assert(!rendered.contains("ssl.truststore.location"))
    assert(!rendered.contains("ssl.keystore.location"))
  }

  test("anInlinePemKeystoreWithNoPrivateKeyIsAnError") {
    val certificateOnly = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"

    val pem = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(
          KeyStoreRef(
            StoreSource.Inline(
              Secret(Base64.getEncoder.encodeToString(certificateOnly.getBytes(StandardCharsets.UTF_8)))
            ),
            None,
            None,
            StoreType.Pem
          )
        )
      )
    )

    assertEquals(render(pem), Left(List("ssl.keystore.key")))
  }

  test("pemKeystoreIgnoresEcParametersAndNonCertificateBlocks") {
    val ecParams = "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----"
    val ecKey = "-----BEGIN EC PRIVATE KEY-----\nMHcCAQEE\n-----END EC PRIVATE KEY-----"
    val pubKey = "-----BEGIN PUBLIC KEY-----\nMFkw\n-----END PUBLIC KEY-----"
    val csr = "-----BEGIN CERTIFICATE REQUEST-----\nMIIB\n-----END CERTIFICATE REQUEST-----"
    val certificate = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val trustedCert = "-----BEGIN TRUSTED CERTIFICATE-----\nMIIC\n-----END TRUSTED CERTIFICATE-----"
    val x509Cert = "-----BEGIN X509 CERTIFICATE-----\nMIID\n-----END X509 CERTIFICATE-----"

    def inlineStore(text: String): StoreSource.Inline =
      StoreSource.Inline(
        Secret(Base64.getEncoder.encodeToString(text.getBytes(StandardCharsets.UTF_8)))
      )

    val withParams = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(
          KeyStoreRef(
            inlineStore(s"$ecParams\n$ecKey\n$pubKey\n$csr\n$certificate\n$trustedCert\n$x509Cert"),
            None,
            None,
            StoreType.Pem
          )
        )
      )
    )

    val rendered = values(withParams)
    assertEquals(rendered.get("ssl.keystore.key"), Some(ecKey))
    assertEquals(
      rendered.get("ssl.keystore.certificate.chain"),
      Some(s"$certificate\n$trustedCert\n$x509Cert")
    )

    // EC PARAMETERS + PRIVATE KEY with no CERTIFICATE must fail rather than treating EC PARAMETERS as a cert.
    val noCert = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(KeyStoreRef(inlineStore(s"$ecParams\n$ecKey\n$pubKey"), None, None, StoreType.Pem))
      )
    )
    assertEquals(render(noCert), Left(List("ssl.keystore.key")))

    // Mismatched BEGIN/END labels must not be accepted as a valid block.
    val mismatched =
      "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END CERTIFICATE-----\n" +
        "-----BEGIN CERTIFICATE-----\nMIIB\n-----END PRIVATE KEY-----"
    val withMismatched = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(KeyStoreRef(inlineStore(mismatched), None, None, StoreType.Pem))
      )
    )
    assertEquals(render(withMismatched), Left(List("ssl.keystore.key")))
  }

  test("inlinePemRejectsInvalidUtf8Bytes") {
    val invalidUtf8Base64 = Base64.getEncoder.encodeToString(Array[Byte](0xc3.toByte, 0x28.toByte))

    val badTruststore = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.Inline(Secret(invalidUtf8Base64)), None, StoreType.Pem))
      )
    )
    assertEquals(render(badTruststore), Left(List("ssl.truststore.certificates")))

    val badKeystore = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        keystore = Some(KeyStoreRef(StoreSource.Inline(Secret(invalidUtf8Base64)), None, None, StoreType.Pem))
      )
    )
    assertEquals(render(badKeystore), Left(List("ssl.keystore.key")))
  }

  test("inlinePemTruststoreWithoutACertificateBlockIsAnError") {
    def inlineStore(text: String): StoreSource.Inline =
      StoreSource.Inline(
        Secret(Base64.getEncoder.encodeToString(text.getBytes(StandardCharsets.UTF_8)))
      )

    val emptyPem = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(inlineStore("not a pem block"), None, StoreType.Pem))
      )
    )
    assertEquals(render(emptyPem), Left(List("ssl.truststore.certificates")))

    val onlyParams = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(
            inlineStore("-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----"),
            None,
            StoreType.Pem
          )
        )
      )
    )
    assertEquals(render(onlyParams), Left(List("ssl.truststore.certificates")))
  }

  test("everyRenderedSensitiveKeyIsMarkedSensitive") {
    def inlinePem(text: String): StoreSource.Inline =
      StoreSource.Inline(
        Secret(Base64.getEncoder.encodeToString(text.getBytes(StandardCharsets.UTF_8)))
      )

    def sensitiveKeysOf(properties: ClientProperties): Set[String] =
      properties.keys.filter { key =>
        properties.get(key).exists {
          case PropertyValue.Sensitive(_) => true
          case PropertyValue.Plain(_) => false
        }
      }

    val pkcs12FromPath = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.ScramSha512("u", password),
      Some(
        TlsConfig(
          truststore = Some(
            TrustStoreRef(
              StoreSource.FromPath("/t.p12"),
              Some(Secret("kUiS3cr3t-truststore")),
              StoreType.Pkcs12
            )
          ),
          keystore = Some(
            KeyStoreRef(
              StoreSource.FromPath("/k.p12"),
              Some(Secret("kUiS3cr3t-keystore")),
              Some(Secret("kUiS3cr3t-key")),
              StoreType.Pkcs12
            )
          ),
          verifyHostname = true,
          enabledProtocols = None,
          cipherSuites = None
        )
      )
    )

    val certificate = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val privateKey = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"
    val inlinePemSecurity = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.ScramSha512("u", password),
      Some(
        TlsConfig(
          truststore = Some(
            TrustStoreRef(
              inlinePem(certificate),
              None,
              StoreType.Pem
            )
          ),
          keystore = Some(
            KeyStoreRef(
              inlinePem(s"$privateKey\n$certificate"),
              None,
              Some(Secret("kUiS3cr3t-pem-key")),
              StoreType.Pem
            )
          ),
          verifyHostname = true,
          enabledProtocols = None,
          cipherSuites = None
        )
      )
    )

    val pkcs12Properties =
      render(pkcs12FromPath).fold(errors => fail(errors.mkString(", ")), identity)
    val pemProperties =
      render(inlinePemSecurity).fold(errors => fail(errors.mkString(", ")), identity)

    val pkcs12Sensitive = sensitiveKeysOf(pkcs12Properties)
    val pemSensitive = sensitiveKeysOf(pemProperties)

    assertEquals(
      pkcs12Sensitive,
      Set("sasl.jaas.config", "ssl.truststore.password", "ssl.keystore.password", "ssl.key.password")
    )
    assert(
      pemSensitive.contains("ssl.keystore.key"),
      s"inline PEM private key was not marked sensitive: $pemSensitive"
    )
    assert(
      pemSensitive.contains("ssl.truststore.certificates"),
      s"inline PEM truststore certificates were not marked sensitive: $pemSensitive"
    )
    assert(
      pemSensitive.contains("ssl.keystore.certificate.chain"),
      s"inline PEM keystore certificate chain was not marked sensitive: $pemSensitive"
    )

    // Everything marked sensitive matches the documented set in both directions.
    val markedSensitive = pkcs12Sensitive ++ pemSensitive
    assertEquals(markedSensitive, ClientPropertyRenderer.sensitiveKeys)
  }

  test("overrideLayerWinsOverTheKeysKuiComputesItself") {
    val overrides = ClientProperties.fromRaw(
      Map(
        "security.protocol" -> "SASL_PLAINTEXT",
        "sasl.jaas.config" -> "org.example.Custom required;",
        "bootstrap.servers" -> "elsewhere:9092",
        "client.dns.lookup" -> "use_all_dns_ips"
      )
    )

    val rendered = values(sasl, overrides)

    assertEquals(rendered.get("security.protocol"), Some("SASL_PLAINTEXT"))
    assertEquals(rendered.get("sasl.jaas.config"), Some("org.example.Custom required;"))
    assertEquals(rendered.get("bootstrap.servers"), Some("elsewhere:9092"))
    assertEquals(rendered.get("client.dns.lookup"), Some("use_all_dns_ips"))
  }

  property("overrideLayerWinsOverEveryRenderedKey") {
    forAll(ClusterGenerators.genClientProperties) { overrides =>
      val properties = render(sasl, overrides).fold(errors => fail(errors.mkString(", ")), identity)

      overrides.keys.foreach { key =>
        assertEquals(
          properties.get(key).map(_.unsafeValue),
          overrides.get(key).map(_.unsafeValue),
          s"the override layer lost on $key"
        )
      }
    }
  }

  private val genPemBodySecret: Gen[String] =
    Gen
      .chooseNum(8, 24)
      .flatMap(n =>
        Gen.listOfN(n, Gen.alphaNumChar).map(chars => ClusterGenerators.SecretMarker + chars.mkString)
      )

  private def encodeInlinePem(text: String): StoreSource.Inline =
    StoreSource.Inline(
      Secret(Base64.getEncoder.encodeToString(text.getBytes(StandardCharsets.UTF_8)))
    )

  private val genRenderableTrustStoreRef: Gen[(TrustStoreRef, List[String])] =
    for {
      password <- Gen.option(ClusterGenerators.genSecretString)
      entry <- Gen.oneOf(
        for {
          certSecret <- genPemBodySecret
          pem = s"-----BEGIN CERTIFICATE-----\n$certSecret\n-----END CERTIFICATE-----"
          source = encodeInlinePem(pem)
        } yield (TrustStoreRef(source, None, StoreType.Pem), List(certSecret, pem)),
        for {
          storeType <- Gen.oneOf(StoreType.Jks, StoreType.Pkcs12)
          secret <- ClusterGenerators.genSecretString
        } yield (TrustStoreRef(StoreSource.Inline(secret), password, storeType), Nil),
        for {
          storeType <- ClusterGenerators.genStoreType
          host <- ClusterGenerators.genHost
          effectivePassword = if storeType == StoreType.Pem then None else password
        } yield (
          TrustStoreRef(StoreSource.FromPath(s"/etc/kui/$host.store"), effectivePassword, storeType),
          Nil
        )
      )
    } yield entry

  private val genRenderableKeyStoreRef: Gen[(KeyStoreRef, List[String])] =
    for {
      password <- Gen.option(ClusterGenerators.genSecretString)
      keyPassword <- Gen.option(ClusterGenerators.genSecretString)
      entry <- Gen.oneOf(
        for {
          keySecret <- genPemBodySecret
          certSecret <- genPemBodySecret
          keyBlock = s"-----BEGIN PRIVATE KEY-----\n$keySecret\n-----END PRIVATE KEY-----"
          certBlock = s"-----BEGIN CERTIFICATE-----\n$certSecret\n-----END CERTIFICATE-----"
          source = encodeInlinePem(s"$keyBlock\n$certBlock")
        } yield (
          KeyStoreRef(source, None, keyPassword, StoreType.Pem),
          List(keySecret, certSecret, keyBlock, certBlock)
        ),
        for {
          storeType <- Gen.oneOf(StoreType.Jks, StoreType.Pkcs12)
          secret <- ClusterGenerators.genSecretString
        } yield (KeyStoreRef(StoreSource.Inline(secret), password, keyPassword, storeType), Nil),
        for {
          storeType <- ClusterGenerators.genStoreType
          host <- ClusterGenerators.genHost
          effectivePassword = if storeType == StoreType.Pem then None else password
        } yield (
          KeyStoreRef(
            StoreSource.FromPath(s"/etc/kui/$host.store"),
            effectivePassword,
            keyPassword,
            storeType
          ),
          Nil
        )
      )
    } yield entry

  private val genRenderableTlsConfig: Gen[(TlsConfig, List[String])] =
    for {
      trust <- Gen.option(genRenderableTrustStoreRef)
      key <- Gen.option(genRenderableKeyStoreRef)
      verifyHostname <- Gen.oneOf(true, false)
      protocols <- Gen.option(Gen.const(List("TLSv1.3", "TLSv1.2")))
      ciphers <- Gen.option(Gen.const(List("TLS_AES_128_GCM_SHA256")))
    } yield (
      TlsConfig(trust.map(_._1), key.map(_._1), verifyHostname, protocols, ciphers),
      trust.toList.flatMap(_._2) ++ key.toList.flatMap(_._2)
    )

  private val genRenderableSecurity: Gen[(ClusterSecurity, List[String])] = Gen.oneOf(
    Gen.const((ClusterSecurity.Plaintext, Nil)),
    genRenderableTlsConfig.map((tls, decodedSecrets) => (ClusterSecurity.Ssl(tls), decodedSecrets)),
    for {
      protocol <- ClusterGenerators.genSaslProtocol
      mechanism <- ClusterGenerators.genSaslMechanism
      tls <- Gen.option(genRenderableTlsConfig)
    } yield (
      ClusterSecurity.Sasl(protocol, mechanism, tls.map(_._1)),
      tls.toList.flatMap(_._2)
    )
  )

  property("noSecretAppearsInRenderOrRedactedValues") {
    forAll(genRenderableSecurity) { (security, decodedPemSecrets) =>
      val rendered = ClientPropertyRenderer
        .render(
          connection(security),
          ClientPurpose.Admin,
          "kui-admin-prod",
          Map(
            ClientPropertyRenderer.StoreRole.TrustStore -> "/tmp/t",
            ClientPropertyRenderer.StoreRole.KeyStore -> "/tmp/k"
          )
        )
        .fold(errors => fail(s"expected valid render, got: ${errors.toList.mkString(", ")}"), identity)

      val printed = rendered.render + "\n" + rendered.redactedValues.mkString(",")
      val allSecrets = ClusterGenerators.secretsOfSecurity(security) ++ decodedPemSecrets

      allSecrets.foreach(secret => RedactionAssertions.assertNoLeak(printed, secret))

      if rendered.keys.exists(ClientPropertyRenderer.sensitiveKeys.contains) then
        RedactionAssertions.assertRedacted(printed)
    }
  }

  private val genInvalidSecurityWithSecrets: Gen[(ClusterSecurity, List[String])] = Gen.oneOf(
    // Non-Base64 inline PEM truststore and keystore carrying secrets
    for {
      secret <- ClusterGenerators.genAwkwardSecretString
      trust = TrustStoreRef(
        StoreSource.Inline(Secret(s"!not-base64-$secret")),
        Some(Secret(secret)),
        StoreType.Pem
      )
      key = KeyStoreRef(
        StoreSource.Inline(Secret(s"!not-base64-key-$secret")),
        Some(Secret(secret)),
        Some(Secret(secret)),
        StoreType.Pem
      )
    } yield (
      ClusterSecurity.Ssl(TlsConfig.default.copy(truststore = Some(trust), keystore = Some(key))),
      List(secret, s"!not-base64-$secret", s"!not-base64-key-$secret")
    ),
    // Valid Base64 inline PEM keystore missing a private key or certificate while carrying secrets
    for {
      secret <- genPemBodySecret
      certOnly = s"-----BEGIN CERTIFICATE-----\n$secret\n-----END CERTIFICATE-----"
      keyOnly = s"-----BEGIN PRIVATE KEY-----\n$secret\n-----END PRIVATE KEY-----"
      missingKey = KeyStoreRef(encodeInlinePem(certOnly), Some(Secret(secret)), None, StoreType.Pem)
      missingCert = TrustStoreRef(encodeInlinePem(keyOnly), Some(Secret(secret)), StoreType.Pem)
    } yield (
      ClusterSecurity.Ssl(
        TlsConfig.default.copy(truststore = Some(missingCert), keystore = Some(missingKey))
      ),
      List(secret, certOnly, keyOnly)
    ),
    // Inline non-PEM stores with no materialized paths
    for {
      secret <- ClusterGenerators.genAwkwardSecretString
      storeType <- Gen.oneOf(StoreType.Jks, StoreType.Pkcs12)
      trust = TrustStoreRef(StoreSource.Inline(Secret(secret)), Some(Secret(secret)), storeType)
      key = KeyStoreRef(
        StoreSource.Inline(Secret(secret)),
        Some(Secret(secret)),
        Some(Secret(secret)),
        storeType
      )
    } yield (
      ClusterSecurity.Ssl(TlsConfig.default.copy(truststore = Some(trust), keystore = Some(key))),
      List(secret)
    ),
    // SASL password containing a forbidden control character (newline)
    for {
      secret <- genPemBodySecret
      badPassword = s"$secret\ninjected"
    } yield (
      ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.ScramSha512("user", Secret(badPassword)),
        None
      ),
      List(secret, badPassword)
    ),
    // OAuth tokenEndpoint carrying embedded userinfo credentials
    for {
      secret <- genPemBodySecret
      badUrl = s"https://user:$secret@idp.example.com/oauth/token"
    } yield (
      ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.OAuthBearer(badUrl, "client", Secret(secret), None),
        None
      ),
      List(secret, badUrl)
    ),
    // Valid PEM truststore and keystore carrying forbidden store passwords
    for {
      tsSecret <- genPemBodySecret
      ksSecret <- genPemBodySecret
      cert = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
      key = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"
      trust = TrustStoreRef(encodeInlinePem(cert), Some(Secret(tsSecret)), StoreType.Pem)
      keyStore = KeyStoreRef(encodeInlinePem(s"$key\n$cert"), Some(Secret(ksSecret)), None, StoreType.Pem)
    } yield (
      ClusterSecurity.Ssl(TlsConfig.default.copy(truststore = Some(trust), keystore = Some(keyStore))),
      List(tsSecret, ksSecret)
    )
  )

  test("azureEntraDefaultEndpointRejectsInvalidNamespaceAndRedactsValue") {
    val invalidNamespaces = List(
      "",
      ".",
      "..",
      "tenant/evil",
      "tenant@evil.com",
      "tenant?api-version=1",
      "tenant#fragment",
      "tenant space",
      "tenant\nline",
      "tenant\tline",
      "tenant\\path"
    )

    invalidNamespaces.foreach { badNamespace =>
      val security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.AzureEntra(badNamespace, None),
        None
      )

      ClientPropertyRenderer.render(connection(security), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(props) =>
          fail(s"expected invalid Azure namespace '$badNamespace' to fail, got ${props.render}")
        case Left(errors) =>
          assertEquals(errors.toList.map(_.fieldName), List("sasl.oauthbearer.token.endpoint.url"))
          errors.toList.foreach {
            case ValidationError.Format(field, _, got) =>
              assertEquals(field, "sasl.oauthbearer.token.endpoint.url")
              assertEquals(got, "<the configured value>")
            case other => fail(s"expected ValidationError.Format, got $other")
          }
          if badNamespace.length >= 4 then
            RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), badNamespace)
      }
    }

    val valid = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.AzureEntra("tenant_123-abc.servicebus.windows.net", None),
      None
    )
    assertEquals(
      values(valid).get("sasl.oauthbearer.token.endpoint.url"),
      Some("https://login.microsoftonline.com/tenant_123-abc.servicebus.windows.net/oauth2/v2.0/token")
    )
  }

  test("oauthAndAzureExplicitTokenEndpointRejectsUnsafeUrlsWithoutEchoingUrl") {
    val secretToken = "kUiS3cr3t-urlpass"
    val invalidUrls = List(
      "file:///etc/passwd",
      "ftp://idp.example.com/token",
      "javascript:alert(1)",
      "https:///token",
      "http://",
      s"https://user:$secretToken@idp.example.com/token",
      "https://@idp.example.com/token",
      "https://idp.example.com:0/token",
      "https://idp.example.com:65536/token",
      "https://idp.example.com:99999/token",
      "https://idp.example.com:/token",
      "https://[::1]:/token",
      s"https://idp.example.com/token#$secretToken",
      "https://idp.example.com/token#",
      "https://idp.example.com/token\r\nX-Injected: 1",
      "https://idp.example.com/token\tfoo",
      "https://idp.example.com/token with space",
      "not a url at all"
    )

    invalidUrls.foreach { badUrl =>
      val mechanisms = List(
        SaslMechanism.OAuthBearer(badUrl, "kui-client", password, None),
        SaslMechanism.AzureEntra("valid.servicebus.windows.net", Some(badUrl))
      )

      mechanisms.foreach { mechanism =>
        val security = ClusterSecurity.Sasl(SaslProtocol.SaslSsl, mechanism, None)
        ClientPropertyRenderer.render(connection(security), ClientPurpose.Admin, "kui-admin-prod") match {
          case Right(props) =>
            fail(s"expected invalid tokenEndpoint '$badUrl' to fail, got ${props.render}")
          case Left(errors) =>
            assertEquals(errors.toList.map(_.fieldName), List("sasl.oauthbearer.token.endpoint.url"))
            errors.toList.foreach {
              case ValidationError.Format(field, _, got) =>
                assertEquals(field, "sasl.oauthbearer.token.endpoint.url")
                assertEquals(got, "<the configured value>")
              case other => fail(s"expected ValidationError.Format, got $other")
            }
            val rendered = errors.toList.map(e => s"${e.message} (${e.toString})").mkString("\n")
            RedactionAssertions.assertNoLeak(rendered, secretToken)
            RedactionAssertions.assertNoLeak(rendered, badUrl)
        }
      }
    }

    val validUrls = List(
      "https://idp.example.com/oauth2/token",
      "http://localhost:8080/realms/kui/protocol/openid-connect/token",
      "HTTPS://idp.example.com:8443/token?api-version=2",
      "https://idp.example.com:1/token",
      "https://idp.example.com:65535/token?grant=client_credentials",
      "https://[::1]:8443/token"
    )
    validUrls.foreach { validUrl =>
      val oauth = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.OAuthBearer(validUrl, "kui-client", password, None),
        None
      )
      assertEquals(values(oauth).get("sasl.oauthbearer.token.endpoint.url"), Some(validUrl))

      val azure = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.AzureEntra("ignored-when-explicit", Some(validUrl)),
        None
      )
      assertEquals(values(azure).get("sasl.oauthbearer.token.endpoint.url"), Some(validUrl))
    }
  }

  test("gssapiServiceNameRejectsForbiddenControlCharacters") {
    val badServiceNames = List("kafka\ninjected", "kafka\rinjected", "kafka\tinjected", "kafka\u0000null")
    badServiceNames.foreach { badName =>
      val security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.Gssapi(badName, "kui@EXAMPLE.COM", None, useTicketCache = false, storeKey = false),
        None
      )
      ClientPropertyRenderer.render(connection(security), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(props) =>
          fail(s"expected invalid serviceName '$badName' to fail, got ${props.render}")
        case Left(errors) =>
          assertEquals(errors.toList.map(_.fieldName), List("sasl.kerberos.service.name"))
          RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), badName)
      }
    }
  }

  test("renderSaslAccumulatesExtraPropertyAndJaasErrorsTogether") {
    val badSecret = "kUiS3cr3t-jaas\nbad"
    val oauth = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.OAuthBearer("file:///etc/passwd", "client", Secret(badSecret), None),
      None
    )
    ClientPropertyRenderer.render(connection(oauth), ClientPurpose.Admin, "kui-admin-prod") match {
      case Right(props) => fail(s"expected combined validation errors, got ${props.render}")
      case Left(errors) =>
        assertEquals(
          errors.toList.map(_.fieldName),
          List("sasl.oauthbearer.token.endpoint.url", "sasl.jaas.config.clientSecret")
        )
        RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), "kUiS3cr3t-jaas")
    }

    val gssapi = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism
        .Gssapi("kafka\nbad", "kui\nbad@EXAMPLE.COM", None, useTicketCache = false, storeKey = false),
      None
    )
    assertEquals(render(gssapi), Left(List("sasl.kerberos.service.name", "sasl.jaas.config.principal")))

    val multiJaas = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.Gssapi(
        "   ",
        "kui\nbad@EXAMPLE.COM",
        Some("/etc/kui/\tbad.keytab"),
        useTicketCache = false,
        storeKey = false
      ),
      None
    )
    assertEquals(
      render(multiJaas),
      Left(List("sasl.kerberos.service.name", "sasl.jaas.config.principal", "sasl.jaas.config.keyTab"))
    )

    val multiScram = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.ScramSha512("user\nbad", Secret("kUiS3cr3t-pass\tbad")),
      None
    )
    ClientPropertyRenderer.render(connection(multiScram), ClientPurpose.Admin, "kui-admin-prod") match {
      case Right(props) => fail(s"expected both JAAS option errors, got ${props.render}")
      case Left(errors) =>
        assertEquals(
          errors.toList.map(_.fieldName),
          List("sasl.jaas.config.username", "sasl.jaas.config.password")
        )
        RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), "kUiS3cr3t-pass")
    }
  }

  test("gssapiServiceNameRejectsBlankValues") {
    List("", "   ").foreach { blank =>
      val security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.Gssapi(blank, "kui@EXAMPLE.COM", None, useTicketCache = false, storeKey = false),
        None
      )
      assertEquals(render(security), Left(List("sasl.kerberos.service.name")))
    }
  }

  test("fromPathStoresRejectBlankAndControlCharacterLocationsAndAccumulate") {
    val badLocations = List("", "   ", "/etc/kui/\nstore.p12", "/etc/kui/\tstore.p12", "/etc/kui/s\u0000.jks")
    badLocations.foreach { badPath =>
      val trustBad = ClusterSecurity.Ssl(
        TlsConfig.default.copy(
          truststore = Some(TrustStoreRef(StoreSource.FromPath(badPath), None, StoreType.Pkcs12))
        )
      )
      val keyBad = ClusterSecurity.Ssl(
        TlsConfig.default.copy(
          keystore = Some(KeyStoreRef(StoreSource.FromPath(badPath), None, None, StoreType.Jks))
        )
      )

      ClientPropertyRenderer.render(connection(trustBad), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(props) => fail(s"expected invalid truststore path '$badPath' to fail, got ${props.render}")
        case Left(errors) =>
          assertEquals(errors.toList.map(_.fieldName), List("ssl.truststore.location"))
          if badPath.trim.length >= 4 then
            RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), badPath)
      }

      assertEquals(render(keyBad), Left(List("ssl.keystore.location")))
    }

    val bothBad = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.FromPath("  "), None, StoreType.Pkcs12)),
        keystore = Some(KeyStoreRef(StoreSource.FromPath("/etc/kui/\nbad.jks"), None, None, StoreType.Jks))
      )
    )
    assertEquals(render(bothBad), Left(List("ssl.truststore.location", "ssl.keystore.location")))
  }

  test("tlsEnabledProtocolsAndCipherSuitesRejectEmptyBlankCommaOrControlCharacterEntries") {
    val invalidLists: List[List[String]] = List(
      Nil,
      List(""),
      List("   "),
      List("TLSv1.3", ""),
      List("TLSv1.3,TLSv1.2"),
      List("TLSv1.3\nTLSv1.2"),
      List("TLSv1.3\t")
    )

    invalidLists.foreach { badList =>
      val badProtocols = ClusterSecurity.Ssl(TlsConfig.default.copy(enabledProtocols = Some(badList)))
      ClientPropertyRenderer.render(connection(badProtocols), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(props) => fail(s"expected invalid enabledProtocols $badList to fail, got ${props.render}")
        case Left(errors) =>
          assertEquals(errors.toList.map(_.fieldName), List("ssl.enabled.protocols"))
          badList.filter(_.length >= 4).foreach { raw =>
            RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), raw)
          }
      }

      val badCiphers = ClusterSecurity.Ssl(TlsConfig.default.copy(cipherSuites = Some(badList)))
      ClientPropertyRenderer.render(connection(badCiphers), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(props) => fail(s"expected invalid cipherSuites $badList to fail, got ${props.render}")
        case Left(errors) =>
          assertEquals(errors.toList.map(_.fieldName), List("ssl.cipher.suites"))
          badList.filter(_.length >= 4).foreach { raw =>
            RedactionAssertions.assertNoLeak(errors.toList.map(_.message).mkString("\n"), raw)
          }
      }
    }

    // All four TLS validation failures accumulate together.
    val allTlsInvalid = ClusterSecurity.Ssl(
      TlsConfig(
        truststore = Some(TrustStoreRef(StoreSource.FromPath(""), None, StoreType.Pkcs12)),
        keystore = Some(KeyStoreRef(StoreSource.FromPath(" "), None, None, StoreType.Jks)),
        verifyHostname = true,
        enabledProtocols = Some(Nil),
        cipherSuites = Some(List("TLS_AES_128_GCM_SHA256,EVIL"))
      )
    )
    assertEquals(
      render(allTlsInvalid),
      Left(
        List(
          "ssl.truststore.location",
          "ssl.keystore.location",
          "ssl.enabled.protocols",
          "ssl.cipher.suites"
        )
      )
    )

    // Valid lists render comma-separated.
    val validTls = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        enabledProtocols = Some(List("TLSv1.3", "TLSv1.2")),
        cipherSuites = Some(List("TLS_AES_256_GCM_SHA384", "TLS_AES_128_GCM_SHA256"))
      )
    )
    val rendered = values(validTls)
    assertEquals(rendered.get("ssl.enabled.protocols"), Some("TLSv1.3,TLSv1.2"))
    assertEquals(
      rendered.get("ssl.cipher.suites"),
      Some("TLS_AES_256_GCM_SHA384,TLS_AES_128_GCM_SHA256")
    )
  }

  test("renderAccumulatesTlsAndSaslErrorsTogetherInOrder") {
    val combined = ClusterSecurity.Sasl(
      SaslProtocol.SaslSsl,
      SaslMechanism.Gssapi(
        "kafka\nbad",
        "kui\nbad@EXAMPLE.COM",
        None,
        useTicketCache = false,
        storeKey = false
      ),
      Some(
        TlsConfig.default.copy(
          truststore = Some(TrustStoreRef(StoreSource.FromPath("  "), None, StoreType.Pkcs12)),
          keystore = Some(KeyStoreRef(StoreSource.Inline(Secret("AAAA")), None, None, StoreType.Jks))
        )
      )
    )

    assertEquals(
      render(combined),
      Left(
        List(
          "ssl.truststore.location",
          "ssl.keystore.location",
          "sasl.kerberos.service.name",
          "sasl.jaas.config.principal"
        )
      )
    )
  }

  test("pemStoresRejectStorePasswordsWithRedactedErrorsWhileAllowingKeyPassword") {
    val certificate = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    val privateKey = "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"
    val trustPasswordRaw = "kUiS3cr3t-pem-truststore-pass"
    val keyStorePasswordRaw = "kUiS3cr3t-pem-keystore-pass"
    val keyPasswordRaw = "kUiS3cr3t-pem-key-pass"
    val trustPassword = Secret(trustPasswordRaw)
    val keyStorePassword = Secret(keyStorePasswordRaw)
    val keyPassword = Secret(keyPasswordRaw)

    // Inline PEM truststore + keystore with store passwords are both rejected and secrets are never echoed.
    val inlineWithStorePasswords = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(encodeInlinePem(certificate), Some(trustPassword), StoreType.Pem)),
        keystore = Some(
          KeyStoreRef(
            encodeInlinePem(s"$privateKey\n$certificate"),
            Some(keyStorePassword),
            Some(keyPassword),
            StoreType.Pem
          )
        )
      )
    )

    ClientPropertyRenderer.render(
      connection(inlineWithStorePasswords),
      ClientPurpose.Admin,
      "kui-admin-prod"
    ) match {
      case Right(props) => fail(s"expected PEM store passwords to be rejected, got ${props.render}")
      case Left(errors) =>
        assertEquals(
          errors.toList.map(_.fieldName),
          List("ssl.truststore.password", "ssl.keystore.password")
        )
        errors.toList.foreach {
          case ValidationError.Invariant(_, reason) => assert(reason.contains("PEM"), reason)
          case other => fail(s"expected ValidationError.Invariant, got $other")
        }
        assert(
          errors.toList
            .find(_.fieldName == "ssl.keystore.password")
            .exists(_.message.contains("ssl.key.password")),
          errors.toList.map(_.message).mkString("; ")
        )
        val renderedErrors = errors.toList.map(e => s"${e.message} (${e.toString})").mkString("\n")
        RedactionAssertions.assertNoLeak(renderedErrors, trustPasswordRaw)
        RedactionAssertions.assertNoLeak(renderedErrors, keyStorePasswordRaw)
        RedactionAssertions.assertNoLeak(renderedErrors, keyPasswordRaw)
    }

    // File-backed (FromPath) PEM stores with store passwords are also rejected.
    val fromPathWithStorePasswords = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(
          TrustStoreRef(StoreSource.FromPath("/etc/kui/ca.pem"), Some(trustPassword), StoreType.Pem)
        ),
        keystore = Some(
          KeyStoreRef(
            StoreSource.FromPath("/etc/kui/client.pem"),
            Some(keyStorePassword),
            Some(keyPassword),
            StoreType.Pem
          )
        )
      )
    )
    assertEquals(
      render(fromPathWithStorePasswords),
      Left(List("ssl.truststore.password", "ssl.keystore.password"))
    )

    // Store password errors accumulate alongside invalid PEM content or blank path errors.
    val accumulated = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.FromPath("  "), Some(trustPassword), StoreType.Pem)),
        keystore = Some(
          KeyStoreRef(encodeInlinePem(certificate), Some(keyStorePassword), None, StoreType.Pem)
        )
      )
    )
    assertEquals(
      render(accumulated),
      Left(
        List(
          "ssl.truststore.location",
          "ssl.truststore.password",
          "ssl.keystore.key",
          "ssl.keystore.password"
        )
      )
    )

    // PEM keystore with password = None and keyPassword = Some(...) renders cleanly for both inline and path.
    val validInlinePemWithKeyPass = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(encodeInlinePem(certificate), None, StoreType.Pem)),
        keystore = Some(
          KeyStoreRef(
            encodeInlinePem(s"$privateKey\n$certificate"),
            None,
            Some(keyPassword),
            StoreType.Pem
          )
        )
      )
    )
    val inlineRendered =
      render(validInlinePemWithKeyPass).fold(errors => fail(errors.mkString(", ")), identity)
    assertEquals(inlineRendered.get("ssl.key.password"), Some(PropertyValue.Sensitive(keyPassword)))
    assert(!inlineRendered.keys.contains("ssl.truststore.password"))
    assert(!inlineRendered.keys.contains("ssl.keystore.password"))

    val validPathPemWithKeyPass = ClusterSecurity.Ssl(
      TlsConfig.default.copy(
        truststore = Some(TrustStoreRef(StoreSource.FromPath("/etc/kui/ca.pem"), None, StoreType.Pem)),
        keystore = Some(
          KeyStoreRef(
            StoreSource.FromPath("/etc/kui/client.pem"),
            None,
            Some(keyPassword),
            StoreType.Pem
          )
        )
      )
    )
    val pathRendered =
      render(validPathPemWithKeyPass).fold(errors => fail(errors.mkString(", ")), identity)
    assertEquals(pathRendered.get("ssl.truststore.type"), Some(PropertyValue.Plain("PEM")))
    assertEquals(pathRendered.get("ssl.keystore.type"), Some(PropertyValue.Plain("PEM")))
    assertEquals(pathRendered.get("ssl.key.password"), Some(PropertyValue.Sensitive(keyPassword)))
    assert(!pathRendered.keys.contains("ssl.truststore.password"))
    assert(!pathRendered.keys.contains("ssl.keystore.password"))
  }

  property("validationErrorsNeverLeakSecrets") {
    forAll(genInvalidSecurityWithSecrets) { (security, extraSecrets) =>
      ClientPropertyRenderer.render(connection(security), ClientPurpose.Admin, "kui-admin-prod") match {
        case Right(properties) =>
          fail(s"expected validation error for invalid security config, got ${properties.render}")
        case Left(errors) =>
          val renderedErrors = errors.toList
            .map(error => s"${error.fieldName}: ${error.message} (${error.toString})")
            .mkString("\n")
          val allSecrets = (ClusterGenerators.secretsOfSecurity(security) ++ extraSecrets).distinct
          allSecrets.foreach(secret => RedactionAssertions.assertNoLeak(renderedErrors, secret))
      }
    }
  }
}
