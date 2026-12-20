package kui.kafka.auth

import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.util.Locale

import scala.util.Try
import scala.util.matching.Regex

import cats.data.NonEmptyList
import cats.syntax.all.*

import kui.kafka.auth.Jaas.{JaasFlag, JaasValue}
import kui.kernel.cluster.*
import kui.kernel.{Secret, ValidationError}

/** The single place in KUI where a Kafka client property map is assembled.
  *
  * Everything else — the admin client factory, the store's consumer, the store's producer, and in M8 the
  * configuration wizard's validator — calls this and nothing else. That is what makes the quoting rule, the
  * redaction rule and the override precedence one implementation each instead of one per call site.
  */
object ClientPropertyRenderer {

  /** Which of the two stores a materialized path belongs to. */
  enum StoreRole {
    case TrustStore
    case KeyStore
  }

  object StoreRole {
    given CanEqual[StoreRole, StoreRole] = CanEqual.derived
  }

  /** The keys this renderer marks `Sensitive`, as a set a reviewer can read in one place.
    *
    * `everyRenderedSensitiveKeyIsMarkedSensitive` asserts set equality against what a render actually
    * produced, so a key added on either side without the other fails the suite.
    */
  val sensitiveKeys: Set[String] = Set(
    "sasl.jaas.config",
    "ssl.truststore.password",
    "ssl.keystore.password",
    "ssl.key.password",
    "ssl.keystore.key",
    "ssl.truststore.certificates",
    "ssl.keystore.certificate.chain"
  )

  /** Turns a typed connection into the property map a Kafka client is constructed from.
    *
    * The order of assembly is binding, because the last writer of a key wins:
    *
    *   1. `bootstrap.servers` and `client.id`
    *   2. `security.protocol`, derived from the security setting rather than configured beside it
    *   3. the TLS block, whenever the connection uses TLS at all
    *   4. the SASL block: `sasl.mechanism`, `sasl.jaas.config` and the mechanism-specific keys
    *   5. the per-purpose non-security defaults
    *   6. `connection.overrides`, applied last and winning on every key (ADR-022)
    *
    * An inline keystore that is not PEM renders a `location` pointing at the path `materialized` supplies.
    * When `materialized` has no entry for such a store the render fails, rather than emitting a `location`
    * property with an empty value that a Kafka client would report as a missing file with no indication of
    * which cluster asked for it. KAFKA-003 owns filling that map.
    */
  def render(
      connection: ClusterConnection,
      purpose: ClientPurpose,
      clientId: String,
      materialized: Map[StoreRole, String] = Map.empty
  ): Either[NonEmptyList[ValidationError], ClientProperties] = {
    val identity = ClientProperties.fromMap(
      Map(
        "bootstrap.servers" -> PropertyValue.Plain(connection.bootstrapServers.value),
        "client.id" -> PropertyValue.Plain(effectiveClientId(connection, purpose, clientId)),
        "security.protocol" -> PropertyValue.Plain(connection.security.securityProtocol)
      )
    )

    val tls: Either[NonEmptyList[ValidationError], ClientProperties] =
      connection.security.tlsConfig.fold(Right(ClientProperties.empty))(renderTls(_, materialized))

    val sasl: Either[NonEmptyList[ValidationError], ClientProperties] =
      connection.security.saslMechanism.fold(Right(ClientProperties.empty))(renderSasl)

    (tls, sasl) match {
      case (Right(tlsProperties), Right(saslProperties)) =>
        Right(
          identity ++ tlsProperties ++ saslProperties ++ defaultsFor(purpose) ++
            connection.overrides
        )
      case (Left(left), Left(right)) => Left(left ++ right.toList)
      case (Left(left), _) => Left(left)
      case (_, Left(right)) => Left(right)
    }
  }

  /** A blank `clientId` is filled in from the purpose and the cluster, so that a caller that has nothing
    * better to say still produces an attributable id rather than letting Kafka generate an anonymous one.
    */
  private def effectiveClientId(
      connection: ClusterConnection,
      purpose: ClientPurpose,
      clientId: String
  ): String =
    if clientId.isBlank then s"${purpose.prefix}-${connection.id.value}" else clientId

  /** M1 adds no non-security defaults. The hook exists because `ClientPurpose` is threaded through for
    * exactly this reason and a later task (`isolation.level` for the store's consumer, `enable.idempotence`
    * for its producer) needs somewhere to put them that is not a call site.
    */
  private def defaultsFor(purpose: ClientPurpose): ClientProperties = purpose match {
    case ClientPurpose.Admin => ClientProperties.empty
    case ClientPurpose.Consumer => ClientProperties.empty
    case ClientPurpose.Producer => ClientProperties.empty
  }

  // ---------------------------------------------------------------- TLS

  private def renderTls(
      tls: TlsConfig,
      materialized: Map[StoreRole, String]
  ): Either[NonEmptyList[ValidationError], ClientProperties] = {
    val truststore = tls.truststore.fold(Right(ClientProperties.empty))(
      renderTrustStore(_, materialized.get(StoreRole.TrustStore))
    )

    val keystore = tls.keystore.fold(Right(ClientProperties.empty))(
      renderKeyStore(_, materialized.get(StoreRole.KeyStore))
    )

    val protocols = validateCsvList(tls.enabledProtocols, "ssl.enabled.protocols")
    val ciphers = validateCsvList(tls.cipherSuites, "ssl.cipher.suites")

    (truststore.toValidated, keystore.toValidated, protocols.toValidated, ciphers.toValidated).mapN {
      (t, k, maybeProtocols, maybeCiphers) =>
        val fixed = ClientProperties.fromMap(
          Map(
            // Rendered explicitly in both directions. Relying on the client's default for the "on"
            // case is how a hostname check silently disappears in a client upgrade, and an empty
            // value is what turns it off.
            "ssl.endpoint.identification.algorithm" ->
              PropertyValue.Plain(if tls.verifyHostname then "https" else "")
          ) ++
            maybeProtocols.map(value => "ssl.enabled.protocols" -> PropertyValue.Plain(value)) ++
            maybeCiphers.map(value => "ssl.cipher.suites" -> PropertyValue.Plain(value))
        )
        fixed ++ t ++ k
    }.toEither
  }

  private def validateCsvList(
      values: Option[List[String]],
      field: String
  ): Either[NonEmptyList[ValidationError], Option[String]] =
    values match {
      case None => Right(None)
      case Some(Nil) =>
        Left(
          NonEmptyList.one(
            ValidationError.Invariant(field, "must contain at least one entry when configured")
          )
        )
      case Some(entries) =>
        val hasInvalidEntry = entries.exists { entry =>
          entry.isBlank || entry.contains(',') || entry.exists(Jaas.forbiddenCharacters.contains)
        }
        if hasInvalidEntry then
          Left(
            NonEmptyList.one(
              ValidationError.Format(
                field,
                "a non-empty list of non-blank entries without commas or control characters",
                "<the configured value>"
              )
            )
          )
        else Right(Some(entries.mkString(",")))
    }

  private def validateStoreLocation(
      location: String,
      field: String
  ): Either[NonEmptyList[ValidationError], String] =
    if location.exists(Jaas.forbiddenCharacters.contains) then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant(
            field,
            "must not contain a control character (a line break or a tab)"
          )
        )
      )
    else if location.isBlank then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant(field, "must not be blank")
        )
      )
    else Right(location)

  private def renderTrustStore(
      ref: TrustStoreRef,
      path: Option[String]
  ): Either[NonEmptyList[ValidationError], ClientProperties] = {
    val password =
      ref.password.map(p => "ssl.truststore.password" -> PropertyValue.Sensitive(p)).toMap

    (ref.storeType, ref.source) match {
      case (StoreType.Pem, StoreSource.Inline(base64)) =>
        for {
          pem <- decode(base64, "ssl.truststore.certificates")
          certificates <- extractCertificates(pem, "ssl.truststore.certificates")
        } yield ClientProperties.fromMap(
          Map(
            "ssl.truststore.type" -> PropertyValue.Plain("PEM"),
            "ssl.truststore.certificates" -> PropertyValue.Sensitive(Secret(certificates))
          ) ++ password
        )

      case (storeType, StoreSource.FromPath(location)) =>
        validateStoreLocation(location, "ssl.truststore.location").map { validLocation =>
          ClientProperties.fromMap(
            Map(
              "ssl.truststore.type" -> PropertyValue.Plain(storeType.wireName),
              "ssl.truststore.location" -> PropertyValue.Plain(validLocation)
            ) ++ password
          )
        }

      case (storeType, StoreSource.Inline(_)) =>
        path.toRight(missingPath("ssl.truststore.location")).map { location =>
          ClientProperties.fromMap(
            Map(
              "ssl.truststore.type" -> PropertyValue.Plain(storeType.wireName),
              "ssl.truststore.location" -> PropertyValue.Plain(location)
            ) ++ password
          )
        }
    }
  }

  private def renderKeyStore(
      ref: KeyStoreRef,
      path: Option[String]
  ): Either[NonEmptyList[ValidationError], ClientProperties] = {
    val passwords =
      ref.password.map(p => "ssl.keystore.password" -> PropertyValue.Sensitive(p)).toMap ++
        ref.keyPassword.map(p => "ssl.key.password" -> PropertyValue.Sensitive(p)).toMap

    (ref.storeType, ref.source) match {
      case (StoreType.Pem, StoreSource.Inline(base64)) =>
        for {
          pem <- decode(base64, "ssl.keystore.key")
          split <- splitPem(pem)
        } yield ClientProperties.fromMap(
          Map(
            "ssl.keystore.type" -> PropertyValue.Plain("PEM"),
            "ssl.keystore.key" -> PropertyValue.Sensitive(Secret(split._1)),
            "ssl.keystore.certificate.chain" -> PropertyValue.Sensitive(Secret(split._2))
          ) ++ passwords
        )

      case (storeType, StoreSource.FromPath(location)) =>
        validateStoreLocation(location, "ssl.keystore.location").map { validLocation =>
          ClientProperties.fromMap(
            Map(
              "ssl.keystore.type" -> PropertyValue.Plain(storeType.wireName),
              "ssl.keystore.location" -> PropertyValue.Plain(validLocation)
            ) ++ passwords
          )
        }

      case (storeType, StoreSource.Inline(_)) =>
        path.toRight(missingPath("ssl.keystore.location")).map { location =>
          ClientProperties.fromMap(
            Map(
              "ssl.keystore.type" -> PropertyValue.Plain(storeType.wireName),
              "ssl.keystore.location" -> PropertyValue.Plain(location)
            ) ++ passwords
          )
        }
    }
  }

  private def missingPath(field: String): NonEmptyList[ValidationError] =
    NonEmptyList.one(
      ValidationError.Invariant(
        field,
        "an inline JKS or PKCS12 store has to be written to a file before a Kafka client can read " +
          "it, and no materialized path was supplied for it"
      )
    )

  private val PemBlockPattern: Regex =
    "(?s)-----BEGIN ([^-\\r\\n]+)-----(?:(?!-----).)*?-----END \\1-----".r

  private val CertificateLabels: Set[String] =
    Set("CERTIFICATE", "TRUSTED CERTIFICATE", "X509 CERTIFICATE")

  private def isPrivateKeyLabel(label: String): Boolean =
    label == "PRIVATE KEY" || label.endsWith(" PRIVATE KEY")

  private def decode(
      base64: Secret[String],
      field: String
  ): Either[NonEmptyList[ValidationError], String] =
    for {
      bytes <- Base64Decoding.decodeBytes(base64, field).left.map(NonEmptyList.one)
      text <- decodeUtf8(bytes, field)
    } yield text

  private def decodeUtf8(
      bytes: Array[Byte],
      field: String
  ): Either[NonEmptyList[ValidationError], String] =
    Try {
      val decoder = StandardCharsets.UTF_8
        .newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
      decoder.decode(ByteBuffer.wrap(bytes)).toString
    }.toEither.left.map(_ =>
      NonEmptyList.one(
        ValidationError.Format(field, "valid UTF-8 PEM text", "<the configured value>")
      )
    )

  /** Extracts paired `-----BEGIN <LABEL>----- ... -----END <LABEL>-----` PEM blocks as `(label, block)`. */
  private def pemBlocks(pem: String): List[(String, String)] =
    PemBlockPattern.findAllMatchIn(pem).map(m => m.group(1).trim -> m.matched).toList

  private def extractCertificates(
      pem: String,
      field: String
  ): Either[NonEmptyList[ValidationError], String] = {
    val certificates = pemBlocks(pem).collect {
      case (label, block) if CertificateLabels.contains(label) => block
    }

    if certificates.isEmpty then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant(
            field,
            "an inline PEM truststore must contain at least one CERTIFICATE block; " +
              "found 0 certificate block(s)"
          )
        )
      )
    else Right(certificates.mkString("\n"))
  }

  /** Splits a PEM bundle into its private-key blocks and its certificate blocks, which is what Kafka's two
    * inline keystore properties want: `ssl.keystore.key` takes the key, and `ssl.keystore.certificate.chain`
    * takes the certificates. An operator supplies one file containing both, because that is what every tool
    * emits.
    *
    * Benign parameter blocks (such as `EC PARAMETERS` emitted by `openssl ecparam -genkey`) and
    * non-certificate blocks (`PUBLIC KEY`, `CERTIFICATE REQUEST`) are explicitly ignored rather than
    * misclassified as certificates.
    */
  private def splitPem(pem: String): Either[NonEmptyList[ValidationError], (String, String)] = {
    val blocks = pemBlocks(pem)
    val keys = blocks.collect { case (label, block) if isPrivateKeyLabel(label) => block }
    val certificates = blocks.collect { case (label, block) if CertificateLabels.contains(label) => block }

    if keys.isEmpty || certificates.isEmpty then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant(
            "ssl.keystore.key",
            "an inline PEM keystore must contain both a PRIVATE KEY block and at least one " +
              s"CERTIFICATE block; found ${keys.size} key block(s) and ${certificates.size} " +
              "certificate block(s)"
          )
        )
      )
    else Right((keys.mkString("\n"), certificates.mkString("\n")))
  }

  // ---------------------------------------------------------------- SASL

  private val AzureNamespacePattern: Regex = "^[A-Za-z0-9._-]+$".r

  private def renderSasl(
      mechanism: SaslMechanism
  ): Either[NonEmptyList[ValidationError], ClientProperties] = {
    val extra: Either[NonEmptyList[ValidationError], Map[String, PropertyValue]] = mechanism match {
      case SaslMechanism.Gssapi(serviceName, _, _, _, _) =>
        validateKerberosServiceName(serviceName).map(valid =>
          Map("sasl.kerberos.service.name" -> PropertyValue.Plain(valid))
        )

      case SaslMechanism.OAuthBearer(tokenEndpoint, _, _, _) =>
        validateTokenEndpoint(tokenEndpoint).map(valid =>
          Map(
            "sasl.login.callback.handler.class" ->
              PropertyValue.Plain(LoginModules.OAuthBearerCallbackHandler),
            "sasl.oauthbearer.token.endpoint.url" -> PropertyValue.Plain(valid)
          )
        )

      case SaslMechanism.AwsMskIam(_, _, _) =>
        Right(
          Map(
            "sasl.client.callback.handler.class" ->
              PropertyValue.Plain(LoginModules.AwsMskIamCallbackHandler)
          )
        )

      case SaslMechanism.AzureEntra(namespace, tokenEndpoint) =>
        val resolvedEndpoint = tokenEndpoint match {
          case Some(explicit) => validateTokenEndpoint(explicit)
          case None => validateAzureNamespace(namespace).map(azureDefaultEndpoint)
        }
        resolvedEndpoint.map(endpoint =>
          Map(
            "sasl.login.callback.handler.class" ->
              PropertyValue.Plain(LoginModules.OAuthBearerCallbackHandler),
            "sasl.oauthbearer.token.endpoint.url" -> PropertyValue.Plain(endpoint)
          )
        )

      case SaslMechanism.GcpManagedKafka =>
        Right(
          Map(
            "sasl.login.callback.handler.class" ->
              PropertyValue.Plain(LoginModules.GcpManagedKafkaCallbackHandler)
          )
        )

      case SaslMechanism.Plain(_, _) | SaslMechanism.ScramSha256(_, _) | SaslMechanism.ScramSha512(_, _) =>
        Right(Map.empty)
    }

    val jaas: Either[NonEmptyList[ValidationError], Secret[String]] =
      jaasFor(mechanism)

    (extra, jaas) match {
      case (Right(extraProperties), Right(jaasValue)) =>
        Right(
          ClientProperties.fromMap(
            Map(
              "sasl.mechanism" -> PropertyValue.Plain(mechanism.wireName),
              "sasl.jaas.config" -> PropertyValue.Sensitive(jaasValue)
            ) ++ extraProperties
          )
        )
      case (Left(left), Left(right)) => Left(left ++ right.toList)
      case (Left(left), _) => Left(left)
      case (_, Left(right)) => Left(right)
    }
  }

  private def validateKerberosServiceName(
      serviceName: String
  ): Either[NonEmptyList[ValidationError], String] =
    if serviceName.exists(Jaas.forbiddenCharacters.contains) then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant(
            "sasl.kerberos.service.name",
            "must not contain a control character (a line break or a tab)"
          )
        )
      )
    else if serviceName.isBlank then
      Left(
        NonEmptyList.one(
          ValidationError.Invariant("sasl.kerberos.service.name", "must not be blank")
        )
      )
    else Right(serviceName)

  private def validateAzureNamespace(
      namespace: String
  ): Either[NonEmptyList[ValidationError], String] =
    if namespace.nonEmpty && namespace != "." && namespace != ".." && AzureNamespacePattern.matches(namespace)
    then Right(namespace)
    else
      Left(
        NonEmptyList.one(
          ValidationError.Format(
            "sasl.oauthbearer.token.endpoint.url",
            "a valid Azure tenant or namespace identifier (letters, digits, '.', '_' or '-')",
            "<the configured value>"
          )
        )
      )

  private def validateTokenEndpoint(
      tokenEndpoint: String
  ): Either[NonEmptyList[ValidationError], String] = {
    val valid =
      !tokenEndpoint.exists(Jaas.forbiddenCharacters.contains) &&
        Try(new URI(tokenEndpoint)).toOption.exists { uri =>
          val schemeOk = Option(uri.getScheme)
            .map(_.toLowerCase(Locale.ROOT))
            .exists(scheme => scheme == "http" || scheme == "https")
          val hostOk = Option(uri.getHost).exists(_.nonEmpty)
          val port = uri.getPort
          val portOk = (port == -1 || (port >= 1 && port <= 65535)) &&
            !Option(uri.getRawAuthority).exists(_.endsWith(":"))
          val noUserInfo = Option(uri.getUserInfo).isEmpty && Option(uri.getRawUserInfo).isEmpty
          val noFragment = Option(uri.getRawFragment).isEmpty
          schemeOk && hostOk && portOk && noUserInfo && noFragment
        }

    if valid then Right(tokenEndpoint)
    else
      Left(
        NonEmptyList.one(
          ValidationError.Format(
            "sasl.oauthbearer.token.endpoint.url",
            "an http or https URL with a host, optional valid TCP port (1-65535), and without embedded " +
              "credentials, fragments, or control characters",
            "<the configured value>"
          )
        )
      )
  }

  /** Azure Event Hubs' Kafka endpoint issues its tokens from the tenant's own v2 endpoint; the namespace is
    * the only part an operator always knows, so it is what the default is built from.
    */
  private def azureDefaultEndpoint(namespace: String): String =
    s"https://login.microsoftonline.com/$namespace/oauth2/v2.0/token"

  private def jaasFor(mechanism: SaslMechanism): Either[NonEmptyList[ValidationError], Secret[String]] =
    mechanism match {
      case SaslMechanism.Plain(username, password) =>
        Jaas.moduleAll(
          LoginModules.Plain,
          JaasFlag.Required,
          List("username" -> JaasValue.Plain(username), "password" -> JaasValue.Hidden(password))
        )

      case SaslMechanism.ScramSha256(username, password) =>
        Jaas.moduleAll(
          LoginModules.Scram,
          JaasFlag.Required,
          List("username" -> JaasValue.Plain(username), "password" -> JaasValue.Hidden(password))
        )

      case SaslMechanism.ScramSha512(username, password) =>
        Jaas.moduleAll(
          LoginModules.Scram,
          JaasFlag.Required,
          List("username" -> JaasValue.Plain(username), "password" -> JaasValue.Hidden(password))
        )

      case SaslMechanism.Gssapi(_, principal, keyTab, useTicketCache, storeKey) =>
        Jaas.moduleAll(
          LoginModules.Gssapi,
          JaasFlag.Required,
          List(
            "useKeyTab" -> JaasValue.Plain(keyTab.isDefined.toString),
            "storeKey" -> JaasValue.Plain(storeKey.toString),
            "useTicketCache" -> JaasValue.Plain(useTicketCache.toString),
            "refreshKrb5Config" -> JaasValue.Plain("true"),
            "principal" -> JaasValue.Plain(principal)
          ) ++ keyTab.map(path => "keyTab" -> JaasValue.Plain(path)).toList
        )

      case SaslMechanism.OAuthBearer(_, clientId, clientSecret, scope) =>
        Jaas.moduleAll(
          LoginModules.OAuthBearer,
          JaasFlag.Required,
          List(
            "clientId" -> JaasValue.Plain(clientId),
            "clientSecret" -> JaasValue.Hidden(clientSecret)
          ) ++ scope.map(s => "scope" -> JaasValue.Plain(s)).toList
        )

      case SaslMechanism.AwsMskIam(profile, roleArn, stsRegion) =>
        Jaas.moduleAll(
          LoginModules.AwsMskIam,
          JaasFlag.Required,
          profile.map(p => "awsProfileName" -> JaasValue.Plain(p)).toList ++
            roleArn.map(r => "awsRoleArn" -> JaasValue.Plain(r)).toList ++
            stsRegion.map(r => "awsStsRegion" -> JaasValue.Plain(r)).toList
        )

      // Both vendor handlers obtain the token themselves from the ambient credential, so the login
      // module carries no options at all. Rendering one anyway would be inventing a contract.
      case SaslMechanism.AzureEntra(_, _) =>
        Jaas.moduleAll(LoginModules.OAuthBearer, JaasFlag.Required, Nil)

      case SaslMechanism.GcpManagedKafka =>
        Jaas.moduleAll(LoginModules.GcpManagedKafka, JaasFlag.Required, Nil)
    }
}
