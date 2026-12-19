package kui.cluster.api

import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.syntax.all.*

import kui.cluster.contract.dto.{ClusterSecurityWrite, ClusterWriteRequest, StoreMaterialWrite}
import kui.cluster.domain.{ClusterProfile, ProfileOrigin, ProfileVersion}
import kui.kernel.cluster.*
import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.kernel.{ClusterId, Secret}

/** A write request, turned into a domain profile or into every reason it cannot be one.
  *
  * Accumulating rather than failing fast, because the caller is a person or a form: someone who got three
  * fields wrong should be told about all three in one answer rather than made to discover them one request at
  * a time. That is ADR-013's rule for configuration, applied to a request body for the same reason.
  */
object ClusterWriteMapping {

  /** The security protocols a write may name, and the mechanisms each allows. */
  val Plaintext: String = "PLAINTEXT"
  val Ssl: String = "SSL"
  val SaslPlaintext: String = "SASL_PLAINTEXT"
  val SaslSsl: String = "SASL_SSL"

  /** Maximum decoded size in bytes of an inline base64 keystore or truststore uploaded through the write or
    * connection-test endpoints, capping tmpfs usage when materializing stores.
    */
  val MaxInlineStoreBytes: Int = 256 * 1024

  private val MaxInlineStoreRawChars: Int = MaxInlineStoreBytes * 2

  private val ForbiddenPropertySuffixes: List[String] =
    List(".class", ".classes", ".cmd", ".endpoint.url", ".location")

  private val ForbiddenPropertyNames: Set[String] = Set(
    "metric.reporters",
    "security.providers",
    "ssl.provider",
    "ssl.keymanager.algorithm",
    "ssl.trustmanager.algorithm",
    "request.timeout.ms",
    "default.api.timeout.ms"
  )

  private val HostnameVerificationKey: String = "ssl.endpoint.identification.algorithm"

  /** Builds the profile, or reports every problem at once.
    *
    * @param id
    *   the id from the *path*. A body whose name slugs to a different id is refused rather than treated as a
    *   rename: ADR-031 derives the id from the name, so renaming produces a new id, which is a create plus a
    *   delete and not a `PUT`. Accepting it silently would leave a record whose key and name disagree.
    */
  def profileOf(
      id: ClusterId,
      version: ProfileVersion,
      request: ClusterWriteRequest
  ): Either[KuiError, ClusterProfile] = {
    val checked = (
      bootstrapOf(request.bootstrapServers),
      securityOf(request.security),
      propertiesOf(request.properties, request.security.verifyHostname),
      tuningOf(request),
      idMatches(id, request.name)
    ).mapN((bootstrap, security, properties, admin, _) => (bootstrap, security, properties, admin))

    checked.toEither
      .leftMap(problems => ApplicationError.Invalid("the cluster is not valid", problems.toList): KuiError)
      .flatMap { (bootstrap, security, properties, admin) =>
        ClusterProfile
          .from(
            id = id,
            displayName = request.name,
            bootstrap = bootstrap,
            security = security,
            properties = properties,
            admin = admin,
            readOnly = request.readOnly,
            colour = None,
            version = version,
            // Stored, because a write is how a record gets into the store. The registry's precedence rule
            // is stated in terms of this field, and a profile that lied about where it came from would
            // make an operator's edit lose to the configuration file it was meant to override.
            origin = ProfileOrigin.Stored
          )
          .leftMap(error => ApplicationError.Invalid(error.message, error.details): KuiError)
      }
  }

  /** Validates caller-supplied Kafka client property overrides at the HTTP write/probe boundary.
    *
    * Because `ClientPropertyRenderer` applies overrides last, unrestricted keys would allow class loading
    * (`*.class`, `*.classes`, `metric.reporters`, `security.providers`, `ssl.provider`), OS command execution
    * (`*.cmd`), OAuth SSRF/file URI loading (`*.endpoint.url`), local filesystem probing (`*.location`),
    * admin timeout overrides, prefixed overrides of KUI-managed reserved keys (`*.sasl.jaas.config`, etc.),
    * or silently clearing `ssl.endpoint.identification.algorithm` when `verifyHostname` is true. Keys are
    * trimmed after checking for post-trim collisions so whitespace-padded sensitive keys cannot bypass
    * classification, redaction, or store encryption.
    */
  private[api] def propertiesOf(
      raw: Map[String, String],
      verifyHostname: Boolean
  ): ValidatedNel[FieldError, ClientProperties] = {
    val errors = raw.toList.sortBy(_._1).flatMap { (key, value) =>
      val normalized = key.trim.toLowerCase(Locale.ROOT)

      if normalized.isEmpty then List(FieldError.of("properties", "property names must not be blank"))
      else if isForbiddenPropertyKey(normalized) then
        List(
          FieldError.of(
            "properties",
            s"'$key' is not allowed as a client property override"
          )
        )
      else if verifyHostname && matchesNamedKey(normalized, HostnameVerificationKey) && value.trim.isEmpty
      then
        List(
          FieldError.of(
            "properties",
            s"'$key' cannot be blank when verifyHostname is true"
          )
        )
      else Nil
    }

    val duplicateErrors = raw.keys.toList
      .groupBy(_.trim)
      .toList
      .collect {
        case (trimmed, keys) if trimmed.nonEmpty && keys.size > 1 => trimmed
      }
      .sorted
      .map(trimmed =>
        FieldError.of(
          "properties",
          s"'$trimmed' is specified more than once after trimming whitespace"
        )
      )

    NonEmptyList.fromList(errors ++ duplicateErrors) match {
      case None =>
        val trimmed = raw.map((key, value) => key.trim -> value)
        Validated.validNel(ClientProperties.fromRaw(trimmed))
      case Some(failures) => Validated.invalid(failures)
    }
  }

  private def isForbiddenPropertyKey(normalized: String): Boolean =
    ForbiddenPropertySuffixes.exists(normalized.endsWith) ||
      ForbiddenPropertyNames.exists(matchesNamedKey(normalized, _)) ||
      ClusterProfile.ReservedPropertyKeys.exists(matchesNamedKey(normalized, _))

  private def matchesNamedKey(normalized: String, target: String): Boolean =
    normalized == target || normalized.endsWith(s".$target")

  /** The version a caller stated in `If-Match`, or the reason it could not be read.
    *
    * Quotes are optional and a weak-tag prefix is tolerated, because a proxy between the caller and KUI may
    * add or remove either; anything that is not a number is refused, because guessing which version a caller
    * meant is how a lost update happens.
    */
  def versionOf(ifMatch: String): Either[KuiError, ProfileVersion] = {
    val cleaned = ifMatch.trim.stripPrefix("W/").replace("\"", "")

    cleaned.toLongOption
      .toRight(
        ApplicationError.Invalid(
          "the If-Match header is not a version",
          List(FieldError(Some("If-Match"), List("a quoted version number, or \"0\" to create")))
        ): KuiError
      )
      .flatMap(
        ProfileVersion
          .from(_)
          .leftMap(error => ApplicationError.Invalid(error.message, Nil): KuiError)
      )
  }

  private def idMatches(id: ClusterId, name: String): ValidatedNel[FieldError, Unit] =
    kui.config.ClusterConfig.slug(name) match {
      case Right(slugged) if slugged == id => Validated.validNel(())
      case Right(slugged) =>
        Validated.invalidNel(
          FieldError(
            Some("name"),
            List(
              s"'$name' identifies the cluster '${slugged.value}', not '${id.value}'; " +
                "renaming a cluster creates a new one and removes the old one"
            )
          )
        )
      case Left(problem) => Validated.invalidNel(FieldError(Some("name"), List(problem)))
    }

  private def bootstrapOf(raw: String): ValidatedNel[FieldError, BootstrapServers] =
    BootstrapServers.from(raw) match {
      case Right(value) => Validated.validNel(value)
      case Left(error) => Validated.invalidNel(FieldError(Some("bootstrapServers"), List(error.message)))
    }

  /** Largest millisecond timeout accepted by both Kafka's `default.api.timeout.ms` (an `Int` config) and
    * `AdminTuning.validate` (well below `FiniteDuration`'s `Long` nanosecond ceiling).
    */
  private val MaxTimeoutMs: Long = Int.MaxValue.toLong

  private def tuningOf(request: ClusterWriteRequest): ValidatedNel[FieldError, AdminTuning] = {
    val timeoutMs = request.admin.timeoutMs
    val validatedTimeout =
      if timeoutMs > 0L && timeoutMs <= MaxTimeoutMs then
        Validated.validNel(FiniteDuration(timeoutMs, TimeUnit.MILLISECONDS))
      else
        Validated.invalidNel(
          FieldError(
            Some("admin.timeoutMs"),
            List(s"must be between 1 and $MaxTimeoutMs milliseconds")
          )
        )

    val validatedCounts = AdminTuning.default
      .copy(
        topicChunkSize = request.admin.batchSize,
        parallelism = request.admin.parallelism
      )
      .validate
      .leftMap(_.map(error => FieldError(Some("admin"), List(error.message))))
      .toValidated

    (validatedTimeout, validatedCounts).tupled.andThen { (apiTimeout, base) =>
      base
        .copy(
          apiTimeout = apiTimeout,
          // A caller sets one number: how long a whole admin call may take. The per-round-trip timeout is
          // capped to it rather than left at its default, because a per-request bound larger than the whole
          // call's bound can never be reached - the domain refuses that combination, and it would be refusing
          // a number the caller never wrote.
          requestTimeout = AdminTuning.default.requestTimeout.min(apiTimeout)
        )
        .validate
        .leftMap(_.map(error => FieldError(Some("admin"), List(error.message))))
        .toValidated
    }
  }

  /** The security ADT, from the four strings and two blobs a caller sends.
    *
    * The vocabulary is the one an operator already writes in a configuration file, so a cluster registered
    * through this endpoint and one written into `kui.clusters[]` are described the same way.
    */
  private def securityOf(request: ClusterSecurityWrite): ValidatedNel[FieldError, ClusterSecurity] =
    request.protocol.toUpperCase(Locale.ROOT) match {
      case Plaintext => Validated.validNel(ClusterSecurity.Plaintext)
      case Ssl => tlsOf(request).map(ClusterSecurity.Ssl.apply)
      case SaslPlaintext =>
        mechanismOf(request).map(ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, _, None))
      case SaslSsl =>
        (mechanismOf(request), tlsOf(request)).mapN((mechanism, tls) =>
          ClusterSecurity.Sasl(SaslProtocol.SaslSsl, mechanism, Some(tls))
        )
      case other =>
        Validated.invalidNel(
          FieldError(
            Some("security.protocol"),
            List(s"'$other' is not one of $Plaintext, $Ssl, $SaslPlaintext, $SaslSsl")
          )
        )
    }

  private def tlsOf(request: ClusterSecurityWrite): ValidatedNel[FieldError, TlsConfig] = {
    val validatedTruststore =
      request.truststore.traverse(material =>
        checkInlineStoreSize("security.truststore.base64", material).map(_ =>
          TrustStoreRef(StoreSource.Inline(material.base64), material.password, StoreType.Jks)
        )
      )

    val validatedKeystore =
      request.keystore.traverse(material =>
        checkInlineStoreSize("security.keystore.base64", material).map(_ =>
          KeyStoreRef(StoreSource.Inline(material.base64), material.password, None, StoreType.Jks)
        )
      )

    (validatedTruststore, validatedKeystore).mapN { (truststore, keystore) =>
      TlsConfig(
        truststore = truststore,
        keystore = keystore,
        verifyHostname = request.verifyHostname,
        enabledProtocols = None,
        cipherSuites = None
      )
    }
  }

  private def checkInlineStoreSize(
      field: String,
      material: StoreMaterialWrite
  ): ValidatedNel[FieldError, Unit] = {
    val raw = material.base64.value
    val exceedsCap =
      if raw.length > MaxInlineStoreRawChars then true
      else {
        val compact = raw.filterNot(_.isWhitespace)
        val padding =
          if compact.endsWith("==") then 2L
          else if compact.endsWith("=") then 1L
          else 0L
        val estimatedBytes = math.max(0L, (compact.length.toLong * 3L) / 4L - padding)
        estimatedBytes > MaxInlineStoreBytes.toLong
      }

    if exceedsCap then
      Validated.invalidNel(
        FieldError.of(field, s"inline store exceeds maximum size of $MaxInlineStoreBytes bytes")
      )
    else Validated.validNel(())
  }

  /** The mechanisms a write may set. Deliberately the three KUI integration-tests against a real broker: the
    * vendor mechanisms are configuration-file only until something can exercise them end to end.
    */
  private def mechanismOf(request: ClusterSecurityWrite): ValidatedNel[FieldError, SaslMechanism] = {
    val credentials = (request.username, request.password) match {
      case (Some(user), Some(password)) => Validated.validNel((user, password))
      case _ =>
        Validated.invalidNel[FieldError, (String, Secret[String])](
          FieldError(Some("security.username"), List("a username and a password are required for SASL"))
        )
    }

    (credentials, mechanismName(request)).mapN { case ((user, password), name) =>
      name match {
        case "PLAIN" => SaslMechanism.Plain(user, password)
        case "SCRAM-SHA-256" => SaslMechanism.ScramSha256(user, password)
        case _ => SaslMechanism.ScramSha512(user, password)
      }
    }
  }

  private def mechanismName(request: ClusterSecurityWrite): ValidatedNel[FieldError, String] =
    request.mechanism.map(_.toUpperCase(java.util.Locale.ROOT)) match {
      case Some(name) if name == "PLAIN" || name == "SCRAM-SHA-256" || name == "SCRAM-SHA-512" =>
        Validated.validNel(name)
      case Some(other) =>
        Validated.invalidNel(
          FieldError(
            Some("security.mechanism"),
            List(s"'$other' cannot be set through this endpoint; PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 can")
          )
        )
      case None =>
        Validated.invalidNel(
          FieldError(Some("security.mechanism"), List("a SASL protocol needs a mechanism"))
        )
    }
}
