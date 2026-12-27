package kui.cluster.api

import java.util.concurrent.TimeUnit
import java.util.{Arrays, Base64, Locale}

import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.syntax.all.*

import kui.cluster.contract.dto.{ClusterSecurityWrite, ClusterWriteRequest, StoreMaterialWrite}
import kui.cluster.contract.{ClusterWriteEndpoints, ProfileEndpoints}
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

  /** Maximum number of custom Kafka client property overrides accepted in one write or probe request. */
  val MaxPropertyEntries: Int = 64

  /** Maximum length of one custom Kafka client property key. */
  val MaxPropertyKeyLength: Int = 128

  /** Maximum length of one custom Kafka client property value. */
  val MaxPropertyValueLength: Int = 4096

  /** Maximum number of topics per batched Kafka admin call accepted through the write or probe endpoints. */
  val MaxBatchSize: Int = 10_000

  /** Maximum per-cluster concurrent admin requests accepted through the write or probe endpoints. */
  val MaxParallelism: Int = 64

  private val MaxInlineStoreRawChars: Int = MaxInlineStoreBytes * 2

  private val ForbiddenPropertySuffixes: List[String] = List(
    ".class",
    ".classes",
    ".cmd",
    ".endpoint.url",
    ".location",
    ".file",
    ".path",
    ".url",
    ".uri",
    ".dir",
    ".directory",
    ".serializer",
    ".deserializer",
    ".serde.inner",
    ".serde.type",
    ".strategy"
  )

  private val ForbiddenPropertyNames: Set[String] = Set(
    "metric.reporters",
    "security.providers",
    "config.providers",
    "bootstrap.controllers",
    "ssl.provider",
    "ssl.secure.random.implementation",
    "ssl.protocol",
    "ssl.enabled.protocols",
    "ssl.cipher.suites",
    "ssl.keystore.type",
    "ssl.truststore.type",
    "ssl.keystore.key",
    "ssl.keystore.certificate.chain",
    "ssl.truststore.certificates",
    "client.dns.lookup",
    "ssl.keymanager.algorithm",
    "ssl.trustmanager.algorithm",
    "request.timeout.ms",
    "default.api.timeout.ms",
    "delivery.timeout.ms",
    "max.block.ms",
    "socket.connection.setup.timeout.ms",
    "socket.connection.setup.timeout.max.ms"
  )

  private val HostnameVerificationKey: String = "ssl.endpoint.identification.algorithm"

  private val ReservedClusterIds: Set[String] =
    Set(ProfileEndpoints.StreamSegment, ClusterWriteEndpoints.ProbeSegment)

  private val UnsluggableNameMessage: String =
    "cluster name must contain ASCII letters or digits that form a valid cluster id"

  private enum WriteSaslMechanism {
    case Plain, ScramSha256, ScramSha512
  }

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
  ): Either[KuiError, ClusterProfile] =
    buildProfile(nameOf(id, request.name).as(id), version, request)

  /** Builds the unsaved profile for a connection test, accumulating slug/name errors alongside every other
    * field violation.
    */
  private[api] def profileForProbe(request: ClusterWriteRequest): Either[KuiError, ClusterProfile] =
    buildProfile(probeNameOf(request.name), ProfileVersion.Static, request)

  private def buildProfile(
      validatedId: ValidatedNel[FieldError, ClusterId],
      version: ProfileVersion,
      request: ClusterWriteRequest
  ): Either[KuiError, ClusterProfile] = {
    val checked = (
      bootstrapOf(request.bootstrapServers),
      securityOf(request.security),
      propertiesOf(request.properties, request.security.verifyHostname),
      tuningOf(request),
      validatedId
    ).mapN((bootstrap, security, properties, admin, id) => (id, bootstrap, security, properties, admin))

    checked.toEither
      .leftMap(problems => ApplicationError.Invalid("the cluster is not valid", problems.toList): KuiError)
      .flatMap { case (id, bootstrap, security, properties, admin) =>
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
          .leftMap { error =>
            val remapped = error.details.map { detail =>
              if detail.field.contains("displayName") then detail.copy(field = Some("name"))
              else detail
            }
            ApplicationError.Invalid(error.message, remapped): KuiError
          }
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
    val countErrors =
      if raw.size > MaxPropertyEntries then
        List(FieldError.of("properties", s"at most $MaxPropertyEntries property overrides are allowed"))
      else Nil

    val entryErrors = raw.toList.sortBy(_._1).flatMap { (key, value) =>
      val keyHasControl = key.exists(isControl)
      val valueHasControl = value.exists(isControl)
      val keyTooLong = key.length > MaxPropertyKeyLength
      val valueTooLong = value.length > MaxPropertyValueLength
      val normalized = key.trim.toLowerCase(Locale.ROOT)
      val keyLabel = safePropertyKeyLabel(key)

      val structural =
        (if keyHasControl then
           List(FieldError.of("properties", "property names must not contain control characters"))
         else Nil) ++
          (if valueHasControl then
             List(
               FieldError.of(
                 "properties",
                 keyLabel.fold("property values must not contain control characters")(k =>
                   s"value for '$k' must not contain control characters"
                 )
               )
             )
           else Nil) ++
          (if keyTooLong then
             List(
               FieldError.of(
                 "properties",
                 s"property names must be at most $MaxPropertyKeyLength characters"
               )
             )
           else Nil) ++
          (if valueTooLong then
             List(
               FieldError.of(
                 "properties",
                 keyLabel.fold(
                   s"property values must be at most $MaxPropertyValueLength characters"
                 )(k => s"value for '$k' must be at most $MaxPropertyValueLength characters")
               )
             )
           else Nil)

      val semantic =
        if normalized.isEmpty then
          if keyHasControl then Nil
          else List(FieldError.of("properties", "property names must not be blank"))
        else if isForbiddenPropertyKey(normalized) then
          List(
            FieldError.of(
              "properties",
              keyLabel.fold("property override is not allowed")(k =>
                s"'$k' is not allowed as a client property override"
              )
            )
          )
        else if verifyHostname && matchesNamedKey(normalized, HostnameVerificationKey) && value.trim.isEmpty
        then
          List(
            FieldError.of(
              "properties",
              keyLabel.fold("hostname verification algorithm cannot be blank when verifyHostname is true")(
                k => s"'$k' cannot be blank when verifyHostname is true"
              )
            )
          )
        else Nil

      structural ++ semantic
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
          safePropertyKeyLabel(trimmed).fold(
            "a property name is specified more than once after trimming whitespace"
          )(k => s"'$k' is specified more than once after trimming whitespace")
        )
      )

    NonEmptyList.fromList(countErrors ++ entryErrors ++ duplicateErrors) match {
      case None =>
        val trimmed = raw.map((key, value) => key.trim -> value)
        Validated.validNel(ClientProperties.fromRaw(trimmed))
      case Some(failures) => Validated.invalid(failures)
    }
  }

  private def safePropertyKeyLabel(key: String): Option[String] =
    if key.exists(isControl) || key.length > MaxPropertyKeyLength then None
    else Some(key)

  private def isForbiddenPropertyKey(normalized: String): Boolean =
    ForbiddenPropertySuffixes.exists(normalized.endsWith) ||
      isConfigProviderKey(normalized) ||
      ForbiddenPropertyNames.exists(matchesNamedKey(normalized, _)) ||
      ClusterProfile.ReservedPropertyKeys.exists(matchesNamedKey(normalized, _))

  private def isConfigProviderKey(normalized: String): Boolean =
    normalized == "config.providers" ||
      normalized.startsWith("config.providers.") ||
      normalized.contains(".config.providers.")

  private def matchesNamedKey(normalized: String, target: String): Boolean =
    normalized == target || normalized.endsWith(s".$target")

  /** The version a caller stated in `If-Match`, or the reason it could not be read.
    *
    * Quotes are optional and a weak-tag prefix is tolerated, because a proxy between the caller and KUI may
    * add or remove either; anything that is not a number is refused, because guessing which version a caller
    * meant is how a lost update happens.
    */
  def versionOf(ifMatch: String): Either[KuiError, ProfileVersion] = {
    val stripped = ifMatch.trim.stripPrefix("W/")
    val unquoted: Option[String] =
      if stripped.contains('"') then
        if stripped.length >= 2 && stripped.startsWith("\"") && stripped.endsWith("\"") then {
          val inner = stripped.substring(1, stripped.length - 1)
          if inner.contains('"') then None else Some(inner)
        } else None
      else Some(stripped)

    unquoted
      .filter(isCanonicalNonNegativeInteger)
      .flatMap(_.toLongOption)
      .toRight(
        ApplicationError.Invalid(
          "the If-Match header is not a version",
          List(FieldError(Some("If-Match"), List("a quoted version number, or \"0\" to create")))
        ): KuiError
      )
      .flatMap(
        ProfileVersion
          .from(_)
          .leftMap(_ =>
            ApplicationError.Invalid(
              "the If-Match header is not a version",
              List(FieldError.of("If-Match", "must be 0 or a positive version number"))
            ): KuiError
          )
      )
  }

  private def isCanonicalNonNegativeInteger(raw: String): Boolean =
    raw == "0" || (raw.nonEmpty && raw.charAt(0) != '0' && raw.forall(c => c >= '0' && c <= '9'))

  private def nameOf(id: ClusterId, name: String): ValidatedNel[FieldError, Unit] = {
    val slugged = ClusterId.slug(name)
    val slugProblems = idMatches(id, slugged) match {
      case Validated.Valid(_) => Nil
      case Validated.Invalid(errors) => errors.toList.flatMap(_.restrictions)
    }
    val reservedProblems = (List(id) ++ slugged.toOption.filterNot(_ == id)).flatMap(reservedIdRestriction)
    val restrictions = slugProblems ++ reservedProblems ++ nameRestrictions(name)
    if restrictions.isEmpty then Validated.validNel(())
    else Validated.invalidNel(FieldError(Some("name"), restrictions))
  }

  private def probeNameOf(name: String): ValidatedNel[FieldError, ClusterId] = {
    val slugged = ClusterId.slug(name)
    val slugProblems = slugged.fold(_ => List(UnsluggableNameMessage), _ => Nil)
    val reservedProblems = slugged.toOption.flatMap(reservedIdRestriction).toList
    val restrictions = slugProblems ++ reservedProblems ++ nameRestrictions(name)
    slugged match {
      case Right(id) if restrictions.isEmpty => Validated.validNel(id)
      case _ => Validated.invalidNel(FieldError(Some("name"), restrictions))
    }
  }

  private def reservedIdRestriction(id: ClusterId): Option[String] =
    if ReservedClusterIds.contains(id.value) then
      Some(s"'${id.value}' is a reserved route segment and cannot be used as a cluster id")
    else None

  private def nameRestrictions(name: String): List[String] =
    ClusterProfile.validateDisplayName(name) match {
      case Validated.Valid(_) => Nil
      case Validated.Invalid(errors) => errors.toList.flatMap(_.restrictions)
    }

  private def isControl(c: Char): Boolean = c < ' ' || c == '\u007f'

  private def idMatches(id: ClusterId, slugged: Either[String, ClusterId]): ValidatedNel[FieldError, Unit] =
    slugged match {
      case Right(derived) if derived == id => Validated.validNel(())
      case Right(derived) =>
        Validated.invalidNel(
          FieldError(
            Some("name"),
            List(
              s"cluster name identifies '${derived.value}', not '${id.value}'; " +
                "renaming a cluster creates a new one and removes the old one"
            )
          )
        )
      case Left(_) => Validated.invalidNel(FieldError(Some("name"), List(UnsluggableNameMessage)))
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

    val validatedBatchSize =
      if request.admin.batchSize >= 1 && request.admin.batchSize <= MaxBatchSize then
        Validated.validNel(request.admin.batchSize)
      else
        Validated.invalidNel(
          FieldError(
            Some("admin"),
            List(s"admin.batchSize must be between 1 and $MaxBatchSize")
          )
        )

    val validatedParallelism =
      if request.admin.parallelism >= 1 && request.admin.parallelism <= MaxParallelism then
        Validated.validNel(request.admin.parallelism)
      else
        Validated.invalidNel(
          FieldError(
            Some("admin"),
            List(s"admin.parallelism must be between 1 and $MaxParallelism")
          )
        )

    (validatedTimeout, validatedBatchSize, validatedParallelism).tupled.andThen {
      (apiTimeout, batchSize, parallelism) =>
        AdminTuning.default
          .copy(
            apiTimeout = apiTimeout,
            // A caller sets one number: how long a whole admin call may take. The per-round-trip timeout is
            // capped to it rather than left at its default, because a per-request bound larger than the whole
            // call's bound can never be reached - the domain refuses that combination, and it would be refusing
            // a number the caller never wrote.
            requestTimeout = AdminTuning.default.requestTimeout.min(apiTimeout),
            topicChunkSize = batchSize,
            parallelism = parallelism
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
      case Plaintext => rejectMechanism(request, Plaintext).as(ClusterSecurity.Plaintext)
      case Ssl => (rejectMechanism(request, Ssl), tlsOf(request)).mapN((_, tls) => ClusterSecurity.Ssl(tls))
      case SaslPlaintext =>
        mechanismOf(request).map(ClusterSecurity.Sasl(SaslProtocol.SaslPlaintext, _, None))
      case SaslSsl =>
        (mechanismOf(request), tlsOf(request)).mapN((mechanism, tls) =>
          ClusterSecurity.Sasl(SaslProtocol.SaslSsl, mechanism, Some(tls))
        )
      case _ =>
        Validated.invalidNel(
          FieldError(
            Some("security.protocol"),
            List(s"protocol must be one of $Plaintext, $Ssl, $SaslPlaintext, $SaslSsl")
          )
        )
    }

  private def rejectMechanism(
      request: ClusterSecurityWrite,
      protocol: String
  ): ValidatedNel[FieldError, Unit] =
    request.mechanism.map(_.trim).filter(_.nonEmpty) match {
      case None => Validated.validNel(())
      case Some(_) =>
        Validated.invalidNel(
          FieldError.of(
            "security.mechanism",
            s"mechanism is only meaningful for a SASL protocol, and protocol is $protocol; " +
              s"set protocol to $SaslPlaintext or $SaslSsl, or remove the mechanism"
          )
        )
    }

  private def tlsOf(request: ClusterSecurityWrite): ValidatedNel[FieldError, TlsConfig] = {
    val validatedTruststore =
      request.truststore.traverse(material =>
        validateInlineStore("security.truststore", material).map(_ =>
          TrustStoreRef(StoreSource.Inline(material.base64), material.password, StoreType.Jks)
        )
      )

    val validatedKeystore =
      request.keystore.traverse(material =>
        validateInlineStore("security.keystore", material).map(_ =>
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

  private def validateInlineStore(
      fieldPrefix: String,
      material: StoreMaterialWrite
  ): ValidatedNel[FieldError, Unit] =
    (
      validateInlineStoreBase64(s"$fieldPrefix.base64", material.base64),
      validateOptionalStorePassword(s"$fieldPrefix.password", material.password)
    ).mapN((_, _) => ())

  private def isAsciiWhitespace(c: Char): Boolean =
    c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\u000b' || c == '\f'

  private def validateInlineStoreBase64(
      field: String,
      base64: Secret[String]
  ): ValidatedNel[FieldError, Unit] = {
    val raw = base64.value
    if raw.length > MaxInlineStoreRawChars then
      Validated.invalidNel(
        FieldError.of(field, s"inline store exceeds maximum size of $MaxInlineStoreBytes bytes")
      )
    else {
      val compact = raw.filterNot(isAsciiWhitespace)
      if compact.isEmpty then Validated.invalidNel(FieldError.of(field, "must not be empty"))
      else {
        val decodedLength: Either[String, Int] =
          Try(Base64.getDecoder.decode(compact)) match {
            case Failure(_) => Left("must be valid base64")
            case Success(bytes) =>
              try Right(bytes.length)
              finally Arrays.fill(bytes, 0.toByte)
          }

        decodedLength match {
          case Left(reason) => Validated.invalidNel(FieldError.of(field, reason))
          case Right(len) if len <= 0 => Validated.invalidNel(FieldError.of(field, "must not be empty"))
          case Right(len) if len > MaxInlineStoreBytes =>
            Validated.invalidNel(
              FieldError.of(field, s"inline store exceeds maximum size of $MaxInlineStoreBytes bytes")
            )
          case Right(_) => Validated.validNel(())
        }
      }
    }
  }

  private def validateOptionalStorePassword(
      field: String,
      password: Option[Secret[String]]
  ): ValidatedNel[FieldError, Unit] =
    password match {
      case None => Validated.validNel(())
      case Some(secret) =>
        val raw = secret.value
        val restrictions =
          (if raw.isEmpty then List("must not be empty") else Nil) ++
            (if raw.exists(isControl) then List("must not contain control characters") else Nil)

        if restrictions.isEmpty then Validated.validNel(())
        else Validated.invalidNel(FieldError(Some(field), restrictions))
    }

  /** The mechanisms a write may set. Deliberately the three KUI integration-tests against a real broker: the
    * vendor mechanisms are configuration-file only until something can exercise them end to end.
    */
  private def mechanismOf(request: ClusterSecurityWrite): ValidatedNel[FieldError, SaslMechanism] = {
    val credentials = (request.username, request.password) match {
      case (Some(user), Some(password)) =>
        (validateSaslUsername(user), validateSaslPassword(password)).tupled
      case _ =>
        Validated.invalidNel[FieldError, (String, Secret[String])](
          FieldError(Some("security.username"), List("a username and a password are required for SASL"))
        )
    }

    (credentials, mechanismName(request)).mapN { case ((user, password), mechanism) =>
      mechanism match {
        case WriteSaslMechanism.Plain => SaslMechanism.Plain(user, password)
        case WriteSaslMechanism.ScramSha256 => SaslMechanism.ScramSha256(user, password)
        case WriteSaslMechanism.ScramSha512 => SaslMechanism.ScramSha512(user, password)
      }
    }
  }

  private def validateSaslUsername(username: String): ValidatedNel[FieldError, String] = {
    val restrictions =
      (if username.trim.isEmpty then List("must not be blank") else Nil) ++
        (if username.exists(isControl) then List("must not contain control characters") else Nil)

    if restrictions.isEmpty then Validated.validNel(username)
    else Validated.invalidNel(FieldError(Some("security.username"), restrictions))
  }

  private def validateSaslPassword(password: Secret[String]): ValidatedNel[FieldError, Secret[String]] = {
    val raw = password.value
    val restrictions =
      (if raw.isEmpty then List("must not be empty") else Nil) ++
        (if raw.exists(isControl) then List("must not contain control characters") else Nil)

    if restrictions.isEmpty then Validated.validNel(password)
    else Validated.invalidNel(FieldError(Some("security.password"), restrictions))
  }

  private def mechanismName(request: ClusterSecurityWrite): ValidatedNel[FieldError, WriteSaslMechanism] =
    request.mechanism.map(_.trim).filter(_.nonEmpty).map(_.toUpperCase(Locale.ROOT)) match {
      case Some("PLAIN") => Validated.validNel(WriteSaslMechanism.Plain)
      case Some("SCRAM-SHA-256") => Validated.validNel(WriteSaslMechanism.ScramSha256)
      case Some("SCRAM-SHA-512") => Validated.validNel(WriteSaslMechanism.ScramSha512)
      case Some(_) =>
        Validated.invalidNel(
          FieldError(
            Some("security.mechanism"),
            List(
              "unsupported mechanism; PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 can be set through this endpoint"
            )
          )
        )
      case None =>
        Validated.invalidNel(
          FieldError(Some("security.mechanism"), List("a SASL protocol needs a mechanism"))
        )
    }
}
