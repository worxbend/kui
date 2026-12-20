package kui.kernel.cluster

import kui.kernel.Secret

/** One value of a Kafka client property, carrying whether it may be printed. */
enum PropertyValue {
  case Plain(value: String)
  case Sensitive(value: Secret[String])

  /** The string a Kafka client needs.
    *
    * Named `unsafe` on purpose: every call site is a place where a secret leaves the type that protects it,
    * and "who calls `unsafeValue`" should be a question with a short, greppable answer.
    */
  def unsafeValue: String = this match {
    case Plain(value) => value
    case Sensitive(value) => value.value
  }

  /** The value, or `***` when it is sensitive. Safe for a log line, an error message or a DTO. */
  def redacted: String = this match {
    case Plain(value) => value
    case Sensitive(_) => PropertyValue.RedactedMarker
  }
}

object PropertyValue {

  /** What a sensitive value renders as everywhere. */
  val RedactedMarker: String = "***"

  given CanEqual[PropertyValue, PropertyValue] = CanEqual.derived
}

/** A Kafka client property map that knows which of its own keys are secret.
  *
  * The problem it solves is that redaction is normally the caller's job, and the caller is a log statement
  * written six months later by someone who has never read this file. Here the map itself knows, so
  * `redactedValues` is always right and `unsafeValues` is always visible in review.
  *
  * It is also the type of the ADR-022 **override layer**: `kui.clusters[].properties` is parsed into a
  * `ClientProperties` whose sensitive keys were classified by `isSensitiveKey`, and the renderer applies it
  * last with `++`.
  */
opaque type ClientProperties = Map[String, PropertyValue]

object ClientProperties {

  val empty: ClientProperties = Map.empty

  def apply(entries: (String, PropertyValue)*): ClientProperties = fromMap(entries.toMap)

  def fromMap(entries: Map[String, PropertyValue]): ClientProperties =
    entries.map((key, value) => key -> classify(key, value))

  /** Builds from raw configuration text, classifying each key with `isSensitiveKey`. */
  def fromRaw(entries: Map[String, String]): ClientProperties =
    entries.map((key, value) => key -> classify(key, PropertyValue.Plain(value)))

  private def classify(key: String, value: PropertyValue): PropertyValue =
    value match {
      case PropertyValue.Plain(raw) if isSensitiveKey(key) => PropertyValue.Sensitive(Secret(raw))
      case other => other
    }

  /** The rules that decide whether a property key names a secret, written so that a test can print them and a
    * reviewer can read them.
    *
    * The syntax is deliberately tiny: a bare key matches exactly, `*x` matches a suffix, `x*` a prefix, and
    * `*x*` a substring. `isSensitiveKey` interprets exactly this list, so a rule added here changes behaviour
    * and a rule that is not here does not exist.
    */
  val sensitiveKeyRules: List[String] = List(
    "*sasl.jaas.config",
    "*jaas*",
    "*.password",
    "*.passphrase",
    "*.passwd",
    "*ssl.keystore.key",
    "*ssl.keystore.certificate.chain",
    "*secret*",
    "*credential*",
    "*token*",
    "*basic.auth.user.info",
    "password",
    "passphrase",
    "passwd",
    "*_password",
    "*_passphrase",
    "*_passwd",
    "*-password",
    "*-passphrase",
    "*-passwd",
    "api.key",
    "apikey",
    "api_key",
    "api-key",
    "*.api.key",
    "*.apikey",
    "*.api_key",
    "*.api-key",
    "*_api_key",
    "*_apikey",
    "*_api-key",
    "*-api-key",
    "*-apikey",
    "*private.key",
    "*private_key",
    "*private-key",
    "*authorization"
  )

  private enum KeyMatcher {
    case Exact(value: String)
    case Prefix(prefix: String)
    case Suffix(suffix: String)
    case Contains(needle: String)

    def matches(key: String): Boolean = this match {
      case Exact(value) => key == value
      case Prefix(prefix) => key.startsWith(prefix)
      case Suffix(suffix) => key.endsWith(suffix)
      case Contains(needle) => key.contains(needle)
    }
  }

  private def compileRule(rule: String): KeyMatcher = {
    val startsWildcard = rule.startsWith("*")
    val endsWildcard = rule.endsWith("*")

    if startsWildcard && endsWildcard && rule.length > 2 then
      KeyMatcher.Contains(rule.substring(1, rule.length - 1))
    else if startsWildcard then KeyMatcher.Suffix(rule.drop(1))
    else if endsWildcard then KeyMatcher.Prefix(rule.dropRight(1))
    else KeyMatcher.Exact(rule)
  }

  private val compiledSensitiveKeyMatchers: Vector[KeyMatcher] =
    sensitiveKeyRules.iterator.map(compileRule).toVector

  /** `true` for a key that names a secret (ignoring surrounding whitespace and case): anything containing
    * `jaas` (covering `sasl.jaas.config`, `producer.override.sasl.jaas.config`, `jaas.config`, etc.), bare or
    * dot/underscore/hyphen-suffixed `password`/`passphrase`/`passwd`, `basic.auth.user.info`,
    * `api.key`/`apikey`/`api_key`/`api-key`, inline `private.key`/`private_key`/`private-key`,
    * `authorization`, the PEM private key `ssl.keystore.key` and its certificate chain, and anything
    * containing `secret`, `credential` or `token`.
    *
    * Deliberately *not* true for path properties such as `ssl.truststore.location` or
    * `sasl.oauthbearer.assertion.private.key.file`: a path is what an operator needs to see in the error
    * message that says the file is missing.
    */
  def isSensitiveKey(key: String): Boolean = {
    val lowered = key.trim.toLowerCase(java.util.Locale.ROOT)
    compiledSensitiveKeyMatchers.exists(_.matches(lowered))
  }

  private def redactedEntry(key: String, value: PropertyValue): String =
    if isSensitiveKey(key) then PropertyValue.RedactedMarker else value.redacted

  extension (p: ClientProperties) {

    /** Right-biased union: the argument wins on a duplicate key while monotonically preserving sensitivity.
      *
      * This is what makes "the override layer is applied last and wins" one line of code rather than a
      * convention every renderer has to remember, without allowing a plain override to downgrade an entry
      * already marked `Sensitive` on the left.
      */
    def ++(that: ClientProperties): ClientProperties = {
      val left: Map[String, PropertyValue] = p
      val right: Map[String, PropertyValue] = that
      if right.isEmpty then left
      else if left.isEmpty then right
      else
        right.foldLeft(left) { case (acc, (key, value)) =>
          val merged = (acc.get(key), value) match {
            case (Some(PropertyValue.Sensitive(_)), PropertyValue.Plain(raw)) =>
              PropertyValue.Sensitive(Secret(raw))
            case _ => value
          }
          acc.updated(key, merged)
        }
    }

    def get(key: String): Option[PropertyValue] = p.get(key)
    def keys: Set[String] = p.keySet

    /** The whole map, values and sensitivity flags intact.
      *
      * The inverse of [[ClientProperties.fromMap]], and the only way to get one back out without losing the
      * classification. Named `entries` rather than `toMap` so that it does not read as a cheap conversion: a
      * caller holding this map holds every sensitive value in it, and `PropertyValue` is what keeps the
      * redaction attached to each one.
      */
    def entries: Map[String, PropertyValue] = p
    def isEmpty: Boolean = p.isEmpty
    def nonEmpty: Boolean = p.nonEmpty
    def size: Int = p.size

    /** For a Kafka client constructor and nothing else. */
    def unsafeValues: Map[String, String] = p.map((key, value) => key -> value.unsafeValue)

    /** For logs, error messages and DTOs. */
    def redactedValues: Map[String, String] = p.map((key, value) => key -> redactedEntry(key, value))

    /** `k=v, k2=***`, sorted by key. Stable, so two renderings of the same map compare equal, and safe, so it
      * is what `toString` shows.
      */
    def render: String =
      p.toList.sortBy(_._1).map((key, value) => s"$key=${redactedEntry(key, value)}").mkString(", ")
  }

  given CanEqual[ClientProperties, ClientProperties] = CanEqual.derived
}
