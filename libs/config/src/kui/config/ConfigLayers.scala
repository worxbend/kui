package kui.config

import java.net.URI
import java.nio.file.Path
import java.time.Instant
import java.util.Locale

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.Try
import scala.util.matching.Regex

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.effect.kernel.Async
import cats.syntax.all.*
import io.circe.Json

import kui.kernel.cluster.{BootstrapServers, ClientProperties, PropertyValue}
import kui.kernel.{Host, Port, PositiveInt, Secret}

/** Shared configuration layering, field decoding, primitive readers, and upstream HTTP auth decoding.
  *
  * Internal to `libs/config`: every section decoder (`StoreConfigSection`, `MetricsConfigSection`,
  * `TopicsAndAlertsConfigSection`, `ProfileClientConfigSection`, `ClusterConfigSection`, and
  * `KuiConfigSource`) builds on these primitives so precedence, redaction, and error formatting are
  * consistent everywhere.
  */
private[config] object ConfigLayers {

  type Problems[A] = ValidatedNel[ConfigProblem, A]

  /** One parsed YAML file. */
  final case class Document(path: String, json: Json)

  /** The command line, split into the flags it sets and the files it names. */
  final case class CommandLine(flags: Map[String, String], configFiles: List[Path])

  object CommandLine {

    /** Accepts `--key=value`, `--key value`, `--config <path>` and `--config=<path>`; ignores anything else,
      * because a process may have arguments that are none of this loader's business.
      */
    def parse(args: List[String]): CommandLine =
      fold(args, Map.empty, Nil) match {
        case (flags, paths) => CommandLine(flags, paths.reverse)
      }

    @annotation.tailrec
    private def fold(
        remaining: List[String],
        flags: Map[String, String],
        paths: List[Path]
    ): (Map[String, String], List[Path]) =
      remaining match {
        case Nil => (flags, paths)

        case "--config" :: path :: rest =>
          fold(rest, flags, Path.of(path) :: paths)

        // Before the generic `--key=value` case below, which would otherwise turn `--config=/etc/kui.yaml`
        // into a flag named `kui.config` that nothing reads.
        case flag :: rest if flag.startsWith(ConfigFlag) =>
          fold(rest, flags, Path.of(flag.drop(ConfigFlag.length)) :: paths)

        case flag :: rest if flag.startsWith("--") && flag.contains('=') =>
          val split = flag.drop(2).span(_ != '=')
          fold(rest, flags.updated(canonical(split._1), split._2.drop(1)), paths)

        case flag :: value :: rest if flag.startsWith("--") && !value.startsWith("--") =>
          fold(rest, flags.updated(canonical(flag.drop(2)), value), paths)

        case _ :: rest => fold(rest, flags, paths)
      }

    private val ConfigFlag: String = "--config="

    /** `--server.port` and `--kui.server.port` name the same key. */
    private def canonical(name: String): String =
      if name.startsWith("kui.") then name else s"kui.$name"
  }

  /** The three configured layers plus the derived environment names, with the precedence order in one place.
    */
  final case class Layers(
      cli: Map[String, String],
      env: Map[String, String],
      files: List[Document]
  ) {

    def first(key: String): Option[(ConfigSourceName, String)] =
      cli
        .get(key)
        .map(ConfigSourceName.Cli -> _)
        .orElse(env.get(Layers.envName(key)).map(ConfigSourceName.Env -> _))
        .orElse(
          files.reverseIterator
            .flatMap(document => Layers.at(document.json, key).map(ConfigSourceName.File(document.path) -> _))
            .nextOption()
        )

    /** Keys that exist under `prefix` in any layer, used to discover map and list members whose names the
      * model cannot know in advance (the configured services, the signing keys).
      */
    def childrenOf(prefix: String): Set[String] = {
      val dotted = s"$prefix."
      val fromCli = cli.keySet.filter(_.startsWith(dotted)).map(_.drop(dotted.length).takeWhile(_ != '.'))
      val envPrefix = s"${Layers.envName(prefix)}_"
      val fromEnv = env.keySet
        .filter(_.startsWith(envPrefix))
        .map(_.drop(envPrefix.length))
        // The suffix after the member name is one of the fixed leaf names, so the member name is
        // everything up to the last underscore. That is what lets `SCHEMA_REGISTRY_URL` mean the
        // service `schema-registry` rather than the service `schema` with a key `registry_url`.
        .flatMap(rest => Option.when(rest.contains('_'))(rest.substring(0, rest.lastIndexOf('_'))))
        .map(_.toLowerCase(Locale.ROOT).replace('_', '-'))
      val fromFiles = files.flatMap(document => Layers.membersOf(document.json, prefix)).toSet
      fromCli ++ fromEnv ++ fromFiles
    }

    /** Direct map members under `prefix` when their values may have nested, fixed-shape leaves. */
    def mapMembersOf(prefix: String, envLeafPaths: Set[String]): Set[String] = {
      val dotted = s"$prefix."
      val fromCli = cli.keySet.filter(_.startsWith(dotted)).map(_.drop(dotted.length).takeWhile(_ != '.'))
      val envPrefix = s"${Layers.envName(prefix)}_"
      val suffixes = envLeafPaths.toList
        .map(path => s"_${Layers.envName(path)}")
        .sortBy(suffix => -suffix.length)
      val fromEnv = env.keySet
        .filter(_.startsWith(envPrefix))
        .flatMap { key =>
          val rest = key.drop(envPrefix.length)
          suffixes.collectFirst {
            case suffix if rest.endsWith(suffix) && rest.length > suffix.length =>
              rest.dropRight(suffix.length).toLowerCase(Locale.ROOT).replace('_', '-')
          }
        }
      val fromFiles = files.flatMap(document => Layers.membersOf(document.json, prefix)).toSet
      fromCli ++ fromEnv ++ fromFiles
    }

    /** Direct member names under a list-shaped `prefix` across CLI, environment, and YAML documents, keeping
      * each member's highest-precedence source.
      */
    private def listMembersOf(prefix: String): Map[String, ConfigSourceName] = {
      val dotted = s"$prefix."
      val envPrefix = s"${Layers.envName(prefix)}_"

      val fromFiles: Map[String, ConfigSourceName] =
        files.foldLeft(Map.empty[String, ConfigSourceName]) { (acc, document) =>
          Layers.membersOf(document.json, prefix).foldLeft(acc) { (inner, member) =>
            inner.updated(member, ConfigSourceName.File(document.path))
          }
        }

      val fromEnv: Map[String, ConfigSourceName] =
        env.keySet.foldLeft(Map.empty[String, ConfigSourceName]) { (acc, key) =>
          if key.startsWith(envPrefix) then
            acc.updated(Layers.envListMember(key.drop(envPrefix.length)), ConfigSourceName.Env)
          else acc
        }

      val fromCli: Map[String, ConfigSourceName] =
        cli.keySet.foldLeft(Map.empty[String, ConfigSourceName]) { (acc, key) =>
          if key.startsWith(dotted) then
            acc.updated(key.drop(dotted.length).takeWhile(_ != '.'), ConfigSourceName.Cli)
          else acc
        }

      fromFiles ++ fromEnv ++ fromCli
    }

    /** Canonical non-negative numeric member names directly under `prefix`, in ascending order, across all
      * three layers. Non-numeric, negative, and leading-zero member names are excluded here and rejected by
      * [[validatedIndicesOf]].
      */
    def indicesOf(prefix: String): List[Int] =
      listMembersOf(prefix).keysIterator
        .flatMap(Layers.canonicalIndex)
        .toList
        .distinct
        .sorted

    /** Extracts canonical non-negative list indices under `prefix` and reports any non-numeric, negative, or
      * leading-zero member names as [[ConfigProblem]]s naming the offending key and its originating layer.
      */
    def validatedIndicesOf(
        prefix: String,
        what: String,
        sampleLeaves: List[String] = Nil
    ): (List[Int], Problems[Unit]) = {
      val members = listMembersOf(prefix)
      members.keys.toList.partitionMap(raw => Layers.canonicalIndex(raw).toRight(raw)) match {
        case (invalid, valid) =>
          val problems: Problems[Unit] = invalid.sorted.map { name =>
            val source = members.getOrElse(
              name,
              firstSourceOf(this, sampleLeaves.map(leaf => s"$prefix.$name.$leaf"))
            )
            ConfigProblem(
              s"$prefix.$name",
              s"is not a list entry; '$prefix' is a list of $what, so each entry must be a YAML '- ' " +
                "item or a canonical non-negative index (0, 1, 2, ...)",
              source
            )
          } match {
            case Nil => ().validNel
            case first :: rest => NonEmptyList(first, rest).invalid
          }
          (valid.sorted, problems)
      }
    }

    /** Environment variable names under `prefix`, used to refuse file-only raw Kafka properties in env. */
    def envNamesUnder(prefix: String): List[String] = {
      val envPrefix = s"${Layers.envName(prefix)}_"
      env.keySet.filter(_.startsWith(envPrefix)).toList.sorted
    }

    def documents: List[Document] = files
  }

  object Layers {

    /** `kui.server.basePath` becomes `KUI_SERVER_BASEPATH`. Dashes become underscores too, so a service id
      * like `schema-registry` has a spellable environment name.
      */
    def envName(key: String): String = key.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_')

    private[config] def canonicalIndex(raw: String): Option[Int] =
      raw.toIntOption.filter(i => i >= 0 && i.toString == raw)

    /** Extracts the direct list-member segment from the suffix of an environment variable name after the list
      * prefix's trailing underscore. A leading underscore (produced when a negative index `-N` is encoded as
      * `_N` in `KUI_<PREFIX>__N_<LEAF>`) is preserved as `-N` so negative indices are reported explicitly
      * instead of silently dropped.
      */
    private[config] def envListMember(rest: String): String =
      if rest.startsWith("_") then {
        val segment = rest.drop(1).takeWhile(_ != '_')
        if segment.nonEmpty then s"-${segment.toLowerCase(Locale.ROOT)}"
        else rest.takeWhile(_ == '_')
      } else rest.takeWhile(_ != '_').toLowerCase(Locale.ROOT)

    /** Reads one dotted path out of a parsed document, rendering the leaf as text. */
    def at(json: Json, key: String): Option[String] =
      descend(json, key.split('.').toList).flatMap(scalar)

    /** Every scalar leaf under `prefix`, as `full.dotted.name -> text`. */
    def leavesUnder(json: Json, prefix: String): List[(String, String)] =
      descend(json, prefix.split('.').toList).toList
        .flatMap(node => flatten(node, Nil))
        .map((path, value) => path.mkString(".") -> value)

    private def flatten(json: Json, path: List[String]): List[(List[String], String)] =
      json.asObject match {
        case Some(obj) if obj.nonEmpty => obj.toList.flatMap((name, child) => flatten(child, path :+ name))
        case _ => scalar(json).map(path -> _).toList
      }

    def membersOf(json: Json, prefix: String): List[String] =
      descend(json, prefix.split('.').toList).toList.flatMap { node =>
        node.asObject
          .map(_.keys.toList)
          .orElse(node.asArray.map(_.indices.map(_.toString).toList))
          .toList
          .flatten
      }

    private def descend(json: Json, path: List[String]): Option[Json] =
      path.foldLeft(Option(json)) { (current, segment) =>
        current.flatMap { node =>
          node.asObject
            .flatMap(_(segment))
            .orElse(segment.toIntOption.flatMap(index => node.asArray.flatMap(_.lift(index))))
        }
      }

    /** A YAML leaf as the text a decoder sees. A list of scalars becomes a comma-separated string, which is
      * also how a list is spelled in an environment variable.
      */
    private def scalar(json: Json): Option[String] =
      json.asString
        .orElse(json.asNumber.map(_.toString))
        .orElse(json.asBoolean.map(_.toString))
        .orElse(json.asArray.flatMap(items => items.toList.traverse(scalar).map(_.mkString(","))))
  }

  /** Upper bound on bytes read from a single YAML configuration file (4 MiB). Prevents oversized or special
    * files (e.g. `/dev/zero`, FIFOs) from blocking startup or exhausting heap memory.
    */
  private[config] val MaxConfigFileBytes: Int = 4 * 1024 * 1024

  def readAll[F[_]: Async](
      files: List[Path]
  ): F[Either[NonEmptyList[ConfigProblem], List[Document]]] =
    files.traverse(readOne[F]).map { attempts =>
      attempts.separate match {
        case (Nil, documents) => Right(documents)
        case (first :: rest, _) => Left(NonEmptyList(first, rest))
      }
    }

  private def readOne[F[_]: Async](path: Path): F[Either[ConfigProblem, Document]] =
    Async[F]
      .blocking(readConfigFile(path, MaxConfigFileBytes))
      .attempt
      .map {
        case Left(_) =>
          Left(ConfigProblem("kui", "could not be read", ConfigSourceName.File(path.toString)))
        case Right(Left(problem)) =>
          Left(ConfigProblem("kui", problem, ConfigSourceName.File(path.toString)))
        case Right(Right(text)) =>
          io.circe.yaml.parser.parse(text) match {
            case Left(failure) =>
              Left(
                ConfigProblem(
                  "kui",
                  s"is not valid YAML: ${firstLineOf(failure.message)}",
                  ConfigSourceName.File(path.toString)
                )
              )
            case Right(json) => Right(Document(path.toString, json))
          }
      }

  private def readConfigFile(path: Path, maxBytes: Int): Either[String, String] =
    BoundedFileReader.readUtf8(path, maxBytes.toLong).left.map {
      case BoundedFileReader.Failure.NotFound | BoundedFileReader.Failure.IoError(_) => "could not be read"
      case BoundedFileReader.Failure.NotRegularFile => "is not a regular file"
      case BoundedFileReader.Failure.TooLarge(_, limit) => s"exceeds the $limit byte limit"
    }

  /** The first line of a parser message, and nothing after it, so a parse failure never echoes raw secret
    * lines into logs.
    */
  private def firstLineOf(message: String): String =
    message.linesIterator.map(_.trim).find(_.nonEmpty).getOrElse("the document could not be parsed")

  // ---------------------------------------------------------------------------------------------
  // Fields and precedence decoding
  // ---------------------------------------------------------------------------------------------

  /** One configurable value: its key, what it expects, how to read it and what it is when absent. */
  final case class Field[A](
      key: String,
      expectation: String,
      read: String => Either[String, A],
      fallback: Option[A],
      secret: Boolean = false
  )

  def field[A](
      key: String,
      expectation: String,
      read: String => Either[String, A]
  ): Field[A] = Field(key, expectation, read, None)

  def field[A](
      key: String,
      expectation: String,
      read: String => Either[String, A],
      default: A
  ): Field[A] = Field(key, expectation, read, Some(default))

  def readPure[A](field: Field[A], layers: Layers): Problems[A] =
    layers.first(field.key) match {
      case Some((source, raw)) =>
        field.read(raw) match {
          case Right(value) => value.validNel
          case Left(detail) =>
            val shown = if field.secret then Secret.Redacted else s"'${SafeUrl.redactUserInfo(raw)}'"
            val safeDetail = SafeUrl.redactUserInfo(detail)
            ConfigProblem(
              field.key,
              s"expected ${field.expectation}; $safeDetail (found $shown)",
              source
            ).invalidNel
        }
      case None =>
        field.fallback match {
          case Some(value) => value.validNel
          case None =>
            ConfigProblem(
              field.key,
              s"is required and was not set anywhere; expected ${field.expectation}",
              ConfigSourceName.Default
            ).invalidNel
        }
    }

  def readOptionalPure[A](field: Field[A], layers: Layers): Problems[Option[A]] =
    if layers.first(field.key).isEmpty then none[A].validNel
    else readPure(field, layers).map(_.some)

  /** Runs a cross-field rule only when both fields decoded cleanly, so a bad field never triggers a phantom
    * cross-field complaint while valid pairs accumulate alongside unrelated section errors.
    */
  def check2[A, B](a: Problems[A], b: Problems[B])(rule: (A, B) => Problems[Unit]): Problems[Unit] =
    (a, b) match {
      case (Validated.Valid(va), Validated.Valid(vb)) => rule(va, vb)
      case _ => ().validNel
    }

  def sourceOf(layers: Layers, key: String): ConfigSourceName =
    layers.first(key).map(_._1).getOrElse(ConfigSourceName.Default)

  def firstSourceOf(layers: Layers, keys: List[String]): ConfigSourceName =
    keys.flatMap(layers.first).headOption.map(_._1).getOrElse(ConfigSourceName.Default)

  /** Raw client properties, read out of the file layers by name, resolving `env:` and `file:` references on
    * secret-classified keys while preserving literal values and attributing any resolution failure to the
    * originating file layer.
    */
  def resolvePropertiesUnder[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[Map[String, String]]] = {
    val entries = layers.documents
      .flatMap(document =>
        Layers
          .leavesUnder(document.json, prefix)
          .map((name, value) => name -> (ConfigSourceName.File(document.path) -> value))
      )
      .toMap

    entries.toList
      .sortBy(_._1)
      .traverse { case (propKey, (source, raw)) =>
        if ClientPropertyOverrides.isSecretKey(propKey) then
          SecretRef.parse(raw) match {
            case SecretRef.Literal(literal) =>
              Async[F].pure((propKey -> literal).validNel)
            case ref =>
              SecretRef.resolve[F](ref, layers.env).map {
                case Right(secret) => (propKey -> secret.value).validNel
                case Left(problem) => ConfigProblem(s"$prefix.$propKey", problem, source).invalidNel
              }
          }
        else Async[F].pure((propKey -> raw).validNel)
      }
      .map(_.sequence.map(_.toMap))
  }

  /** D-4: raw Kafka `properties` are file-only, and environment variables under them are rejected explicitly
    * rather than ignored.
    */
  def rejectEnvironmentProperties(key: String, envNames: List[String]): Problems[Unit] =
    envNames match {
      case Nil => ().validNel
      case names =>
        ConfigProblem(
          key,
          s"cannot be set from the environment (${names.mkString(", ")}); a Kafka property name contains " +
            "dots that the KUI_* mapping cannot round-trip, so raw properties are read from a YAML file " +
            "only. A secret inside properties still uses env:NAME, which travels through the environment " +
            "as a value rather than as a key",
          ConfigSourceName.Env
        ).invalidNel
    }

  /** Classifies raw client properties consistently using [[ClientPropertyOverrides.isSecretKey]] so managed
    * clusters and metadata store clients never drift on redaction.
    */
  def classifyClientProperties(properties: Map[String, String]): ClientProperties =
    ClientProperties.fromMap(
      properties.map { (key, value) =>
        key -> (
          if ClientPropertyOverrides.isSecretKey(key) then PropertyValue.Sensitive(Secret(value))
          else PropertyValue.Plain(value)
        )
      }
    )

  def resolveSecretRef[F[_]: Async](
      layers: Layers,
      key: String,
      decoded: Problems[SecretRef]
  ): F[Problems[Secret[String]]] =
    decoded match {
      case Validated.Valid(ref) =>
        SecretRef.resolve[F](ref, layers.env).map {
          case Right(secret) => secret.validNel
          case Left(problem) => ConfigProblem(key, problem, sourceOf(layers, key)).invalidNel
        }
      case Validated.Invalid(problems) =>
        Async[F].pure(Validated.Invalid(problems))
    }

  /** One upstream credential, with its `env:` or `file:` reference followed in place so a missing environment
    * variable or unreadable file accumulates alongside errors from every other section.
    */
  def readUpstreamSecret[F[_]: Async](
      layers: Layers,
      key: String
  ): F[Problems[Secret[String]]] =
    resolveSecretRef[F](
      layers,
      key,
      readPure(
        Field(
          key,
          "a literal value, env:NAME or file:/path",
          raw => Right(SecretRef.parse(raw)),
          None,
          secret = true
        ),
        layers
      )
    )

  def readOptionalUpstreamSecret[F[_]: Async](
      layers: Layers,
      key: String
  ): F[Problems[Option[Secret[String]]]] =
    if layers.first(key).isEmpty then Async[F].pure(none[Secret[String]].validNel)
    else readUpstreamSecret[F](layers, key).map(_.map(_.some))

  // ---------------------------------------------------------------------------------------------
  // Shared primitive readers
  // ---------------------------------------------------------------------------------------------

  def readHost(raw: String): Either[String, Host] = Host.from(raw).leftMap(_.message)

  def readPort(raw: String): Either[String, Port] =
    raw.toIntOption.toRight(s"'$raw' is not a whole number").flatMap(Port.from(_).leftMap(_.message))

  def readBoolean(raw: String): Either[String, Boolean] = ConfigReader.readBoolean(raw)

  def readPositiveInt(raw: String): Either[String, PositiveInt] =
    raw.toIntOption
      .toRight(s"'$raw' is not a whole number")
      .flatMap(PositiveInt.from(_).leftMap(_.message))

  def readBoundedInt(min: Int, max: Int)(raw: String): Either[String, Int] =
    raw.toIntOption.toRight(s"'$raw' is not a whole number").flatMap { value =>
      if value >= min && value <= max then Right(value) else Left(s"$value is outside $min..$max")
    }

  def readBoundedLong(min: Long, max: Long)(raw: String): Either[String, Long] =
    raw.toLongOption.toRight(s"'$raw' is not a whole number").flatMap { value =>
      if value >= min && value <= max then Right(value) else Left(s"$value is outside $min..$max")
    }

  def readMillis(raw: String): Either[String, FiniteDuration] =
    raw.toLongOption
      .toRight(s"'$raw' is not a whole number of milliseconds")
      .flatMap(millis =>
        if millis > 0 then Right(FiniteDuration(millis, java.util.concurrent.TimeUnit.MILLISECONDS))
        else Left(s"'$raw' is not a positive number of milliseconds")
      )

  def readDuration(raw: String): Either[String, FiniteDuration] =
    Try(Duration(raw)).toEither.left
      .map(_ => s"'$raw' is not a duration such as 10s or 500ms")
      .flatMap {
        case finite: FiniteDuration if finite.length > 0 => Right(finite)
        case _ => Left(s"'$raw' is not a positive, finite duration")
      }

  def readBoundedDuration(min: FiniteDuration, max: FiniteDuration)(
      raw: String
  ): Either[String, FiniteDuration] =
    Try(Duration(raw)).toEither.left
      .map(_ => s"'$raw' is not a duration such as 30s or 2m")
      .flatMap {
        case finite: FiniteDuration if finite >= min && finite <= max => Right(finite)
        case other => Left(s"$other is outside $min..$max")
      }

  def readInstant(raw: String): Either[String, Instant] =
    Try(Instant.parse(raw)).toEither.left.map(_ => s"'$raw' is not an RFC 3339 instant")

  private val BasePathSegmentPattern: Regex = "^[A-Za-z0-9._~-]+$".r
  private val ForbiddenBasePathChars: Set[Char] = Set(';', '?', '#', '\\', '%')

  def readNonEmpty(raw: String): Either[String, String] =
    if raw.trim.nonEmpty then Right(raw) else Left("must not be empty")

  def readBasePath(raw: String): Either[String, String] =
    if raw.trim.isEmpty then Left("must not be empty")
    else if raw.exists(c => Character.isWhitespace(c) || Character.isISOControl(c)) then
      Left("must not contain whitespace or control characters")
    else if raw.exists(ForbiddenBasePathChars.contains) then
      Left("must not contain ';', '?', '#', '\\\\', or '%'")
    else {
      val segments = raw.split('/').toList.filter(_.nonEmpty)
      segments.find(segment => segment == "." || segment == "..") match {
        case Some(dot) => Left(s"must not contain dot segment '$dot'")
        case None =>
          segments.find(segment => !BasePathSegmentPattern.matches(segment)) match {
            case Some(bad) =>
              Left(
                s"segment '$bad' contains unsupported characters; only [A-Za-z0-9._~-] and '/' separators are allowed"
              )
            case None => Right(raw)
          }
      }
    }

  def readLogFormat(raw: String): Either[String, LogFormat] =
    LogFormat.fromWire(raw).toRight(s"'$raw' is neither json nor text")

  def readUrl(policy: UrlPolicy)(raw: String): Either[String, SafeUrl] =
    SafeUrl.from(raw, policy).leftMap(_.message)

  /** Reads an upstream base URL, rejecting query strings and fragments that would leak into derived paths or
    * be dropped inconsistently on failover.
    */
  def readBaseUrl(policy: UrlPolicy)(raw: String): Either[String, SafeUrl] =
    SafeUrl.from(raw, policy).leftMap(_.message).flatMap { safe =>
      val uri = URI.create(safe.value)
      if Option(uri.getRawQuery).isDefined || Option(uri.getRawFragment).isDefined then
        Left(
          s"'${SafeUrl.redactUserInfo(safe.value)}' must be a base URL without a query string or fragment"
        )
      else Right(safe)
    }

  /** Reads an OAuth2 token endpoint URL, rejecting `#fragment` components under all policies (RFC 6749 §3.2)
    * and requiring `https` whenever private and loopback upstreams are disallowed ([[UrlPolicy.Strict]]).
    */
  def readTokenEndpointUrl(policy: UrlPolicy)(raw: String): Either[String, SafeUrl] =
    SafeUrl.from(raw, policy).leftMap(_.message).flatMap { safe =>
      val uri = URI.create(safe.value)
      val scheme = Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT))
      val requiresHttps = !policy.allowPrivate && !policy.allowLoopback
      if Option(uri.getRawFragment).isDefined then
        Left("must not contain a fragment component (RFC 6749 §3.2)")
      else if requiresHttps && !scheme.contains("https") then
        Left(
          "must use the https scheme in production " +
            "(set KUI_ALLOW_PRIVATE_UPSTREAMS=true only for local development)"
        )
      else Right(safe)
    }

  /** Metrics source addresses are never rendered in startup diagnostics. */
  def readMetricsSourceUrl(policy: UrlPolicy)(raw: String): Either[String, SafeUrl] =
    SafeUrl.from(raw, policy).leftMap(_ => "is not an allowed http or https upstream URL")

  def readBootstrapServers(raw: String): Either[String, BootstrapServers] =
    BootstrapServers.from(raw).leftMap(_.message)

  /** A comma-separated address list, in preference order. */
  def readUpstreamUrls(policy: UrlPolicy)(raw: String): Either[String, NonEmptyList[SafeUrl]] =
    raw.split(',').toList.map(_.trim).filter(_.nonEmpty) match {
      case Nil => Left("must name at least one address")
      case addresses =>
        addresses
          .traverse(readBaseUrl(policy))
          .flatMap(urls => NonEmptyList.fromList(urls).toRight("must name at least one address"))
    }

  /** Origins are a list of strict RFC 6454 HTTP(S) serialized origins (`scheme://host[:port]`). */
  def readOrigins(raw: String): Either[String, List[String]] = {
    val origins = raw.split(',').toList.map(_.trim).filter(_.nonEmpty)
    origins.traverse(validateOrigin)
  }

  private def validateOrigin(origin: String): Either[String, String] = {
    val safe = SafeUrl.redactUserInfo(origin)
    if origin == "*" then
      Left(
        "must be an explicit list of origins; '*' is refused because it cannot be combined safely with credentials"
      )
    else if origin.equalsIgnoreCase("null") then
      Left(
        "must be an explicit list of origins; 'null' is refused because it cannot be combined safely with credentials"
      )
    else
      Try(new URI(origin)).toEither.left
        .map(_ => s"'$safe' is not a valid http or https origin (expected scheme://host[:port])")
        .flatMap { uri =>
          val schemeOk =
            Option(uri.getScheme).map(_.toLowerCase(Locale.ROOT)).exists(UrlPolicy.HttpSchemes.contains)
          val noUserInfo =
            Option(uri.getRawUserInfo).isEmpty &&
              Option(uri.getUserInfo).isEmpty &&
              !Option(uri.getRawAuthority).exists(_.contains('@'))
          val hostOk = Option(uri.getHost).exists(host => host.nonEmpty && !host.contains('*'))
          val portOk = SafeUrl.isValidPort(uri)
          val noPath = Option(uri.getRawPath).forall(_.isEmpty)
          val noQuery = Option(uri.getRawQuery).isEmpty
          val noFragment = Option(uri.getRawFragment).isEmpty

          if !schemeOk then Left(s"'$safe' must use the http or https scheme")
          else if !noUserInfo then Left(s"'$safe' must not include a username or password")
          else if !hostOk then Left(s"'$safe' must name a concrete host without wildcards")
          else if !portOk then Left(s"'$safe' must use a valid TCP port (1-65535)")
          else if !noPath || !noQuery || !noFragment then
            Left(
              s"'$safe' must be a bare origin (scheme://host[:port]) without a trailing slash, path, query, or fragment"
            )
          else Right(origin)
        }
  }

  // ---------------------------------------------------------------------------------------------
  // Shared HTTP upstream authentication decoders
  // ---------------------------------------------------------------------------------------------

  /** Decodes HTTP upstream authentication mechanisms permitted by `allowed` (`none`, `basic`, `bearer`,
    * `oauth`), rejecting disallowed mechanisms without disclosing credentials.
    */
  def decodeUpstreamAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String,
      policy: UrlPolicy,
      allowed: Set[UpstreamAuthConfig.Mechanism] = UpstreamAuthConfig.Mechanism.All
  ): F[Problems[UpstreamAuthConfig]] = {
    val typeKey = s"$prefix.type"
    readAuthMechanism(layers, typeKey) match {
      case Validated.Invalid(problems) => Async[F].pure(Validated.Invalid(problems))
      case Validated.Valid(mechanism) if !allowed.contains(mechanism) =>
        Async[F].pure(
          ConfigProblem(
            typeKey,
            s"is '${mechanism.wireName}', which is not supported for this $dependency",
            sourceOf(layers, typeKey)
          ).invalidNel
        )
      case Validated.Valid(UpstreamAuthConfig.Mechanism.None) =>
        Async[F].pure(
          surplusAuthKeys(layers, prefix, dependency, Nil, "none").as(UpstreamAuthConfig.Anonymous)
        )
      case Validated.Valid(UpstreamAuthConfig.Mechanism.Basic) =>
        decodeBasicAuth[F](layers, prefix, dependency)
          .map(_.map { case (user, secret) => UpstreamAuthConfig.Basic(user, secret) })
      case Validated.Valid(UpstreamAuthConfig.Mechanism.Bearer) =>
        readUpstreamSecret[F](layers, s"$prefix.token").map(
          (_, surplusAuthKeys(layers, prefix, dependency, List(s"$prefix.token"), "bearer"))
            .mapN((token, _) => UpstreamAuthConfig.Bearer(token))
        )
      case Validated.Valid(UpstreamAuthConfig.Mechanism.OAuth) =>
        decodeOAuth[F](layers, prefix, dependency, policy)
          .map(_.map { case (url, id, secret, scope) => UpstreamAuthConfig.OAuth(url, id, secret, scope) })
    }
  }

  private def readAuthMechanism(
      layers: Layers,
      typeKey: String
  ): Problems[UpstreamAuthConfig.Mechanism] =
    readPure(
      field(
        typeKey,
        "none, basic, bearer or oauth",
        raw =>
          UpstreamAuthConfig
            .fromWire(raw)
            .toRight(s"'$raw' is not none, basic, bearer or oauth"),
        UpstreamAuthConfig.Mechanism.None
      ),
      layers
    )

  private def decodeBasicAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String
  ): F[Problems[(String, Secret[String])]] = {
    val basicKeys = List("username", "password").map(leaf => s"$prefix.$leaf")
    val username = readPure(
      field(s"$prefix.username", s"the user name the $dependency knows KUI by", readNonEmpty),
      layers
    )
    val surplus = surplusAuthKeys(layers, prefix, dependency, basicKeys, "basic")
    readUpstreamSecret[F](layers, s"$prefix.password").map(password =>
      (username, password, surplus).mapN((user, secret, _) => (user, secret))
    )
  }

  private def decodeOAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String,
      policy: UrlPolicy
  ): F[Problems[(SafeUrl, String, Secret[String], Option[String])]] = {
    val oauthKeys = List("tokenEndpoint", "clientId", "clientSecret", "scope").map(leaf => s"$prefix.$leaf")
    val endpoint = readPure(
      field(
        s"$prefix.tokenEndpoint",
        "the OAuth token endpoint, such as https://login.example.com/oauth2/token",
        readTokenEndpointUrl(policy)
      ),
      layers
    )
    val clientId = readPure(field(s"$prefix.clientId", "the OAuth client id", readNonEmpty), layers)
    val scope = readOptionalPure(
      field(s"$prefix.scope", "the scope to request, if the issuer needs one", readNonEmpty),
      layers
    )
    val surplus = surplusAuthKeys(layers, prefix, dependency, oauthKeys, "oauth")
    readUpstreamSecret[F](layers, s"$prefix.clientSecret").map(clientSecret =>
      (endpoint, clientId, clientSecret, scope, surplus)
        .mapN((url, id, secret, requested, _) => (url, id, secret, requested))
    )
  }

  private def surplusAuthKeys(
      layers: Layers,
      prefix: String,
      dependency: String,
      allowed: List[String],
      chosen: String
  ): Problems[Unit] = {
    val typeKey = s"$prefix.type"
    val allAuthKeys =
      List("username", "password", "token", "tokenEndpoint", "clientId", "clientSecret", "scope")
        .map(leaf => s"$prefix.$leaf")
    allAuthKeys
      .filterNot(allowed.contains)
      .filter(layers.first(_).isDefined) match {
      case Nil => ().validNel
      case offenders =>
        ConfigProblem(
          typeKey,
          s"is '$chosen', so ${offenders.mkString(", ")} " +
            s"${if offenders.sizeIs == 1 then "is" else "are"} not read. KUI authenticates to a " +
            s"$dependency with exactly one authentication mechanism, never both; remove " +
            "the keys belonging to the mechanism you are not using",
          sourceOf(layers, typeKey)
        ).invalidNel
    }
  }
}
