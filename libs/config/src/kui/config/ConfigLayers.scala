package kui.config

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.Locale

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.Try
import scala.util.matching.Regex

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.effect.kernel.Async
import cats.syntax.all.*
import ciris.{ConfigError, ConfigKey, ConfigValue}
import io.circe.Json

import kui.kernel.cluster.BootstrapServers
import kui.kernel.{Host, Port, PositiveInt, Secret}

/** Shared configuration layering, field decoding, primitive readers, and upstream HTTP auth decoding.
  *
  * Internal to `libs/config`: every section decoder (`StoreConfigSection`, `MetricsConfigSection`,
  * `TopicsAndAlertsConfigSection`, `ClusterConfigSection`, and `KuiConfigSource`) builds on these primitives
  * so precedence, redaction, and error formatting are consistent everywhere.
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

    /** Every value supplied for `key`, highest precedence first. */
    def candidates(key: String): List[(ConfigSourceName, String)] = {
      val fromCli = cli.get(key).map(ConfigSourceName.Cli -> _)
      val fromEnv = env.get(Layers.envName(key)).map(ConfigSourceName.Env -> _)
      val fromFiles = files.reverse.flatMap(document =>
        Layers.at(document.json, key).map(ConfigSourceName.File(document.path) -> _)
      )
      fromCli.toList ++ fromEnv.toList ++ fromFiles
    }

    def first(key: String): Option[(ConfigSourceName, String)] = candidates(key).headOption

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

    /** Numeric member names directly under `prefix`, in ascending order, across all three layers. */
    def indicesOf(prefix: String): List[Int] = {
      val dotted = s"$prefix."
      val fromCli = cli.keySet.filter(_.startsWith(dotted)).map(_.drop(dotted.length).takeWhile(_ != '.'))
      val envPrefix = s"${Layers.envName(prefix)}_"
      val fromEnv =
        env.keySet.filter(_.startsWith(envPrefix)).map(_.drop(envPrefix.length).takeWhile(_ != '_'))
      val fromFiles = files.flatMap(document => Layers.membersOf(document.json, prefix)).toSet
      (fromCli ++ fromEnv ++ fromFiles).toList.flatMap(_.toIntOption).filter(_ >= 0).distinct.sorted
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
          segment.toIntOption match {
            case Some(index) => node.asArray.flatMap(_.lift(index))
            case None => node.asObject.flatMap(_(segment))
          }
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
      .blocking(new String(Files.readAllBytes(path), StandardCharsets.UTF_8))
      .attempt
      .map {
        case Left(_) =>
          Left(ConfigProblem("kui", "could not be read", ConfigSourceName.File(path.toString)))
        case Right(text) =>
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

  def read[F[_]: Async, A](field: Field[A], layers: Layers): F[Problems[A]] =
    chain(field, layers).attempt[F].map {
      case Right(value) => value.validNel
      case Left(_) => problemFor(field, layers).invalidNel
    }

  private def chain[A](field: Field[A], layers: Layers): ConfigValue[ciris.Effect, A] = {
    val key = ConfigKey(field.key)
    val start: ConfigValue[ciris.Effect, A] =
      field.fallback.fold(ConfigValue.failed[A](ConfigError(s"${field.key} is required")))(
        ConfigValue.default(_)
      )

    layers.candidates(field.key).foldRight(start) { case ((_, raw), next) =>
      val leaf = field.read(raw) match {
        case Right(value) => ConfigValue.loaded(key, value)
        case Left(problem) => ConfigValue.failed[A](ConfigError(problem))
      }
      leaf.or(next)
    }
  }

  private def problemFor[A](field: Field[A], layers: Layers): ConfigProblem =
    layers.first(field.key) match {
      case Some((source, raw)) =>
        val shown = if field.secret then Secret.Redacted else s"'${SafeUrl.redactUserInfo(raw)}'"
        val detail = SafeUrl.redactUserInfo(field.read(raw).fold(identity, _ => "could not be read"))
        ConfigProblem(field.key, s"expected ${field.expectation}; $detail (found $shown)", source)
      case None =>
        ConfigProblem(
          field.key,
          s"is required and was not set anywhere; expected ${field.expectation}",
          ConfigSourceName.Default
        )
    }

  def readOptional[F[_]: Async, A](field: Field[A], layers: Layers): F[Problems[Option[A]]] =
    if layers.first(field.key).isEmpty then Async[F].pure(none[A].validNel)
    else read[F, A](field, layers).map(_.map(_.some))

  def sourceOf(layers: Layers, key: String): ConfigSourceName =
    layers.first(key).map(_._1).getOrElse(ConfigSourceName.Default)

  def firstSourceOf(layers: Layers, keys: List[String]): ConfigSourceName =
    keys.flatMap(layers.first).headOption.map(_._1).getOrElse(ConfigSourceName.Default)

  /** What one key is worth once the layers and its default are taken into account, and `None` when the
    * operator wrote something the field's own parser will already refuse.
    */
  def effectiveValue[A](
      layers: Layers,
      key: String,
      read: String => Either[String, A],
      fallback: A
  ): Option[A] =
    layers.first(key) match {
      case None => Some(fallback)
      case Some((_, raw)) => read(raw).toOption
    }

  def effectiveDuration(
      layers: Layers,
      key: String,
      min: FiniteDuration,
      max: FiniteDuration,
      fallback: FiniteDuration
  ): Option[FiniteDuration] =
    effectiveValue(layers, key, readBoundedDuration(min, max), fallback)

  /** Raw client properties, read out of the file layers by name. */
  def propertiesUnder(layers: Layers, prefix: String): Map[String, String] =
    layers.documents.flatMap(document => Layers.leavesUnder(document.json, prefix)).toMap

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
    read[F, SecretRef](
      Field(
        key,
        "a literal value, env:NAME or file:/path",
        raw => Right(SecretRef.parse(raw)),
        None,
        secret = true
      ),
      layers
    ).flatMap(resolveSecretRef[F](layers, key, _))

  def readOptionalUpstreamSecret[F[_]: Async](
      layers: Layers,
      key: String
  ): F[Problems[Option[Secret[String]]]] =
    if layers.first(key).isEmpty then Async[F].pure(none[Secret[String]].validNel)
    else readUpstreamSecret[F](layers, key).map(_.map(_.some))

  /** D-3's rule: numeric list indices must be dense and start at zero. */
  def denseListIndex(prefix: String, what: String, indices: List[Int]): Problems[Unit] =
    indices.zipWithIndex.collectFirst {
      case (configured, expected) if configured != expected =>
        val detail =
          if expected == 0 then "the list starts at 0" else s"$configured follows ${expected - 1}"
        ConfigProblem(
          s"$prefix.$configured",
          s"expected $what to be numbered from 0 with no gaps; $detail",
          ConfigSourceName.Default
        )
    } match {
      case None => ().validNel
      case Some(problem) => problem.invalidNel
    }

  // ---------------------------------------------------------------------------------------------
  // Shared primitive readers
  // ---------------------------------------------------------------------------------------------

  def readHost(raw: String): Either[String, Host] = Host.from(raw).leftMap(_.message)

  def readPort(raw: String): Either[String, Port] =
    raw.toIntOption.toRight(s"'$raw' is not a whole number").flatMap(Port.from(_).leftMap(_.message))

  def readBoolean(raw: String): Either[String, Boolean] =
    raw.toLowerCase(Locale.ROOT) match {
      case "true" | "yes" | "on" => Right(true)
      case "false" | "no" | "off" => Right(false)
      case other => Left(s"'$other' is not a boolean")
    }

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
          .traverse(readUrl(policy))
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

  /** Decodes all four upstream authentication mechanisms (`none`, `basic`, `bearer`, `oauth`). */
  def decodeUpstreamAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String,
      policy: UrlPolicy
  ): F[Problems[UpstreamAuthConfig]] =
    readAuthMechanism[F](layers, s"$prefix.type").flatMap {
      case Validated.Invalid(problems) => Async[F].pure(Validated.Invalid(problems))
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

  /** Decodes the legacy three-mechanism HTTP upstream auth (`none`, `basic`, `oauth`) shared by Schema
    * Registry, Kafka Connect, and ksqlDB, rejecting `bearer` without disclosing the token.
    */
  def decodeLegacyAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String,
      policy: UrlPolicy
  ): F[Problems[RegistryAuthConfig]] = {
    val typeKey = s"$prefix.type"
    readAuthMechanism[F](layers, typeKey).flatMap {
      case Validated.Invalid(problems) => Async[F].pure(Validated.Invalid(problems))
      case Validated.Valid(UpstreamAuthConfig.Mechanism.Bearer) =>
        Async[F].pure(
          ConfigProblem(
            typeKey,
            s"is 'bearer', which is not supported for this $dependency",
            sourceOf(layers, typeKey)
          ).invalidNel
        )
      case Validated.Valid(UpstreamAuthConfig.Mechanism.None) =>
        Async[F].pure(
          surplusAuthKeys(layers, prefix, dependency, Nil, "none").as(RegistryAuthConfig.Anonymous)
        )
      case Validated.Valid(UpstreamAuthConfig.Mechanism.Basic) =>
        decodeBasicAuth[F](layers, prefix, dependency)
          .map(_.map { case (user, secret) => RegistryAuthConfig.Basic(user, secret) })
      case Validated.Valid(UpstreamAuthConfig.Mechanism.OAuth) =>
        decodeOAuth[F](layers, prefix, dependency, policy)
          .map(_.map { case (url, id, secret, scope) => RegistryAuthConfig.OAuth(url, id, secret, scope) })
    }
  }

  def toUpstreamAuth(auth: RegistryAuthConfig): UpstreamAuthConfig = auth match {
    case RegistryAuthConfig.Anonymous => UpstreamAuthConfig.Anonymous
    case RegistryAuthConfig.Basic(username, password) => UpstreamAuthConfig.Basic(username, password)
    case RegistryAuthConfig.OAuth(endpoint, clientId, clientSecret, scope) =>
      UpstreamAuthConfig.OAuth(endpoint, clientId, clientSecret, scope)
  }

  private def readAuthMechanism[F[_]: Async](
      layers: Layers,
      typeKey: String
  ): F[Problems[UpstreamAuthConfig.Mechanism]] =
    read[F, UpstreamAuthConfig.Mechanism](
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
    for {
      username <- read[F, String](
        field(s"$prefix.username", s"the user name the $dependency knows KUI by", readNonEmpty),
        layers
      )
      password <- readUpstreamSecret[F](layers, s"$prefix.password")
    } yield (username, password, surplusAuthKeys(layers, prefix, dependency, basicKeys, "basic"))
      .mapN((user, secret, _) => (user, secret))
  }

  private def decodeOAuth[F[_]: Async](
      layers: Layers,
      prefix: String,
      dependency: String,
      policy: UrlPolicy
  ): F[Problems[(SafeUrl, String, Secret[String], Option[String])]] = {
    val oauthKeys = List("tokenEndpoint", "clientId", "clientSecret", "scope").map(leaf => s"$prefix.$leaf")
    for {
      endpoint <- read[F, SafeUrl](
        field(
          s"$prefix.tokenEndpoint",
          "the OAuth token endpoint, such as https://login.example.com/oauth2/token",
          readUrl(policy)
        ),
        layers
      )
      clientId <- read[F, String](field(s"$prefix.clientId", "the OAuth client id", readNonEmpty), layers)
      clientSecret <- readUpstreamSecret[F](layers, s"$prefix.clientSecret")
      scope <- readOptional[F, String](
        field(s"$prefix.scope", "the scope to request, if the issuer needs one", readNonEmpty),
        layers
      )
    } yield (
      endpoint,
      clientId,
      clientSecret,
      scope,
      surplusAuthKeys(layers, prefix, dependency, oauthKeys, "oauth")
    )
      .mapN((url, id, secret, requested, _) => (url, id, secret, requested))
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
