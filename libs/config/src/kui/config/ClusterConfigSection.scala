package kui.config

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.matching.Regex

import cats.data.{NonEmptyList, Validated}
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.cluster.AdminTuning
import kui.kernel.serde.SerdeName
import kui.kernel.{ClusterId, ConnectName}
import kui.security.masking.MaskingRule

/** Decodes `kui.clusters[]`: the static base of the cluster registry (ADR-022, ADR-031) along with each
  * cluster's admin tuning, Schema Registry, Connect clusters, ksqlDB, serde, and masking sections.
  */
private[config] object ClusterConfigSection {

  private val ClustersPrefix: String = "kui.clusters"
  private val MinAdminTimeout: FiniteDuration = 1.second
  private val MaxRequestTimeout: FiniteDuration = 5.minutes
  private val MaxApiTimeout: FiniteDuration = 15.minutes
  private val MaxChunkSize: Int = 1000
  private val MaxParallelism: Int = 32

  val keys: List[List[String]] = List(
    List("kui", "clusters", "*", "name"),
    List("kui", "clusters", "*", "id"),
    List("kui", "clusters", "*", "bootstrapServers"),
    List("kui", "clusters", "*", "bootstrapServers", "*"),
    List("kui", "clusters", "*", "readOnly"),
    List("kui", "clusters", "*", "admin", "requestTimeout"),
    List("kui", "clusters", "*", "admin", "apiTimeout"),
    List("kui", "clusters", "*", "admin", "chunkSize"),
    List("kui", "clusters", "*", "admin", "groupChunkSize"),
    List("kui", "clusters", "*", "admin", "parallelism"),
    List("kui", "clusters", "*", "properties", "**"),
    List("kui", "clusters", "*", "schemaRegistry", "url"),
    List("kui", "clusters", "*", "schemaRegistry", "url", "*"),
    List("kui", "clusters", "*", "schemaRegistry", "callTimeout"),
    List("kui", "clusters", "*", "connect", "*", "name"),
    List("kui", "clusters", "*", "connect", "*", "url"),
    List("kui", "clusters", "*", "connect", "*", "url", "*"),
    List("kui", "clusters", "*", "connect", "*", "callTimeout"),
    List("kui", "clusters", "*", "ksql", "url"),
    List("kui", "clusters", "*", "ksql", "url", "*"),
    List("kui", "clusters", "*", "ksql", "callTimeout"),
    List("kui", "clusters", "*", "ksql", "streamTimeout"),
    List("kui", "clusters", "*", "serde", "defaultKey"),
    List("kui", "clusters", "*", "serde", "defaultValue"),
    List("kui", "clusters", "*", "serde", "schemaCacheSize"),
    List("kui", "clusters", "*", "serde", "subjectCacheTtl"),
    List("kui", "clusters", "*", "serde", "patterns", "*", "serde"),
    List("kui", "clusters", "*", "serde", "patterns", "*", "topicKeysPattern"),
    List("kui", "clusters", "*", "serde", "patterns", "*", "topicValuesPattern"),
    List("kui", "clusters", "*", "masking", "*", "kind"),
    List("kui", "clusters", "*", "masking", "*", "fields"),
    List("kui", "clusters", "*", "masking", "*", "fields", "*"),
    List("kui", "clusters", "*", "masking", "*", "fieldsNamePattern"),
    List("kui", "clusters", "*", "masking", "*", "topicKeysPattern"),
    List("kui", "clusters", "*", "masking", "*", "topicValuesPattern"),
    List("kui", "clusters", "*", "masking", "*", "replacement"),
    List("kui", "clusters", "*", "masking", "*", "maskingCharsReplacement"),
    List("kui", "clusters", "*", "masking", "*", "keep", "prefix"),
    List("kui", "clusters", "*", "masking", "*", "keep", "suffix")
  ) ++ UpstreamAuthConfig
    .keysUnder("kui.clusters.*.schemaRegistry.auth")
    .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.clusters.*.connect.*.auth")
      .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.clusters.*.ksql.auth")
      .map(_.split('.').toList)
    ++ ClusterSecurityConfig.keyPatterns("kui.clusters.*.security")

  def decodeClusters[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[List[ClusterConfig]]] =
    layers.validatedIndicesOf(ClustersPrefix, "clusters") match {
      case (indices, shapeProblems) =>
        indices
          .traverse(index => decodeCluster[F](layers, index, policy).map(_.map(index -> _)))
          .map(_.sequence)
          .map { drafts =>
            (
              drafts.andThen(rejectDuplicateIds),
              shapeProblems,
              ConfigReader.denseIndices(ClustersPrefix, "clusters", indices),
              rejectEnvironmentProperties(layers, indices)
            ).mapN((list, _, _, _) => list)
          }
    }

  /** D-4: `properties` is file-only, and an environment variable under it says so rather than being ignored.
    */
  private def rejectEnvironmentProperties(layers: Layers, indices: List[Int]): Problems[Unit] = {
    val offenders = indices.flatMap(index => layers.envNamesUnder(s"$ClustersPrefix.$index.properties"))
    offenders match {
      case Nil => ().validNel
      case names =>
        ConfigProblem(
          s"$ClustersPrefix.<n>.properties",
          s"cannot be set from the environment (${names.mkString(", ")}); a Kafka property name contains " +
            "dots that the KUI_* mapping cannot round-trip, so raw properties are read from a YAML file " +
            "only. A secret inside properties still uses env:NAME, which travels through the environment " +
            "as a value rather than as a key",
          ConfigSourceName.Env
        ).invalidNel
    }
  }

  /** Two clusters that resolve to the same id, named by both of their configured names. */
  private def rejectDuplicateIds(clusters: List[(Int, ClusterConfig)]): Problems[List[ClusterConfig]] =
    clusters
      .groupBy((_, cluster) => cluster.id)
      .toList
      .sortBy((id, _) => id.value)
      .collect {
        case (id, clashing) if clashing.sizeIs > 1 =>
          ConfigProblem(
            s"$ClustersPrefix.${clashing.map((index, _) => index).min}.id",
            s"'${id.value}' is used by more than one cluster " +
              s"(${clashing.map((_, cluster) => s"'${cluster.name}'").mkString(", ")}); " +
              "set kui.clusters.<n>.id explicitly on all but one of them",
            ConfigSourceName.Default
          )
      } match {
      case Nil => clusters.map((_, cluster) => cluster).validNel
      case first :: rest => Validated.Invalid(NonEmptyList(first, rest))
    }

  private def decodeCluster[F[_]: Async](
      layers: Layers,
      index: Int,
      policy: UrlPolicy
  ): F[Problems[ClusterConfig]] = {
    val prefix = s"$ClustersPrefix.$index"
    val name = readPure(
      field(
        s"$prefix.name",
        s"a display name of 1 to ${ClusterConfig.MaxNameLength} characters",
        readClusterName
      ),
      layers
    )
    val nameAndId = resolveClusterNameAndId(layers, prefix, name)
    val servers = readPure(
      field(
        s"$prefix.bootstrapServers",
        "a comma-separated list of host:port entries",
        readBootstrapServers
      ),
      layers
    )
    val readOnly = readPure(field(s"$prefix.readOnly", "true or false", readBoolean, false), layers)
    val admin = decodeAdminTuning(layers, index)
    val serde = decodeClusterSerde(layers, s"$prefix.serde")
    val masking = decodeMasking(layers, s"$prefix.masking")
    for {
      properties <- resolvePropertiesUnder[F](layers, s"$prefix.properties").map(
        _.map(classifyClientProperties)
      )
      security <- ClusterSecurityConfig
        .decode(s"$prefix.security", layers.first, policy)
        .traverse(draft => ClusterSecurityConfig.resolve[F](draft, layers.env, layers.first))
        .map(_.andThen(identity))
      registry <- decodeSchemaRegistry[F](layers, s"$prefix.schemaRegistry", policy)
      connect <- decodeConnectClusters[F](layers, s"$prefix.connect", policy)
      ksql <- decodeKsql[F](layers, s"$prefix.ksql", policy)
    } yield (
      nameAndId,
      servers,
      readOnly,
      security,
      properties,
      admin,
      registry,
      connect,
      ksql,
      serde,
      masking
    ).mapN {
      case (
            (clusterName, id),
            bootstrap,
            readonly,
            sec,
            resolvedProperties,
            tuning,
            schemaRegistry,
            connectClusters,
            ksqldb,
            serdes,
            maskingRules
          ) =>
        ClusterConfig(
          id = id,
          name = clusterName,
          bootstrapServers = bootstrap,
          security = sec,
          properties = resolvedProperties,
          readOnly = readonly,
          admin = tuning,
          serde = serdes,
          schemaRegistry = schemaRegistry,
          connect = connectClusters,
          ksql = ksqldb,
          masking = maskingRules
        )
    }
  }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.schemaRegistry`
  // -------------------------------------------------------------------------------------------

  private def decodeSchemaRegistry[F[_]: Async](
      layers: Layers,
      prefix: String,
      policy: UrlPolicy
  ): F[Problems[Option[SchemaRegistrySettings]]] = {
    val urlKey = s"$prefix.url"
    val presenceKeys = List(urlKey, s"$prefix.callTimeout") ++ UpstreamAuthConfig.keysUnder(s"$prefix.auth")
    if !presenceKeys.exists(layers.first(_).isDefined) then
      Async[F].pure(none[SchemaRegistrySettings].validNel)
    else {
      val urls = readPure(
        field(
          urlKey,
          "one or more http or https URLs this deployment is allowed to call, separated by commas",
          readUpstreamUrls(policy)
        ),
        layers
      )
      val callTimeout = readPure(
        field(
          s"$prefix.callTimeout",
          s"a duration between ${SchemaRegistrySettings.MinCallTimeout} and " +
            s"${SchemaRegistrySettings.MaxCallTimeout}",
          readBoundedDuration(
            SchemaRegistrySettings.MinCallTimeout,
            SchemaRegistrySettings.MaxCallTimeout
          ),
          SchemaRegistrySettings.DefaultCallTimeout
        ),
        layers
      )
      decodeUpstreamAuth[F](
        layers,
        s"$prefix.auth",
        "Schema Registry",
        policy,
        UpstreamAuthConfig.Mechanism.LegacyHttp
      ).map(_.andThen(toRegistryAuth(layers, s"$prefix.auth.type", _))).map { auth =>
        (urls, callTimeout, auth).mapN((addresses, timeout, credentials) =>
          Some(SchemaRegistrySettings(addresses, credentials, timeout))
        )
      }
    }
  }

  private def toRegistryAuth(
      layers: Layers,
      typeKey: String,
      auth: UpstreamAuthConfig
  ): Problems[RegistryAuthConfig] = auth match {
    case UpstreamAuthConfig.Anonymous => RegistryAuthConfig.Anonymous.validNel
    case UpstreamAuthConfig.Basic(username, password) => RegistryAuthConfig.Basic(username, password).validNel
    case UpstreamAuthConfig.OAuth(endpoint, clientId, clientSecret, scope) =>
      RegistryAuthConfig.OAuth(endpoint, clientId, clientSecret, scope).validNel
    case UpstreamAuthConfig.Bearer(_) =>
      ConfigProblem(
        typeKey,
        "is 'bearer', which is not supported for this Schema Registry",
        sourceOf(layers, typeKey)
      ).invalidNel
  }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.connect`
  // -------------------------------------------------------------------------------------------

  private def decodeConnectClusters[F[_]: Async](
      layers: Layers,
      prefix: String,
      policy: UrlPolicy
  ): F[Problems[List[ConnectClusterSettings]]] =
    layers.validatedIndicesOf(prefix, "Connect clusters") match {
      case (indices, shapeProblems) =>
        indices
          .traverse(index => decodeConnectCluster[F](layers, prefix, index, policy))
          .map(_.sequence)
          .map { entries =>
            (
              entries.andThen(rejectDuplicateConnectNames(prefix, _)),
              shapeProblems,
              ConfigReader.denseIndices(prefix, "Connect clusters", indices)
            ).mapN((connect, _, _) => connect)
          }
    }

  private def decodeConnectCluster[F[_]: Async](
      layers: Layers,
      prefix: String,
      index: Int,
      policy: UrlPolicy
  ): F[Problems[ConnectClusterSettings]] = {
    val entry = s"$prefix.$index"
    val name = readPure(
      field(
        s"$entry.name",
        "a name for this Connect cluster, which is what URLs and RBAC rules address it by",
        readConnectName,
        ConnectClusterSettings.defaultName(index)
      ),
      layers
    )
    val urls = readPure(
      field(
        s"$entry.url",
        "one or more http or https URLs this deployment is allowed to call, separated by commas",
        readUpstreamUrls(policy)
      ),
      layers
    )
    val callTimeout = readPure(
      field(
        s"$entry.callTimeout",
        s"a duration between ${ConnectClusterSettings.MinCallTimeout} and " +
          s"${ConnectClusterSettings.MaxCallTimeout}",
        readBoundedDuration(
          ConnectClusterSettings.MinCallTimeout,
          ConnectClusterSettings.MaxCallTimeout
        ),
        ConnectClusterSettings.DefaultCallTimeout
      ),
      layers
    )
    decodeUpstreamAuth[F](
      layers,
      s"$entry.auth",
      "Kafka Connect cluster",
      policy,
      UpstreamAuthConfig.Mechanism.LegacyHttp
    ).map { auth =>
      (name, urls, callTimeout, auth).mapN((connectName, addresses, timeout, credentials) =>
        ConnectClusterSettings(connectName, addresses, credentials, timeout)
      )
    }
  }

  private def rejectDuplicateConnectNames(
      prefix: String,
      entries: List[ConnectClusterSettings]
  ): Problems[List[ConnectClusterSettings]] =
    entries.zipWithIndex
      .groupBy((settings, _) => settings.name)
      .toList
      .sortBy((name, _) => name.value)
      .collect {
        case (name, clashing) if clashing.sizeIs > 1 =>
          ConfigProblem(
            s"$prefix.${clashing.map((_, index) => index).min}.name",
            s"'${name.value}' names more than one Connect cluster " +
              s"(entries ${clashing.map((_, index) => index).sorted.mkString(", ")}); a connector is " +
              "addressed as (Connect cluster, connector), so two clusters with one name make one of them " +
              "unreachable",
            ConfigSourceName.Default
          )
      } match {
      case Nil => entries.validNel
      case first :: rest => Validated.Invalid(NonEmptyList(first, rest))
    }

  private def readConnectName(raw: String): Either[String, ConnectName] =
    ConnectName.from(raw.trim).leftMap(_.message)

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.ksql`
  // -------------------------------------------------------------------------------------------

  private def decodeKsql[F[_]: Async](
      layers: Layers,
      prefix: String,
      policy: UrlPolicy
  ): F[Problems[Option[KsqlSettings]]] = {
    val urlKey = s"$prefix.url"
    val presenceKeys =
      List(urlKey, s"$prefix.callTimeout", s"$prefix.streamTimeout") ++
        UpstreamAuthConfig.keysUnder(s"$prefix.auth")
    if !presenceKeys.exists(layers.first(_).isDefined) then Async[F].pure(none[KsqlSettings].validNel)
    else {
      val urls = readPure(
        field(
          urlKey,
          "one or more http or https URLs this deployment is allowed to call, separated by commas",
          readUpstreamUrls(policy)
        ),
        layers
      )
      val callTimeout = readPure(
        field(
          s"$prefix.callTimeout",
          s"a duration between ${KsqlSettings.MinCallTimeout} and ${KsqlSettings.MaxCallTimeout}",
          readBoundedDuration(KsqlSettings.MinCallTimeout, KsqlSettings.MaxCallTimeout),
          KsqlSettings.DefaultCallTimeout
        ),
        layers
      )
      val streamTimeout = readPure(
        field(
          s"$prefix.streamTimeout",
          s"a duration between ${KsqlSettings.MinStreamTimeout} and ${KsqlSettings.MaxStreamTimeout}",
          readBoundedDuration(KsqlSettings.MinStreamTimeout, KsqlSettings.MaxStreamTimeout),
          KsqlSettings.DefaultStreamTimeout
        ),
        layers
      )
      val timeoutRule = checkKsqlTimeouts(layers, prefix, callTimeout, streamTimeout)
      decodeUpstreamAuth[F](
        layers,
        s"$prefix.auth",
        "ksqlDB cluster",
        policy,
        UpstreamAuthConfig.Mechanism.LegacyHttp
      ).map { auth =>
        (urls, callTimeout, streamTimeout, auth, timeoutRule).mapN(
          (addresses, call, stream, credentials, _) =>
            Some(KsqlSettings(addresses, credentials, call, stream))
        )
      }
    }
  }

  private def checkKsqlTimeouts(
      layers: Layers,
      prefix: String,
      callTimeout: Problems[FiniteDuration],
      streamTimeout: Problems[FiniteDuration]
  ): Problems[Unit] =
    check2(callTimeout, streamTimeout) { (ordinary, push) =>
      if push < ordinary then {
        val origin =
          if layers.first(s"$prefix.callTimeout").isDefined then "" else ", which is the default"
        ConfigProblem(
          s"$prefix.streamTimeout",
          s"expected a duration at least as long as $prefix.callTimeout ($ordinary$origin); got $push. A " +
            "push query is the request that is meant to outlive an ordinary one",
          sourceOf(layers, s"$prefix.streamTimeout")
        ).invalidNel
      } else ().validNel
    }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.serde`
  // -------------------------------------------------------------------------------------------

  private def decodeClusterSerde(
      layers: Layers,
      prefix: String
  ): Problems[ClusterSerdeConfig] = {
    val defaultKey = readOptionalPure(
      field(s"$prefix.defaultKey", "a serde name such as String or SchemaRegistry", readSerdeName),
      layers
    )
    val defaultValue = readOptionalPure(
      field(s"$prefix.defaultValue", "a serde name such as String or SchemaRegistry", readSerdeName),
      layers
    )
    val schemaCacheSize = readPure(
      field(
        s"$prefix.schemaCacheSize",
        s"a whole number between ${ClusterSerdeConfig.MinSchemaCacheSize} and " +
          s"${ClusterSerdeConfig.MaxSchemaCacheSize}",
        readBoundedLong(ClusterSerdeConfig.MinSchemaCacheSize, ClusterSerdeConfig.MaxSchemaCacheSize),
        ClusterSerdeConfig.DefaultSchemaCacheSize
      ),
      layers
    )
    val subjectCacheTtl = readPure(
      field(
        s"$prefix.subjectCacheTtl",
        s"a duration between ${ClusterSerdeConfig.MinSubjectCacheTtl} and " +
          s"${ClusterSerdeConfig.MaxSubjectCacheTtl}",
        readBoundedDuration(
          ClusterSerdeConfig.MinSubjectCacheTtl,
          ClusterSerdeConfig.MaxSubjectCacheTtl
        ),
        ClusterSerdeConfig.DefaultSubjectCacheTtl
      ),
      layers
    )
    val patterns = decodeSerdePatterns(layers, s"$prefix.patterns")
    (defaultKey, defaultValue, schemaCacheSize, subjectCacheTtl, patterns).mapN(
      (key, value, cacheSize, ttl, rules) => ClusterSerdeConfig(key, value, rules, cacheSize, ttl)
    )
  }

  private def decodeSerdePatterns(
      layers: Layers,
      prefix: String
  ): Problems[List[SerdePatternConfig]] =
    layers.validatedIndicesOf(prefix, "serde patterns") match {
      case (indices, shapeProblems) =>
        val entries = indices.map(index => decodeSerdePattern(layers, prefix, index)).sequence
        (entries, shapeProblems, ConfigReader.denseIndices(prefix, "serde patterns", indices))
          .mapN((rules, _, _) => rules)
    }

  private def decodeSerdePattern(
      layers: Layers,
      prefix: String,
      index: Int
  ): Problems[SerdePatternConfig] = {
    val entry = s"$prefix.$index"
    val serde = readPure(
      field(s"$entry.serde", "a serde name such as String or SchemaRegistry", readSerdeName),
      layers
    )
    val keys = readOptionalPure(
      field(s"$entry.topicKeysPattern", "a regular expression matching whole topic names", readPattern),
      layers
    )
    val values = readOptionalPure(
      field(s"$entry.topicValuesPattern", "a regular expression matching whole topic names", readPattern),
      layers
    )
    (serde, keys, values)
      .mapN(SerdePatternConfig.apply)
      .andThen(rule =>
        SerdePatternConfig.validate(index, rule) match {
          case Right(valid) => valid.validNel
          case Left(problem) => ConfigProblem(entry, problem, ConfigSourceName.Default).invalidNel
        }
      )
  }

  private def readSerdeName(raw: String): Either[String, SerdeName] =
    ClusterSerdeConfig.readSerdeName(raw)

  private def readPattern(raw: String): Either[String, Regex] = ClusterSerdeConfig.readPattern(raw)

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.masking`
  // -------------------------------------------------------------------------------------------

  private def decodeMasking(
      layers: Layers,
      prefix: String
  ): Problems[MaskingConfig] =
    layers.validatedIndicesOf(prefix, "masking rules") match {
      case (indices, shapeProblems) =>
        val entries = indices.map(index => decodeMaskingRule(layers, prefix, index)).sequence
        (entries, shapeProblems, ConfigReader.denseIndices(prefix, "masking rules", indices))
          .mapN((rules, _, _) => MaskingConfig(rules))
    }

  private def decodeMaskingRule(
      layers: Layers,
      prefix: String,
      index: Int
  ): Problems[MaskingRule] = {
    val entry = s"$prefix.$index"
    val kind = readPure(
      field(s"$entry.kind", "one of remove, mask or replace", MaskingConfig.readKind),
      layers
    )
    val fields = readOptionalPure(
      field(s"$entry.fields", "a list of field names", MaskingConfig.readFields),
      layers
    )
    val fieldsPattern = readOptionalPure(
      field(
        s"$entry.fieldsNamePattern",
        "a regular expression matching whole field names",
        MaskingConfig.readPattern
      ),
      layers
    )
    val keys = readOptionalPure(
      field(
        s"$entry.topicKeysPattern",
        "a regular expression matching whole topic names",
        MaskingConfig.readPattern
      ),
      layers
    )
    val values = readOptionalPure(
      field(
        s"$entry.topicValuesPattern",
        "a regular expression matching whole topic names",
        MaskingConfig.readPattern
      ),
      layers
    )
    val replacement = readOptionalPure(
      field(s"$entry.replacement", "the literal a matched field becomes", readNonEmpty),
      layers
    )
    val replacementChars = readOptionalPure(
      field(
        s"$entry.maskingCharsReplacement",
        "the characters a mask cycles through, such as *",
        readNonEmpty
      ),
      layers
    )
    val keepPrefix = readOptionalPure(
      field(
        s"$entry.keep.prefix",
        s"a whole number between 0 and ${MaskingConfig.MaxKeep}",
        MaskingConfig.readKeep
      ),
      layers
    )
    val keepSuffix = readOptionalPure(
      field(
        s"$entry.keep.suffix",
        s"a whole number between 0 and ${MaskingConfig.MaxKeep}",
        MaskingConfig.readKeep
      ),
      layers
    )
    (
      kind,
      fields,
      fieldsPattern,
      keys,
      values,
      replacement,
      replacementChars,
      keepPrefix,
      keepSuffix
    ).mapN(MaskingConfig.Draft.apply)
      .andThen(draft =>
        MaskingConfig.validate(draft) match {
          case Right(rule) => rule.validNel
          case Left(problem) => ConfigProblem(entry, problem, ConfigSourceName.Default).invalidNel
        }
      )
  }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.admin`
  // -------------------------------------------------------------------------------------------

  private def decodeAdminTuning(layers: Layers, index: Int): Problems[AdminTuning] = {
    val prefix = s"$ClustersPrefix.$index.admin"
    val defaults = AdminTuning.default
    val requestTimeout = readPure(
      field(
        s"$prefix.requestTimeout",
        s"a duration between $MinAdminTimeout and $MaxRequestTimeout",
        readBoundedDuration(MinAdminTimeout, MaxRequestTimeout),
        defaults.requestTimeout
      ),
      layers
    )
    val apiTimeout = readPure(
      field(
        s"$prefix.apiTimeout",
        s"a duration between $MinAdminTimeout and $MaxApiTimeout",
        readBoundedDuration(MinAdminTimeout, MaxApiTimeout),
        defaults.apiTimeout
      ),
      layers
    )
    val chunkSize = readPure(
      field(
        s"$prefix.chunkSize",
        s"a whole number between 1 and $MaxChunkSize",
        readBoundedInt(1, MaxChunkSize),
        defaults.topicChunkSize
      ),
      layers
    )
    val groupChunkSize = readPure(
      field(
        s"$prefix.groupChunkSize",
        s"a whole number between 1 and $MaxChunkSize",
        readBoundedInt(1, MaxChunkSize),
        defaults.groupChunkSize
      ),
      layers
    )
    val parallelism = readPure(
      field(
        s"$prefix.parallelism",
        s"a whole number between 1 and $MaxParallelism",
        readBoundedInt(1, MaxParallelism),
        defaults.parallelism
      ),
      layers
    )
    val timeoutRule = checkApiTimeout(layers, prefix, requestTimeout, apiTimeout)

    (requestTimeout, apiTimeout, chunkSize, groupChunkSize, parallelism, timeoutRule).mapN {
      (request, api, chunk, groupChunk, concurrency, _) =>
        AdminTuning(
          requestTimeout = request,
          apiTimeout = api,
          topicChunkSize = chunk,
          partitionChunkSize = chunk,
          groupChunkSize = groupChunk,
          parallelism = concurrency,
          metadataRefresh = defaults.metadataRefresh,
          capabilityRefresh = defaults.capabilityRefresh
        )
    }
  }

  private def checkApiTimeout(
      layers: Layers,
      prefix: String,
      requestTimeout: Problems[FiniteDuration],
      apiTimeout: Problems[FiniteDuration]
  ): Problems[Unit] =
    check2(requestTimeout, apiTimeout) { (request, api) =>
      if api >= request then ().validNel
      else {
        val origin =
          if layers.first(s"$prefix.requestTimeout").isDefined then "" else ", which is the default"
        ConfigProblem(
          s"$prefix.apiTimeout",
          s"expected a duration at least as long as $prefix.requestTimeout " +
            s"($request$origin); got $api",
          sourceOf(layers, s"$prefix.apiTimeout")
        ).invalidNel
      }
    }

  private def resolveClusterNameAndId(
      layers: Layers,
      prefix: String,
      name: Problems[String]
  ): Problems[(String, ClusterId)] =
    layers.first(s"$prefix.id") match {
      case Some((source, raw)) =>
        val explicitId: Problems[ClusterId] =
          ClusterId.from(raw.trim) match {
            case Right(id) => id.validNel
            case Left(error) =>
              ConfigProblem(s"$prefix.id", s"expected ${error.message} (found '$raw')", source).invalidNel
          }
        (name, explicitId).tupled
      case None =>
        name.andThen { clusterName =>
          ClusterConfig.slug(clusterName) match {
            case Right(id) => (clusterName, id).validNel
            case Left(problem) =>
              ConfigProblem(s"$prefix.id", problem, ConfigSourceName.Default).invalidNel
          }
        }
    }

  private def readClusterName(raw: String): Either[String, String] = {
    val trimmed = raw.trim
    if trimmed.isEmpty then Left("must not be empty")
    else if trimmed.length > ClusterConfig.MaxNameLength then
      Left(s"is ${trimmed.length} characters long, and the limit is ${ClusterConfig.MaxNameLength}")
    else Right(trimmed)
  }
}
