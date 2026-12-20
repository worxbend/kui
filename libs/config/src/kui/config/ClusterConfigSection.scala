package kui.config

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.matching.Regex

import cats.data.{NonEmptyList, Validated}
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, PropertyValue}
import kui.kernel.serde.SerdeName
import kui.kernel.{ClusterId, ConnectName, Secret}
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

  def decodeClusters[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[List[ClusterConfig]]] = {
    val indices = layers.indicesOf(ClustersPrefix)
    indices
      .traverse(index => decodeCluster[F](layers, index, policy).map(_.map(index -> _)))
      .map(_.sequence)
      .map { drafts =>
        (
          drafts.andThen(rejectDuplicateIds),
          denseListIndex(ClustersPrefix, "clusters", indices),
          rejectEnvironmentProperties(layers, indices)
        ).mapN((list, _, _) => list)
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
    for {
      name <- read[F, String](
        field(
          s"$prefix.name",
          s"a display name of 1 to ${ClusterConfig.MaxNameLength} characters",
          readClusterName
        ),
        layers
      )
      servers <- read[F, BootstrapServers](
        field(
          s"$prefix.bootstrapServers",
          "a comma-separated list of host:port entries",
          readBootstrapServers
        ),
        layers
      )
      readOnly <- read[F, Boolean](field(s"$prefix.readOnly", "true or false", readBoolean, false), layers)
      security <- ClusterSecurityConfig
        .decode(s"$prefix.security", layers.first, policy)
        .traverse(draft => ClusterSecurityConfig.resolve[F](draft, layers.env, layers.first))
        .map(_.andThen(identity))
      admin <- decodeAdminTuning[F](layers, index)
      registry <- decodeSchemaRegistry[F](layers, s"$prefix.schemaRegistry", policy)
      connect <- decodeConnectClusters[F](layers, s"$prefix.connect", policy)
      ksql <- decodeKsql[F](layers, s"$prefix.ksql", policy)
      serde <- decodeClusterSerde[F](layers, s"$prefix.serde")
      masking <- decodeMasking[F](layers, s"$prefix.masking")
      properties = ClientProperties.fromMap(
        propertiesUnder(layers, s"$prefix.properties").map { (key, value) =>
          key -> (
            if ClientPropertyOverrides.isSecretKey(key) then PropertyValue.Sensitive(Secret(value))
            else PropertyValue.Plain(value)
          )
        }
      )
    } yield (name, servers, readOnly, security, admin, registry, connect, ksql, serde, masking).tupled
      .andThen {
        (
            clusterName,
            bootstrap,
            readonly,
            sec,
            tuning,
            schemaRegistry,
            connectClusters,
            ksqldb,
            serdes,
            maskingRules
        ) =>
          clusterId(layers, prefix, clusterName).map { id =>
            ClusterConfig(
              id = id,
              name = clusterName,
              bootstrapServers = bootstrap,
              security = sec,
              properties = properties,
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
    if layers.first(urlKey).isEmpty then Async[F].pure(none[SchemaRegistrySettings].validNel)
    else
      for {
        urls <- read[F, NonEmptyList[SafeUrl]](
          field(
            urlKey,
            "one or more http or https URLs this deployment is allowed to call, separated by commas",
            readUpstreamUrls(policy)
          ),
          layers
        )
        callTimeout <- read[F, FiniteDuration](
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
        auth <- decodeLegacyAuth[F](layers, s"$prefix.auth", "Schema Registry", policy)
      } yield (urls, callTimeout, auth).mapN((addresses, timeout, credentials) =>
        Some(SchemaRegistrySettings(addresses, credentials, timeout))
      )
  }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.connect`
  // -------------------------------------------------------------------------------------------

  private def decodeConnectClusters[F[_]: Async](
      layers: Layers,
      prefix: String,
      policy: UrlPolicy
  ): F[Problems[List[ConnectClusterSettings]]] = {
    val indices = layers.indicesOf(prefix)
    indices
      .traverse(index => decodeConnectCluster[F](layers, prefix, index, policy))
      .map(_.sequence)
      .map { entries =>
        (
          entries.andThen(rejectDuplicateConnectNames(prefix, _)),
          denseListIndex(prefix, "Connect clusters", indices)
        ).mapN((connect, _) => connect)
      }
  }

  private def decodeConnectCluster[F[_]: Async](
      layers: Layers,
      prefix: String,
      index: Int,
      policy: UrlPolicy
  ): F[Problems[ConnectClusterSettings]] = {
    val entry = s"$prefix.$index"
    for {
      name <- read[F, ConnectName](
        field(
          s"$entry.name",
          "a name for this Connect cluster, which is what URLs and RBAC rules address it by",
          readConnectName,
          ConnectClusterSettings.defaultName(index)
        ),
        layers
      )
      urls <- read[F, NonEmptyList[SafeUrl]](
        field(
          s"$entry.url",
          "one or more http or https URLs this deployment is allowed to call, separated by commas",
          readUpstreamUrls(policy)
        ),
        layers
      )
      callTimeout <- read[F, FiniteDuration](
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
      auth <- decodeLegacyAuth[F](layers, s"$entry.auth", "Kafka Connect cluster", policy)
        .map(_.map(toUpstreamAuth))
    } yield (name, urls, callTimeout, auth).mapN((connectName, addresses, timeout, credentials) =>
      ConnectClusterSettings(connectName, addresses, credentials, timeout)
    )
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
    if layers.first(urlKey).isEmpty then Async[F].pure(none[KsqlSettings].validNel)
    else
      for {
        urls <- read[F, NonEmptyList[SafeUrl]](
          field(
            urlKey,
            "one or more http or https URLs this deployment is allowed to call, separated by commas",
            readUpstreamUrls(policy)
          ),
          layers
        )
        callTimeout <- read[F, FiniteDuration](
          field(
            s"$prefix.callTimeout",
            s"a duration between ${KsqlSettings.MinCallTimeout} and ${KsqlSettings.MaxCallTimeout}",
            readBoundedDuration(KsqlSettings.MinCallTimeout, KsqlSettings.MaxCallTimeout),
            KsqlSettings.DefaultCallTimeout
          ),
          layers
        )
        streamTimeout <- read[F, FiniteDuration](
          field(
            s"$prefix.streamTimeout",
            s"a duration between ${KsqlSettings.MinStreamTimeout} and ${KsqlSettings.MaxStreamTimeout}",
            readBoundedDuration(KsqlSettings.MinStreamTimeout, KsqlSettings.MaxStreamTimeout),
            KsqlSettings.DefaultStreamTimeout
          ),
          layers
        )
        auth <- decodeLegacyAuth[F](layers, s"$prefix.auth", "ksqlDB cluster", policy)
          .map(_.map(toUpstreamAuth))
      } yield (urls, callTimeout, streamTimeout, auth, checkKsqlTimeouts(layers, prefix)).mapN(
        (addresses, call, stream, credentials, _) => Some(KsqlSettings(addresses, credentials, call, stream))
      )
  }

  private def checkKsqlTimeouts(layers: Layers, prefix: String): Problems[Unit] = {
    val call = effectiveDuration(
      layers,
      s"$prefix.callTimeout",
      KsqlSettings.MinCallTimeout,
      KsqlSettings.MaxCallTimeout,
      KsqlSettings.DefaultCallTimeout
    )
    val stream = effectiveDuration(
      layers,
      s"$prefix.streamTimeout",
      KsqlSettings.MinStreamTimeout,
      KsqlSettings.MaxStreamTimeout,
      KsqlSettings.DefaultStreamTimeout
    )

    (call, stream) match {
      case (Some(ordinary), Some(push)) if push < ordinary =>
        val origin =
          if layers.first(s"$prefix.callTimeout").isDefined then "" else ", which is the default"
        ConfigProblem(
          s"$prefix.streamTimeout",
          s"expected a duration at least as long as $prefix.callTimeout ($ordinary$origin); got $push. A " +
            "push query is the request that is meant to outlive an ordinary one",
          sourceOf(layers, s"$prefix.streamTimeout")
        ).invalidNel
      case _ => ().validNel
    }
  }

  // -------------------------------------------------------------------------------------------
  // `kui.clusters.<n>.serde`
  // -------------------------------------------------------------------------------------------

  private def decodeClusterSerde[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[ClusterSerdeConfig]] =
    for {
      defaultKey <- readOptional[F, SerdeName](
        field(s"$prefix.defaultKey", "a serde name such as String or SchemaRegistry", readSerdeName),
        layers
      )
      defaultValue <- readOptional[F, SerdeName](
        field(s"$prefix.defaultValue", "a serde name such as String or SchemaRegistry", readSerdeName),
        layers
      )
      schemaCacheSize <- read[F, Long](
        field(
          s"$prefix.schemaCacheSize",
          s"a whole number between ${ClusterSerdeConfig.MinSchemaCacheSize} and " +
            s"${ClusterSerdeConfig.MaxSchemaCacheSize}",
          readBoundedLong(ClusterSerdeConfig.MinSchemaCacheSize, ClusterSerdeConfig.MaxSchemaCacheSize),
          ClusterSerdeConfig.DefaultSchemaCacheSize
        ),
        layers
      )
      subjectCacheTtl <- read[F, FiniteDuration](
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
      patterns <- decodeSerdePatterns[F](layers, s"$prefix.patterns")
    } yield (defaultKey, defaultValue, schemaCacheSize, subjectCacheTtl, patterns).mapN(
      (key, value, cacheSize, ttl, rules) => ClusterSerdeConfig(key, value, rules, cacheSize, ttl)
    )

  private def decodeSerdePatterns[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[List[SerdePatternConfig]]] = {
    val indices = layers.indicesOf(prefix)
    indices
      .traverse(index => decodeSerdePattern[F](layers, prefix, index))
      .map(_.sequence)
      .map(entries => (entries, denseListIndex(prefix, "serde patterns", indices)).mapN((rules, _) => rules))
  }

  private def decodeSerdePattern[F[_]: Async](
      layers: Layers,
      prefix: String,
      index: Int
  ): F[Problems[SerdePatternConfig]] = {
    val entry = s"$prefix.$index"
    for {
      serde <- read[F, SerdeName](
        field(s"$entry.serde", "a serde name such as String or SchemaRegistry", readSerdeName),
        layers
      )
      keys <- readOptional[F, Regex](
        field(s"$entry.topicKeysPattern", "a regular expression matching whole topic names", readPattern),
        layers
      )
      values <- readOptional[F, Regex](
        field(s"$entry.topicValuesPattern", "a regular expression matching whole topic names", readPattern),
        layers
      )
    } yield (serde, keys, values)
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

  private def decodeMasking[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[MaskingConfig]] = {
    val indices = layers.indicesOf(prefix)
    indices
      .traverse(index => decodeMaskingRule[F](layers, prefix, index))
      .map(_.sequence)
      .map(entries =>
        (entries, denseListIndex(prefix, "masking rules", indices)).mapN((rules, _) => MaskingConfig(rules))
      )
  }

  private def decodeMaskingRule[F[_]: Async](
      layers: Layers,
      prefix: String,
      index: Int
  ): F[Problems[MaskingRule]] = {
    val entry = s"$prefix.$index"
    for {
      kind <- read[F, MaskingConfig.Kind](
        field(s"$entry.kind", "one of remove, mask or replace", MaskingConfig.readKind),
        layers
      )
      fields <- readOptional[F, NonEmptyList[String]](
        field(s"$entry.fields", "a list of field names", MaskingConfig.readFields),
        layers
      )
      fieldsPattern <- readOptional[F, Regex](
        field(
          s"$entry.fieldsNamePattern",
          "a regular expression matching whole field names",
          MaskingConfig.readPattern
        ),
        layers
      )
      keys <- readOptional[F, Regex](
        field(
          s"$entry.topicKeysPattern",
          "a regular expression matching whole topic names",
          MaskingConfig.readPattern
        ),
        layers
      )
      values <- readOptional[F, Regex](
        field(
          s"$entry.topicValuesPattern",
          "a regular expression matching whole topic names",
          MaskingConfig.readPattern
        ),
        layers
      )
      replacement <- readOptional[F, String](
        field(s"$entry.replacement", "the literal a matched field becomes", readNonEmpty),
        layers
      )
      replacementChars <- readOptional[F, String](
        field(
          s"$entry.maskingCharsReplacement",
          "the characters a mask cycles through, such as *",
          readNonEmpty
        ),
        layers
      )
      keepPrefix <- readOptional[F, Int](
        field(
          s"$entry.keep.prefix",
          s"a whole number between 0 and ${MaskingConfig.MaxKeep}",
          MaskingConfig.readKeep
        ),
        layers
      )
      keepSuffix <- readOptional[F, Int](
        field(
          s"$entry.keep.suffix",
          s"a whole number between 0 and ${MaskingConfig.MaxKeep}",
          MaskingConfig.readKeep
        ),
        layers
      )
    } yield (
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

  private def decodeAdminTuning[F[_]: Async](layers: Layers, index: Int): F[Problems[AdminTuning]] = {
    val prefix = s"$ClustersPrefix.$index.admin"
    val defaults = AdminTuning.default
    for {
      requestTimeout <- read[F, FiniteDuration](
        field(
          s"$prefix.requestTimeout",
          s"a duration between $MinAdminTimeout and $MaxRequestTimeout",
          readBoundedDuration(MinAdminTimeout, MaxRequestTimeout),
          defaults.requestTimeout
        ),
        layers
      )
      apiTimeout <- read[F, FiniteDuration](
        field(
          s"$prefix.apiTimeout",
          s"a duration between $MinAdminTimeout and $MaxApiTimeout",
          readBoundedDuration(MinAdminTimeout, MaxApiTimeout),
          defaults.apiTimeout
        ),
        layers
      )
      chunkSize <- read[F, Int](
        field(
          s"$prefix.chunkSize",
          s"a whole number between 1 and $MaxChunkSize",
          readBoundedInt(1, MaxChunkSize),
          defaults.topicChunkSize
        ),
        layers
      )
      groupChunkSize <- read[F, Int](
        field(
          s"$prefix.groupChunkSize",
          s"a whole number between 1 and $MaxChunkSize",
          readBoundedInt(1, MaxChunkSize),
          defaults.groupChunkSize
        ),
        layers
      )
      parallelism <- read[F, Int](
        field(
          s"$prefix.parallelism",
          s"a whole number between 1 and $MaxParallelism",
          readBoundedInt(1, MaxParallelism),
          defaults.parallelism
        ),
        layers
      )
    } yield (requestTimeout, apiTimeout, chunkSize, groupChunkSize, parallelism).tupled.andThen {
      (request, api, chunk, groupChunk, concurrency) =>
        checkApiTimeout(layers, prefix, request, api).map { _ =>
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
  }

  private def checkApiTimeout(
      layers: Layers,
      prefix: String,
      requestTimeout: FiniteDuration,
      apiTimeout: FiniteDuration
  ): Problems[Unit] =
    if apiTimeout >= requestTimeout then ().validNel
    else {
      val origin = if layers.first(s"$prefix.requestTimeout").isDefined then "" else ", which is the default"
      ConfigProblem(
        s"$prefix.apiTimeout",
        s"expected a duration at least as long as $prefix.requestTimeout " +
          s"($requestTimeout$origin); got $apiTimeout",
        sourceOf(layers, s"$prefix.apiTimeout")
      ).invalidNel
    }

  private def clusterId(layers: Layers, prefix: String, name: String): Problems[ClusterId] =
    layers.first(s"$prefix.id") match {
      case Some((source, raw)) =>
        ClusterId.from(raw.trim) match {
          case Right(id) => id.validNel
          case Left(error) =>
            ConfigProblem(s"$prefix.id", s"expected ${error.message} (found '$raw')", source).invalidNel
        }
      case None =>
        ClusterConfig.slug(name) match {
          case Right(id) => id.validNel
          case Left(problem) => ConfigProblem(s"$prefix.id", problem, ConfigSourceName.Default).invalidNel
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
