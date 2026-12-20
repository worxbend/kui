package kui.config

import cats.data.{NonEmptyList, Validated, ValidatedNel}
import cats.syntax.all.*
import io.circe.Json

/** Refuses any YAML key that maps to nothing in KUI's configuration schema.
  *
  * Silently ignoring `kui.server.prot: 8080` is the failure mode this exists to prevent: the process starts,
  * listens on the default port, and the operator spends an evening wondering why their setting did nothing.
  */
private[config] object UnknownKeysCheck {

  /** Path patterns that a key may match. `*` matches any single segment; `**` allows anything below it, which
    * is how free Kafka client property maps are accepted without listing every Kafka property name.
    */
  private val Known: List[List[String]] = List(
    List("kui", "server", "host"),
    List("kui", "server", "port"),
    List("kui", "server", "basePath"),
    List("kui", "server", "devInsecureCookies"),
    List("kui", "gateway", "services", "*", "url"),
    List("kui", "gateway", "services", "*", "timeout"),
    List("kui", "gateway", "services", "*", "maxConcurrent"),
    List("kui", "gateway", "readinessIntervalMs"),
    List("kui", "gateway", "principalKeys", "*", "kid"),
    List("kui", "gateway", "principalKeys", "*", "key"),
    List("kui", "gateway", "principalKeys", "*", "notBefore"),
    List("kui", "gateway", "cors", "enabled"),
    List("kui", "gateway", "cors", "origins"),
    List("kui", "gateway", "cors", "origins", "*"),
    List("kui", "telemetry", "otlpEndpoint"),
    List("kui", "telemetry", "prometheusPort"),
    List("kui", "telemetry", "logFormat"),
    List("kui", "telemetry", "hashUserIds"),
    List("kui", "store", "topicPrefix"),
    List("kui", "store", "replicationFactor"),
    List("kui", "store", "minInSyncReplicas"),
    List("kui", "store", "maxFileBytes"),
    List("kui", "store", "replayTimeout"),
    List("kui", "store", "writeTimeout"),
    List("kui", "store", "dir"),
    List("kui", "store", "encryptionKey"),
    List("kui", "store", "encryptionKeys"),
    List("kui", "store", "encryptionKeyId"),
    List("kui", "store", "kafka", "bootstrapServers"),
    List("kui", "store", "kafka", "bootstrapServers", "*"),
    List("kui", "store", "kafka", "properties", "**"),
    List("kui", "topics", "refreshInterval"),
    List("kui", "topics", "scrapeTimeout"),
    List("kui", "topics", "internalPrefix"),
    List("kui", "topics", "defaultSearchMode"),
    List("kui", "topics", "defaultPageSize"),
    List("kui", "topics", "maxPageSize"),
    List("kui", "consumers", "refreshInterval"),
    List("kui", "streaming", "cursorKey"),
    List("kui", "metrics", "scrapeInterval"),
    List("kui", "metrics", "retention"),
    List("kui", "metrics", "maxSamplesPerSeries"),
    List("kui", "metrics", "sources", "*", "url"),
    List("kui", "metrics", "sources", "*", "kind"),
    List("kui", "metrics", "sources", "*", "callTimeout"),
    List("kui", "metrics", "sources", "*", "queryTimeout"),
    List("kui", "metrics", "sources", "*", "maxConcurrentQueries"),
    List("kui", "metrics", "sources", "*", "maxSeriesPerQuery"),
    List("kui", "metrics", "sources", "*", "maxPointsPerSeries"),
    List("kui", "metrics", "sources", "*", "maxResponseBytes"),
    List("kui", "metrics", "sources", "*", "maxCacheBytes"),
    List("kui", "metrics", "sources", "*", "cacheTtl"),
    List("kui", "metrics", "sources", "*", "staleTtl"),
    List("kui", "alerts", "retention"),
    List("kui", "alerts", "evaluationInterval"),
    List("kui", "alerts", "thresholds", "offlinePartitions"),
    List("kui", "alerts", "thresholds", "underReplicatedPartitions"),
    List("kui", "alerts", "thresholds", "rebalanceDuration"),
    List("kui", "alerts", "thresholds", "diskUsedWarningPercent"),
    List("kui", "alerts", "thresholds", "diskUsedCriticalPercent"),
    List("kui", "clusterProfiles", "url"),
    List("kui", "clusterProfiles", "pollInterval"),
    List("kui", "clusterProfiles", "requestTimeout"),
    List("kui", "clusterProfiles", "reconnectBackoff"),
    List("kui", "clusterProfiles", "maxReconnectBackoff"),
    List("kui", "clusterProfiles", "startupTimeout"),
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
  ) ++ HttpTlsConfig
    .keysUnder("kui.metrics.sources.*.tls")
    .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.metrics.sources.*.auth")
      .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.clusters.*.schemaRegistry.auth")
      .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.clusters.*.connect.*.auth")
      .map(_.split('.').toList)
    ++ UpstreamAuthConfig
      .keysUnder("kui.clusters.*.ksql.auth")
      .map(_.split('.').toList)
    ++ AuthConfigSection.keys
    ++ RbacConfigSection.keys
    ++ securityKeyPatterns("kui.store.kafka.security")
    ++ securityKeyPatterns("kui.clusters.*.security")

  private def securityKeyPatterns(prefix: String): List[List[String]] =
    ClusterSecurityConfig
      .keysUnder(prefix)
      .flatMap { key =>
        val path = key.split('.').toList
        List(path, path :+ "*")
      }

  def check(documents: List[ConfigLayers.Document]): ValidatedNel[ConfigProblem, Unit] =
    documents.flatMap(unknownIn) match {
      case Nil => ().validNel
      case first :: rest => Validated.Invalid(NonEmptyList(first, rest))
    }

  private def unknownIn(document: ConfigLayers.Document): List[ConfigProblem] =
    leaves(document.json, Nil)
      .filterNot(isKnown)
      .map(leaf =>
        ConfigProblem(
          leaf.path.mkString("."),
          "is not a KUI configuration key",
          ConfigSourceName.File(document.path)
        )
      )

  /** A leaf of the document: the path it sits at, and whether what sits there is an empty container. */
  final private case class Leaf(path: List[String], isEmptyContainer: Boolean)

  private def isKnown(leaf: Leaf): Boolean =
    if leaf.isEmptyContainer then
      Known.exists(pattern => matches(pattern, leaf.path) || isPrefixOf(pattern, leaf.path))
    else Known.exists(matches(_, leaf.path))

  /** Every path from the document root down to a scalar or to an empty container. */
  private def leaves(json: Json, path: List[String]): List[Leaf] =
    json.asObject match {
      case Some(obj) if obj.nonEmpty =>
        obj.toList.flatMap { case (name, child) => leaves(child, path :+ name) }
      case _ =>
        json.asArray match {
          case Some(items) if items.nonEmpty =>
            items.toList.zipWithIndex.flatMap { case (child, index) =>
              leaves(child, path :+ index.toString)
            }
          case _ =>
            val isContainer = json.isObject || json.isArray
            List(Leaf(path, isContainer))
        }
    }

  private def isPrefixOf(pattern: List[String], path: List[String]): Boolean =
    (pattern, path) match {
      case ("**" :: _, _) => true
      case (Nil, _) => false
      case (_, Nil) => true
      case (patternHead :: patternTail, pathHead :: pathTail) =>
        (patternHead == "*" || patternHead == pathHead) && isPrefixOf(patternTail, pathTail)
    }

  private def matches(pattern: List[String], path: List[String]): Boolean =
    (pattern, path) match {
      case ("**" :: _, _) => true
      case (Nil, Nil) => true
      case (Nil, _) | (_, Nil) => false
      case (patternHead :: patternTail, pathHead :: pathTail) =>
        val segmentMatches = patternHead == "*" || patternHead == pathHead
        segmentMatches && matches(patternTail, pathTail)
    }
}
