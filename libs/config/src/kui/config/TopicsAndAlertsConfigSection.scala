package kui.config

import java.nio.charset.StandardCharsets
import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.PageSize
import kui.kernel.search.SearchMode

/** Decodes `kui.topics.*`, `kui.consumers.*`, `kui.streaming.*`, and `kui.alerts.*`. */
private[config] object TopicsAndAlertsConfigSection {

  val keys: List[List[String]] = List(
    List("kui", "topics", "refreshInterval"),
    List("kui", "topics", "scrapeTimeout"),
    List("kui", "topics", "internalPrefix"),
    List("kui", "topics", "defaultSearchMode"),
    List("kui", "topics", "defaultPageSize"),
    List("kui", "topics", "maxPageSize"),
    List("kui", "consumers", "refreshInterval"),
    List("kui", "streaming", "cursorKey"),
    List("kui", "alerts", "retention"),
    List("kui", "alerts", "evaluationInterval"),
    List("kui", "alerts", "thresholds", "offlinePartitions"),
    List("kui", "alerts", "thresholds", "underReplicatedPartitions"),
    List("kui", "alerts", "thresholds", "rebalanceDuration"),
    List("kui", "alerts", "thresholds", "diskUsedWarningPercent"),
    List("kui", "alerts", "thresholds", "diskUsedCriticalPercent")
  )

  // ---------------------------------------------------------------------------------------------
  // Topics
  // ---------------------------------------------------------------------------------------------

  def decodeTopics(
      layers: Layers,
      clusterProfiles: Problems[Option[ProfileClientConfig]]
  ): Problems[TopicsConfig] = {
    val refreshInterval = readPure(
      field(
        "kui.topics.refreshInterval",
        s"a duration between ${TopicsConfig.MinRefreshInterval} and ${TopicsConfig.MaxRefreshInterval}",
        readBoundedDuration(TopicsConfig.MinRefreshInterval, TopicsConfig.MaxRefreshInterval),
        TopicsConfig.DefaultRefreshInterval
      ),
      layers
    )
    val scrapeTimeout = readPure(
      field(
        "kui.topics.scrapeTimeout",
        s"a duration between ${TopicsConfig.MinScrapeTimeout} and ${TopicsConfig.MaxScrapeTimeout}",
        readBoundedDuration(TopicsConfig.MinScrapeTimeout, TopicsConfig.MaxScrapeTimeout),
        TopicsConfig.DefaultScrapeTimeout
      ),
      layers
    )
    val internalPrefix = readPure(
      field(
        "kui.topics.internalPrefix",
        s"${TopicsConfig.MinInternalPrefixLength} to ${TopicsConfig.MaxInternalPrefixLength} characters",
        readInternalPrefix,
        TopicsConfig.DefaultInternalPrefix
      ),
      layers
    )
    val searchMode = readPure(
      field("kui.topics.defaultSearchMode", "plain or fts", readSearchMode, SearchMode.Default),
      layers
    )
    val defaultPageSize = readPure(
      field(
        "kui.topics.defaultPageSize",
        s"a page size between 1 and ${PageSize.Max.value}",
        readPageSize,
        PageSize.Default
      ),
      layers
    )
    val maxPageSize = readPure(
      field(
        "kui.topics.maxPageSize",
        s"a page size between 1 and ${PageSize.Max.value}",
        readPageSize,
        PageSize.Max
      ),
      layers
    )

    val budgetRule = check2(refreshInterval, scrapeTimeout) {
      (interval: FiniteDuration, timeout: FiniteDuration) =>
        if timeout >= interval then
          ConfigProblem(
            "kui.topics.scrapeTimeout",
            s"($timeout) must be shorter than kui.topics.refreshInterval ($interval); a scrape that " +
              "outlives its interval overlaps the next one and doubles the load on the cluster",
            sourceOf(layers, "kui.topics.scrapeTimeout")
          ).invalidNel
        else ().validNel
    }

    val pageRule = check2(defaultPageSize, maxPageSize) { (default: PageSize, max: PageSize) =>
      if default.value > max.value then
        ConfigProblem(
          "kui.topics.defaultPageSize",
          s"(${default.value}) must not exceed kui.topics.maxPageSize (${max.value})",
          sourceOf(layers, "kui.topics.defaultPageSize")
        ).invalidNel
      else ().validNel
    }

    (
      refreshInterval,
      scrapeTimeout,
      internalPrefix,
      searchMode,
      defaultPageSize,
      maxPageSize,
      clusterProfiles,
      budgetRule,
      pageRule
    ).mapN((interval, timeout, prefix, mode, pageSize, maxSize, profileClient, _, _) =>
      TopicsConfig(interval, timeout, prefix, mode, pageSize, maxSize, profileClient)
    )
  }

  private def readInternalPrefix(raw: String): Either[String, String] = {
    val trimmed = raw.trim
    if trimmed.isEmpty then
      Left("must not be empty; an empty prefix would make every topic on the cluster internal")
    else if trimmed.length > TopicsConfig.MaxInternalPrefixLength then
      Left(s"is ${trimmed.length} characters long, and the limit is ${TopicsConfig.MaxInternalPrefixLength}")
    else Right(trimmed)
  }

  private def readSearchMode(raw: String): Either[String, SearchMode] =
    SearchMode.fromWire(raw.trim.toLowerCase(Locale.ROOT)).toRight(s"'$raw' is neither plain nor fts")

  private def readPageSize(raw: String): Either[String, PageSize] =
    raw.toIntOption
      .toRight(s"'$raw' is not a whole number")
      .flatMap(PageSize.from(_).leftMap(_.message))

  // ---------------------------------------------------------------------------------------------
  // Consumers and streaming
  // ---------------------------------------------------------------------------------------------

  def decodeConsumers(layers: Layers): Problems[ConsumersConfig] =
    readPure(
      field(
        "kui.consumers.refreshInterval",
        s"a duration between ${ConsumersConfig.MinRefreshInterval} and " +
          s"${ConsumersConfig.MaxRefreshInterval}",
        readBoundedDuration(ConsumersConfig.MinRefreshInterval, ConsumersConfig.MaxRefreshInterval),
        ConsumersConfig.DefaultRefreshInterval
      ),
      layers
    ).map(ConsumersConfig.apply)

  def decodeStreaming[F[_]: Async](layers: Layers): F[Problems[StreamingConfig]] = {
    val key = "kui.streaming.cursorKey"
    layers.first(key) match {
      case None => Async[F].pure(StreamingConfig(None).validNel)
      case Some((source, _)) =>
        val ref = readPure(
          Field(
            key,
            "a literal value, env:NAME or file:/path",
            raw => Right(SecretRef.parse(raw)),
            None,
            secret = true
          ),
          layers
        )
        resolveSecretRef[F](layers, key, ref).map {
          _.andThen { secret =>
            val bytes = secret.value.getBytes(StandardCharsets.UTF_8).length
            if bytes >= StreamingConfig.MinCursorKeyBytes then StreamingConfig(Some(secret)).validNel
            else
              ConfigProblem(
                key,
                s"resolves to $bytes bytes, and HMAC-SHA256 needs at least " +
                  s"${StreamingConfig.MinCursorKeyBytes}; generate one with: openssl rand -base64 48",
                source
              ).invalidNel
          }
        }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Alerts
  // ---------------------------------------------------------------------------------------------

  def decodeAlerts(layers: Layers): Problems[AlertsConfig] = {
    val retention = readPure(
      field(
        "kui.alerts.retention",
        s"a duration between ${AlertsConfig.MinRetention} and ${AlertsConfig.MaxRetention}",
        readBoundedDuration(AlertsConfig.MinRetention, AlertsConfig.MaxRetention),
        AlertsConfig.DefaultRetention
      ),
      layers
    )
    val evaluationInterval = readPure(
      field(
        "kui.alerts.evaluationInterval",
        s"a duration between ${AlertsConfig.MinEvaluationInterval} and " +
          s"${AlertsConfig.MaxEvaluationInterval}",
        readBoundedDuration(AlertsConfig.MinEvaluationInterval, AlertsConfig.MaxEvaluationInterval),
        AlertsConfig.DefaultEvaluationInterval
      ),
      layers
    )
    val thresholds = decodeAlertThresholds(layers)
    (retention, evaluationInterval, thresholds).mapN(AlertsConfig.apply)
  }

  private def decodeAlertThresholds(layers: Layers): Problems[AlertThresholds] = {
    val prefix = "kui.alerts.thresholds"
    val counts =
      s"a whole number between ${AlertThresholds.MinPartitionCount} and ${AlertThresholds.MaxPartitionCount}"
    val percent =
      s"a percentage between ${AlertThresholds.MinPercent} and ${AlertThresholds.MaxPercent}"

    val offline = readPure(
      field(
        s"$prefix.offlinePartitions",
        counts,
        readBoundedInt(AlertThresholds.MinPartitionCount, AlertThresholds.MaxPartitionCount),
        AlertThresholds.DefaultOfflinePartitions
      ),
      layers
    )
    val underReplicated = readPure(
      field(
        s"$prefix.underReplicatedPartitions",
        counts,
        readBoundedInt(AlertThresholds.MinPartitionCount, AlertThresholds.MaxPartitionCount),
        AlertThresholds.DefaultUnderReplicatedPartitions
      ),
      layers
    )
    val rebalance = readPure(
      field(
        s"$prefix.rebalanceDuration",
        s"a duration between ${AlertThresholds.MinRebalanceDuration} and " +
          s"${AlertThresholds.MaxRebalanceDuration}",
        readBoundedDuration(
          AlertThresholds.MinRebalanceDuration,
          AlertThresholds.MaxRebalanceDuration
        ),
        AlertThresholds.DefaultRebalanceDuration
      ),
      layers
    )
    val diskWarning = readPure(
      field(
        s"$prefix.diskUsedWarningPercent",
        percent,
        readBoundedInt(AlertThresholds.MinPercent, AlertThresholds.MaxPercent),
        AlertThresholds.DefaultDiskUsedWarningPercent
      ),
      layers
    )
    val diskCritical = readPure(
      field(
        s"$prefix.diskUsedCriticalPercent",
        percent,
        readBoundedInt(AlertThresholds.MinPercent, AlertThresholds.MaxPercent),
        AlertThresholds.DefaultDiskUsedCriticalPercent
      ),
      layers
    )
    val diskRule = check2(diskWarning, diskCritical) { (warn: Int, danger: Int) =>
      if danger <= warn then
        ConfigProblem(
          s"$prefix.diskUsedCriticalPercent",
          s"($danger%) must be above $prefix.diskUsedWarningPercent ($warn%); a critical threshold at or " +
            "below the warning one means a directory becomes critical without ever having been a warning",
          sourceOf(layers, s"$prefix.diskUsedCriticalPercent")
        ).invalidNel
      else ().validNel
    }

    (offline, underReplicated, rebalance, diskWarning, diskCritical, diskRule).mapN(
      (offlineCount, underReplicatedCount, stuck, warning, critical, _) =>
        AlertThresholds(offlineCount, underReplicatedCount, stuck, warning, critical)
    )
  }
}
