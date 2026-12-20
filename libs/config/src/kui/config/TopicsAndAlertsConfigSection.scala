package kui.config

import java.nio.charset.StandardCharsets
import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.PageSize
import kui.kernel.search.SearchMode

/** Decodes `kui.topics.*`, `kui.clusterProfiles.*`, `kui.consumers.*`, `kui.streaming.*`, and `kui.alerts.*`.
  */
private[config] object TopicsAndAlertsConfigSection {

  // ---------------------------------------------------------------------------------------------
  // Topics and cluster profile client
  // ---------------------------------------------------------------------------------------------

  def decodeTopics[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[TopicsConfig]] =
    for {
      refreshInterval <- read[F, FiniteDuration](
        field(
          "kui.topics.refreshInterval",
          s"a duration between ${TopicsConfig.MinRefreshInterval} and ${TopicsConfig.MaxRefreshInterval}",
          readBoundedDuration(TopicsConfig.MinRefreshInterval, TopicsConfig.MaxRefreshInterval),
          TopicsConfig.DefaultRefreshInterval
        ),
        layers
      )
      scrapeTimeout <- read[F, FiniteDuration](
        field(
          "kui.topics.scrapeTimeout",
          s"a duration between ${TopicsConfig.MinScrapeTimeout} and ${TopicsConfig.MaxScrapeTimeout}",
          readBoundedDuration(TopicsConfig.MinScrapeTimeout, TopicsConfig.MaxScrapeTimeout),
          TopicsConfig.DefaultScrapeTimeout
        ),
        layers
      )
      internalPrefix <- read[F, String](
        field(
          "kui.topics.internalPrefix",
          s"${TopicsConfig.MinInternalPrefixLength} to ${TopicsConfig.MaxInternalPrefixLength} characters",
          readInternalPrefix,
          TopicsConfig.DefaultInternalPrefix
        ),
        layers
      )
      searchMode <- read[F, SearchMode](
        field("kui.topics.defaultSearchMode", "plain or fts", readSearchMode, SearchMode.Default),
        layers
      )
      defaultPageSize <- read[F, PageSize](
        field(
          "kui.topics.defaultPageSize",
          s"a page size between 1 and ${PageSize.Max.value}",
          readPageSize,
          PageSize.Default
        ),
        layers
      )
      maxPageSize <- read[F, PageSize](
        field(
          "kui.topics.maxPageSize",
          s"a page size between 1 and ${PageSize.Max.value}",
          readPageSize,
          PageSize.Max
        ),
        layers
      )
      profiles <- decodeProfileClient[F](layers, policy)
      rules = checkTopicRules(layers)
    } yield (
      refreshInterval,
      scrapeTimeout,
      internalPrefix,
      searchMode,
      defaultPageSize,
      maxPageSize,
      profiles,
      rules
    ).mapN((interval, timeout, prefix, mode, pageSize, maxSize, profileClient, _) =>
      TopicsConfig(interval, timeout, prefix, mode, pageSize, maxSize, profileClient)
    )

  private def decodeProfileClient[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[Option[ProfileClientConfig]]] = {
    val key = "kui.clusterProfiles.url"
    if layers.first(key).isEmpty then Async[F].pure(none[ProfileClientConfig].validNel)
    else
      for {
        url <- read[F, SafeUrl](
          field(key, "the cluster service's base URL, such as http://kui-cluster:8081", readUrl(policy)),
          layers
        )
        pollInterval <- read[F, FiniteDuration](
          field(
            "kui.clusterProfiles.pollInterval",
            s"a duration between ${ProfileClientConfig.MinPollInterval} and " +
              s"${ProfileClientConfig.MaxPollInterval}",
            readBoundedDuration(ProfileClientConfig.MinPollInterval, ProfileClientConfig.MaxPollInterval),
            ProfileClientConfig.DefaultPollInterval
          ),
          layers
        )
        requestTimeout <- read[F, FiniteDuration](
          field(
            "kui.clusterProfiles.requestTimeout",
            s"a duration between ${ProfileClientConfig.MinRequestTimeout} and " +
              s"${ProfileClientConfig.MaxRequestTimeout}",
            readBoundedDuration(ProfileClientConfig.MinRequestTimeout, ProfileClientConfig.MaxRequestTimeout),
            ProfileClientConfig.DefaultRequestTimeout
          ),
          layers
        )
        reconnectBackoff <- read[F, FiniteDuration](
          field(
            "kui.clusterProfiles.reconnectBackoff",
            s"a duration between ${ProfileClientConfig.MinBackoff} and ${ProfileClientConfig.MaxBackoff}",
            readBoundedDuration(ProfileClientConfig.MinBackoff, ProfileClientConfig.MaxBackoff),
            ProfileClientConfig.DefaultReconnectBackoff
          ),
          layers
        )
        maxReconnectBackoff <- read[F, FiniteDuration](
          field(
            "kui.clusterProfiles.maxReconnectBackoff",
            s"a duration between ${ProfileClientConfig.MinBackoff} and ${ProfileClientConfig.MaxBackoff}",
            readBoundedDuration(ProfileClientConfig.MinBackoff, ProfileClientConfig.MaxBackoff),
            ProfileClientConfig.DefaultMaxReconnectBackoff
          ),
          layers
        )
        startupTimeout <- read[F, FiniteDuration](
          field(
            "kui.clusterProfiles.startupTimeout",
            s"a duration between ${ProfileClientConfig.MinStartupTimeout} and " +
              s"${ProfileClientConfig.MaxStartupTimeout}",
            readBoundedDuration(
              ProfileClientConfig.MinStartupTimeout,
              ProfileClientConfig.MaxStartupTimeout
            ),
            ProfileClientConfig.DefaultStartupTimeout
          ),
          layers
        )
      } yield (url, pollInterval, requestTimeout, reconnectBackoff, maxReconnectBackoff, startupTimeout)
        .mapN(ProfileClientConfig.apply)
        .map(_.some)
  }

  private def checkTopicRules(layers: Layers): Problems[Unit] = {
    val refreshInterval = effectiveDuration(
      layers,
      "kui.topics.refreshInterval",
      TopicsConfig.MinRefreshInterval,
      TopicsConfig.MaxRefreshInterval,
      TopicsConfig.DefaultRefreshInterval
    )
    val scrapeTimeout = effectiveDuration(
      layers,
      "kui.topics.scrapeTimeout",
      TopicsConfig.MinScrapeTimeout,
      TopicsConfig.MaxScrapeTimeout,
      TopicsConfig.DefaultScrapeTimeout
    )

    val budgetRule = (refreshInterval, scrapeTimeout) match {
      case (Some(interval), Some(timeout)) if timeout >= interval =>
        ConfigProblem(
          "kui.topics.scrapeTimeout",
          s"($timeout) must be shorter than kui.topics.refreshInterval ($interval); a scrape that " +
            "outlives its interval overlaps the next one and doubles the load on the cluster",
          sourceOf(layers, "kui.topics.scrapeTimeout")
        ).invalidNel
      case _ => ().validNel
    }

    val defaultPageSize = effectiveValue(layers, "kui.topics.defaultPageSize", readPageSize, PageSize.Default)
    val maxPageSize = effectiveValue(layers, "kui.topics.maxPageSize", readPageSize, PageSize.Max)

    val pageRule = (defaultPageSize, maxPageSize) match {
      case (Some(default), Some(max)) if default.value > max.value =>
        ConfigProblem(
          "kui.topics.defaultPageSize",
          s"(${default.value}) must not exceed kui.topics.maxPageSize (${max.value})",
          sourceOf(layers, "kui.topics.defaultPageSize")
        ).invalidNel
      case _ => ().validNel
    }

    val backoffRule =
      if layers.first("kui.clusterProfiles.url").isEmpty then ().validNel
      else {
        val reconnectBackoff = effectiveDuration(
          layers,
          "kui.clusterProfiles.reconnectBackoff",
          ProfileClientConfig.MinBackoff,
          ProfileClientConfig.MaxBackoff,
          ProfileClientConfig.DefaultReconnectBackoff
        )
        val maxReconnectBackoff = effectiveDuration(
          layers,
          "kui.clusterProfiles.maxReconnectBackoff",
          ProfileClientConfig.MinBackoff,
          ProfileClientConfig.MaxBackoff,
          ProfileClientConfig.DefaultMaxReconnectBackoff
        )
        (reconnectBackoff, maxReconnectBackoff) match {
          case (Some(first), Some(cap)) if cap < first =>
            ConfigProblem(
              "kui.clusterProfiles.maxReconnectBackoff",
              s"($cap) must not be shorter than kui.clusterProfiles.reconnectBackoff ($first); a cap below " +
                "the first delay would make the backoff shrink instead of grow",
              sourceOf(layers, "kui.clusterProfiles.maxReconnectBackoff")
            ).invalidNel
          case _ => ().validNel
        }
      }

    (budgetRule, pageRule, backoffRule).mapN((_, _, _) => ())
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

  def decodeConsumers[F[_]: Async](layers: Layers): F[Problems[ConsumersConfig]] =
    read[F, FiniteDuration](
      field(
        "kui.consumers.refreshInterval",
        s"a duration between ${ConsumersConfig.MinRefreshInterval} and " +
          s"${ConsumersConfig.MaxRefreshInterval}",
        readBoundedDuration(ConsumersConfig.MinRefreshInterval, ConsumersConfig.MaxRefreshInterval),
        ConsumersConfig.DefaultRefreshInterval
      ),
      layers
    ).map(_.map(ConsumersConfig.apply))

  def decodeStreaming[F[_]: Async](layers: Layers): F[Problems[StreamingConfig]] = {
    val key = "kui.streaming.cursorKey"
    layers.first(key) match {
      case None => Async[F].pure(StreamingConfig(None).validNel)
      case Some((source, _)) =>
        read[F, SecretRef](
          Field(
            key,
            "a literal value, env:NAME or file:/path",
            raw => Right(SecretRef.parse(raw)),
            None,
            secret = true
          ),
          layers
        ).flatMap(resolveSecretRef[F](layers, key, _)).map {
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

  def decodeAlerts[F[_]: Async](layers: Layers): F[Problems[AlertsConfig]] =
    for {
      retention <- read[F, FiniteDuration](
        field(
          "kui.alerts.retention",
          s"a duration between ${AlertsConfig.MinRetention} and ${AlertsConfig.MaxRetention}",
          readBoundedDuration(AlertsConfig.MinRetention, AlertsConfig.MaxRetention),
          AlertsConfig.DefaultRetention
        ),
        layers
      )
      evaluationInterval <- read[F, FiniteDuration](
        field(
          "kui.alerts.evaluationInterval",
          s"a duration between ${AlertsConfig.MinEvaluationInterval} and " +
            s"${AlertsConfig.MaxEvaluationInterval}",
          readBoundedDuration(AlertsConfig.MinEvaluationInterval, AlertsConfig.MaxEvaluationInterval),
          AlertsConfig.DefaultEvaluationInterval
        ),
        layers
      )
      thresholds <- decodeAlertThresholds[F](layers)
    } yield (retention, evaluationInterval, thresholds).mapN(AlertsConfig.apply)

  private def decodeAlertThresholds[F[_]: Async](layers: Layers): F[Problems[AlertThresholds]] = {
    val prefix = "kui.alerts.thresholds"
    val counts =
      s"a whole number between ${AlertThresholds.MinPartitionCount} and ${AlertThresholds.MaxPartitionCount}"
    val percent =
      s"a percentage between ${AlertThresholds.MinPercent} and ${AlertThresholds.MaxPercent}"
    for {
      offline <- read[F, Int](
        field(
          s"$prefix.offlinePartitions",
          counts,
          readBoundedInt(AlertThresholds.MinPartitionCount, AlertThresholds.MaxPartitionCount),
          AlertThresholds.DefaultOfflinePartitions
        ),
        layers
      )
      underReplicated <- read[F, Int](
        field(
          s"$prefix.underReplicatedPartitions",
          counts,
          readBoundedInt(AlertThresholds.MinPartitionCount, AlertThresholds.MaxPartitionCount),
          AlertThresholds.DefaultUnderReplicatedPartitions
        ),
        layers
      )
      rebalance <- read[F, FiniteDuration](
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
      diskWarning <- read[F, Int](
        field(
          s"$prefix.diskUsedWarningPercent",
          percent,
          readBoundedInt(AlertThresholds.MinPercent, AlertThresholds.MaxPercent),
          AlertThresholds.DefaultDiskUsedWarningPercent
        ),
        layers
      )
      diskCritical <- read[F, Int](
        field(
          s"$prefix.diskUsedCriticalPercent",
          percent,
          readBoundedInt(AlertThresholds.MinPercent, AlertThresholds.MaxPercent),
          AlertThresholds.DefaultDiskUsedCriticalPercent
        ),
        layers
      )
      rules = checkAlertRules(layers, prefix)
    } yield (offline, underReplicated, rebalance, diskWarning, diskCritical, rules).mapN(
      (offlineCount, underReplicatedCount, stuck, warning, critical, _) =>
        AlertThresholds(offlineCount, underReplicatedCount, stuck, warning, critical)
    )
  }

  private def checkAlertRules(layers: Layers, prefix: String): Problems[Unit] = {
    val readPercent = readBoundedInt(AlertThresholds.MinPercent, AlertThresholds.MaxPercent)
    val warning = effectiveValue(
      layers,
      s"$prefix.diskUsedWarningPercent",
      readPercent,
      AlertThresholds.DefaultDiskUsedWarningPercent
    )
    val critical = effectiveValue(
      layers,
      s"$prefix.diskUsedCriticalPercent",
      readPercent,
      AlertThresholds.DefaultDiskUsedCriticalPercent
    )

    (warning, critical) match {
      case (Some(warn), Some(danger)) if danger <= warn =>
        ConfigProblem(
          s"$prefix.diskUsedCriticalPercent",
          s"($danger%) must be above $prefix.diskUsedWarningPercent ($warn%); a critical threshold at or " +
            "below the warning one means a directory becomes critical without ever having been a warning",
          sourceOf(layers, s"$prefix.diskUsedCriticalPercent")
        ).invalidNel
      case _ => ().validNel
    }
  }
}
