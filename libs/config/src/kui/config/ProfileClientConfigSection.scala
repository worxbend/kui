package kui.config

import scala.concurrent.duration.FiniteDuration

import cats.syntax.all.*

import kui.config.ConfigLayers.*

/** Decodes the top-level shared `kui.clusterProfiles.*` configuration block (ADR-046).
  *
  * Owned independently of `kui.topics.*` because multiple standalone services (`topics`, `consumers`,
  * `metrics`, `alerts`) read the cluster-service profile feed. `KuiConfig.clusterProfiles` and
  * `TopicsConfig.clusterProfiles` both expose the decoded value for source and binary compatibility.
  */
private[config] object ProfileClientConfigSection {

  val keys: List[List[String]] = List(
    List("kui", "clusterProfiles", "url"),
    List("kui", "clusterProfiles", "pollInterval"),
    List("kui", "clusterProfiles", "requestTimeout"),
    List("kui", "clusterProfiles", "reconnectBackoff"),
    List("kui", "clusterProfiles", "maxReconnectBackoff"),
    List("kui", "clusterProfiles", "startupTimeout")
  )

  def decode(layers: Layers, policy: UrlPolicy): Problems[Option[ProfileClientConfig]] = {
    val key = "kui.clusterProfiles.url"
    if layers.first(key).isEmpty then none[ProfileClientConfig].validNel
    else {
      val url = readPure(
        field(key, "the cluster service's base URL, such as http://kui-cluster:8081", readBaseUrl(policy)),
        layers
      )
      val pollInterval = readPure(
        field(
          "kui.clusterProfiles.pollInterval",
          s"a duration between ${ProfileClientConfig.MinPollInterval} and " +
            s"${ProfileClientConfig.MaxPollInterval}",
          readBoundedDuration(ProfileClientConfig.MinPollInterval, ProfileClientConfig.MaxPollInterval),
          ProfileClientConfig.DefaultPollInterval
        ),
        layers
      )
      val requestTimeout = readPure(
        field(
          "kui.clusterProfiles.requestTimeout",
          s"a duration between ${ProfileClientConfig.MinRequestTimeout} and " +
            s"${ProfileClientConfig.MaxRequestTimeout}",
          readBoundedDuration(ProfileClientConfig.MinRequestTimeout, ProfileClientConfig.MaxRequestTimeout),
          ProfileClientConfig.DefaultRequestTimeout
        ),
        layers
      )
      val reconnectBackoff = readPure(
        field(
          "kui.clusterProfiles.reconnectBackoff",
          s"a duration between ${ProfileClientConfig.MinBackoff} and ${ProfileClientConfig.MaxBackoff}",
          readBoundedDuration(ProfileClientConfig.MinBackoff, ProfileClientConfig.MaxBackoff),
          ProfileClientConfig.DefaultReconnectBackoff
        ),
        layers
      )
      val maxReconnectBackoff = readPure(
        field(
          "kui.clusterProfiles.maxReconnectBackoff",
          s"a duration between ${ProfileClientConfig.MinBackoff} and ${ProfileClientConfig.MaxBackoff}",
          readBoundedDuration(ProfileClientConfig.MinBackoff, ProfileClientConfig.MaxBackoff),
          ProfileClientConfig.DefaultMaxReconnectBackoff
        ),
        layers
      )
      val startupTimeout = readPure(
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
      val backoffRule = check2(reconnectBackoff, maxReconnectBackoff) {
        (first: FiniteDuration, cap: FiniteDuration) =>
          if cap < first then
            ConfigProblem(
              "kui.clusterProfiles.maxReconnectBackoff",
              s"($cap) must not be shorter than kui.clusterProfiles.reconnectBackoff ($first); a cap below " +
                "the first delay would make the backoff shrink instead of grow",
              sourceOf(layers, "kui.clusterProfiles.maxReconnectBackoff")
            ).invalidNel
          else ().validNel
      }

      (
        url,
        pollInterval,
        requestTimeout,
        reconnectBackoff,
        maxReconnectBackoff,
        startupTimeout,
        backoffRule
      ).mapN((u, poll, req, backoff, maxBackoff, startup, _) =>
        Some(ProfileClientConfig(u, poll, req, backoff, maxBackoff, startup))
      )
    }
  }
}
