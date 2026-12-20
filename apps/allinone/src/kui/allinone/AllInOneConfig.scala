package kui.allinone

import kui.cluster.app.ClusterServiceConfig
import kui.config.{
  AlertsConfig,
  AuthConfig,
  ClusterConfig,
  ConsumersConfig,
  GatewayConfig,
  KuiConfig,
  MetricsConfig,
  ServerConfig,
  StoreConfig,
  StreamingConfig,
  TelemetryConfig,
  TopicsConfig,
  UrlPolicy
}
import kui.gateway.app.GatewayServiceConfig
import kui.security.rbac.{ClusterFlags, RbacPolicy}

/** Everything the all-in-one process reads out of the configuration, and nothing else.
  *
  * `libs/config` loads one `KuiConfig` for every KUI process, because the precedence chain — defaults, then
  * files, then environment, then flags — is a product decision that must not be implemented eleven times.
  * This is the all-in-one deployment's slice of the result.
  *
  * It is the gateway's three sections, because in this shape the gateway is the only thing that listens and
  * the only thing that is configured. Two of the keys inside them describe a topology this process does not
  * have, and both are ignored rather than obeyed:
  *
  *   - `kui.gateway.services` names the addresses of separate service containers. There are none here; the
  *     services are objects in this JVM, reached through [[InProcessServiceClient]].
  *   - `kui.gateway.principalKeys` are the shared signing keys of a distributed deployment. Nothing is signed
  *     here, because nothing leaves the process — ADR-005 requires `PrincipalCodec.inProcess` in this shape.
  *
  * Ignoring them silently would be the wrong move: the shipped `deployment/compose/kui.yaml` sets both, and
  * an operator who points the all-in-one image at it deserves to be told that half the file did nothing.
  * [[AllInOneWiring.warnAboutIgnoredKeys]] is where that is said out loud.
  *
  * @param server
  *   the interface, the port and the base path the one listener serves under
  * @param gateway
  *   the gateway's own settings: the readiness poll interval, the CORS posture, the cookie policy — and the
  *   two ignored keys above
  * @param telemetry
  *   the exporters and the log format, for the single otel4s provider this process starts
  * @param clusters
  *   the Kafka clusters this deployment was told about. The all-in-one runs the cluster service in this same
  *   JVM, so a `kui.clusters[]` entry has to be carried here or the service starts with an empty registry —
  *   which is what the quickstart hit: a configuration file naming one broker, and a dashboard showing none
  * @param store
  *   where KUI keeps its own state. Carried for the same reason as `clusters`: it is the cluster service's
  *   configuration, and in this shape there is no separate process to read it
  * @param consumers
  *   the consumer service's dials. Carried for the same reason as `topics`: the service runs in this JVM
  * @param streaming
  *   the key browse cursors and reset plan tokens are signed with. One process signs both, and both are
  *   handed to a browser and taken back, so it is carried here rather than left to each service to invent
  * @param auth
  *   how people sign in to KUI itself. Carried for the same reason as `clusters`: the identity service runs
  *   in this JVM, and in this shape there is no separate process to read it
  * @param rbac
  *   the deployment's roles, read by the identity service when it resolves somebody's roles at sign-in and by
  *   the gateway when it answers what the caller may do. One policy, one file, two readers in one process
  * @param metrics
  *   where each cluster's broker metrics are read from. Carried for the same reason as `clusters`: the
  *   metrics service runs in this JVM. Nothing observable differs while this build has no collector — every
  *   cluster answers `not_configured` either way — but the capability row's *reason* does, and the reason is
  *   the only thing that separates "you configured nothing" from "we cannot measure what you configured". An
  *   operator who wrote `kui.metrics.sources` and is told nothing is configured goes and re-reads their own
  *   YAML
  * @param alerts
  *   the thresholds the alerts service's rules compare against, and how long an event is kept. Carried for
  *   the same reason as `metrics`: the alerts service runs in this JVM, and there is no separate process to
  *   read `kui.alerts`. Unlike `kui.metrics` there is nothing here to leave unconfigured — every rule reads a
  *   fact this product already measures — so dropping this section would not make a deployment look
  *   unmeasurable, it would silently move somebody's thresholds back to the defaults and open events they had
  *   deliberately tuned out
  */
final case class AllInOneConfig(
    server: ServerConfig,
    gateway: GatewayConfig,
    telemetry: TelemetryConfig,
    clusters: List[ClusterConfig],
    store: StoreConfig,
    topics: TopicsConfig,
    consumers: ConsumersConfig,
    streaming: StreamingConfig,
    auth: AuthConfig,
    rbac: RbacPolicy,
    metrics: MetricsConfig,
    alerts: AlertsConfig
) {

  /** The same settings in the shape `GatewayWiring` wants.
    *
    * The gateway's composition root is reused whole rather than copied (ADR-010), so what it is handed has to
    * be the type it already takes. Nothing is stripped out on the way: `GatewayWiring.over` is given the
    * service clients directly and never reads `gateway.services`, so leaving the configured URLs in place
    * cannot cause a connection.
    */
  def gatewayView: GatewayServiceConfig =
    GatewayServiceConfig(
      server,
      gateway,
      telemetry,
      auth,
      rbac,
      // The same derivation the distributed gateway makes from the same list: read-only is a fact about
      // this deployment's own configuration file, known before any broker is contacted.
      clusters.map(cluster => cluster.id -> ClusterFlags(cluster.readOnly)).toMap
    )

  /** The same settings in the shape `ClusterWiring` wants.
    *
    * `principalKeys` is deliberately empty rather than passed through. In this shape nothing is signed,
    * because nothing leaves the process — ADR-005 requires `PrincipalCodec.inProcess` here — and handing the
    * service a key set it will never verify against would make the ignored-keys warning above a lie.
    */
  def clusterView: ClusterServiceConfig =
    clusterView(UrlPolicy.Strict)

  /** [[clusterView]] carrying the deployment's resolved outbound [[UrlPolicy]]. */
  def clusterView(urlPolicy: UrlPolicy): ClusterServiceConfig =
    ClusterServiceConfig(server, telemetry, principalKeys = Nil, clusters, store, rbac, urlPolicy)

  /** Reconstructs the full [[KuiConfig]] preserving every section carried by this all-in-one slice. */
  def toKuiConfig: KuiConfig =
    KuiConfig(
      server = server,
      gateway = gateway,
      telemetry = telemetry,
      store = store,
      topics = topics,
      consumers = consumers,
      streaming = streaming,
      clusters = clusters,
      auth = auth,
      rbac = rbac,
      metrics = metrics,
      alerts = alerts
    )

  /** Whether this configuration describes upstreams that this shape will not dial. */
  def hasIgnoredServiceUrls: Boolean = gateway.services.nonEmpty

  /** Whether this configuration carries signing keys that this shape will not sign with. */
  def hasIgnoredPrincipalKeys: Boolean = gateway.principalKeys.nonEmpty

  /** Whether this configuration carries a remote `kui.clusterProfiles.*` endpoint that this shape will not
    * dial.
    */
  def hasIgnoredClusterProfiles: Boolean = topics.clusterProfiles.isDefined
}

object AllInOneConfig {

  /** The all-in-one deployment's slice of a loaded configuration. */
  def from(config: KuiConfig): AllInOneConfig =
    AllInOneConfig(
      config.server,
      config.gateway,
      config.telemetry,
      config.clusters,
      config.store,
      config.topics,
      config.consumers,
      config.streaming,
      config.auth,
      config.rbac,
      config.metrics,
      config.alerts
    )

  /** What the process runs on when nothing at all is configured: every interface, port 8080, no telemetry
    * exporter, and — correctly for this shape — no upstream addresses and no signing keys. Unlike a single
    * service, the all-in-one deployment starts and serves in exactly that state, which is what makes
    * `./mill apps.allinone.run` work on a machine with no configuration file on it.
    */
  val Default: AllInOneConfig = from(KuiConfig.Default)

  given CanEqual[AllInOneConfig, AllInOneConfig] = CanEqual.derived
}
