package kui.config

import cats.data.NonEmptyList

import kui.security.rbac.RbacPolicy

/** Where one configuration value came from.
  *
  * It is reported with every problem because "port must be between 1 and 65535" is only half an answer: the
  * operator also has to know whether to fix the YAML file, the environment variable or the command line, and
  * those three can easily disagree.
  */
enum ConfigSourceName {
  case Cli
  case Env
  case File(path: String)
  case Default

  def label: String = this match {
    case Cli => "command line"
    case Env => "environment"
    case File(path) => s"file: $path"
    case Default => "default"
  }
}

object ConfigSourceName {
  given CanEqual[ConfigSourceName, ConfigSourceName] = CanEqual.derived
}

/** One thing wrong with the configuration.
  *
  * @param key
  *   the full dotted key, e.g. `kui.server.port`, so the operator can search for it
  * @param problem
  *   what was expected and what was found. When the key holds a secret the found value is replaced by `***`,
  *   so that printing the startup error to a terminal or a CI log never leaks it.
  * @param source
  *   which layer supplied the offending value
  */
final case class ConfigProblem(key: String, problem: String, source: ConfigSourceName) {

  /** One line, ready to print to standard error. */
  def render: String = s"$key: $problem   (${source.label})"
}

object ConfigProblem {
  given CanEqual[ConfigProblem, ConfigProblem] = CanEqual.derived
}

/** Every problem found in one load, never just the first.
  *
  * Reporting them all at once is the whole point of the task: an operator who fixes one key, restarts, and
  * finds a second error has paid the restart cost twice for no reason.
  */
final case class ConfigErrors(problems: NonEmptyList[ConfigProblem]) {

  /** One problem per line, in key order, ready to print to standard error before `exit(1)`. */
  def render: String = problems.toList.sortBy(_.key).map(_.render).mkString("\n")

  def keys: List[String] = problems.toList.map(_.key)
}

object ConfigErrors {
  def of(first: ConfigProblem, rest: ConfigProblem*): ConfigErrors =
    ConfigErrors(NonEmptyList.of(first, rest*))

  given CanEqual[ConfigErrors, ConfigErrors] = CanEqual.derived
}

/** The whole of KUI's static configuration, as one immutable value.
  *
  * `clusters` is `Nil` when nothing is configured, and that is a supported deployment rather than a startup
  * failure: it is what an operator sees before they have registered anything, and the dashboard shows its "no
  * clusters configured" empty state. `kui.clusters[]` is the static base of the cluster registry; the
  * metadata store's records overlay it at runtime (ADR-036 as amended by ADR-042), and the store is inserted
  * as one more layer above the file rather than as a change to the precedence chain built here.
  *
  * `auth` and `rbac` are both real sections as of the identity service (ADR-015, ADR-021). Their defaults are
  * the deployment that has asked for neither: nobody signs in, and every decision is allowed. That default is
  * not a placeholder — it is the demonstration environment and the quickstart, and it has to keep working
  * exactly as it did before either section existed.
  *
  * `metrics` and `alerts` are sections for services that do not exist yet, and they carry defaults for that
  * reason: a deployment that has never heard of either still loads, and a cluster with no metrics source
  * configured is the case those screens are designed around rather than a misconfiguration (ADR-032). They
  * are here before their services because four later milestones each need a section, and each would otherwise
  * have to reopen this closed case class and its decoder.
  *
  * `rbac` is held as the evaluator's own `RbacPolicy` rather than as a parallel set of configuration types.
  * The translation from a file to a policy is where the interesting mistakes live — what `actions: [DELETE]`
  * expands to, whether a pattern compiles — so it happens once, at load, where a mistake is a startup error
  * naming the key instead of a permission that silently grants nothing.
  */
final case class KuiConfig(
    server: ServerConfig,
    gateway: GatewayConfig,
    telemetry: TelemetryConfig,
    store: StoreConfig,
    topics: TopicsConfig,
    consumers: ConsumersConfig,
    streaming: StreamingConfig,
    clusters: List[ClusterConfig],
    auth: AuthConfig,
    rbac: RbacPolicy,
    metrics: MetricsConfig = MetricsConfig.Default,
    alerts: AlertsConfig = AlertsConfig.Default
) {

  /** Top-level accessor for the shared `kui.clusterProfiles.*` configuration block.
    *
    * Historically stored on `topics.clusterProfiles` when only the topic service consumed live cluster
    * profiles; delegating here preserves binary and source compatibility while allowing other standalone
    * services (`alerts`, `metrics`, ...) to read the top-level section without coupling to topic config
    * ownership.
    */
  def clusterProfiles: Option[ProfileClientConfig] = topics.clusterProfiles
}

object KuiConfig {

  /** What a process gets when nothing at all is configured. Every field here is also the default used per
    * key, so configuring one key never changes another.
    */
  val Default: KuiConfig =
    KuiConfig(
      ServerConfig.Default,
      GatewayConfig.Default,
      TelemetryConfig.Default,
      StoreConfig.Default,
      TopicsConfig.Default,
      ConsumersConfig.Default,
      StreamingConfig.Default,
      clusters = Nil,
      AuthConfig.Default,
      RbacPolicy.Disabled,
      MetricsConfig.Default,
      AlertsConfig.Default
    )

  given CanEqual[KuiConfig, KuiConfig] = CanEqual.derived
}
