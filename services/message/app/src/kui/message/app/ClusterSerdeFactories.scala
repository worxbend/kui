package kui.message.app

import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.client4.Backend

import kui.cache.CacheMetrics
import kui.config.{
  ClusterConfig,
  RegistryAuthConfig,
  SafeUrl,
  SchemaRegistrySettings,
  UpstreamAuthConfig,
  UrlPolicy
}
import kui.http.upstream.{HttpTls, UpstreamConfig, UpstreamCredentials}
import kui.kernel.{ClusterId, PositiveInt, ServiceId}
import kui.observability.Telemetry
import kui.serde.confluent.{SchemaRegistryAuth, SchemaRegistryConfig, SchemaRegistrySerdeFactory}
import kui.serde.{Serde, SerdeDescription, SerdeFactory, SerdeName, SerdeProfile, SerdeResolution}

/** Configuration to serdes: the one place that turns what an operator wrote into what decodes a record.
  *
  * ==Why this file exists at all==
  *
  * Both halves have been built for some time and neither could reach the other. `SerdeResolution.Rules`
  * decides which serde reads which topic and was only ever handed `Rules.empty`; `SchemaRegistrySerdeFactory`
  * builds a registry-backed serde and was constructed nowhere, so every Avro payload in the product rendered
  * as bytes. The gap between them was two small translations, and this is both of them — which is why it
  * lives in the composition root, the one module allowed to see `libs/config` and `libs/serde-confluent` at
  * the same time.
  *
  * ==Why the translation rather than a shared type==
  *
  * `libs/config` must load a configuration file in a process that has no `libs/serde-confluent` on its
  * classpath — the gateway and the cluster service both do — so it cannot name that module's types.
  * `libs/serde-confluent` must be usable by a future reader that gets its registry address from somewhere
  * other than a YAML file, so it cannot name `libs/config`'s. Two small records and one function between them
  * is the cost of keeping both of those true, and the function is nine lines.
  */
object ClusterSerdeFactories {

  /** The service name this process's registry calls are attributed to in metrics and traces. */
  val Attribution: ServiceId = ServiceId.unsafe("message")

  /** The upstream name a cluster's OAuth token endpoint is known by in metrics, traces, and errors. */
  val TokenUpstreamName: String = "schema-registry-oauth"

  /** Pool capacity for a cluster's isolated OAuth token-endpoint client.
    *
    * Token refresh is single-flight (`UpstreamCredentials`), so a small dedicated pool keeps a stalled issuer
    * isolated from the registry's own connection pool without over-allocating connections.
    */
  val TokenTransportCapacity: HttpTls.Capacity =
    HttpTls.Capacity(finite = 4, streaming = 1, queuedPerPool = 4)

  /** The serde factories one cluster has, allocating any OAuth token client and credentials as a managed
    * `Resource`.
    *
    * A cluster with no `schemaRegistry` block yields `Nil` and opens no token pool. For `Anonymous` and
    * `Basic` authentication this builds the static [[SchemaRegistrySerdeFactory.apply]]. For `OAuth`, it
    * allocates a dedicated token-endpoint `UpstreamClient.resource` over an isolated `HttpTls` pool targeting
    * `NonEmptyList.one(endpoint)` (so a slow token issuer cannot starve the registry's pool and a client
    * secret can never fail over onto a Schema Registry replica), wraps it in
    * [[UpstreamCredentials.withBackend]], and passes it to [[SchemaRegistrySerdeFactory.withCredentials]].
    */
  def resourceForCluster[F[_]: Async](
      cluster: ClusterConfig,
      backend: Backend[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F],
      policy: UrlPolicy
  ): Resource[F, List[SerdeFactory[F]]] =
    cluster.schemaRegistry match {
      case None => Resource.pure[F, List[SerdeFactory[F]]](Nil)
      case Some(settings) =>
        val config = registryConfig(settings, cluster, policy)
        settings.auth match {
          case RegistryAuthConfig.OAuth(endpoint, clientId, clientSecret, scope) =>
            val tokenConfig = tokenUpstreamConfig(cluster.id, settings, endpoint, policy)
            UpstreamCredentials
              .resilientResource[F](
                config = UpstreamAuthConfig.OAuth(endpoint, clientId, clientSecret, scope),
                upstreamName = tokenConfig.name,
                telemetry = telemetry,
                serviceName = Attribution,
                logger = logger,
                settings = UpstreamCredentials.Settings(requestTimeout = tokenConfig.callTimeout),
                policy = tokenConfig.urlPolicy,
                maxConcurrent = tokenConfig.maxConcurrent.value,
                maxQueued = TokenTransportCapacity.queuedPerPool,
                maxRetries = tokenConfig.maxRetries
              )
              .map { credentials =>
                List(
                  SchemaRegistrySerdeFactory.withCredentials[F](
                    config,
                    credentials,
                    backend,
                    telemetry,
                    Attribution,
                    logger,
                    metrics
                  )
                )
              }
          case RegistryAuthConfig.Anonymous | RegistryAuthConfig.Basic(_, _) =>
            Resource.pure[F, List[SerdeFactory[F]]](
              List(
                SchemaRegistrySerdeFactory[F](
                  config,
                  backend,
                  telemetry,
                  Attribution,
                  logger,
                  metrics
                )
              )
            )
        }
    }

  /** The token endpoint's own upstream config, targeting only `endpoint` so a client secret can never fail
    * over onto a Schema Registry replica.
    */
  private[app] def tokenUpstreamConfig(
      cluster: ClusterId,
      settings: SchemaRegistrySettings,
      endpoint: SafeUrl,
      policy: UrlPolicy
  ): UpstreamConfig =
    UpstreamCredentials.tokenUpstreamConfig(
      upstreamName = s"$TokenUpstreamName.${cluster.value}",
      endpoint = endpoint,
      callTimeout = settings.callTimeout,
      policy = policy,
      maxConcurrent = PositiveInt.unsafe(TokenTransportCapacity.finite),
      maxRetries = 1
    )

  private val OAuthRequiresResourceReason: String =
    "OAuth authentication for Schema Registry requires resource-managed credentials " +
      "(ClusterSerdeFactories.resourceForCluster); refusing anonymous fallback"

  private val DisabledRegistryDescription: String =
    "Reads and writes payloads carrying a Confluent Schema Registry header, fetching each record's schema " +
      "from the registry by the id in the record."

  private def disabledOAuthFactory[F[_]: Async](
      cluster: ClusterId,
      logger: StructuredLogger[F]
  ): SerdeFactory[F] =
    new SerdeFactory[F] {
      val name: SerdeName = SerdeName.SchemaRegistry
      val describe: SerdeDescription =
        SerdeDescription(name, DisabledRegistryDescription, coveredByIntegrationTest = false)
      def create(profile: SerdeProfile): Resource[F, Either[String, Serde[F]]] =
        Resource.eval(
          logger
            .warn(
              s"cluster '${cluster.value}' configures OAuth schema registry auth, which cannot be served by " +
                "the deprecated ClusterSerdeFactories.forCluster; use resourceForCluster instead"
            )
            .as(Left(OAuthRequiresResourceReason))
        )
    }

  /** The serde factories one cluster has: the registry serde when a registry is configured, nothing when it
    * is not.
    *
    * A cluster with no `schemaRegistry` block gets an empty list, and that is a complete answer rather than a
    * degraded one — the built-in serdes and the fallback are what `ClusterSerdes` adds to whatever this
    * returns, so such a cluster browses exactly as it did before this file existed.
    *
    * When `settings.auth` is `RegistryAuthConfig.OAuth`, this method refuses to downgrade credentials to
    * anonymous requests and returns a disabled `SchemaRegistry` factory that logs a warning without making
    * any HTTP calls. Use [[resourceForCluster]] for full OAuth support.
    */
  @deprecated("Use resourceForCluster so OAuth credentials are managed as a Resource", "0.1.0")
  def forCluster[F[_]: Async](
      cluster: ClusterConfig,
      backend: Backend[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      metrics: CacheMetrics[F],
      policy: UrlPolicy
  ): List[SerdeFactory[F]] =
    cluster.schemaRegistry.toList.map { settings =>
      settings.auth match {
        case RegistryAuthConfig.OAuth(_, _, _, _) =>
          disabledOAuthFactory[F](cluster.id, logger)
        case RegistryAuthConfig.Anonymous | RegistryAuthConfig.Basic(_, _) =>
          SchemaRegistrySerdeFactory[F](
            registryConfig(settings, cluster, policy),
            backend,
            telemetry,
            Attribution,
            logger,
            metrics
          )
      }
    }

  /** `SchemaRegistrySettings` (what an operator wrote) as `SchemaRegistryConfig` (what the decoder needs).
    *
    * The two cache knobs come from the cluster's `serde` section rather than from the registry section,
    * because they describe what this reader keeps in memory rather than the registry itself — see
    * `ClusterSerdeConfig` for that reasoning.
    */
  def registryConfig(
      settings: SchemaRegistrySettings,
      cluster: ClusterConfig,
      policy: UrlPolicy
  ): SchemaRegistryConfig =
    SchemaRegistryConfig(
      urls = settings.urls,
      auth = auth(settings.auth),
      callTimeout = settings.callTimeout,
      // The registry is very often the one upstream that legitimately lives on a private network or on
      // loopback — the quickstart's does — so it is held to the same policy the rest of this process's
      // configuration was loaded under rather than to `Strict` regardless. Passing `Strict` here would mean
      // an operator's `KUI_ALLOW_PRIVATE_UPSTREAMS` had no effect on the one upstream that most needs it.
      urlPolicy = policy,
      schemaCacheSize = cluster.serde.schemaCacheSize,
      subjectCacheTtl = cluster.serde.subjectCacheTtl
    )

  /** Static registry credentials for `Anonymous` and `Basic` configurations.
    *
    * `RegistryAuthConfig.OAuth` requires a lifecycle-managed token client and refresh loop, which
    * [[resourceForCluster]] allocates via `UpstreamCredentials.resilientResource` and supplies directly to
    * [[SchemaRegistrySerdeFactory.withCredentials]]. Callers must not use this static config field to issue
    * anonymous requests for OAuth registries; the deprecated [[forCluster]] returns a disabled factory
    * instead of downgrading.
    */
  def auth(configured: RegistryAuthConfig): SchemaRegistryAuth =
    configured match {
      case RegistryAuthConfig.Anonymous => SchemaRegistryAuth.Anonymous
      case RegistryAuthConfig.Basic(username, password) =>
        SchemaRegistryAuth.basic(username, password)
      case RegistryAuthConfig.OAuth(_, _, _, _) => SchemaRegistryAuth.Anonymous
    }

  /** Whether a cluster's registry credentials are of a kind this decoder can send.
    *
    * All three `RegistryAuthConfig` modes (`Anonymous`, `Basic`, `OAuth`) are honoured when factories are
    * allocated via [[resourceForCluster]].
    */
  def canAuthenticate(configured: RegistryAuthConfig): Boolean =
    configured match {
      case RegistryAuthConfig.Anonymous => true
      case RegistryAuthConfig.Basic(_, _) => true
      case RegistryAuthConfig.OAuth(_, _, _, _) => true
    }

  /** The operator's `serde` section as the resolution table's `Rules`.
    *
    * Order is preserved exactly: `SerdeResolution` takes the first matching pattern, and "first" means the
    * order the operator wrote, which is why the loader refuses a gap in the index rather than renumbering.
    * One configuration entry can carry a key pattern and a value pattern, and it becomes one rule per target
    * here because resolution asks about one target at a time.
    */
  def rules(cluster: ClusterConfig): SerdeResolution.Rules =
    SerdeResolution.Rules(
      patterns = cluster.serde.patterns.flatMap { entry =>
        entry.topicKeysPattern
          .map(SerdeResolution.PatternRule(_, entry.serde, kui.kernel.serde.Target.Key))
          .toList ++
          entry.topicValuesPattern
            .map(SerdeResolution.PatternRule(_, entry.serde, kui.kernel.serde.Target.Value))
            .toList
      },
      defaultKey = cluster.serde.defaultKey,
      defaultValue = cluster.serde.defaultValue
    )

  /** Whether any configured cluster needs an HTTP client at all.
    *
    * The message service opens no connection pool when no cluster has a registry, which is the ordinary case:
    * a process that holds an idle HTTP client and a set of otel instruments for an upstream nobody configured
    * is a process whose dashboards carry a permanently zero series.
    */
  def anyRegistryConfigured(clusters: List[ClusterConfig]): Boolean =
    clusters.exists(_.schemaRegistry.isDefined)

  /** The addresses a log line names, for the one INFO line this wiring writes per cluster. */
  def addresses(settings: SchemaRegistrySettings): NonEmptyList[SafeUrl] = settings.urls
}
