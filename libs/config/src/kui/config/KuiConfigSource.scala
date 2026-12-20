package kui.config

import java.nio.file.Path
import java.time.Instant
import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import cats.data.{NonEmptyList, Validated}
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.{Host, Port, PositiveInt, ServiceId}

/** Loads [[KuiConfig]] from the command line, the environment and YAML files.
  *
  * ==Precedence==
  *
  * Command-line flags beat environment variables, which beat YAML files, which beat the defaults baked into
  * this file. The chain is expressed once, in [[ConfigLayers.Layers.candidates]], so no field can
  * accidentally get a different order from its neighbour.
  *
  * ==Reporting every problem==
  *
  * A load either produces a `KuiConfig` or produces *every* [[ConfigProblem]] it found. It never stops at the
  * first one and it never returns a half-valid configuration: a gateway that boots with three of its four
  * upstreams configured is harder to diagnose than one that refused to start and said which key was wrong.
  *
  * ==Key naming==
  *
  * Every key has one dotted name (`kui.server.port`) and one derived environment name (`KUI_SERVER_PORT`):
  * uppercase, with `.` and `-` both becoming `_`. Command-line flags use the dotted name, with the `kui.`
  * prefix optional: `--kui.server.port=9999` and `--server.port=9999` are the same flag. `--config <path>`
  * adds a YAML file to the ones passed in by the caller.
  *
  * Repeated sections use a numeric or named segment in the same dotted namespace, so there is only ever one
  * way to spell a key:
  *
  * {{{
  * kui.gateway.services.cluster.url        KUI_GATEWAY_SERVICES_CLUSTER_URL
  * kui.gateway.principalKeys.0.kid         KUI_GATEWAY_PRINCIPALKEYS_0_KID
  * }}}
  */
object KuiConfigSource {

  /** Loads the configuration with the documented precedence.
    *
    * @param args
    *   the process's command-line arguments, unfiltered
    * @param files
    *   YAML files in increasing order of precedence, so a later file overrides an earlier one. Files named by
    *   `--config` flags are appended to this list and therefore win over it.
    * @param policy
    *   the URL policy applied to every URL-shaped key. Production leaves it at [[UrlPolicy.Strict]]; Docker
    *   Compose and the test suites pass [[UrlPolicy.Dev]] because every upstream there is on loopback or a
    *   private network.
    */
  def load[F[_]: Async](
      args: List[String],
      files: List[Path],
      policy: UrlPolicy = UrlPolicy.Strict
  ): F[Either[ConfigErrors, KuiConfig]] =
    Async[F].delay(sys.env).flatMap(environment => loadFrom[F](args, files, environment, policy))

  /** The same load, with the environment supplied rather than read from the process.
    *
    * This is the seam the suites use. Reading `sys.env` inside the loader would make the
    * environment-precedence tests depend on variables being set outside the build, which is both unreliable
    * and impossible to arrange for more than one case per run.
    */
  def loadFrom[F[_]: Async](
      args: List[String],
      files: List[Path],
      env: Map[String, String],
      policy: UrlPolicy = UrlPolicy.Strict
  ): F[Either[ConfigErrors, KuiConfig]] = {
    val arguments = CommandLine.parse(args)
    for {
      documents <- readAll(files ++ arguments.configFiles)
      result <- documents match {
        case Left(problems) => Async[F].pure(problems.invalid[KuiConfig])
        case Right(loaded) =>
          val layers = Layers(arguments.flags, env, loaded)
          decode(layers, policy)
      }
    } yield result.toEither.leftMap(ConfigErrors.apply)
  }

  private def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[KuiConfig]] =
    for {
      unknown <- Async[F].pure(UnknownKeysCheck.check(layers.documents))
      server <- decodeServer[F](layers)
      gateway <- decodeGateway[F](layers, policy)
      telemetry <- decodeTelemetry[F](layers, policy)
      store <- StoreConfigSection.decode[F](layers, policy)
      topics <- TopicsAndAlertsConfigSection.decodeTopics[F](layers, policy)
      consumers <- TopicsAndAlertsConfigSection.decodeConsumers[F](layers)
      streaming <- TopicsAndAlertsConfigSection.decodeStreaming[F](layers)
      metrics <- MetricsConfigSection.decode[F](layers, policy)
      alerts <- TopicsAndAlertsConfigSection.decodeAlerts[F](layers)
      clusters <- ClusterConfigSection.decodeClusters[F](layers, policy)
      auth <- AuthConfigSection
        .decode(layers.first, layers.indicesOf, policy)
        .traverse(draft => AuthConfigSection.resolve[F](draft, layers.env, layers.first))
        .map(_.andThen(identity))
      rbac <- Async[F].pure(RbacConfigSection.decode(layers.first, layers.indicesOf))
    } yield (
      unknown,
      server,
      gateway,
      telemetry,
      store,
      topics,
      consumers,
      streaming,
      clusters,
      auth,
      rbac,
      metrics,
      alerts
    ).mapN((_, s, g, t, st, tp, cn, sr, cs, a, r, m, al) =>
      KuiConfig(s, g, t, st, tp, cn, sr, cs, a, r, m, al)
    ).andThen(config =>
      (
        rolesNameConfiguredClusters(config),
        devInsecureCookiesMatchesScheme(config, layers)
      ).mapN((_, _) => config)
    )

  /** CFG-001: refuse `kui.server.devInsecureCookies: true` when `kui.auth.oidc.redirectUri` uses `https://`
    * so a production HTTPS OIDC deployment cannot accidentally emit non-`Secure` session cookies.
    */
  private def devInsecureCookiesMatchesScheme(config: KuiConfig, layers: Layers): Problems[Unit] = {
    val httpsRedirect =
      config.auth.oidc.exists(_.redirectUri.toLowerCase(Locale.ROOT).startsWith("https://"))
    if config.gateway.devInsecureCookies && httpsRedirect then
      ConfigProblem(
        "kui.server.devInsecureCookies",
        "must not be true when kui.auth.oidc.redirectUri uses https://; omit this flag or set it to " +
          "false so session cookies keep the Secure attribute in HTTPS deployments",
        sourceOf(layers, "kui.server.devInsecureCookies")
      ).invalidNel
    else ().validNel
  }

  /** A role may only name a cluster this deployment has, when this file is the whole list of them. */
  private def rolesNameConfiguredClusters(config: KuiConfig): Problems[Unit] = {
    val configured = config.clusters.map(_.id).toSet
    val storeMayAddMore = config.store.kafka.isDefined || config.store.dir.isDefined

    if configured.isEmpty || storeMayAddMore then ().validNel
    else
      config.rbac.roles.zipWithIndex.flatMap { (role, index) =>
        role.clusters.toList
          .filterNot(configured.contains)
          .sortBy(_.value)
          .map { unknown =>
            ConfigProblem(
              s"kui.rbac.roles.$index.clusters",
              s"role '${role.name.value}' names '${unknown.value}', which is not a configured cluster; " +
                s"this file configures ${configured.toList.map(_.value).sorted.mkString(", ")}. " +
                "A role on a cluster that is not here grants nothing to anybody: everyone in it signs in " +
                "and sees empty screens. Fix the id, add the cluster, or -- if the cluster is registered " +
                "at run time through kui.store -- configure the store so this file is no longer the whole " +
                "list",
              ConfigSourceName.Default
            )
          }
      } match {
        case Nil => ().validNel
        case first :: rest => Validated.Invalid(NonEmptyList(first, rest))
      }
  }

  private def decodeServer[F[_]: Async](layers: Layers): F[Problems[ServerConfig]] =
    for {
      host <- read[F, Host](
        field("kui.server.host", "a host name or IP address", readHost, ServerConfig.Default.host),
        layers
      )
      port <- read[F, Port](
        field("kui.server.port", "a port between 1 and 65535", readPort, ServerConfig.Default.port),
        layers
      )
      basePath <- read[F, String](
        field("kui.server.basePath", "a path such as / or /kui", readBasePath, ServerConfig.Default.basePath),
        layers
      )
    } yield (host, port, basePath).mapN(ServerConfig.apply)

  private def decodeGateway[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[GatewayConfig]] =
    for {
      services <- decodeServices[F](layers, policy)
      readiness <- read[F, FiniteDuration](
        field(
          "kui.gateway.readinessIntervalMs",
          "a positive number of milliseconds",
          readMillis,
          GatewayConfig.DefaultReadinessInterval
        ),
        layers
      )
      keys <- decodePrincipalKeys[F](layers)
      cors <- decodeCors[F](layers)
      devInsecureCookies <- read[F, Boolean](
        field(
          "kui.server.devInsecureCookies",
          "true or false",
          readBoolean,
          GatewayConfig.Default.devInsecureCookies
        ),
        layers
      )
    } yield (services, readiness, keys, cors, devInsecureCookies).mapN(GatewayConfig.apply)

  private def decodeServices[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[Map[ServiceId, UpstreamServiceConfig]]] =
    layers
      .childrenOf("kui.gateway.services")
      .toList
      .sorted
      .traverse(name => decodeService[F](layers, policy, name))
      .map(_.sequence.map(_.toMap))

  private def decodeService[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      name: String
  ): F[Problems[(ServiceId, UpstreamServiceConfig)]] = {
    val prefix = s"kui.gateway.services.$name"
    for {
      url <- read[F, SafeUrl](
        field(s"$prefix.url", "an http or https URL this deployment is allowed to call", readUrl(policy)),
        layers
      )
      timeout <- read[F, FiniteDuration](
        field(
          s"$prefix.timeout",
          "a duration such as 10s",
          readDuration,
          UpstreamServiceConfig.DefaultTimeout
        ),
        layers
      )
      concurrency <- read[F, PositiveInt](
        field(
          s"$prefix.maxConcurrent",
          "a positive whole number",
          readPositiveInt,
          UpstreamServiceConfig.DefaultMaxConcurrent
        ),
        layers
      )
      id = ServiceId
        .from(name)
        .leftMap(error =>
          NonEmptyList.one(ConfigProblem(prefix, error.message, sourceOf(layers, s"$prefix.url")))
        )
        .toValidated
    } yield (id, url, timeout, concurrency).mapN((serviceId, u, t, c) =>
      serviceId -> UpstreamServiceConfig(u, t, c)
    )
  }

  private def decodePrincipalKeys[F[_]: Async](layers: Layers): F[Problems[List[PrincipalKeyConfig]]] = {
    val prefix = "kui.gateway.principalKeys"
    layers.childrenOf(prefix).toList.partitionMap(name => name.toIntOption.toRight(name)) match {
      case (notIndices, indices) =>
        val misshapen = notIndices.sorted.map(name =>
          ConfigProblem(
            s"$prefix.$name",
            s"is not a list entry; '$prefix' is a list of keys, so each entry is written as a '- ' item " +
              "rather than as a named child",
            firstSourceOf(layers, List("kid", "key", "notBefore").map(leaf => s"$prefix.$name.$leaf"))
          )
        )
        indices.sorted
          .traverse(index => decodePrincipalKey[F](layers, index))
          .map(_.sequence)
          .map(decoded =>
            misshapen match {
              case Nil => decoded
              case first :: rest => decoded *> NonEmptyList(first, rest).invalid
            }
          )
    }
  }

  private def decodePrincipalKey[F[_]: Async](
      layers: Layers,
      index: Int
  ): F[Problems[PrincipalKeyConfig]] = {
    val prefix = s"kui.gateway.principalKeys.$index"
    val keyPath = s"$prefix.key"
    for {
      kid <- read[F, String](field(s"$prefix.kid", "a non-empty key id", readNonEmpty), layers)
      key <- read[F, SecretRef](
        Field(
          keyPath,
          "a literal secret, env:NAME or file:/path",
          raw => readNonEmpty(raw).map(SecretRef.parse),
          None,
          secret = true
        ),
        layers
      ).flatMap(resolveSecretRef[F](layers, keyPath, _))
      notBefore <- read[F, Instant](
        field(s"$prefix.notBefore", "an RFC 3339 instant", readInstant, Instant.EPOCH),
        layers
      )
    } yield (kid, key, notBefore).mapN(PrincipalKeyConfig.apply)
  }

  private def decodeCors[F[_]: Async](layers: Layers): F[Problems[CorsConfig]] =
    for {
      enabled <- read[F, Boolean](
        field("kui.gateway.cors.enabled", "true or false", readBoolean, CorsConfig.Default.enabled),
        layers
      )
      origins <- read[F, List[String]](
        field(
          "kui.gateway.cors.origins",
          "a comma-separated list of origins",
          readOrigins,
          CorsConfig.Default.origins
        ),
        layers
      )
    } yield (enabled, origins).mapN(CorsConfig.apply)

  private def decodeTelemetry[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[TelemetryConfig]] =
    for {
      otlp <- readOptional[F, SafeUrl](
        field("kui.telemetry.otlpEndpoint", "an http or https URL", readUrl(policy)),
        layers
      )
      prometheus <- readOptional[F, Port](
        field("kui.telemetry.prometheusPort", "a port between 1 and 65535", readPort),
        layers
      )
      format <- read[F, LogFormat](
        field("kui.telemetry.logFormat", "json or text", readLogFormat, TelemetryConfig.Default.logFormat),
        layers
      )
      hash <- read[F, Boolean](
        field(
          "kui.telemetry.hashUserIds",
          "true or false",
          readBoolean,
          TelemetryConfig.Default.hashUserIds
        ),
        layers
      )
    } yield (otlp, prometheus, format, hash).mapN(TelemetryConfig.apply)
}
