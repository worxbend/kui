package kui.config

import java.nio.file.Path
import java.time.Instant
import java.util.Locale

import cats.data.{NonEmptyList, Validated}
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.ServiceId

/** Loads [[KuiConfig]] from the command line, the environment and YAML files.
  *
  * ==Precedence==
  *
  * Command-line flags beat environment variables, which beat YAML files, which beat the defaults baked into
  * this file. The chain is expressed once, in [[ConfigLayers.Layers.first]], so no field can accidentally get
  * a different order from its neighbour.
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

  /** Path patterns for the core sections (`kui.server.*`, `kui.gateway.*`, `kui.telemetry.*`) decoded
    * directly by `KuiConfigSource`.
    */
  private[config] val keys: List[List[String]] = List(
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
    List("kui", "telemetry", "hashUserIds")
  )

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

  private def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[KuiConfig]] = {
    val unknown = UnknownKeysCheck.check(layers.documents)
    val listShapes = validateListShapes(layers)
    val server = decodeServer(layers)
    val telemetry = decodeTelemetry(layers, policy)
    val clusterProfiles = ProfileClientConfigSection.decode(layers, policy)
    val topics = TopicsAndAlertsConfigSection.decodeTopics(layers, clusterProfiles)
    val consumers = TopicsAndAlertsConfigSection.decodeConsumers(layers)
    val alerts = TopicsAndAlertsConfigSection.decodeAlerts(layers)
    val rbac = RbacConfigSection.decode(layers.first, layers.indicesOf)

    for {
      gateway <- decodeGateway[F](layers, policy)
      store <- StoreConfigSection.decode[F](layers, policy)
      streaming <- TopicsAndAlertsConfigSection.decodeStreaming[F](layers)
      metrics <- MetricsConfigSection.decode[F](layers, policy)
      clusters <- ClusterConfigSection.decodeClusters[F](layers, policy)
      auth <- AuthConfigSection
        .decode(layers.first, layers.indicesOf, policy)
        .traverse(draft => AuthConfigSection.resolve[F](draft, layers.env, layers.first))
        .map(_.andThen(identity))
    } yield (
      unknown,
      listShapes,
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
    ).mapN((_, _, s, g, t, st, tp, cn, sr, cs, a, r, m, al) =>
      KuiConfig(s, g, t, st, tp, cn, sr, cs, a, r, m, al)
    ).andThen(config =>
      (
        rolesNameConfiguredClusters(config),
        devInsecureCookiesMatchesScheme(config, layers),
        rbacRequiredWhenAuthEnabled(config, layers)
      ).mapN((_, _, _) => config)
    )
  }

  /** Rejects non-numeric, negative, and leading-zero member names on the list-shaped sections owned by
    * `AuthConfigSection` and `RbacConfigSection` without changing their public `ConfigReader.Indices`
    * signatures.
    */
  private def validateListShapes(layers: Layers): Problems[Unit] = {
    val authUsers = layers.validatedIndicesOf("kui.auth.users", "auth users")._2
    val rolesResult = layers.validatedIndicesOf("kui.rbac.roles", "RBAC roles")
    val roleNested = rolesResult._1.flatMap { index =>
      List(
        layers.validatedIndicesOf(s"kui.rbac.roles.$index.subjects", "RBAC role subjects")._2,
        layers.validatedIndicesOf(s"kui.rbac.roles.$index.permissions", "RBAC role permissions")._2
      )
    }.sequence_
    val defaultRolePermissions =
      layers.validatedIndicesOf("kui.rbac.defaultRole.permissions", "RBAC default role permissions")._2
    (authUsers, rolesResult._2, roleNested, defaultRolePermissions).mapN((_, _, _, _) => ())
  }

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

  /** Security (SEC-15): fail closed when authentication is enabled (`form` or `oidc`) and `kui.rbac` defines
    * neither roles nor a defaultRole, unless the operator explicitly opts in with
    * `kui.rbac.allowUnrestrictedWhenEmpty: true`.
    */
  private def rbacRequiredWhenAuthEnabled(config: KuiConfig, layers: Layers): Problems[Unit] =
    readPure(
      field("kui.rbac.allowUnrestrictedWhenEmpty", "true or false", readBoolean, false),
      layers
    ).andThen { allowUnrestricted =>
      if config.auth.authType != AuthType.Disabled && !config.rbac.enabled && !allowUnrestricted then
        ConfigProblem(
          "kui.rbac",
          "is required when kui.auth.type is enabled; configure at least one role or defaultRole, or " +
            "explicitly set kui.rbac.allowUnrestrictedWhenEmpty: true to grant unrestricted access to " +
            "all signed-in users",
          sourceOf(layers, "kui.auth.type")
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

  private def decodeServer(layers: Layers): Problems[ServerConfig] = {
    val host = readPure(
      field("kui.server.host", "a host name or IP address", readHost, ServerConfig.Default.host),
      layers
    )
    val port = readPure(
      field("kui.server.port", "a port between 1 and 65535", readPort, ServerConfig.Default.port),
      layers
    )
    val basePath = readPure(
      field("kui.server.basePath", "a path such as / or /kui", readBasePath, ServerConfig.Default.basePath),
      layers
    )
    (host, port, basePath).mapN(ServerConfig.apply)
  }

  private def decodeGateway[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[GatewayConfig]] = {
    val services = decodeServices(layers, policy)
    val readiness = readPure(
      field(
        "kui.gateway.readinessIntervalMs",
        "a positive number of milliseconds",
        readMillis,
        GatewayConfig.DefaultReadinessInterval
      ),
      layers
    )
    val cors = decodeCors(layers)
    val devInsecureCookies = readPure(
      field(
        "kui.server.devInsecureCookies",
        "true or false",
        readBoolean,
        GatewayConfig.Default.devInsecureCookies
      ),
      layers
    )
    decodePrincipalKeys[F](layers).map(keys =>
      (services, readiness, keys, cors, devInsecureCookies).mapN(GatewayConfig.apply)
    )
  }

  private def decodeServices(
      layers: Layers,
      policy: UrlPolicy
  ): Problems[Map[ServiceId, UpstreamServiceConfig]] =
    layers
      .childrenOf("kui.gateway.services")
      .toList
      .sorted
      .map(name => decodeService(layers, policy, name))
      .sequence
      .map(_.toMap)

  private def decodeService(
      layers: Layers,
      policy: UrlPolicy,
      name: String
  ): Problems[(ServiceId, UpstreamServiceConfig)] = {
    val prefix = s"kui.gateway.services.$name"
    val url = readPure(
      field(s"$prefix.url", "an http or https URL this deployment is allowed to call", readBaseUrl(policy)),
      layers
    )
    val timeout = readPure(
      field(
        s"$prefix.timeout",
        "a duration such as 10s",
        readDuration,
        UpstreamServiceConfig.DefaultTimeout
      ),
      layers
    )
    val concurrency = readPure(
      field(
        s"$prefix.maxConcurrent",
        "a positive whole number",
        readPositiveInt,
        UpstreamServiceConfig.DefaultMaxConcurrent
      ),
      layers
    )
    val id = ServiceId
      .from(name)
      .leftMap(error =>
        NonEmptyList.one(ConfigProblem(prefix, error.message, sourceOf(layers, s"$prefix.url")))
      )
      .toValidated
    (id, url, timeout, concurrency).mapN((serviceId, u, t, c) => serviceId -> UpstreamServiceConfig(u, t, c))
  }

  private def decodePrincipalKeys[F[_]: Async](layers: Layers): F[Problems[List[PrincipalKeyConfig]]] = {
    val prefix = "kui.gateway.principalKeys"
    layers.validatedIndicesOf(prefix, "principal keys", List("kid", "key", "notBefore")) match {
      case (sortedIndices, misshapen) =>
        val dense = ConfigReader.denseIndices(prefix, "principal keys", sortedIndices)
        sortedIndices
          .traverse(index => decodePrincipalKey[F](layers, index))
          .map(_.sequence)
          .map(decoded => (decoded, dense, misshapen).mapN((keys, _, _) => keys))
    }
  }

  private def decodePrincipalKey[F[_]: Async](
      layers: Layers,
      index: Int
  ): F[Problems[PrincipalKeyConfig]] = {
    val prefix = s"kui.gateway.principalKeys.$index"
    val keyPath = s"$prefix.key"
    val kid = readPure(field(s"$prefix.kid", "a non-empty key id", readNonEmpty), layers)
    val keyRef = readPure(
      Field(
        keyPath,
        "a literal secret, env:NAME or file:/path",
        raw => readNonEmpty(raw).map(SecretRef.parse),
        None,
        secret = true
      ),
      layers
    )
    val notBefore = readPure(
      field(s"$prefix.notBefore", "an RFC 3339 instant", readInstant, Instant.EPOCH),
      layers
    )
    resolveSecretRef[F](layers, keyPath, keyRef).map(key =>
      (kid, key, notBefore).mapN(PrincipalKeyConfig.apply)
    )
  }

  private def decodeCors(layers: Layers): Problems[CorsConfig] = {
    val enabled = readPure(
      field("kui.gateway.cors.enabled", "true or false", readBoolean, CorsConfig.Default.enabled),
      layers
    )
    val origins = readPure(
      field(
        "kui.gateway.cors.origins",
        "a comma-separated list of origins",
        readOrigins,
        CorsConfig.Default.origins
      ),
      layers
    )
    val originsRequiredWhenEnabled = check2(enabled, origins) { (isEnabled, list) =>
      if isEnabled && list.isEmpty then
        ConfigProblem(
          "kui.gateway.cors.origins",
          "must list at least one explicit origin when kui.gateway.cors.enabled is true; " +
            "configure allowed origins or set kui.gateway.cors.enabled to false",
          firstSourceOf(layers, List("kui.gateway.cors.origins", "kui.gateway.cors.enabled"))
        ).invalidNel
      else ().validNel
    }
    (enabled, origins, originsRequiredWhenEnabled).mapN((isEnabled, list, _) => CorsConfig(isEnabled, list))
  }

  private def decodeTelemetry(
      layers: Layers,
      policy: UrlPolicy
  ): Problems[TelemetryConfig] = {
    val otlp = readOptionalPure(
      field("kui.telemetry.otlpEndpoint", "an http or https URL", readBaseUrl(policy)),
      layers
    )
    val prometheus = readOptionalPure(
      field("kui.telemetry.prometheusPort", "a port between 1 and 65535", readPort),
      layers
    )
    val format = readPure(
      field("kui.telemetry.logFormat", "json or text", readLogFormat, TelemetryConfig.Default.logFormat),
      layers
    )
    val hash = readPure(
      field(
        "kui.telemetry.hashUserIds",
        "true or false",
        readBoolean,
        TelemetryConfig.Default.hashUserIds
      ),
      layers
    )
    (otlp, prometheus, format, hash).mapN(TelemetryConfig.apply)
  }
}
