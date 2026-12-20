package kui.config

import java.net.URI
import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import cats.data.{NonEmptyList, Validated}
import cats.effect.kernel.Async
import cats.syntax.all.*

import kui.config.ConfigLayers.*
import kui.kernel.{ClusterId, Secret}

/** Decodes `kui.metrics.*` (ADR-032).
  *
  * Every key has a default and the section as a whole is optional. A cluster with no entry under
  * `kui.metrics.sources` has none and the metrics service answers `not_configured` for it rather than
  * treating its absence as a configuration error.
  */
private[config] object MetricsConfigSection {

  private val MetricsSourcesPrefix: String = "kui.metrics.sources"

  private val MetricsSourceBaseLeafPaths: List[String] = List(
    "url",
    "kind",
    "callTimeout"
  )

  private val MetricsSourceQueryLeafPaths: List[String] = List(
    "queryTimeout",
    "maxConcurrentQueries",
    "maxSeriesPerQuery",
    "maxPointsPerSeries",
    "maxResponseBytes",
    "maxCacheBytes",
    "cacheTtl",
    "staleTtl"
  )

  private val MetricsSourceLeafPaths: List[String] =
    MetricsSourceBaseLeafPaths ++
      MetricsSourceQueryLeafPaths ++
      UpstreamAuthConfig.keysUnder("auth") ++
      HttpTlsConfig.keysUnder("tls")

  private[config] val MetricsSourceEnvLeafPaths: Set[String] = MetricsSourceLeafPaths.toSet

  val keys: List[List[String]] =
    List(
      List("kui", "metrics", "scrapeInterval"),
      List("kui", "metrics", "retention"),
      List("kui", "metrics", "maxSamplesPerSeries")
    ) ++ MetricsSourceLeafPaths.map(leaf => List("kui", "metrics", "sources", "*") ++ leaf.split('.').toList)

  final private case class QueryBudgets(
      queryTimeout: FiniteDuration,
      maxConcurrentQueries: Int,
      maxSeriesPerQuery: Int,
      maxPointsPerSeries: Int,
      maxResponseBytes: Int,
      maxCacheBytes: Int,
      cacheTtl: FiniteDuration,
      staleTtl: FiniteDuration
  )

  private val DefaultQueryBudgets: QueryBudgets = QueryBudgets(
    queryTimeout = MetricsSourceSettings.DefaultQueryTimeout,
    maxConcurrentQueries = MetricsSourceSettings.DefaultMaxConcurrentQueries,
    maxSeriesPerQuery = MetricsSourceSettings.DefaultMaxSeriesPerQuery,
    maxPointsPerSeries = MetricsSourceSettings.DefaultMaxPointsPerSeries,
    maxResponseBytes = MetricsSourceSettings.DefaultMaxResponseBytes,
    maxCacheBytes = MetricsSourceSettings.DefaultMaxCacheBytes,
    cacheTtl = MetricsSourceSettings.DefaultCacheTtl,
    staleTtl = MetricsSourceSettings.DefaultStaleTtl
  )

  final private case class DecodedQueryBudgets(
      budgets: Problems[QueryBudgets],
      queryTimeout: Problems[FiniteDuration],
      cacheTtl: Problems[FiniteDuration],
      staleTtl: Problems[FiniteDuration]
  )

  def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[MetricsConfig]] = {
    val scrapeInterval = readPure(
      field(
        "kui.metrics.scrapeInterval",
        s"a duration between ${MetricsConfig.MinScrapeInterval} and ${MetricsConfig.MaxScrapeInterval}",
        readBoundedDuration(MetricsConfig.MinScrapeInterval, MetricsConfig.MaxScrapeInterval),
        MetricsConfig.DefaultScrapeInterval
      ),
      layers
    )
    val retention = readPure(
      field(
        "kui.metrics.retention",
        s"a duration between ${MetricsConfig.MinRetention} and ${MetricsConfig.MaxRetention}",
        readBoundedDuration(MetricsConfig.MinRetention, MetricsConfig.MaxRetention),
        MetricsConfig.DefaultRetention
      ),
      layers
    )
    val maxSamples = readPure(
      field(
        "kui.metrics.maxSamplesPerSeries",
        s"a whole number between ${MetricsConfig.MinSamplesPerSeries} and " +
          s"${MetricsConfig.MaxSamplesPerSeries}",
        readBoundedInt(MetricsConfig.MinSamplesPerSeries, MetricsConfig.MaxSamplesPerSeries),
        MetricsConfig.DefaultMaxSamplesPerSeries
      ),
      layers
    )
    val windowRule = checkRetentionWindow(layers, scrapeInterval, retention)

    decodeMetricsSources[F](layers, policy, scrapeInterval).map { sources =>
      (scrapeInterval, retention, maxSamples, sources, windowRule).mapN(
        (interval, window, cap, addresses, _) => MetricsConfig(interval, window, cap, addresses)
      )
    }
  }

  private def decodeMetricsSources[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      scrapeInterval: Problems[FiniteDuration]
  ): F[Problems[Map[ClusterId, MetricsSourceSettings]]] =
    layers
      .mapMembersOf(MetricsSourcesPrefix, MetricsSourceEnvLeafPaths)
      .toList
      .sorted
      .traverse(name => decodeMetricsSource[F](layers, policy, scrapeInterval, name))
      .map(_.sequence.map(_.toMap))

  private def decodeMetricsSource[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      scrapeInterval: Problems[FiniteDuration],
      name: String
  ): F[Problems[(ClusterId, MetricsSourceSettings)]] = {
    val prefix = s"$MetricsSourcesPrefix.$name"
    val url = readPure(
      Field(
        s"$prefix.url",
        "an http or https URL this deployment is allowed to call, such as http://broker-1:9404/metrics",
        readMetricsSourceUrl(policy),
        None,
        secret = true
      ),
      layers
    )
    val kind = readPure(
      field(
        s"$prefix.kind",
        MetricsSourceKind.All.map(_.wireName).mkString(" or "),
        readMetricsSourceKind,
        MetricsSourceKind.Prometheus
      ),
      layers
    )
    val callTimeout = readPure(
      field(
        s"$prefix.callTimeout",
        s"a duration between ${MetricsSourceSettings.MinCallTimeout} and " +
          s"${MetricsSourceSettings.MaxCallTimeout}",
        readBoundedDuration(
          MetricsSourceSettings.MinCallTimeout,
          MetricsSourceSettings.MaxCallTimeout
        ),
        MetricsSourceSettings.DefaultCallTimeout
      ),
      layers
    )
    val isPrometheusApi = kind == Validated.Valid(MetricsSourceKind.PrometheusApi)
    val decodedBudgets =
      if isPrometheusApi then decodeQueryBudgets(layers, prefix)
      else
        DecodedQueryBudgets(
          budgets = DefaultQueryBudgets.validNel,
          queryTimeout = MetricsSourceSettings.DefaultQueryTimeout.validNel,
          cacheTtl = MetricsSourceSettings.DefaultCacheTtl.validNel,
          staleTtl = MetricsSourceSettings.DefaultStaleTtl.validNel
        )
    val id = ClusterId
      .from(name)
      .leftMap(error =>
        NonEmptyList.one(
          ConfigProblem(
            prefix,
            s"${error.message}; the member name is the id of the cluster this source measures",
            sourceOf(layers, s"$prefix.url")
          )
        )
      )
      .toValidated

    val sourceRules = kind match {
      case Validated.Valid(MetricsSourceKind.PrometheusApi) =>
        checkPrometheusApiRules(
          layers,
          prefix,
          callTimeout,
          decodedBudgets.queryTimeout,
          decodedBudgets.cacheTtl,
          decodedBudgets.staleTtl
        )
      case Validated.Valid(_) =>
        checkExpositionSourceRules(layers, prefix, scrapeInterval, callTimeout)
      case Validated.Invalid(_) =>
        ().validNel
    }

    val baseUrlRule = check2(url, kind) { (address, protocol) =>
      protocol match {
        case MetricsSourceKind.PrometheusApi =>
          prometheusBaseUrlProblem(URI.create(address.value)).fold(().validNel[ConfigProblem]) { problem =>
            ConfigProblem(s"$prefix.url", problem, sourceOf(layers, s"$prefix.url")).invalidNel
          }
        case _ => ().validNel
      }
    }

    for {
      auth <-
        if isPrometheusApi then decodeMetricsSourceAuth[F](layers, policy, prefix)
        else Async[F].pure(UpstreamAuthConfig.Anonymous.validNel)
      tls <-
        if isPrometheusApi then decodeHttpTls[F](layers, s"$prefix.tls")
        else Async[F].pure(HttpTlsConfig.Default.validNel)
    } yield {
      val transportRule = checkMetricsSourceHttps(layers, prefix, url, kind, auth, tls)
      val validatedSource = (id, url, kind, callTimeout, decodedBudgets.budgets, auth, tls).mapN {
        (clusterId, address, protocol, callBudget, queryBudgets, credentials, tlsConfig) =>
          clusterId -> MetricsSourceSettings(
            address,
            protocol,
            callBudget,
            queryBudgets.queryTimeout,
            queryBudgets.maxConcurrentQueries,
            queryBudgets.maxSeriesPerQuery,
            queryBudgets.maxPointsPerSeries,
            queryBudgets.maxResponseBytes,
            queryBudgets.maxCacheBytes,
            queryBudgets.cacheTtl,
            queryBudgets.staleTtl,
            credentials,
            tlsConfig
          )
      }
      (validatedSource, sourceRules, baseUrlRule, transportRule).mapN((pair, _, _, _) => pair)
    }
  }

  private def decodeQueryBudgets(
      layers: Layers,
      prefix: String
  ): DecodedQueryBudgets = {
    val queryTimeout = readPure(
      field(
        s"$prefix.queryTimeout",
        s"a duration between ${MetricsSourceSettings.MinQueryTimeout} and " +
          s"${MetricsSourceSettings.MaxQueryTimeout}",
        readBoundedDuration(
          MetricsSourceSettings.MinQueryTimeout,
          MetricsSourceSettings.MaxQueryTimeout
        ),
        MetricsSourceSettings.DefaultQueryTimeout
      ),
      layers
    )
    val maxConcurrentQueries = readPure(
      field(
        s"$prefix.maxConcurrentQueries",
        s"a whole number between ${MetricsSourceSettings.MinConcurrentQueries} and " +
          s"${MetricsSourceSettings.MaxConcurrentQueries}",
        readBoundedInt(
          MetricsSourceSettings.MinConcurrentQueries,
          MetricsSourceSettings.MaxConcurrentQueries
        ),
        MetricsSourceSettings.DefaultMaxConcurrentQueries
      ),
      layers
    )
    val maxSeriesPerQuery = readPure(
      field(
        s"$prefix.maxSeriesPerQuery",
        s"a whole number between ${MetricsSourceSettings.MinSeriesPerQuery} and " +
          s"${MetricsSourceSettings.MaxSeriesPerQuery}",
        readBoundedInt(
          MetricsSourceSettings.MinSeriesPerQuery,
          MetricsSourceSettings.MaxSeriesPerQuery
        ),
        MetricsSourceSettings.DefaultMaxSeriesPerQuery
      ),
      layers
    )
    val maxPointsPerSeries = readPure(
      field(
        s"$prefix.maxPointsPerSeries",
        s"a whole number between ${MetricsSourceSettings.MinPointsPerSeries} and " +
          s"${MetricsSourceSettings.MaxPointsPerSeries}",
        readBoundedInt(
          MetricsSourceSettings.MinPointsPerSeries,
          MetricsSourceSettings.MaxPointsPerSeries
        ),
        MetricsSourceSettings.DefaultMaxPointsPerSeries
      ),
      layers
    )
    val maxResponseBytes = readPure(
      field(
        s"$prefix.maxResponseBytes",
        s"a whole number between ${MetricsSourceSettings.MinResponseBytes} and " +
          s"${MetricsSourceSettings.MaxResponseBytes}",
        readBoundedInt(
          MetricsSourceSettings.MinResponseBytes,
          MetricsSourceSettings.MaxResponseBytes
        ),
        MetricsSourceSettings.DefaultMaxResponseBytes
      ),
      layers
    )
    val maxCacheBytes = readPure(
      field(
        s"$prefix.maxCacheBytes",
        s"a whole number between ${MetricsSourceSettings.MinCacheBytes} and " +
          s"${MetricsSourceSettings.MaxCacheBytes}",
        readBoundedInt(MetricsSourceSettings.MinCacheBytes, MetricsSourceSettings.MaxCacheBytes),
        MetricsSourceSettings.DefaultMaxCacheBytes
      ),
      layers
    )
    val cacheTtl = readPure(
      field(
        s"$prefix.cacheTtl",
        s"a duration between ${MetricsSourceSettings.MinCacheTtl} and " +
          s"${MetricsSourceSettings.MaxCacheTtl}",
        readBoundedDuration(MetricsSourceSettings.MinCacheTtl, MetricsSourceSettings.MaxCacheTtl),
        MetricsSourceSettings.DefaultCacheTtl
      ),
      layers
    )
    val staleTtl = readPure(
      field(
        s"$prefix.staleTtl",
        s"a duration between ${MetricsSourceSettings.MinStaleTtl} and " +
          s"${MetricsSourceSettings.MaxStaleTtl}",
        readBoundedDuration(MetricsSourceSettings.MinStaleTtl, MetricsSourceSettings.MaxStaleTtl),
        MetricsSourceSettings.DefaultStaleTtl
      ),
      layers
    )
    val budgets = (
      queryTimeout,
      maxConcurrentQueries,
      maxSeriesPerQuery,
      maxPointsPerSeries,
      maxResponseBytes,
      maxCacheBytes,
      cacheTtl,
      staleTtl
    ).mapN(QueryBudgets.apply)

    DecodedQueryBudgets(budgets, queryTimeout, cacheTtl, staleTtl)
  }

  private def decodeMetricsSourceAuth[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      prefix: String
  ): F[Problems[UpstreamAuthConfig]] =
    decodeUpstreamAuth[F](layers, s"$prefix.auth", "Prometheus API", policy).map(
      _.andThen {
        case UpstreamAuthConfig.OAuth(endpoint, _, _, _)
            if !endpoint.value.toLowerCase(Locale.ROOT).startsWith("https://") =>
          ConfigProblem(
            s"$prefix.auth.tokenEndpoint",
            "must use HTTPS for OAuth client credentials",
            sourceOf(layers, s"$prefix.auth.tokenEndpoint")
          ).invalidNel
        case auth => auth.validNel
      }
    )

  private def decodeHttpTls[F[_]: Async](layers: Layers, prefix: String): F[Problems[HttpTlsConfig]] = {
    val trustPrefix = s"$prefix.truststore"
    val keyPrefix = s"$prefix.keystore"
    val trustConfigured =
      HttpTlsConfig.keysUnder(prefix).filter(_.startsWith(trustPrefix)).exists(layers.first(_).isDefined)
    val keyConfigured =
      HttpTlsConfig.keysUnder(prefix).filter(_.startsWith(keyPrefix)).exists(layers.first(_).isDefined)

    for {
      truststore <-
        if trustConfigured then decodeHttpTrustStore[F](layers, trustPrefix).map(_.map(_.some))
        else Async[F].pure(none[HttpTrustStore].validNel)
      keystore <-
        if keyConfigured then decodeHttpKeyStore[F](layers, keyPrefix).map(_.map(_.some))
        else Async[F].pure(none[HttpKeyStore].validNel)
    } yield (truststore, keystore).mapN(HttpTlsConfig.apply)
  }

  private def decodeHttpTrustStore[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[HttpTrustStore]] = {
    val format = readHttpStoreFormat(layers, s"$prefix.type")
    val location = readOptionalPure(
      field(s"$prefix.location", "a non-empty readable path", readNonEmpty),
      layers
    )
    for {
      inline <- readOptionalUpstreamSecret[F](layers, s"$prefix.inline")
      password <- readUpstreamSecret[F](layers, s"$prefix.password")
      material = httpStoreMaterial(layers, prefix, location, inline)
    } yield (material, password, format).mapN(HttpTrustStore.apply)
  }

  private def decodeHttpKeyStore[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[HttpKeyStore]] = {
    val format = readHttpStoreFormat(layers, s"$prefix.type")
    val location = readOptionalPure(
      field(s"$prefix.location", "a non-empty readable path", readNonEmpty),
      layers
    )
    for {
      inline <- readOptionalUpstreamSecret[F](layers, s"$prefix.inline")
      password <- readUpstreamSecret[F](layers, s"$prefix.password")
      keyPassword <- readUpstreamSecret[F](layers, s"$prefix.keyPassword")
      material = httpStoreMaterial(layers, prefix, location, inline)
    } yield (material, password, keyPassword, format).mapN(HttpKeyStore.apply)
  }

  private def readHttpStoreFormat(layers: Layers, key: String): Problems[HttpStoreFormat] =
    readPure(
      field(
        key,
        HttpStoreFormat.All.map(_.wireName).mkString(" or "),
        raw =>
          HttpStoreFormat
            .fromWire(raw)
            .toRight(s"'$raw' is not ${HttpStoreFormat.All.map(_.wireName).mkString(" or ")}")
      ),
      layers
    )

  private def httpStoreMaterial(
      layers: Layers,
      prefix: String,
      location: Problems[Option[String]],
      inline: Problems[Option[Secret[String]]]
  ): Problems[HttpStoreMaterial] =
    (location, inline).mapN((_, _)).andThen {
      case (Some(path), None) => HttpStoreMaterial.Location(path).validNel
      case (None, Some(material)) => HttpStoreMaterial.Inline(material).validNel
      case _ =>
        ConfigProblem(
          prefix,
          "must set exactly one of location or inline",
          firstSourceOf(layers, List(s"$prefix.location", s"$prefix.inline"))
        ).invalidNel
    }

  private def checkMetricsSourceHttps(
      layers: Layers,
      prefix: String,
      url: Problems[SafeUrl],
      kind: Problems[MetricsSourceKind],
      auth: Problems[UpstreamAuthConfig],
      tls: Problems[HttpTlsConfig]
  ): Problems[Unit] = {
    val authConfiguredNonAnonymous = auth match {
      case Validated.Valid(UpstreamAuthConfig.Anonymous) => false
      case Validated.Valid(_) => true
      case Validated.Invalid(_) =>
        layers
          .first(s"$prefix.auth.type")
          .flatMap((_, raw) => UpstreamAuthConfig.fromWire(raw))
          .exists(_ != UpstreamAuthConfig.Mechanism.None)
    }
    val tlsConfigured = tls match {
      case Validated.Valid(tlsConfig) => tlsConfig != HttpTlsConfig.Default
      case Validated.Invalid(_) =>
        HttpTlsConfig.keysUnder(s"$prefix.tls").exists(layers.first(_).isDefined)
    }
    check2(url, kind) { (address, protocol) =>
      protocol match {
        case MetricsSourceKind.PrometheusApi =>
          val secure = Option(URI.create(address.value).getScheme).exists(_.equalsIgnoreCase("https"))
          if !(authConfiguredNonAnonymous || tlsConfigured) || secure then ().validNel
          else
            ConfigProblem(
              s"$prefix.url",
              "must use HTTPS when authentication or custom TLS material is configured",
              sourceOf(layers, s"$prefix.url")
            ).invalidNel
        case _ => ().validNel
      }
    }
  }

  private def prometheusBaseUrlProblem(uri: URI): Option[String] = {
    val path = Option(uri.getPath).getOrElse("").reverse.dropWhile(_ == '/').reverse
    if Option(uri.getRawQuery).isDefined then
      Some("must not contain a query string; configure the Prometheus server base URL")
    else if Option(uri.getRawFragment).isDefined then
      Some("must not contain a fragment; configure the Prometheus server base URL")
    else if path.endsWith("/api/v1/query") || path.endsWith("/api/v1/query_range") then
      Some("must be a Prometheus server base URL, not an /api/v1/query or /api/v1/query_range endpoint")
    else None
  }

  private def readMetricsSourceKind(raw: String): Either[String, MetricsSourceKind] =
    MetricsSourceKind
      .fromWire(raw)
      .toRight(s"'$raw' is not ${MetricsSourceKind.All.map(_.wireName).mkString(" or ")}")

  private def checkRetentionWindow(
      layers: Layers,
      scrapeInterval: Problems[FiniteDuration],
      retention: Problems[FiniteDuration]
  ): Problems[Unit] =
    check2(scrapeInterval, retention) { (interval, window) =>
      if window < interval then
        ConfigProblem(
          "kui.metrics.retention",
          s"($window) must not be shorter than kui.metrics.scrapeInterval ($interval); a window that ends " +
            "before the next sample arrives retains nothing and every chart would be empty",
          sourceOf(layers, "kui.metrics.retention")
        ).invalidNel
      else ().validNel
    }

  private def checkPrometheusApiRules(
      layers: Layers,
      prefix: String,
      callTimeout: Problems[FiniteDuration],
      queryTimeout: Problems[FiniteDuration],
      cacheTtl: Problems[FiniteDuration],
      staleTtl: Problems[FiniteDuration]
  ): Problems[Unit] = {
    val callKey = s"$prefix.callTimeout"
    val queryKey = s"$prefix.queryTimeout"
    val cacheKey = s"$prefix.cacheTtl"
    val staleKey = s"$prefix.staleTtl"

    val queryRule = check2(queryTimeout, callTimeout) { (query, call) =>
      if query >= call then
        ConfigProblem(
          queryKey,
          s"($query) must be shorter than $callKey ($call)",
          sourceOf(layers, queryKey)
        ).invalidNel
      else ().validNel
    }
    val staleRule = check2(cacheTtl, staleTtl) { (fresh, stale) =>
      if stale < fresh then
        ConfigProblem(
          staleKey,
          s"($stale) must not be shorter than $cacheKey ($fresh)",
          sourceOf(layers, staleKey)
        ).invalidNel
      else ().validNel
    }
    (queryRule, staleRule).mapN((_, _) => ())
  }

  private def checkExpositionSourceRules(
      layers: Layers,
      prefix: String,
      scrapeInterval: Problems[FiniteDuration],
      callTimeout: Problems[FiniteDuration]
  ): Problems[Unit] = {
    val callKey = s"$prefix.callTimeout"
    val scrapeRule = check2(scrapeInterval, callTimeout) { (interval, budget) =>
      if budget >= interval then {
        val origin =
          if layers.first("kui.metrics.scrapeInterval").isDefined then ""
          else ", which is the default"
        ConfigProblem(
          callKey,
          s"($budget) must be shorter than kui.metrics.scrapeInterval " +
            s"($interval$origin); a scrape that outlives its interval overlaps the next one",
          sourceOf(layers, callKey)
        ).invalidNel
      } else ().validNel
    }

    val queryOnlyRule = MetricsSourceQueryLeafPaths.sorted.flatMap { leaf =>
      val leafKey = s"$prefix.$leaf"
      layers.first(leafKey).map { case (source, _) =>
        ConfigProblem(leafKey, "is only valid for a prometheus-api metrics source", source)
      }
    } match {
      case Nil => ().validNel
      case first :: rest => NonEmptyList(first, rest).invalid[Unit]
    }

    val configuredAuthKeys =
      UpstreamAuthConfig.keysUnder(s"$prefix.auth").filter(layers.first(_).isDefined)
    val authRule = configuredAuthKeys match {
      case Nil => ().validNel
      case keys =>
        ConfigProblem(
          s"$prefix.auth.type",
          "authentication is only valid for a prometheus-api metrics source",
          firstSourceOf(layers, keys)
        ).invalidNel
    }

    val configuredTlsKeys = HttpTlsConfig.keysUnder(s"$prefix.tls").filter(layers.first(_).isDefined)
    val tlsRule = configuredTlsKeys match {
      case Nil => ().validNel
      case keys =>
        ConfigProblem(
          s"$prefix.tls",
          "TLS material is only valid for a prometheus-api metrics source",
          firstSourceOf(layers, keys)
        ).invalidNel
    }

    (scrapeRule, queryOnlyRule, authRule, tlsRule).mapN((_, _, _, _) => ())
  }
}
