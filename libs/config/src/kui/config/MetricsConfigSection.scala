package kui.config

import java.net.URI
import java.util.Locale

import scala.concurrent.duration.FiniteDuration

import cats.data.NonEmptyList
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

  private val MetricsSourceQueryLeafPaths: Set[String] = Set(
    "queryTimeout",
    "maxConcurrentQueries",
    "maxSeriesPerQuery",
    "maxPointsPerSeries",
    "maxResponseBytes",
    "maxCacheBytes",
    "cacheTtl",
    "staleTtl"
  )

  private val MetricsSourceEnvLeafPaths: Set[String] = Set(
    "url",
    "kind",
    "callTimeout",
    "queryTimeout",
    "maxConcurrentQueries",
    "maxSeriesPerQuery",
    "maxPointsPerSeries",
    "maxResponseBytes",
    "maxCacheBytes",
    "cacheTtl",
    "staleTtl",
    "auth.type",
    "auth.username",
    "auth.password",
    "auth.token",
    "auth.tokenEndpoint",
    "auth.clientId",
    "auth.clientSecret",
    "auth.scope"
  ) ++ HttpTlsConfig.keysUnder("tls")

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

  def decode[F[_]: Async](layers: Layers, policy: UrlPolicy): F[Problems[MetricsConfig]] =
    for {
      scrapeInterval <- read[F, FiniteDuration](
        field(
          "kui.metrics.scrapeInterval",
          s"a duration between ${MetricsConfig.MinScrapeInterval} and ${MetricsConfig.MaxScrapeInterval}",
          readBoundedDuration(MetricsConfig.MinScrapeInterval, MetricsConfig.MaxScrapeInterval),
          MetricsConfig.DefaultScrapeInterval
        ),
        layers
      )
      retention <- read[F, FiniteDuration](
        field(
          "kui.metrics.retention",
          s"a duration between ${MetricsConfig.MinRetention} and ${MetricsConfig.MaxRetention}",
          readBoundedDuration(MetricsConfig.MinRetention, MetricsConfig.MaxRetention),
          MetricsConfig.DefaultRetention
        ),
        layers
      )
      maxSamples <- read[F, Int](
        field(
          "kui.metrics.maxSamplesPerSeries",
          s"a whole number between ${MetricsConfig.MinSamplesPerSeries} and " +
            s"${MetricsConfig.MaxSamplesPerSeries}",
          readBoundedInt(MetricsConfig.MinSamplesPerSeries, MetricsConfig.MaxSamplesPerSeries),
          MetricsConfig.DefaultMaxSamplesPerSeries
        ),
        layers
      )
      sources <- decodeMetricsSources[F](layers, policy)
      rules = checkMetricsRules(layers)
    } yield (scrapeInterval, retention, maxSamples, sources, rules).mapN(
      (interval, window, cap, addresses, _) => MetricsConfig(interval, window, cap, addresses)
    )

  private def decodeMetricsSources[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy
  ): F[Problems[Map[ClusterId, MetricsSourceSettings]]] =
    layers
      .mapMembersOf(MetricsSourcesPrefix, MetricsSourceEnvLeafPaths)
      .toList
      .sorted
      .traverse(name => decodeMetricsSource[F](layers, policy, name))
      .map(_.sequence.map(_.toMap))

  private def decodeMetricsSource[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      name: String
  ): F[Problems[(ClusterId, MetricsSourceSettings)]] = {
    val prefix = s"$MetricsSourcesPrefix.$name"
    for {
      url <- read[F, SafeUrl](
        Field(
          s"$prefix.url",
          "an http or https URL this deployment is allowed to call, such as http://broker-1:9404/metrics",
          readMetricsSourceUrl(policy),
          None,
          secret = true
        ),
        layers
      )
      kind <- read[F, MetricsSourceKind](
        field(
          s"$prefix.kind",
          MetricsSourceKind.All.map(_.wireName).mkString(" or "),
          readMetricsSourceKind,
          MetricsSourceKind.Prometheus
        ),
        layers
      )
      callTimeout <- read[F, FiniteDuration](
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
      budgets <- decodeQueryBudgets[F](layers, prefix)
      auth <- decodeMetricsSourceAuth[F](layers, policy, prefix)
      tls <- decodeMetricsSourceTls[F](layers, prefix)
      id = ClusterId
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
    } yield (id, url, kind, callTimeout, budgets, auth, tls)
      .mapN { (clusterId, address, protocol, callBudget, queryBudgets, credentials, tlsConfig) =>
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
      .andThen { case pair @ (_, source) => validateMetricsSourceSecurity(layers, prefix, source).as(pair) }
  }

  private def decodeQueryBudgets[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[QueryBudgets]] =
    for {
      queryTimeout <- read[F, FiniteDuration](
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
      maxConcurrentQueries <- read[F, Int](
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
      maxSeriesPerQuery <- read[F, Int](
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
      maxPointsPerSeries <- read[F, Int](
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
      maxResponseBytes <- read[F, Int](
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
      maxCacheBytes <- read[F, Int](
        field(
          s"$prefix.maxCacheBytes",
          s"a whole number between ${MetricsSourceSettings.MinCacheBytes} and " +
            s"${MetricsSourceSettings.MaxCacheBytes}",
          readBoundedInt(MetricsSourceSettings.MinCacheBytes, MetricsSourceSettings.MaxCacheBytes),
          MetricsSourceSettings.DefaultMaxCacheBytes
        ),
        layers
      )
      cacheTtl <- read[F, FiniteDuration](
        field(
          s"$prefix.cacheTtl",
          s"a duration between ${MetricsSourceSettings.MinCacheTtl} and " +
            s"${MetricsSourceSettings.MaxCacheTtl}",
          readBoundedDuration(MetricsSourceSettings.MinCacheTtl, MetricsSourceSettings.MaxCacheTtl),
          MetricsSourceSettings.DefaultCacheTtl
        ),
        layers
      )
      staleTtl <- read[F, FiniteDuration](
        field(
          s"$prefix.staleTtl",
          s"a duration between ${MetricsSourceSettings.MinStaleTtl} and " +
            s"${MetricsSourceSettings.MaxStaleTtl}",
          readBoundedDuration(MetricsSourceSettings.MinStaleTtl, MetricsSourceSettings.MaxStaleTtl),
          MetricsSourceSettings.DefaultStaleTtl
        ),
        layers
      )
    } yield (
      queryTimeout,
      maxConcurrentQueries,
      maxSeriesPerQuery,
      maxPointsPerSeries,
      maxResponseBytes,
      maxCacheBytes,
      cacheTtl,
      staleTtl
    ).mapN(QueryBudgets.apply)

  private def effectiveSourceKind(layers: Layers, prefix: String): Option[MetricsSourceKind] =
    effectiveValue(layers, s"$prefix.kind", readMetricsSourceKind, MetricsSourceKind.Prometheus)

  private def decodeMetricsSourceAuth[F[_]: Async](
      layers: Layers,
      policy: UrlPolicy,
      prefix: String
  ): F[Problems[UpstreamAuthConfig]] =
    effectiveSourceKind(layers, prefix) match {
      case Some(MetricsSourceKind.PrometheusApi) =>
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
      case _ => Async[F].pure(UpstreamAuthConfig.Anonymous.validNel)
    }

  private def decodeMetricsSourceTls[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[HttpTlsConfig]] =
    effectiveSourceKind(layers, prefix) match {
      case Some(MetricsSourceKind.PrometheusApi) => decodeHttpTls[F](layers, s"$prefix.tls")
      case _ => Async[F].pure(HttpTlsConfig.Default.validNel)
    }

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
  ): F[Problems[HttpTrustStore]] =
    for {
      format <- readHttpStoreFormat[F](layers, s"$prefix.type")
      location <- readOptional[F, String](
        field(s"$prefix.location", "a non-empty readable path", readNonEmpty),
        layers
      )
      inline <- readOptionalUpstreamSecret[F](layers, s"$prefix.inline")
      password <- readUpstreamSecret[F](layers, s"$prefix.password")
      material = httpStoreMaterial(layers, prefix, location, inline)
    } yield (material, password, format).mapN(HttpTrustStore.apply)

  private def decodeHttpKeyStore[F[_]: Async](
      layers: Layers,
      prefix: String
  ): F[Problems[HttpKeyStore]] =
    for {
      format <- readHttpStoreFormat[F](layers, s"$prefix.type")
      location <- readOptional[F, String](
        field(s"$prefix.location", "a non-empty readable path", readNonEmpty),
        layers
      )
      inline <- readOptionalUpstreamSecret[F](layers, s"$prefix.inline")
      password <- readUpstreamSecret[F](layers, s"$prefix.password")
      keyPassword <- readUpstreamSecret[F](layers, s"$prefix.keyPassword")
      material = httpStoreMaterial(layers, prefix, location, inline)
    } yield (material, password, keyPassword, format).mapN(HttpKeyStore.apply)

  private def readHttpStoreFormat[F[_]: Async](layers: Layers, key: String): F[Problems[HttpStoreFormat]] =
    read[F, HttpStoreFormat](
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

  private def validateMetricsSourceSecurity(
      layers: Layers,
      prefix: String,
      source: MetricsSourceSettings
  ): Problems[Unit] =
    source.kind match {
      case MetricsSourceKind.PrometheusApi =>
        val uri = URI.create(source.url.value)
        val urlSource = sourceOf(layers, s"$prefix.url")
        val baseRule = prometheusBaseUrlProblem(uri).fold(().validNel[ConfigProblem]) { problem =>
          ConfigProblem(s"$prefix.url", problem, urlSource).invalidNel
        }
        val secure = Option(uri.getScheme).exists(_.equalsIgnoreCase("https"))
        val requiresHttps = source.auth match {
          case UpstreamAuthConfig.Anonymous => source.tls != HttpTlsConfig.Default
          case _ => true
        }
        val transportRule =
          if !requiresHttps || secure then ().validNel
          else
            ConfigProblem(
              s"$prefix.url",
              "must use HTTPS when authentication or custom TLS material is configured",
              urlSource
            ).invalidNel
        (baseRule, transportRule).mapN((_, _) => ())

      case _ => ().validNel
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

  /** Cross-field rules of `kui.metrics.*`, evaluated directly against the layers. */
  private def checkMetricsRules(layers: Layers): Problems[Unit] = {
    val scrapeInterval = effectiveDuration(
      layers,
      "kui.metrics.scrapeInterval",
      MetricsConfig.MinScrapeInterval,
      MetricsConfig.MaxScrapeInterval,
      MetricsConfig.DefaultScrapeInterval
    )
    val retention = effectiveDuration(
      layers,
      "kui.metrics.retention",
      MetricsConfig.MinRetention,
      MetricsConfig.MaxRetention,
      MetricsConfig.DefaultRetention
    )

    val windowRule = checkRetentionWindow(layers, scrapeInterval, retention)
    val budgetRules = layers
      .mapMembersOf(MetricsSourcesPrefix, MetricsSourceEnvLeafPaths)
      .toList
      .sorted
      .map(name => checkSourceRules(layers, scrapeInterval, name))
      .sequence_

    (windowRule, budgetRules).mapN((_, _) => ())
  }

  private def checkRetentionWindow(
      layers: Layers,
      scrapeInterval: Option[FiniteDuration],
      retention: Option[FiniteDuration]
  ): Problems[Unit] =
    (scrapeInterval, retention) match {
      case (Some(interval), Some(window)) if window < interval =>
        ConfigProblem(
          "kui.metrics.retention",
          s"($window) must not be shorter than kui.metrics.scrapeInterval ($interval); a window that ends " +
            "before the next sample arrives retains nothing and every chart would be empty",
          sourceOf(layers, "kui.metrics.retention")
        ).invalidNel
      case _ => ().validNel
    }

  private def checkSourceRules(
      layers: Layers,
      scrapeInterval: Option[FiniteDuration],
      name: String
  ): Problems[Unit] = {
    val prefix = s"$MetricsSourcesPrefix.$name"
    val callTimeout = effectiveDuration(
      layers,
      s"$prefix.callTimeout",
      MetricsSourceSettings.MinCallTimeout,
      MetricsSourceSettings.MaxCallTimeout,
      MetricsSourceSettings.DefaultCallTimeout
    )
    effectiveSourceKind(layers, prefix) match {
      case Some(MetricsSourceKind.PrometheusApi) => checkPrometheusApiRules(layers, prefix, callTimeout)
      case Some(_) => checkExpositionSourceRules(layers, prefix, scrapeInterval, callTimeout)
      case None => ().validNel
    }
  }

  private def checkPrometheusApiRules(
      layers: Layers,
      prefix: String,
      callTimeout: Option[FiniteDuration]
  ): Problems[Unit] = {
    val callKey = s"$prefix.callTimeout"
    val queryKey = s"$prefix.queryTimeout"
    val queryTimeout = effectiveDuration(
      layers,
      queryKey,
      MetricsSourceSettings.MinQueryTimeout,
      MetricsSourceSettings.MaxQueryTimeout,
      MetricsSourceSettings.DefaultQueryTimeout
    )
    val cacheKey = s"$prefix.cacheTtl"
    val cacheTtl = effectiveDuration(
      layers,
      cacheKey,
      MetricsSourceSettings.MinCacheTtl,
      MetricsSourceSettings.MaxCacheTtl,
      MetricsSourceSettings.DefaultCacheTtl
    )
    val staleKey = s"$prefix.staleTtl"
    val staleTtl = effectiveDuration(
      layers,
      staleKey,
      MetricsSourceSettings.MinStaleTtl,
      MetricsSourceSettings.MaxStaleTtl,
      MetricsSourceSettings.DefaultStaleTtl
    )

    val queryRule = (queryTimeout, callTimeout) match {
      case (Some(query), Some(call)) if query >= call =>
        ConfigProblem(
          queryKey,
          s"($query) must be shorter than $callKey ($call)",
          sourceOf(layers, queryKey)
        ).invalidNel
      case _ => ().validNel
    }
    val staleRule = (cacheTtl, staleTtl) match {
      case (Some(fresh), Some(stale)) if stale < fresh =>
        ConfigProblem(
          staleKey,
          s"($stale) must not be shorter than $cacheKey ($fresh)",
          sourceOf(layers, staleKey)
        ).invalidNel
      case _ => ().validNel
    }
    (queryRule, staleRule).mapN((_, _) => ())
  }

  private def checkExpositionSourceRules(
      layers: Layers,
      prefix: String,
      scrapeInterval: Option[FiniteDuration],
      callTimeout: Option[FiniteDuration]
  ): Problems[Unit] = {
    val callKey = s"$prefix.callTimeout"
    val scrapeRule = (scrapeInterval, callTimeout) match {
      case (Some(interval), Some(budget)) if budget >= interval =>
        val origin =
          if layers.first("kui.metrics.scrapeInterval").isDefined then ""
          else ", which is the default"
        ConfigProblem(
          callKey,
          s"($budget) must be shorter than kui.metrics.scrapeInterval " +
            s"($interval$origin); a scrape that outlives its interval overlaps the next one",
          sourceOf(layers, callKey)
        ).invalidNel
      case _ => ().validNel
    }

    val queryOnlyRule = MetricsSourceQueryLeafPaths.toList.sorted.flatMap { leaf =>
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
