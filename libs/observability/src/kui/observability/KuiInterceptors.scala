package kui.observability

import scala.util.control.NonFatal

import cats.effect.kernel.Async
import cats.syntax.all.*
import org.typelevel.otel4s.metrics.{Histogram, Meter}
import org.typelevel.otel4s.trace.Tracer
import org.typelevel.otel4s.{Attribute, Attributes}
import sttp.model.Header
import sttp.tapir.AnyEndpoint
import sttp.tapir.model.ServerRequest
import sttp.tapir.server.interceptor.metrics.MetricsRequestInterceptor
import sttp.tapir.server.interceptor.{Interceptor, RequestInterceptor}
import sttp.tapir.server.metrics.{EndpointMetric, Metric}
import sttp.tapir.server.tracing.otel4s.{Otel4sTracing, Otel4sTracingConfig}

/** The interceptors every KUI server installs, so no endpoint has to be instrumented by hand.
  *
  * The value of doing it here is that it cannot be forgotten. An endpoint added in M5 is traced and measured
  * because it is served, not because whoever wrote it remembered to wrap it — which means no feature can ship
  * unobservable, and there is no per-endpoint boilerplate to review.
  *
  * ==Order==
  *
  * Correlation, then tracing, then metrics. Each reason is specific:
  *
  *   - **correlation first**, because the id has to exist before anything else can record it. It is added to
  *     the request, so the tracer, the metrics and the error interceptor all read the same value rather than
  *     each inventing one;
  *   - **tracing outside metrics**, so that a request which fails inside the metrics layer is still inside a
  *     span, and so that a failed request still records its duration. If metrics wrapped tracing, the slowest
  *     and most interesting requests would be the ones that recorded nothing.
  *
  * ==What is not here==
  *
  * The error handling. `ErrorInterceptor` lives in `libs/http`, which depends on this module, so this module
  * cannot reach back for it. A composition root appends `ErrorInterceptor.interceptors(logger)` to this list;
  * that is also where request-error logging happens, in one place rather than two components logging the same
  * failure twice.
  */
object KuiInterceptors {

  /** Operation ids that are measured by their absence: a liveness probe every second would dominate the
    * duration histogram and tell nobody anything (HTTP-002).
    *
    * The exclusion is keyed on the endpoint's *operation id* and not on its path, because the path a probe is
    * finally served at is not the path its endpoint declares. `BasePath.prefixAll` prepends the configured
    * base path to every endpoint of a process, and the gateway mounts its own probes under `/api/v1`, so the
    * rendered template is `/kui/health/live` or `/api/v1/health/live` rather than `/health/live`. The
    * operation id is chosen by whoever declared the endpoint and no prefix can change it.
    */
  val UnmeasuredOperations: Set[String] = Set("health.live", "health.ready")

  /** The paths those operations are declared at, kept as a second net.
    *
    * An endpoint that somehow lost its operation id would otherwise fall back into the histogram. The match
    * is on the *end* of the rendered template, for the prefixing reason above.
    */
  val UnmeasuredRoutes: Set[String] = Set("/health/live", "/health/ready")

  /** Whether this endpoint's duration belongs in the histogram at all. */
  def isMeasured(endpoint: AnyEndpoint): Boolean =
    isMeasuredRoute(endpoint, routeLabel(endpoint))

  private def isMeasuredRoute(endpoint: AnyEndpoint, route: String): Boolean =
    !isUnmeasuredOperation(endpoint) && !isUnmeasuredRoute(route)

  private def isUnmeasuredOperation(endpoint: AnyEndpoint): Boolean =
    endpoint.info.name.exists(UnmeasuredOperations.contains)

  private def isUnmeasuredRoute(route: String): Boolean =
    UnmeasuredRoutes.exists(excluded => route == excluded || route.endsWith(excluded))

  /** The instrumentation interceptors, outermost first.
    *
    * @param serviceName
    *   the process's name, e.g. `kui-topic`. It becomes the `service` label on every metric and the context
    *   of every span name.
    */
  def serverInterceptors[F[_]: Async](
      telemetry: Telemetry[F],
      serviceName: String
  ): F[List[Interceptor[F]]] = {
    val context = contextOf(serviceName)
    val instrumentation = s"kui.$context"
    val serviceAttr = Attribute(MetricNames.Attr.Service, serviceName)
    val endpointCache = endpointMetaCache(serviceName, serviceAttr)

    for {
      tracer <- Async[F]
        .defer(telemetry.tracer(instrumentation))
        .recover { case NonFatal(_) => Tracer.noop[F] }
      meter <- Async[F]
        .defer(telemetry.meter(instrumentation))
        .recover { case NonFatal(_) => Meter.noop[F] }
      duration <- httpServerDurationWithCache[F](meter, serviceAttr, endpointCache)
    } yield List(
      correlationInterceptor[F],
      Otel4sTracing(tracingConfig[F](tracer, endpointCache)),
      new MetricsRequestInterceptor[F](List(duration), Seq.empty)
    )
  }

  /** `kui-topic` is the topic context. The prefix is stripped so a span reads `kui.topic.list` rather than
    * `kui.kui-topic.list`.
    */
  def contextOf(serviceName: String): String =
    serviceName.stripPrefix("kui-").stripPrefix("kui.")

  // ---------------------------------------------------------------------------------------------
  // Correlation
  // ---------------------------------------------------------------------------------------------

  /** Makes sure every request carries a correlation id before anything else looks at it.
    *
    * The id is added to the *request*, not stored beside it, so that everything downstream — including
    * `libs/http`'s error interceptor, which knows nothing about this module — reads the same value from the
    * same header. A caller's own id is kept when it is safe to echo; otherwise a fresh one is generated,
    * because a header goes back out in a response and into a log file.
    */
  def correlationInterceptor[F[_]: Async]: RequestInterceptor[F] =
    RequestInterceptor.transformServerRequest[F] { request =>
      val matching = request.headers.filter(_.is(Correlation.HeaderName))
      matching match {
        case Seq(single) if Correlation.accept(single.value).isDefined =>
          Async[F].pure(request)
        case Seq(first, rest*) =>
          Correlation.accept(first.value) match {
            case Some(id)
                if rest.nonEmpty && rest
                  .forall(h => Correlation.accept(h.value).exists(_.value == id.value)) =>
              Async[F].pure(withCorrelationHeader(request, id.value))
            case _ =>
              Correlation.newRandom[F].map(id => withCorrelationHeader(request, id.value))
          }
        case _ =>
          Correlation.newRandom[F].map(id => withCorrelationHeader(request, id.value))
      }
    }

  private def withCorrelationHeader(request: ServerRequest, id: String): ServerRequest = {
    val headers = request.headers.filterNot(_.is(Correlation.HeaderName)) :+
      Header(Correlation.HeaderName, id)
    request.withOverride(
      methodOverride = None,
      uriOverride = None,
      protocolOverride = None,
      connectionInfoOverride = None,
      pathSegmentsOverride = None,
      queryParametersOverride = None,
      headersOverride = Some(headers)
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Tracing
  // ---------------------------------------------------------------------------------------------

  private def tracingConfig[F[_]](
      tracer: Tracer[F],
      endpointCache: EndpointCache[CachedEndpointMeta]
  ): Otel4sTracingConfig[F] =
    Otel4sTracingConfig(
      tracer = tracer,
      spanNameFromEndpointAndAttributes = (request, endpoint) => {
        // Security (SEC-21): strip `url.query` and any query component of `url.full` from server
        // spans so sensitive query parameters (ksqlDB SQL statements, message filters, signed
        // cursors) never leak into OpenTelemetry trace collectors.
        val rawBase = Otel4sTracingConfig.Defaults.requestAttributes(request)
        val sanitized = rawBase.toList.flatMap { attr =>
          if attr.key.name == "url.query" then None
          else if attr.key.name == "url.full" then {
            val text = attr.value.toString
            val qIdx = text.indexOf('?')
            Some(Attribute("url.full", if qIdx >= 0 then text.substring(0, qIdx) else text))
          } else Some(attr)
        }
        val base = org.typelevel.otel4s.Attributes.fromSpecific(sanitized)
        val attributes =
          correlationIdOf(request).fold(base)(id => base + Attribute(ContextKeys.CorrelationId, id))
        (endpointCache.get(endpoint).spanName, attributes)
      }
    )

  /** `kui.<context>.<operation>` (PLAN §30).
    *
    * The operation comes from the endpoint's declared name — its OpenAPI operation id — because that is a
    * name a person chose for the thing the endpoint does, and it is already the name the generated
    * documentation uses. An endpoint with no name falls back to its method and path template, which is
    * unambiguous but reads like a URL rather than like an operation. The fallback is a safety net and not a
    * supported state: [[missingOperationIds]] is the check that keeps it unused.
    */
  def spanName(serviceName: String, endpoint: AnyEndpoint): String =
    spanNameFor(s"kui.${contextOf(serviceName)}.", endpoint, routeLabel(endpoint))

  private def spanNameFor(spanPrefix: String, endpoint: AnyEndpoint, route: => String): String =
    endpoint.info.name match {
      case Some(name) if name.startsWith("kui.") => name
      case Some(name) => s"$spanPrefix$name"
      case None => routeWithMethod(endpoint, route)
    }

  /** The endpoints that would use the fallback span name, so a service's own suite can fail on them.
    *
    * This is the guard OBS-002 asks for, and it is a function rather than a test here because the endpoints
    * it has to check belong to the services, not to this module. Each service asserts
    * `KuiInterceptors.missingOperationIds(myEndpoints) == Nil`.
    */
  def missingOperationIds(endpoints: List[AnyEndpoint]): List[String] =
    endpoints.filter(_.info.name.isEmpty).map(endpoint => routeOf(endpoint))

  // ---------------------------------------------------------------------------------------------
  // Metrics
  // ---------------------------------------------------------------------------------------------

  /** `kui.http.server.duration {service, route, status}`, in seconds.
    *
    * Seconds rather than milliseconds because that is the OpenTelemetry convention for a duration, and a
    * dashboard that mixes the two units produces numbers that are wrong by a thousand without looking wrong.
    *
    * The route label is the *path template* (`/clusters/{clusterId}/topics`) and never the actual path. A
    * label whose value is user data — a cluster id, a topic name — turns one metric into thousands of time
    * series, which is the classic way to take a monitoring system down.
    */
  def httpServerDuration[F[_]: Async](
      meter: Meter[F],
      serviceName: String
  ): F[Metric[F, Histogram[F, Double]]] = {
    val serviceAttr = Attribute(MetricNames.Attr.Service, serviceName)
    httpServerDurationWithCache[F](
      meter,
      serviceAttr,
      endpointMetaCache(serviceName, serviceAttr)
    )
  }

  private def httpServerDurationWithCache[F[_]: Async](
      meter: Meter[F],
      serviceAttr: Attribute[String],
      endpointCache: EndpointCache[CachedEndpointMeta]
  ): F[Metric[F, Histogram[F, Double]]] =
    Async[F]
      .defer(
        meter
          .histogram[Double](MetricNames.HttpServerDuration)
          .withUnit("s")
          .withDescription("How long KUI took to answer an HTTP request")
          .create
      )
      .recoverWith { case NonFatal(_) =>
        Meter.noop[F].histogram[Double](MetricNames.HttpServerDuration).create
      }
      .map { histogram =>
        Metric[F, Histogram[F, Double]](
          histogram,
          (_, instrument, _) =>
            Async[F].monotonic.map { startedAt =>
              EndpointMetric[F]()
                .onResponseHeaders((endpoint, response) =>
                  record(instrument, serviceAttr, endpointCache, endpoint, response.code.code, startedAt)
                )
                // An exception that escaped the endpoint still took time, and it is the case an
                // operator most wants in the histogram. Without this the p99 would improve every
                // time the service broke.
                .onException((endpoint, _) =>
                  record(instrument, serviceAttr, endpointCache, endpoint, 500, startedAt)
                )
            }
        )
      }

  private def record[F[_]: Async](
      histogram: Histogram[F, Double],
      serviceAttr: Attribute[String],
      endpointCache: EndpointCache[CachedEndpointMeta],
      endpoint: AnyEndpoint,
      status: Int,
      startedAt: scala.concurrent.duration.FiniteDuration
  ): F[Unit] = {
    val meta = endpointCache.get(endpoint)
    if !meta.measured then Async[F].unit
    else {
      val attributes =
        if status == 200 then meta.okAttrs
        else Attributes(serviceAttr, meta.routeAttr, statusAttr(status))

      Async[F].monotonic.flatMap { endedAt =>
        Async[F]
          .defer(
            histogram.record(
              math.max(0L, (endedAt - startedAt).toNanos).toDouble / 1e9,
              attributes
            )
          )
          .recover { case NonFatal(_) => () }
      }
    }
  }

  private val MinCachedStatus: Int = 100
  private val MaxCachedStatus: Int = 599

  private val StatusAttributes: Array[Attribute[Long]] =
    Array.tabulate(MaxCachedStatus - MinCachedStatus + 1)(i =>
      Attribute(MetricNames.Attr.Status, (MinCachedStatus + i).toLong)
    )

  private def statusAttr(status: Int): Attribute[Long] =
    if status >= MinCachedStatus && status <= MaxCachedStatus then StatusAttributes(status - MinCachedStatus)
    else Attribute(MetricNames.Attr.Status, status.toLong)

  final private case class CachedEndpointMeta(
      measured: Boolean,
      routeAttr: Attribute[String],
      okAttrs: Attributes,
      spanName: String
  )

  private def endpointMetaCache(
      serviceName: String,
      serviceAttr: Attribute[String]
  ): EndpointCache[CachedEndpointMeta] = {
    val spanPrefix = s"kui.${contextOf(serviceName)}."
    new EndpointCache[CachedEndpointMeta]()(endpoint =>
      computeEndpointMeta(endpoint, serviceAttr, spanPrefix)
    )
  }

  private def computeEndpointMeta(
      endpoint: AnyEndpoint,
      serviceAttr: Attribute[String],
      spanPrefix: String
  ): CachedEndpointMeta = {
    val route = routeLabel(endpoint)
    val measured = isMeasuredRoute(endpoint, route)
    val routeAttr = Attribute(MetricNames.Attr.Route, route)
    val okAttrs = Attributes(serviceAttr, routeAttr, statusAttr(200))
    CachedEndpointMeta(measured, routeAttr, okAttrs, spanNameFor(spanPrefix, endpoint, route))
  }

  /** The path template, with query parameters left out.
    *
    * Tapir renders query parameters into the template by default. In a metric label that is wrong twice: the
    * label stops being the path, and it stops matching [[UnmeasuredRoutes]], so an excluded endpoint that
    * grew a query parameter would quietly start being measured again (see [[isMeasured]]).
    */
  def routeLabel(endpoint: AnyEndpoint): String =
    endpoint.showPathTemplate(showQueryParam = None)

  private def routeWithMethod(endpoint: AnyEndpoint, route: String): String =
    s"${endpoint.method.map(_.method).getOrElse("*")} $route"

  private def routeOf(endpoint: AnyEndpoint): String =
    routeWithMethod(endpoint, routeLabel(endpoint))

  /** The request's correlation id, after [[correlationInterceptor]] has run. */
  def correlationIdOf(request: ServerRequest): Option[String] =
    request.header(Correlation.HeaderName)
}
