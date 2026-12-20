package kui.gateway.app

import java.time.Instant

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.StreamBackend
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.interceptor.Interceptor

import kui.config.{HttpTlsConfig, PrincipalKeyConfig, UpstreamServiceConfig}
import kui.gateway.api.auth.{BrowserOidcState, EdgeRateLimiter, SessionMiddleware}
import kui.gateway.api.client.SttpServiceClient
import kui.gateway.api.openapi.DocsRoutes
import kui.gateway.api.routing.{ContractRouting, PolicyRbacPreCheck, RbacPreCheck, ServiceContracts}
import kui.gateway.api.search.{GroupSearchSource, SubjectSearchSource, TopicSearchSource}
import kui.gateway.api.{
  CapabilityRoutes,
  ClusterOverviewRoutes,
  EdgeHeaders,
  GatewayApi,
  InfoRoutes,
  SearchRoutes,
  StreamRoutes,
  TopicOverviewRoutes
}
import kui.gateway.application.GatewayServices
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  CircuitFeed,
  ReadinessPoller,
  RegistryConfig,
  Trigger
}
import kui.gateway.application.client.{CapabilityReportingServiceClient, ServiceClient, ServiceClients}
import kui.gateway.application.cluster.ClusterOverviewUseCase
import kui.gateway.application.search.{SearchSource, SearchUseCase}
import kui.gateway.application.session.{InMemorySessionStore, SessionConfig, SessionStore, SessionSweep}
import kui.gateway.application.topic.{ConsumerGroupsSource, TopicOverviewUseCase}
import kui.http.health.ReadinessCheck
import kui.http.principal.ProcessPrincipalCodec
import kui.http.sse.{Sse, SseConfig}
import kui.http.upstream.HttpTls
import kui.http.{BasePath, Cors, ErrorInterceptor}
import kui.kernel.{ClusterId, ServiceId}
import kui.observability.{KuiInterceptors, Telemetry}
import kui.security.rbac.ClusterFlags
import kui.security.{JwsPrincipalCodec, PrincipalCodec, SigningKey}

/** Everything a gateway needs in order to be served, with no listener started.
  *
  * Stopping one step short of a running server is what lets the all-in-one deployment (AIO-001) reuse this:
  * it takes these routes, adds the routes of every in-process service, and starts a single listener over the
  * lot. If `make` bound a port, the all-in-one would have to either start twelve servers or reimplement the
  * assembly.
  *
  * @param routes
  *   the endpoints, in match order, with `/api/v1` already applied but not the deployment's base path — that
  *   is `KuiServer`'s job, applied once over whatever list it is finally given
  * @param interceptors
  *   the cross-cutting chain, outermost first
  * @param readiness
  *   the checks behind `/api/v1/health/ready`, exposed so that a composition root that adds upstreams can add
  *   their checks too
  * @param fillableTopicSections
  *   which sections of the topic-page aggregation this assembled gateway can actually fill, read from the
  *   sources that were wired rather than from a list somebody maintains. It is reported because the
  *   alternative is unobservable: a section whose source was never registered answers `not_configured`, which
  *   is indistinguishable from a section this build was never meant to serve, and that is exactly how the
  *   Consumers tab shipped empty against a healthy consumer service
  */
final case class GatewayServer[F[_]](
    routes: List[ServerEndpoint[Fs2Streams[F], F]],
    interceptors: List[Interceptor[F]],
    readiness: List[ReadinessCheck[F]],
    fillableTopicSections: Set[String]
)

/** The gateway's composition root (ADR-010).
  *
  * It is the only place in the gateway that constructs anything concrete. Every layer below it takes its
  * collaborators as constructor parameters, which is what makes them testable with hand-written fakes rather
  * than with a mocking framework, and what makes this file the one place to look to find out what is actually
  * wired to what.
  */
object GatewayWiring {

  /** Builds the gateway.
    *
    * ==It has no mandatory upstream, and that is a requirement rather than an accident==
    *
    * Nothing in here fails because a service is unreachable, and nothing in here waits for one. The gateway
    * is Core tier (PLAN §15): when it is down the browser has nowhere to go and shows the single full-screen
    * "cannot reach gateway" state (UI-011), so a gateway that refused to start until the schema service
    * answered would convert one optional service's outage into a total blackout — precisely when an operator
    * most needs a working UI to see what is wrong. Upstreams are polled after startup and their absence is
    * reported as capability state (GW-003), never as a failure to boot.
    *
    * ==Interceptor order==
    *
    * The chain is the edge policy, then instrumentation, then error handling, and each position is load
    * bearing:
    *
    *   1. CORS outermost when a deployment has enabled it, because a preflight `OPTIONS` has to be answered
    *      before anything tries to route it. It is off by default and the shipped deployment serves the shell
    *      from this same origin, so most installations have no CORS layer at all (ADR-019).
    *   1. `EdgeHeaders` next, because it decides what everything else is even allowed to see. If tracing ran
    *      ahead of it, a span would carry a correlation id a browser chose (ADR-040). `Cookie` is not an
    *      `X-Kui-*` header, so it survives this step untouched for the session middleware to read.
    *   1. `SessionMiddleware` next: attaches a session (creating one if the request had none) and, on a
    *      mutation, applies the CSRF verdict before any endpoint's own logic runs (ADR-019). This has to sit
    *      ahead of tracing and metrics for the same reason `EdgeHeaders` sits ahead of it — a request CSRF
    *      rejects should not be traced as if some endpoint's logic had run at all.
    *   1. `KuiInterceptors` next: correlation, tracing, metrics, in that order, so that a failing request is
    *      still inside a span and still records its duration.
    *   1. `ErrorInterceptor` last, so it is innermost and sees the failure closest to where it happened. It
    *      is appended here rather than inside `KuiInterceptors` because `libs/http` depends on
    *      `libs/observability` and so the dependency cannot point the other way.
    */
  def make[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, GatewayServer[F]] =
    over[F](config, telemetry, logger, httpUpstreams[F](config, telemetry, logger))

  /** The distributed gateway process, over the principal codec [[processPrincipals]] decided on.
    *
    * This is what `Main` runs. The three-argument [[make]] keeps its permissive fallback — an unsigned codec,
    * announced in the log — for the callers that predate the process rule; a process that may actually reach
    * a service over the network decides its codec once, up front, the way every service's `ServiceMain` does,
    * and refuses to start when it has no keys and no deliberate escape hatch.
    *
    * @param principals
    *   the codec the gateway signs every upstream call with. It is a value rather than a `Resource` because
    *   the caller owns its lifetime: the unsigned codec's repeating warning has to outlive this resource and
    *   the listener built over it, not just the wiring.
    */
  def make[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      principals: PrincipalCodec[F]
  ): Resource[F, GatewayServer[F]] =
    over[F](config, telemetry, logger, httpUpstreams[F](config, telemetry, logger, principals))

  /** The same gateway, over whichever set of service clients the composition root hands it.
    *
    * This is the seam ADR-005 needs and ADR-010 asks every service to expose. The distributed process builds
    * `httpUpstreams`; the all-in-one process (AIO-001) builds in-process clients over the very same services'
    * server logic. Everything after this parameter — the registry, the readiness poller, the circuit feed,
    * the contract-derived proxy routes, the merged documentation — is the same code in both shapes, because
    * there is only one copy of it and both callers reach it through here.
    *
    * @param clients
    *   one client per service this deployment can reach. A `Resource` rather than a value because the HTTP
    *   shape owns a connection pool and a circuit breaker that have to be released; the in-process shape
    *   hands over a `Resource.pure`.
    */
  def over[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      clients: Resource[F, ServiceClients[F]]
  ): Resource[F, GatewayServer[F]] =
    over[F](config, telemetry, logger, clients, clusterFlagsFor = None)

  /** [[over]] with an optional live `clusterFlagsFor` lookup for edge RBAC read-only enforcement.
    *
    * When `None`, falls back to the static `config.clusterFlags` snapshot derived at startup. Composition
    * roots with a live cluster registry (such as all-in-one mode) pass a lookup backed by the live resolved
    * profiles so runtime `readOnly` toggles take effect immediately at the gateway edge.
    */
  def over[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      clients: Resource[F, ServiceClients[F]],
      clusterFlagsFor: Option[ClusterId => F[ClusterFlags]]
  ): Resource[F, GatewayServer[F]] = {
    val flagsLookup: ClusterId => F[ClusterFlags] =
      clusterFlagsFor.getOrElse(cluster =>
        Async[F].pure(config.clusterFlags.getOrElse(cluster, ClusterFlags.Writable))
      )
    val rbac = new PolicyRbacPreCheck[F](config.rbac, flagsLookup, logger)

    for {
      edgeAuth <- wireEdgeAuth[F](config, logger)
      resolvedClients <- clients
      capabilities <- wireCapabilities[F](config, resolvedClients, telemetry, logger)
      requestClients = CapabilityReportingServiceClient.wrapAll[F](resolvedClients, capabilities.signals)
      aggregations <- wireAggregations[F](config, requestClients, capabilities, rbac, telemetry, logger)
      server <- assembleServer[F](
        config,
        requestClients,
        edgeAuth,
        capabilities,
        aggregations,
        rbac,
        telemetry,
        logger
      )
    } yield server
  }

  final private case class EdgeAuth[F[_]](
      sessions: SessionStore[F],
      loginLimiter: EdgeRateLimiter[F],
      sessionCreationLimiter: EdgeRateLimiter[F],
      oidcStates: BrowserOidcState[F]
  )

  final private case class Capabilities[F[_]](
      registry: CapabilityRegistry[F],
      signals: CapabilitySignals[F],
      trigger: Trigger[F],
      routed: List[ServiceId]
  )

  final private case class Aggregations[F[_]](
      routes: List[ServerEndpoint[Fs2Streams[F], F]],
      identity: Option[ServiceClient[F]],
      fillableTopicSections: Set[String]
  )

  private def wireEdgeAuth[F[_]: Async](
      config: GatewayServiceConfig,
      logger: StructuredLogger[F]
  ): Resource[F, EdgeAuth[F]] =
    for {
      _ <- Resource.eval(warnIfInsecureCookies[F](logger, config))
      _ <- Resource.eval(warnIfRiskyRbacPatterns[F](logger, config))
      sessions <- InMemorySessionStore.resource[F](SessionConfig.Default)
      _ <- SessionSweep.resource[F](sessions, SessionConfig.Default.sweepInterval, logger)
      loginLimiter <- Resource.eval(EdgeRateLimiter.make[F]())
      sessionCreationLimiter <- Resource.eval(EdgeRateLimiter.make[F]())
      oidcStates <- Resource.eval(BrowserOidcState.make[F]())
    } yield EdgeAuth(sessions, loginLimiter, sessionCreationLimiter, oidcStates)

  private def wireCapabilities[F[_]: Async](
      config: GatewayServiceConfig,
      clients: ServiceClients[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, Capabilities[F]] = {
    // The service list comes from the clients rather than from `config.gateway.services`, because those
    // two are the same list only in the distributed shape. All-in-one configures no upstream URLs at all
    // and still reaches every service, so reading the configuration here would report a deployment that
    // works perfectly as one that knows about nothing.
    val routed = clients.all.map(_.service)
    for {
      registry <- CapabilityRegistry.resource[F](RegistryConfig.Default, telemetry, logger)
      signals <- Resource.eval(CapabilitySignals.make[F](RegistryConfig.Default, registry, routed))
      // Start the circuit feed before the readiness poller so initial circuit transitions cannot be missed.
      _ <- CircuitFeed.resource[F](clients, signals, logger)
      trigger <- ReadinessPoller.resource[F](
        clients,
        signals,
        config.gateway.readinessInterval,
        logger
      )
      _ <- Resource.eval(registry.attachProbe(trigger.probe))
    } yield Capabilities(registry, signals, trigger, routed)
  }

  private def wireAggregations[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      clients: ServiceClients[F],
      capabilities: Capabilities[F],
      rbac: RbacPreCheck[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, Aggregations[F]] = {
    val clusterClient = clients.get(ClusterServiceId)
    val topicClient = clients.get(TopicServiceId)
    val consumerClient = clients.get(ConsumerServiceId)
    val overviewSources = ConsumerGroupsSource.sources[F](consumerClient)
    val searchSources = SearchUseCase.Services.flatMap(clients.get).flatMap(searchSourceOf[F])
    val search = clusterClient.map(SearchUseCase.of[F](_, searchSources))
    val identity = clients.get(IdentityServiceId)

    for {
      overview <- clusterClient.traverse(
        ClusterOverviewUseCase.resource[F](
          _,
          capabilities.registry,
          capabilities.signals,
          logger,
          topics = topicClient,
          groups = consumerClient,
          rbac = config.rbac
        )
      )
      topicOverview <- topicClient.traverse(
        TopicOverviewUseCase.resource[F](_, capabilities.signals, telemetry, overviewSources)
      )
    } yield Aggregations(
      routes = overview.toList.flatMap(ClusterOverviewRoutes[F](_)) ++
        topicOverview.toList.flatMap(TopicOverviewRoutes[F](_, rbac)) ++
        search.toList.flatMap(SearchRoutes[F](_)) ++
        StreamRoutes.mountAll[F](clients, rbac, capabilities.signals),
      identity = identity,
      fillableTopicSections =
        TopicOverviewUseCase.fillable[F](overviewSources, hasTopicClient = topicClient.isDefined)
    )
  }

  private def assembleServer[F[_]: {Async, Parallel}](
      config: GatewayServiceConfig,
      clients: ServiceClients[F],
      edgeAuth: EdgeAuth[F],
      capabilities: Capabilities[F],
      aggregations: Aggregations[F],
      rbac: RbacPreCheck[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, GatewayServer[F]] = {
    val readiness = readinessChecks[F]
    val normalizedBasePath = BasePath.normalize(config.server.basePath)

    for {
      docs <- Resource.eval(
        Async[F].fromEither(
          DocsRoutes
            .document[F](capabilities.routed, List(publicBaseUrl(config)))
            .leftMap(BadContract.apply)
        )
      )
      proxied <- Resource.eval(
        Async[F].fromEither(proxyRoutes[F](clients, capabilities.signals, rbac).leftMap(BadContract.apply))
      )
      capabilityInstruments <- Resource.eval(Sse.instruments[F](telemetry, CapabilityRoutes.EventName))
      instrumentation <- Resource.eval(
        KuiInterceptors.serverInterceptors[F](telemetry, GatewayApi.ServiceName)
      )
    } yield GatewayServer(
      routes = GatewayApi.routes[F](
        config.view,
        readiness,
        edgeAuth.sessions,
        CapabilityRoutes[F](
          capabilities.registry,
          capabilities.trigger,
          capabilityInstruments,
          logger,
          SseConfig.default,
          config.rbac
        ) ++
          aggregations.routes ++
          proxied ++
          DocsRoutes[F](docs, normalizedBasePath),
        aggregations.identity,
        routedServices = Some(capabilities.routed),
        loginLimiter = Some(edgeAuth.loginLimiter),
        oidcStates = Some(edgeAuth.oidcStates)
      ),
      interceptors = Cors.interceptor[F](config.gateway.cors).toList ++
        EdgeHeaders.interceptors[F] ++
        SessionMiddleware.interceptors[F](
          edgeAuth.sessions,
          logger,
          normalizedBasePath,
          secureCookies = !config.gateway.devInsecureCookies,
          authenticationRequired = config.auth.authType != kui.config.AuthType.Disabled,
          trustedProxies = config.auth.trustedProxies,
          creationLimiter = Some(edgeAuth.sessionCreationLimiter)
        ) ++
        instrumentation ++
        ErrorInterceptor.interceptors[F](logger),
      readiness = readiness,
      fillableTopicSections = aggregations.fillableTopicSections
    )
  }

  /** The prominent warning ADR-019 requires whenever `server.devInsecureCookies` strips `Secure` off the
    * session cookie. It is a `WARN` and not a `DEBUG` on purpose: it is the one line in a deployment's log
    * that says its session cookie can be read by anyone on the same network, and it must be visible without
    * anyone having had to turn on verbose logging first to notice.
    */
  def warnIfInsecureCookies[F[_]: cats.Applicative](
      logger: StructuredLogger[F],
      config: GatewayServiceConfig
  ): F[Unit] =
    if config.gateway.devInsecureCookies then
      logger.warn(
        "server.devInsecureCookies=true: the session cookie is served without Secure. " +
          "This is meant for local development over plain HTTP only and must never be set in a " +
          "deployment reachable over the network."
      )
    else cats.Applicative[F].unit

  /** Emits startup diagnostic warnings for any ReDoS-prone RBAC regular expressions in `config.rbac`. */
  def warnIfRiskyRbacPatterns[F[_]: cats.Applicative](
      logger: StructuredLogger[F],
      config: GatewayServiceConfig
  ): F[Unit] =
    config.rbac.patternWarnings.traverse_(logger.warn(_))

  /** What the gateway checks before it says it is ready.
    *
    * Empty of upstream checks on purpose — see `make`'s note. The single check that the process is running is
    * not a tautology worth removing: `/health/ready` must answer with a report, and a report with no checks
    * in it reads like a bug, while one that names `process` says plainly that this service depends on nothing
    * to serve.
    */
  def readinessChecks[F[_]: cats.Applicative]: List[ReadinessCheck[F]] =
    List(ReadinessCheck.always[F]("process"))

  /** A configuration the gateway will not start with. Refusing at startup is the point: a signing key too
    * short for HS256 weakens every principal the gateway mints, and a deployment must find that out from its
    * own logs rather than from an audit.
    */
  final case class Misconfigured(problem: String) extends Exception(problem)

  /** A contract that cannot be routed. Raised at startup, never at request time: a gateway that would serve a
    * broken route must refuse to start instead, where an operator sees it once rather than in every user's
    * browser.
    */
  final case class BadContract(problem: String)
      extends Exception(s"the gateway cannot derive routes from a service contract: $problem")

  /** Services that relay long-lived upstream SSE streams and therefore need a dedicated streaming connection
    * budget in their per-upstream transport pool.
    */
  val StreamingServices: Set[ServiceId] = StreamRoutes.serviceIds

  /** Dedicated streaming connection budget per streaming upstream service. */
  val DefaultStreamingConcurrency: Int = 16

  /** Small per-pool transport wait queue: each service's `UpstreamClient` bulkhead already bounds finite
    * concurrency, so keeping the transport queue shallow preserves fail-fast isolation.
    */
  val DefaultQueuedPerPool: Int = 4

  /** Computes the isolated HTTP transport pool budget for one downstream service.
    *
    * Each upstream receives its own `HttpTls` pool sized to match its configured `maxConcurrent` bulkhead on
    * finite calls and an isolated streaming pool for SSE-relaying services, preventing one stalled or
    * stream-heavy downstream service from starving healthy siblings or readiness probes.
    */
  def transportCapacityFor(
      service: ServiceId,
      config: UpstreamServiceConfig
  ): HttpTls.Capacity =
    HttpTls.Capacity(
      finite = config.maxConcurrent.value,
      streaming = if StreamingServices.contains(service) then DefaultStreamingConcurrency else 1,
      queuedPerPool = DefaultQueuedPerPool
    )

  /** Every configured service, reached over HTTP, each with its own isolated connection pool underneath.
    *
    * Pools are opened here and nowhere else. It is the distributed shape's one piece of real transport, so
    * this is also the whole of what the all-in-one shape replaces.
    */
  def httpUpstreams[F[_]: Async](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F]
  ): Resource[F, ServiceClients[F]] =
    Resource
      .eval(announcedPrincipals[F](config, logger))
      .flatMap(codec => httpUpstreams[F](config, telemetry, logger, codec))

  /** The same isolated per-service pools and clients, signing with a codec the caller has already decided on.
    */
  def httpUpstreams[F[_]: Async](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      principals: PrincipalCodec[F]
  ): Resource[F, ServiceClients[F]] =
    config.gateway.services.toList
      .sortBy(_._1.value)
      .traverse { case (service, upstream) =>
        if StreamingServices.contains(service) then
          HttpTls
            .resource[F](
              HttpTlsConfig.Default,
              config.urlPolicy,
              transportCapacityFor(service, upstream)
            )
            .flatMap(backend =>
              SttpServiceClient
                .resource[F](service, upstream, principals, telemetry, logger, backend, config.urlPolicy)
            )
        else
          HttpTls
            .finiteResource[F](
              HttpTlsConfig.Default,
              config.urlPolicy,
              upstream.maxConcurrent.value,
              DefaultQueuedPerPool
            )
            .flatMap(backend =>
              SttpServiceClient
                .finiteResource[F](
                  service,
                  upstream,
                  principals,
                  telemetry,
                  logger,
                  backend,
                  config.urlPolicy
                )
            )
      }
      .map(ServiceClients.of[F])

  /** One client per configured service, each with its own bulkhead and circuit breaker (PLAN §16.4).
    *
    * `config.urlPolicy` is passed through rather than left at `UpstreamConfig`'s strict default: the address
    * rule is re-applied to every request, so the client has to hold the same answer the configuration loader
    * held. See `SttpServiceClient.upstreamConfig` for what the mismatch cost.
    */
  def upstreams[F[_]: Async](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      backend: StreamBackend[F, Fs2Streams[F]]
  ): Resource[F, ServiceClients[F]] =
    Resource
      .eval(announcedPrincipals[F](config, logger))
      .flatMap(codec => upstreams[F](config, telemetry, logger, backend, codec))

  /** One client per configured service, all signing with `principals`. */
  def upstreams[F[_]: Async](
      config: GatewayServiceConfig,
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      backend: StreamBackend[F, Fs2Streams[F]],
      principals: PrincipalCodec[F]
  ): Resource[F, ServiceClients[F]] =
    config.gateway.services.toList
      .sortBy(_._1.value)
      .traverse((service, upstream) =>
        SttpServiceClient
          .resource[F](service, upstream, principals, telemetry, logger, backend, config.urlPolicy)
      )
      .map(ServiceClients.of[F])

  /** [[principals]], decided when the resource is acquired rather than when it is described, with a missing
    * key set announced through the structured logger instead of a bare write to standard error.
    *
    * `Async[F].defer` is what keeps the decision — and the announcement — inside `F`: describing the wiring
    * twice, or never running it, must not print anything, and the line has to reach the same sink, in the
    * same format, as every other line this process writes.
    */
  private def announcedPrincipals[F[_]: Async](
      config: GatewayServiceConfig,
      logger: StructuredLogger[F]
  ): F[PrincipalCodec[F]] =
    Async[F].defer(
      Async[F]
        .fromEither(principals[F](config).leftMap(Misconfigured.apply))
        .flatTap(_ =>
          if config.gateway.principalKeys.isEmpty then logger.warn(PrincipalCodec.InProcessWarning)
          else Async[F].unit
        )
    )

  /** How the gateway signs the principal it hands to a service (ADR-020).
    *
    * With no keys configured it falls back to the unsigned codec, which does not sign at all. That is right
    * for the all-in-one deployment, where the "network" between the gateway and a service is a function call,
    * and wrong for anything else — which is why every caller that may reach a real network announces it
    * ([[upstreams]]) or refuses it outright ([[processPrincipals]]) rather than leaving it quietly
    * convenient. Constructing the codec performs no effect of its own: the announcement belongs to the
    * caller's `F`.
    */
  def principals[F[_]: Async](config: GatewayServiceConfig): Either[String, PrincipalCodec[F]] =
    NonEmptyList.fromList(config.gateway.principalKeys.map(signingKey)) match {
      case None => Right(PrincipalCodec.unsigned[F])
      case Some(keys) =>
        JwsPrincipalCodec
          .makeValidated[F](keys, GatewayApi.ServiceName)
          .leftMap(error => s"kui.gateway.principalKeys: ${error.message}")
    }

  /** The codec the distributed gateway process signs with, or the one sentence that says why it must not
    * start.
    *
    * The same decision every KUI service process makes ([[ProcessPrincipalCodec.make]]), applied to the
    * process that *mints* the tokens those services verify:
    *
    *   - **Keys are configured**: a JWS codec over them, or a refusal naming the key that is too weak.
    *   - **No keys, and the gateway routes to services over the network**: a refusal, unless
    *     `KUI_ALLOW_UNSIGNED=true` asks for the unsigned codec deliberately — in which case it says so in the
    *     log every minute for as long as it runs. A gateway that started anyway would forward forgeable
    *     identities to every service, and a service started with the same escape hatch would believe them.
    *   - **No keys, and no service to route to**: nothing will ever be signed, so there is nothing to refuse
    *     and nothing worth announcing.
    *
    * A `Left` rather than an exception, so that `Main` can print it and exit non-zero without a stack trace,
    * exactly as it does for a configuration problem.
    */
  def processPrincipals[F[_]: Async](
      config: GatewayServiceConfig,
      env: Map[String, String],
      logger: StructuredLogger[F]
  ): Either[String, Resource[F, PrincipalCodec[F]]] =
    if config.gateway.principalKeys.isEmpty && config.gateway.services.isEmpty then
      Right(Resource.pure[F, PrincipalCodec[F]](PrincipalCodec.unsigned[F]))
    else
      ProcessPrincipalCodec
        .make[F](config.gateway.principalKeys, env, logger)
        .leftMap(problem =>
          if config.gateway.principalKeys.isEmpty then problem else s"kui.gateway.principalKeys: $problem"
        )

  private def signingKey(key: PrincipalKeyConfig): SigningKey =
    SigningKey(key.kid, key.key.map(_.getBytes(java.nio.charset.StandardCharsets.UTF_8)), key.notBefore)

  /** The `servers` entry of the served document.
    *
    * The base path is included because a deployment behind a reverse proxy at `/kui` must produce URLs that
    * work from the browser's point of view, not the server's. The host is deliberately left out: the gateway
    * does not reliably know the name it is reached by, and a wrong absolute URL in the docs is worse than a
    * relative one that always works.
    */
  def publicBaseUrl(config: GatewayServiceConfig): String = {
    val base = BasePath.normalize(config.server.basePath)
    if base.isEmpty then "/" else base
  }

  /** The service whose list endpoint the gateway aggregates rather than proxies. */
  val ClusterServiceId: ServiceId = GatewayServices.Cluster

  /** The service the topic-page aggregation and the dashboard's topic totals call. Its other endpoints are
    * proxied untouched.
    */
  val TopicServiceId: ServiceId = GatewayServices.Topic

  /** The service the dashboard's consumer-group totals call. Everything else it serves is proxied. */
  val ConsumerServiceId: ServiceId = GatewayServices.Consumer

  /** The service whose browse stream is relayed. It has no proxied endpoints: a stream cannot be called and
    * re-encoded without buffering it, so `MessageStreamRoutes` moves its bytes instead.
    */
  val MessageServiceId: ServiceId = GatewayServices.Message

  /** The service whose feed-change stream is relayed. Its JSON feed and acknowledgement remain ordinary
    * contract-derived proxy routes.
    */
  val AlertsServiceId: ServiceId = GatewayServices.Alerts

  /** The service whose push query is relayed. Its object listing, statement plan and statement apply remain
    * ordinary contract-derived proxy routes; only the unbounded query result needs this client mounted
    * separately, because a route that decoded and re-encoded it would never answer.
    */
  val KsqlServiceId: ServiceId = GatewayServices.Ksql

  /** Which search source a client answers for, or none when the search does not fold over that service.
    *
    * A `match` on the id rather than a map built at the call site, so that adding a fourth searchable service
    * is one case here and one entry in `SearchUseCase.Services` — and so that the compiler, rather than a
    * reader, is what notices when the two lists stop agreeing.
    */
  def searchSourceOf[F[_]: Async](client: ServiceClient[F]): Option[SearchSource[F]] =
    client.service match {
      case SearchUseCase.TopicService => Some(TopicSearchSource[F](client))
      case SearchUseCase.ConsumerService => Some(GroupSearchSource[F](client))
      case SearchUseCase.SchemaService => Some(SubjectSearchSource[F](client))
      case _ => None
    }

  /** The service that decides who somebody is. Its endpoints are never proxied: `ServiceContracts` says so at
    * the one place they would otherwise be registered, and `AuthRoutes` calls them itself so that a
    * successful sign-in leaves with a session cookie rather than with a JSON body.
    */
  val IdentityServiceId: ServiceId = GatewayServices.Identity

  /** The proxied routes: every configured service the gateway holds a contract for, minus the endpoints the
    * gateway answers itself.
    */
  def proxyRoutes[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F],
      rbac: RbacPreCheck[F]
  ): Either[String, List[ServerEndpoint[Fs2Streams[F], F]]] =
    clients.all
      .traverse(client =>
        ContractRouting.derive[F](
          client.service,
          // `proxied`, not `of`: the cluster list is served by the aggregation above, and two routes
          // claiming one path is a collision nobody sees in a route list.
          ServiceContracts.proxied(client.service),
          client,
          signals,
          rbac
        )
      )
      .map(_.flatten)

  /** The one INFO line every KUI process writes as it starts.
    *
    * The build fields are the same values `GET /api/v1/info` reports, from the same object, so a log line and
    * the endpoint can be cross-checked rather than compared and hoped about. That matters in exactly the
    * situation the fields exist for: someone has two log files and an endpoint response and is trying to work
    * out which of three containers is the old one.
    */
  def startupLog[F[_]](
      logger: StructuredLogger[F],
      config: GatewayServiceConfig,
      at: Instant
  ): F[Unit] =
    logger.info(
      Map(
        "service" -> GatewayApi.ServiceName,
        "port" -> config.server.port.value.toString,
        "basePath" -> config.server.basePath,
        "services" -> config.gateway.services.keys.map(_.value).toList.sorted.mkString(","),
        "version" -> InfoRoutes.buildInfo.version,
        "gitCommit" -> InfoRoutes.buildInfo.gitCommitShort,
        "gitDirty" -> InfoRoutes.buildInfo.gitDirty.toString,
        "builtAt" -> InfoRoutes.buildInfo.builtAt.toString,
        "startedAt" -> at.toString
      )
    )(
      s"starting ${GatewayApi.ServiceName} ${InfoRoutes.buildInfo.version} (${InfoRoutes.buildInfo.gitCommitShort})"
    )
}
