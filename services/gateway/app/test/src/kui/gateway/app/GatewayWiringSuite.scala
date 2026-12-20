package kui.gateway.app

import java.net.{InetAddress, ServerSocket, Socket}
import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.std.CountDownLatch
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.decode
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.model.Uri
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.config.{GatewayConfig, PrincipalKeyConfig, ServerConfig, UpstreamServiceConfig, UrlPolicy}
import kui.contracts.ErrorEnvelope
import kui.gateway.api.client.SttpServiceClient
import kui.gateway.api.{GatewayApi, InfoRoutes, StreamRoutes}
import kui.gateway.application.GatewayServices
import kui.gateway.application.client.{CallContext, ServiceClient, ServiceClients}
import kui.gateway.contract.dto.{AppInfo, TopicOverviewDto}
import kui.http.KuiServer
import kui.http.health.HealthEndpoints
import kui.http.principal.ProcessPrincipalCodec
import kui.http.sse.SseEvent
import kui.http.upstream.{CircuitEvent, HttpTls}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, CorrelationId, Host, Port, PositiveInt, Secret, ServiceId, UserName}
import kui.observability.{MetricNames, Telemetry}
import kui.security.rbac.ClusterFlags
import kui.security.{
  Principal,
  PrincipalClaims,
  PrincipalCodec,
  PrincipalKind,
  RequestDigests,
  SignedPrincipal
}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FakeStructuredLogger, LogEntry}

/** That the gateway can always be built, whatever the rest of the system is doing.
  *
  * This is the one property of the composition root that has to hold at three in the morning. The gateway is
  * Core tier (PLAN §15): when it is down, the browser has nowhere to go and shows the single full-screen
  * "cannot reach gateway" page, so a gateway that refused to start because some service was unreachable would
  * turn one service's outage into a total blackout — at exactly the moment an operator most needs a working
  * UI to find out what is wrong.
  *
  * AIO-001 extends this suite for the all-in-one process, which wires the same function.
  */
final class GatewayWiringSuite extends KuiIOSuite {

  /** A configuration naming two services that certainly do not answer: port 1 on the loopback interface is
    * privileged and nothing in a test environment is listening on it.
    */
  private val unreachableUpstreams: GatewayServiceConfig = {
    val nowhere = UpstreamServiceConfig(
      url = kui.config.SafeUrl.unsafe("http://127.0.0.1:1"),
      timeout = 1.second,
      maxConcurrent = PositiveInt.unsafe(1)
    )

    GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(
        services = Map(ServiceId.unsafe("cluster") -> nowhere, ServiceId.unsafe("topic") -> nowhere)
      )
    )
  }

  /** The same configuration with every scheduled poll pushed far outside the test.
    *
    * `ReadinessPoller` jitters each service's first poll uniformly across one interval, so with the shipped
    * ten seconds a scheduled poll can land inside a case that is measuring what *acquisition* did. An hour
    * makes acquisition the only thing that could have contacted anybody, which is what the two
    * contacts-nothing-while-wiring cases below need in order to mean one thing rather than two.
    */
  private val idleUpstreams: GatewayServiceConfig =
    unreachableUpstreams.copy(gateway = unreachableUpstreams.gateway.copy(readinessInterval = 1.hour))

  /** A listening socket that counts every connection anybody makes to it.
    *
    * The counting is the point, and it is what the previous shape of this suite did not do. That version
    * bound a socket, wired the gateway, and then called `accept()` once with a 250 ms timeout, reasoning that
    * a connection opened during wiring would still be sitting in the backlog. It is not: a client that
    * connects and then closes — which is what a probe whose call has already failed does — sends a FIN or an
    * RST, and Linux drops such a connection from the accept queue before anybody accepts it. The mutation
    * this suite is named for could therefore be applied with that case still green, which wave 6 measured
    * rather than argued.
    *
    * A thread accepting in a loop from the moment the socket is bound has no such window: a connection is
    * counted when it is accepted, and every accepted socket is held open until release, so nothing the
    * counter has already seen can disappear again.
    */
  final private class CountingListener(val socket: ServerSocket) {
    private val counter = new AtomicInteger(0)
    private val accepted = new ConcurrentLinkedQueue[Socket]()

    private def acceptLoop(): Unit =
      try
        while !socket.isClosed do {
          val connection = socket.accept()
          accepted.add(connection)
          val _ = counter.incrementAndGet()
        }
      catch {
        // Closing the socket is how this thread is asked to stop, so anything thrown after that is
        // the ordinary shutdown path rather than a failure worth reporting.
        case _: Throwable => ()
      }

    private val acceptor: Thread = {
      val thread = new Thread(() => acceptLoop(), "gateway-wiring-acceptor")
      thread.setDaemon(true)
      thread
    }

    def start(): Unit = acceptor.start()

    def connections: IO[Int] = IO(counter.get())

    /** Waits for the first connection, or gives up and reports what it saw. */
    def awaitConnection(within: FiniteDuration): IO[Int] = {
      def loop: IO[Int] =
        connections.flatMap(seen => if seen > 0 then IO.pure(seen) else IO.sleep(25.milliseconds) *> loop)

      loop.timeoutTo(within, connections)
    }

    def close(): Unit = {
      socket.close()
      accepted.forEach(connection => connection.close())
    }
  }

  private def listener: Resource[IO, CountingListener] =
    Resource.make(IO {
      val counting = new CountingListener(new ServerSocket(0, 64, InetAddress.getLoopbackAddress))
      counting.start()
      counting
    })(counting => IO(counting.close()))

  /** The same two-service configuration, aimed at a port something really is listening on.
    *
    * `UrlPolicy.Dev` is not decoration. The address is `127.0.0.1`, `SafeUrl` treats an address *literal* as
    * loopback, and `ResilientBackend` re-applies the policy to every request — so under the shipped strict
    * default every call here is refused before a socket is opened, which is what
    * `aStrictDeploymentNeverConnectsToALoopbackUpstream` asserts on purpose. A deployment that really does
    * point the gateway at a local process sets `KUI_ALLOW_PRIVATE_UPSTREAMS=true`, and this is that
    * deployment.
    */
  private def pointedAt(
      server: ServerSocket,
      readinessInterval: FiniteDuration = 1.hour,
      policy: UrlPolicy = UrlPolicy.Dev
  ): GatewayServiceConfig = {
    val there = UpstreamServiceConfig(
      url = kui.config.SafeUrl.unsafe(s"http://127.0.0.1:${server.getLocalPort}"),
      timeout = 1.second,
      maxConcurrent = PositiveInt.unsafe(1)
    )

    unreachableUpstreams.copy(
      gateway = unreachableUpstreams.gateway.copy(
        services = Map(ServiceId.unsafe("cluster") -> there, ServiceId.unsafe("topic") -> there),
        readinessInterval = readinessInterval
      ),
      urlPolicy = policy
    )
  }

  /** Builds the gateway and releases it again, which is what a case that only reads the assembled value
    * wants: no poller fiber outlives the assertion.
    */
  private def wire(config: GatewayServiceConfig) = wiring(config).use(IO.pure)

  /** The gateway, held open, for the cases whose subject is what it does *after* it has started. */
  private def wiring(config: GatewayServiceConfig): Resource[IO, GatewayServer[IO]] =
    Resource
      .eval(FakeStructuredLogger[IO])
      .flatMap(logger => GatewayWiring.make[IO](config, Telemetry.noop[IO], logger))

  /** The context a poll travels under: nobody's behalf, one correlation id, no cluster. */
  private val pollContext: CallContext =
    CallContext(Principal.Anonymous, CorrelationId.unsafe("00000000-0000-4000-8000-000000000042"), None)

  /** A client that records every call it is asked to make and reaches nothing.
    *
    * `GatewayWiring.over` is handed its clients and constructs none of its own, so this port is the only way
    * the composition root can reach an upstream at all. A recording of it taken the instant acquisition
    * returns is therefore a complete account of what acquisition asked any upstream for.
    */
  private def recordingClient(calls: Ref[IO, List[String]], id: ServiceId): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = id
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      private def record[O](what: String): IO[Either[KuiError, O]] =
        calls
          .update(_ :+ s"${id.value} $what")
          .as(Left(InfrastructureError.Unreachable(id.value, "nothing is listening")))

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = record(endpoint.info.name.getOrElse("<unnamed>"))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = record(endpoint.info.name.getOrElse("<unnamed>"))

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  test("theGatewayStartsWithNothingConfigured") {
    wire(GatewayServiceConfig.Default).map { gateway =>
      assert(gateway.routes.nonEmpty, "a gateway with no configuration still serves its health endpoints")
      assert(gateway.interceptors.nonEmpty)
    }
  }

  test("theGatewayStartsWhenEveryUpstreamIsUnreachable") {
    // The gateway is Core tier, so it has to assemble against upstreams that are simply not there. This
    // case says nothing about *when* a connection is made — the upstreams are at 127.0.0.1:1, which refuses
    // instantly, so a composition root that probed every one of them would still return in milliseconds.
    // `theGatewayContactsNoUpstreamWhileWiring` is what pins the timing.
    wire(unreachableUpstreams).map { gateway =>
      assert(gateway.routes.nonEmpty)
      assert(gateway.interceptors.nonEmpty)
    }
  }

  test("theGatewayContactsNoUpstreamWhileWiring") {
    // The rule: nothing in the composition root reaches an upstream during `Resource` acquisition. A
    // gateway that probed every routed service as it assembled would take the slowest upstream's timeout to
    // start and would fail to start at all on the day one of them hangs, turning one optional service's
    // outage into the total blackout the tier model exists to prevent.
    //
    // It is asserted at the port the composition root would have to use. `over` is handed its clients and
    // builds none, so every possible contact with an upstream — a readiness probe, a capability read, a
    // proxied call — passes through `ServiceClient`.
    //
    // Mutation this case is written for, applied and measured: `Resource.eval(registry.attachProbe(
    // trigger.probe))` in `GatewayWiring.over` becomes
    // `Resource.eval(registry.attachProbe(trigger.probe) *> routed.traverse_(trigger.probe))`. Acquisition
    // then records two calls per service — `/health/ready` and `/capabilities` — and this fails.
    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val services = List(ServiceId.unsafe("cluster"), ServiceId.unsafe("topic"))
      val wired = ServiceClients.of[IO](services.map(recordingClient(calls, _)))

      FakeStructuredLogger[IO].flatMap { logger =>
        GatewayWiring
          .over[IO](idleUpstreams, Telemetry.noop[IO], logger, Resource.pure(wired))
          .use(gateway =>
            for {
              duringAcquire <- calls.get
              // And the recorder is not inert: the same clients, called once each, are seen. A recorder
              // that recorded nothing would satisfy the assertion above whatever the composition root did.
              _ <- wired.all.traverse_(_.callPublic(HealthEndpoints.ready, ())(pollContext))
              afterwards <- calls.get
            } yield {
              assert(gateway.routes.nonEmpty)
              assertEquals(
                duringAcquire,
                Nil,
                "the composition root called an upstream while the gateway was being assembled"
              )
              assertEquals(afterwards.size, services.size, afterwards.toString)
            }
          )
      }
    }
  }

  test("a configured alerts service mounts its public stream relay") {
    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val wired = ServiceClients.of[IO](List(recordingClient(calls, GatewayWiring.AlertsServiceId)))

      FakeStructuredLogger[IO].flatMap { logger =>
        GatewayWiring
          .over[IO](idleUpstreams, Telemetry.noop[IO], logger, Resource.pure(wired))
          .use(gateway =>
            IO {
              val routes = gateway.routes.filter(_.endpoint.info.name.contains("alerts.stream"))

              assertEquals(routes.size, 1)
              assertEquals(
                routes.head.endpoint.showPathTemplate(showQueryParam = None),
                "/api/v1/clusters/{clusterId}/alerts/stream"
              )
            }
          )
      }
    }
  }

  test("noConnectionReachesAnUpstreamSocketWhileTheGatewayIsBeingAssembled") {
    // The same rule one layer down, at a real socket rather than at the client port — because the port
    // assertion is only as good as the claim that the port is the only way out, and this one holds even if
    // some future composition root opens a connection of its own. The counter is proved able to move by a
    // connection this case makes itself, so `0` is a measurement rather than a broken instrument.
    //
    // The gateway is released before anything is counted, so no scheduled poll can outlive the assertion.
    listener.use { counting =>
      for {
        gateway <- wire(pointedAt(counting.socket))
        // The accept loop runs on its own thread, so a connection made during acquisition is counted a
        // moment after acquisition returns rather than at the same instant.
        _ <- IO.sleep(300.milliseconds)
        duringAcquire <- counting.connections
        _ <- IO(new Socket(InetAddress.getLoopbackAddress, counting.socket.getLocalPort).close())
        afterwards <- counting.awaitConnection(2.seconds)
      } yield {
        assert(gateway.routes.nonEmpty)
        assertEquals(duringAcquire, 0, "the composition root opened a connection to an upstream while wiring")
        assertEquals(afterwards, 1, "the accept loop did not see a connection that was certainly made")
      }
    }
  }

  test("theReadinessPollerContactsAnUpstreamOnceTheGatewayIsRunning") {
    // The half that makes the two above mean something. A composition root that never contacted an upstream
    // at all would satisfy "nothing was contacted while wiring" perfectly and would leave every capability
    // at `Unknown` for ever, which is the failure GW-003 exists to prevent. Same socket, same wiring, an
    // interval short enough that the first jittered poll lands inside the test: a connection arrives.
    //
    // *An* upstream and not *every* upstream, deliberately. Both configured services point at this one
    // socket and the process shares one HTTP backend, so two polls may legitimately reuse one pooled
    // connection; asserting two would be asserting a property of the connection pool. That each service is
    // polled is `ReadinessPollerSuite`'s subject, over a client it can count calls on.
    listener.use { counting =>
      wiring(pointedAt(counting.socket, readinessInterval = 2.seconds)).use { gateway =>
        counting.awaitConnection(within = 20.seconds).map { seen =>
          assert(gateway.routes.nonEmpty)
          assert(seen > 0, "the readiness poller never contacted the upstream it was configured with")
        }
      }
    }
  }

  test("aStrictDeploymentNeverConnectsToALoopbackUpstream") {
    // The address rule, at the socket, in the direction that protects something. `UrlPolicy.Strict` is the
    // shipped default and refuses loopback, so the poller must not reach this listener at all — not once,
    // not after a redirect. The case beside it is the same wiring under the policy an operator has to set
    // deliberately, so neither of the two can be satisfied by a gateway that simply never calls anybody.
    //
    // This pair is why `GatewayServiceConfig` carries the policy at all. Until wave 6 the client re-derived
    // it as `UpstreamConfig`'s strict default whatever the loader had decided, so a gateway configured with
    // `KUI_ALLOW_PRIVATE_UPSTREAMS=true` accepted `http://localhost:8081` at start-up and then answered
    // `KUI-UPSTREAM-UNAVAILABLE` for every call to it, with no connection ever attempted — measured here,
    // in both directions, before the policy was threaded.
    def awaitPollWarning(logger: FakeStructuredLogger[IO], within: FiniteDuration): IO[List[LogEntry]] = {
      def loop: IO[List[LogEntry]] =
        logger.entries.flatMap { entries =>
          val refusals = entries.filter(entry =>
            entry.level == "warn" &&
              entry.context.get(MetricNames.Attr.Reason).contains("KUI-UPSTREAM-UNAVAILABLE")
          )
          if refusals.nonEmpty then IO.pure(refusals) else IO.sleep(25.milliseconds) *> loop
        }

      loop.timeoutTo(within, logger.entries)
    }

    listener.use { counting =>
      val config = pointedAt(counting.socket, readinessInterval = 200.milliseconds, policy = UrlPolicy.Strict)
      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.make[IO](config, Telemetry.noop[IO], logger)
      } yield (gateway, logger)).use { case (gateway, logger) =>
        for {
          warnings <- awaitPollWarning(logger, within = 5.seconds)
          seen <- counting.connections
        } yield {
          assert(gateway.routes.nonEmpty)
          assert(
            warnings.nonEmpty,
            "expected the readiness poller to attempt a poll and log a URL-policy refusal warning"
          )
          assertEquals(seen, 0, "a strict deployment opened a connection to a loopback upstream")
        }
      }
    }
  }

  test("readinessDependsOnNoUpstream") {
    // The gateway answers `/health/ready` truthfully with every service down, because "can I serve
    // requests" is a question about this process. Reporting the services' state is the capability
    // registry's job (GW-003), and it dims a feature rather than taking the whole product out of rotation.
    wire(unreachableUpstreams).map { gateway =>
      assertEquals(gateway.readiness.map(_.name), List("process"))
    }
  }

  test("aConfiguredConsumerServiceFillsTheTopicPagesConsumersSection") {
    // The defect this catches was invisible from every layer that had a test. `TopicOverviewUseCase`
    // reports a section with no registered source as `not_configured` — correct, and the answer a fully
    // configured deployment was getting, because this composition root called it without ever passing a
    // source for `consumerGroups`. The consumer service was deployed, its capability read `available`, its
    // own endpoint answered when called directly, and the topic page's Consumers tab said the deployment
    // did not track consumer groups.
    //
    // The assertion is about the *set of sections this build can fill*, which is read from what is wired
    // rather than hard-coded, so it is the one thing that could not have been true by accident.
    val configured = unreachableUpstreams.gateway.services +
      (ServiceId.unsafe("consumer") -> unreachableUpstreams.gateway.services(ServiceId.unsafe("topic")))

    val withConsumers =
      unreachableUpstreams.copy(gateway = unreachableUpstreams.gateway.copy(services = configured))

    wire(withConsumers).map { gateway =>
      assert(
        gateway.fillableTopicSections.contains(TopicOverviewDto.ConsumerGroupsSection),
        s"the topic overview can fill ${gateway.fillableTopicSections}, " +
          "and a consumer service is configured"
      )
    }
  }

  test("aDeploymentWithNoConsumerServiceStillSaysSoRatherThanPretending") {
    // The other half, and the reason `not_configured` exists at all: a build with no consumer service must
    // report the section as one it cannot fill, so the panel says this deployment has no such thing rather
    // than showing a permanent error.
    wire(unreachableUpstreams).map { gateway =>
      assert(!gateway.fillableTopicSections.contains(TopicOverviewDto.ConsumerGroupsSection))
    }
  }

  test("corsIsOffUnlessADeploymentAsksForIt") {
    // Off by default (ADR-019): the shipped deployment serves the shell from this same origin, so there is
    // no cross-origin request to permit, and a permissive default is how a logged-in user's Kafka data
    // becomes readable by any website they happen to visit.
    for {
      plain <- wire(GatewayServiceConfig.Default)
      permissive <- wire(
        GatewayServiceConfig.Default.copy(
          gateway = GatewayConfig.Default.copy(
            cors = kui.config.CorsConfig(enabled = true, origins = List("https://example.com"))
          )
        )
      )
    } yield assertEquals(
      permissive.interceptors.size,
      plain.interceptors.size + 1,
      "enabling CORS adds exactly one interceptor, and disabling it adds none"
    )
  }

  test("infoEndpointReportsWiredServiceClientsEvenWhenGatewayConfigServicesIsEmpty") {
    // All-in-one deployments wire in-process ServiceClients with no URLs in `config.gateway.services`.
    // `/api/v1/info` must report the wired clients rather than returning `"services": []`.
    val allInOneConfig = GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour)
    )

    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val wired = ServiceClients.of[IO](
        List(
          recordingClient(calls, GatewayWiring.TopicServiceId),
          recordingClient(calls, GatewayWiring.ClusterServiceId)
        )
      )

      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.over[IO](allInOneConfig, Telemetry.noop[IO], logger, Resource.pure(wired))
        binding <- KuiServer.resource[IO](
          allInOneConfig.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        basicRequest
          .get(Uri.unsafeParse(s"http://localhost:${binding.port}/api/v1/info"))
          .response(asStringAlways)
          .send(backend)
          .map { response =>
            assertEquals(response.code.code, 200, response.body)
            val info =
              decode[AppInfo](response.body).fold(error => fail(s"${response.body} ($error)"), identity)
            assertEquals(info.services, List("cluster", "topic"))
          }
      }
    }
  }

  test("wiredMessageStreamRouteEnforcesEdgeRbacBeforeOpeningUpstream") {
    val restrictedConfig = GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      rbac = kui.security.rbac.RbacPolicy(
        roles = Nil,
        defaultRole = Some(kui.security.rbac.DefaultRole(Nil))
      )
    )

    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val wired = ServiceClients.of[IO](List(recordingClient(calls, GatewayWiring.MessageServiceId)))

      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.over[IO](restrictedConfig, Telemetry.noop[IO], logger, Resource.pure(wired))
        binding <- KuiServer.resource[IO](
          restrictedConfig.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        basicRequest
          .get(
            Uri.unsafeParse(
              s"http://localhost:${binding.port}/api/v1/clusters/prod-eu/topics/orders/messages/stream"
            )
          )
          .response(asStringAlways)
          .send(backend)
          .map { response =>
            assertEquals(response.code.code, 403, response.body)
            val envelope =
              decode[ErrorEnvelope](response.body).fold(error => fail(s"${response.body} ($error)"), identity)
            assertEquals(envelope.code, "KUI-FORBIDDEN")
          }
      }
    }
  }

  test(
    "principals uses in-process codec when no keys are configured, JWS when valid, and rejects weak keys"
  ) {
    val now = Instant.parse("2026-09-03T10:11:12Z")
    val claims = PrincipalClaims(
      subject = UserName.unsafe("ada"),
      roles = Set.empty,
      kind = PrincipalKind.Session,
      sessionRef = None,
      issuedAt = now,
      expiresAt = now.plusSeconds(30L),
      audience = GatewayWiring.ClusterServiceId,
      requestDigest = RequestDigests.of("GET", "/internal/v1/clusters", Array.emptyByteArray)
    )

    val noKeys = GatewayWiring.principals[IO](GatewayServiceConfig.Default)
    val validKey = PrincipalKeyConfig("k1", Secret("a" * 32), Instant.EPOCH)
    val withValidKey = GatewayWiring.principals[IO](
      GatewayServiceConfig.Default.copy(
        gateway = GatewayConfig.Default.copy(principalKeys = List(validKey))
      )
    )
    val weakKey = PrincipalKeyConfig("k-weak", Secret("too-short"), Instant.EPOCH)
    val withWeakKey = GatewayWiring.principals[IO](
      GatewayServiceConfig.Default.copy(
        gateway = GatewayConfig.Default.copy(principalKeys = List(weakKey))
      )
    )

    for {
      inProcessCodec <- IO.fromEither(noKeys.leftMap(msg => new AssertionError(msg)))
      inProcessToken <- inProcessCodec.sign(claims)
      jwsCodec <- IO.fromEither(withValidKey.leftMap(msg => new AssertionError(msg)))
      jwsToken <- jwsCodec.sign(claims)
    } yield {
      assert(
        !inProcessToken.value.startsWith("eyJ"),
        s"expected plain in-process token, got ${inProcessToken.value}"
      )
      assertEquals(jwsToken.value.count(_ == '.'), 2, s"expected compact JWS token, got ${jwsToken.value}")
      withWeakKey match {
        case Left(problem) =>
          assert(problem.contains("kui.gateway.principalKeys"), problem)
        case Right(_) =>
          fail("a principal key shorter than HS256 minimum must be rejected")
      }
    }
  }

  test("principals rejects duplicate key ids and blank key ids atomically") {
    val dupKeys = List(
      PrincipalKeyConfig("k1", Secret("a" * 32), Instant.EPOCH),
      PrincipalKeyConfig("k1", Secret("b" * 32), Instant.parse("2027-01-01T00:00:00Z"))
    )
    val dupResult = GatewayWiring.principals[IO](
      GatewayServiceConfig.Default.copy(
        gateway = GatewayConfig.Default.copy(principalKeys = dupKeys)
      )
    )
    dupResult match {
      case Left(problem) =>
        assert(problem.contains("kui.gateway.principalKeys"), problem)
        assert(problem.contains("principal key id 'k1' is configured more than once"), problem)
      case Right(_) =>
        fail("duplicate principal key ids must be rejected by GatewayWiring.principals")
    }

    val blankKid = List(PrincipalKeyConfig("  ", Secret("a" * 32), Instant.EPOCH))
    val blankResult = GatewayWiring.principals[IO](
      GatewayServiceConfig.Default.copy(
        gateway = GatewayConfig.Default.copy(principalKeys = blankKid)
      )
    )
    blankResult match {
      case Left(problem) =>
        assert(problem.contains("kui.gateway.principalKeys"), problem)
        assert(problem.contains("key id"), problem)
      case Right(_) =>
        fail("blank principal key id must be rejected by GatewayWiring.principals")
    }
  }

  test("warnIfRiskyRbacPatterns logs WARN entries for ReDoS-prone RBAC regexes") {
    import kui.security.rbac.{Action, RbacPolicy, Resource as RbacResource, ResourcePattern, Role}

    val risky = ResourcePattern.compile("(orders+)+").fold(err => fail(err), identity)
    val config = GatewayServiceConfig.Default.copy(
      rbac = RbacPolicy(
        roles = List(
          Role(
            name = kui.kernel.RoleName.unsafe("ops"),
            clusters = Set(ClusterId.unsafe("prod-eu")),
            subjects = Nil,
            permissions = List(RbacPolicy.permission(RbacResource.Topic, Some(risky), Set(Action.TopicView)))
          )
        ),
        defaultRole = None
      )
    )

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- GatewayWiring.warnIfRiskyRbacPatterns[IO](logger, config)
      entries <- logger.entries
    } yield {
      assertEquals(entries.map(_.level), List("warn"))
      assert(entries.head.message.contains("rbac role 'ops' permission TOPIC"), entries.head.message)
      assert(entries.head.message.contains("(orders+)+"), entries.head.message)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // The principal codec a standalone gateway starts with
  //
  // A standalone gateway with services configured and no signing keys used to start, print one line to
  // stderr outside the structured log, and send every upstream an unsigned principal that any network peer
  // could forge. Every other process in the deployment refuses that configuration unless the operator sets
  // KUI_ALLOW_UNSIGNED=true; the gateway now asks the same question the same way.
  // -----------------------------------------------------------------------------------------------

  private def withKeys(config: GatewayServiceConfig, keys: PrincipalKeyConfig*): GatewayServiceConfig =
    config.copy(gateway = config.gateway.copy(principalKeys = keys.toList))

  private val strongKey = PrincipalKeyConfig("k1", Secret("a" * 32), Instant.EPOCH)

  private def claimsFor(audience: ServiceId): PrincipalClaims = {
    val now = Instant.parse("2026-09-03T10:11:12Z")
    PrincipalClaims(
      subject = UserName.unsafe("ada"),
      roles = Set.empty,
      kind = PrincipalKind.Session,
      sessionRef = None,
      issuedAt = now,
      expiresAt = now.plusSeconds(30L),
      audience = audience,
      requestDigest = RequestDigests.of("GET", "/internal/v1/clusters", Array.emptyByteArray)
    )
  }

  test("a standalone gateway with services and no signing keys refuses to start") {
    FakeStructuredLogger[IO].flatMap { logger =>
      GatewayWiring.processPrincipals[IO](unreachableUpstreams, Map.empty, logger) match {
        case Left(problem) =>
          logger.entries.map { entries =>
            assertEquals(problem, ProcessPrincipalCodec.MissingKeys)
            assert(problem.contains(ProcessPrincipalCodec.AllowUnsignedVariable), problem)
            assertEquals(entries, Nil)
          }
        case Right(_) => IO(fail("unsigned principals were accepted without the operator asking for them"))
      }
    }
  }

  test("the operator can opt in to unsigned principals, and is reminded of it in the structured log") {
    FakeStructuredLogger[IO].flatMap { logger =>
      val env = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")
      GatewayWiring.processPrincipals[IO](unreachableUpstreams, env, logger) match {
        case Left(problem) => IO(fail(problem))
        case Right(principals) =>
          principals.use(codec => codec.sign(claimsFor(GatewayWiring.ClusterServiceId))).flatMap { token =>
            logger.entries.map { entries =>
              assert(!token.value.startsWith("eyJ"), s"expected an unsigned token, got ${token.value}")
              assert(
                entries.exists(entry =>
                  entry.level == "warn" && entry.message == ProcessPrincipalCodec.UnsignedWarning
                ),
                entries.toString
              )
            }
          }
      }
    }
  }

  test("a standalone gateway with a signing key signs every principal it forwards") {
    FakeStructuredLogger[IO].flatMap { logger =>
      GatewayWiring
        .processPrincipals[IO](withKeys(unreachableUpstreams, strongKey), Map.empty, logger) match {
        case Left(problem) => IO(fail(problem))
        case Right(principals) =>
          principals.use(_.sign(claimsFor(GatewayWiring.ClusterServiceId))).flatMap { token =>
            logger.entries.map { entries =>
              assertEquals(token.value.count(_ == '.'), 2, s"expected compact JWS token, got ${token.value}")
              assert(!entries.exists(_.level == "warn"), entries.toString)
            }
          }
      }
    }
  }

  test("a weak signing key is refused, and the refusal names the setting to fix") {
    FakeStructuredLogger[IO].flatMap { logger =>
      val weak = PrincipalKeyConfig("k-weak", Secret("too-short"), Instant.EPOCH)
      val env = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")
      IO {
        GatewayWiring.processPrincipals[IO](withKeys(unreachableUpstreams, weak), env, logger) match {
          case Left(problem) => assert(problem.contains("kui.gateway.principalKeys"), problem)
          case Right(_) => fail("a principal key shorter than the HS256 minimum must be rejected")
        }
      }
    }
  }

  test("a gateway that forwards to nobody needs no signing keys and says nothing about them") {
    FakeStructuredLogger[IO].flatMap { logger =>
      GatewayWiring.processPrincipals[IO](GatewayServiceConfig.Default, Map.empty, logger) match {
        case Left(problem) => IO(fail(problem))
        case Right(principals) => principals.use_ *> logger.entries.map(entries => assertEquals(entries, Nil))
      }
    }
  }

  test("building the gateway without keys announces unsigned principals once, in the structured log") {
    // The permissive three-argument `make` stays for callers that have decided for themselves (tests, the
    // all-in-one process). It must still say so through the logger the deployment ships, not stderr.
    FakeStructuredLogger[IO].flatMap { logger =>
      GatewayWiring.make[IO](idleUpstreams, Telemetry.noop[IO], logger).use_ *> logger.entries.map {
        entries =>
          val warnings = entries.filter(_.message == PrincipalCodec.InProcessWarning)
          assertEquals(warnings.map(_.level), List("warn"), entries.toString)
      }
    }
  }

  test("building the gateway with keys says nothing about unsigned principals") {
    FakeStructuredLogger[IO].flatMap { logger =>
      GatewayWiring
        .make[IO](withKeys(idleUpstreams, strongKey), Telemetry.noop[IO], logger)
        .use_ *> logger.entries.map { entries =>
        assert(!entries.exists(_.message == PrincipalCodec.InProcessWarning), entries.toString)
      }
    }
  }

  test("asking which codec a configuration needs writes nothing to stderr") {
    val captured = new java.io.ByteArrayOutputStream()
    val result = Console.withErr(new java.io.PrintStream(captured, true, "UTF-8")) {
      GatewayWiring.principals[IO](GatewayServiceConfig.Default)
    }
    assert(result.isRight, result.toString)
    assertEquals(captured.toString("UTF-8"), "")
  }

  test("warnIfInsecureCookies emits a warning only when devInsecureCookies is enabled") {
    val insecureConfig = GatewayServiceConfig.Default.copy(
      gateway = GatewayConfig.Default.copy(devInsecureCookies = true)
    )
    val secureConfig = GatewayServiceConfig.Default.copy(
      gateway = GatewayConfig.Default.copy(devInsecureCookies = false)
    )

    for {
      insecureLogger <- FakeStructuredLogger[IO]
      _ <- GatewayWiring.warnIfInsecureCookies[IO](insecureLogger, insecureConfig)
      insecureEntries <- insecureLogger.entries
      secureLogger <- FakeStructuredLogger[IO]
      _ <- GatewayWiring.warnIfInsecureCookies[IO](secureLogger, secureConfig)
      secureEntries <- secureLogger.entries
    } yield {
      assertEquals(insecureEntries.size, 1)
      assertEquals(insecureEntries.head.level, "warn")
      assert(insecureEntries.head.message.contains("devInsecureCookies"), insecureEntries.head.message)
      assert(insecureEntries.head.message.contains("Secure"), insecureEntries.head.message)
      assertEquals(secureEntries, Nil)
    }
  }

  test("startupLog records structured service, port, sorted services, and build metadata") {
    val startedAt = Instant.parse("2026-09-03T10:11:12Z")
    val config = unreachableUpstreams.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(8080), "/kui")
    )

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- GatewayWiring.startupLog[IO](logger, config, startedAt)
      entries <- logger.entries
    } yield {
      assertEquals(entries.size, 1)
      val entry = entries.head
      assertEquals(entry.level, "info")
      assertEquals(entry.context.get("service"), Some(GatewayApi.ServiceName))
      assertEquals(entry.context.get("port"), Some("8080"))
      assertEquals(entry.context.get("basePath"), Some("/kui"))
      assertEquals(entry.context.get("services"), Some("cluster,topic"))
      assertEquals(entry.context.get("version"), Some(InfoRoutes.buildInfo.version))
      assertEquals(entry.context.get("gitCommit"), Some(InfoRoutes.buildInfo.gitCommitShort))
      assertEquals(entry.context.get("gitDirty"), Some(InfoRoutes.buildInfo.gitDirty.toString))
      assertEquals(entry.context.get("builtAt"), Some(InfoRoutes.buildInfo.builtAt.toString))
      assertEquals(entry.context.get("startedAt"), Some(startedAt.toString))
      assert(entry.message.contains(GatewayApi.ServiceName), entry.message)
      assert(entry.message.contains(InfoRoutes.buildInfo.version), entry.message)
    }
  }

  test("transportCapacityFor sizes finite pool to maxConcurrent and isolates streaming budgets") {
    val upstream = UpstreamServiceConfig(
      url = kui.config.SafeUrl.unsafe("http://127.0.0.1:8081"),
      timeout = 5.seconds,
      maxConcurrent = PositiveInt.unsafe(24)
    )

    GatewayWiring.StreamingServices.foreach { service =>
      assertEquals(
        GatewayWiring.transportCapacityFor(service, upstream),
        HttpTls.Capacity(
          finite = 24,
          streaming = GatewayWiring.DefaultStreamingConcurrency,
          queuedPerPool = GatewayWiring.DefaultQueuedPerPool
        ),
        s"expected dedicated streaming budget for ${service.value}"
      )
    }

    List(
      GatewayWiring.ClusterServiceId,
      GatewayWiring.TopicServiceId,
      GatewayWiring.ConsumerServiceId,
      GatewayWiring.IdentityServiceId
    ).foreach { service =>
      assertEquals(
        GatewayWiring.transportCapacityFor(service, upstream),
        HttpTls.Capacity(
          finite = 24,
          streaming = 1,
          queuedPerPool = GatewayWiring.DefaultQueuedPerPool
        ),
        s"expected minimal streaming budget for non-streaming service ${service.value}"
      )
    }
  }

  test("httpUpstreams isolates per-service pools so a stalled upstream cannot block a healthy sibling") {
    // Twelve concurrent in-flight requests to a stalled optional upstream (`ksql`) exceed the old shared
    // HttpTls default finite pool of 10. With dedicated per-upstream pools, the healthy sibling (`cluster`)
    // must still answer immediately.
    val stalledConcurrency = 12
    val readyReport = kui.contracts.health.ReadinessReport(ready = true, Nil, Instant.EPOCH)

    (for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      arrived <- Resource.eval(CountDownLatch[IO](stalledConcurrency))
      releaseStalled <- Resource.eval(Deferred[IO, Unit])
      stalledRoute = HealthEndpoints.ready.serverLogicSuccess[IO](_ =>
        arrived.release *> releaseStalled.get.as(readyReport)
      )
      healthyRoute = HealthEndpoints.ready.serverLogicSuccess[IO](_ => IO.pure(readyReport))
      stalledServer <- KuiServer.resource[IO](
        ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(0), "/"),
        List(stalledRoute),
        Nil,
        logger,
        gracefulShutdown = 10.millis
      )
      healthyServer <- KuiServer.resource[IO](
        ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(0), "/"),
        List(healthyRoute),
        Nil,
        logger,
        gracefulShutdown = 10.millis
      )
      config = GatewayServiceConfig.Default.copy(
        gateway = GatewayConfig.Default.copy(
          services = Map(
            GatewayWiring.KsqlServiceId -> UpstreamServiceConfig(
              url = kui.config.SafeUrl.unsafe(s"http://127.0.0.1:${stalledServer.port}"),
              timeout = 15.seconds,
              maxConcurrent = PositiveInt.unsafe(stalledConcurrency)
            ),
            GatewayWiring.ClusterServiceId -> UpstreamServiceConfig(
              url = kui.config.SafeUrl.unsafe(s"http://127.0.0.1:${healthyServer.port}"),
              timeout = 5.seconds,
              maxConcurrent = PositiveInt.unsafe(4)
            )
          )
        ),
        urlPolicy = UrlPolicy.Dev
      )
      clients <- GatewayWiring.httpUpstreams[IO](config, Telemetry.noop[IO], logger, PrincipalCodec.unsigned)
    } yield (clients, arrived, releaseStalled)).use { case (clients, arrived, releaseStalled) =>
      val ksqlClient =
        clients.get(GatewayWiring.KsqlServiceId).getOrElse(fail("missing ksql client"))
      val clusterClient =
        clients.get(GatewayWiring.ClusterServiceId).getOrElse(fail("missing cluster client"))

      for {
        stalledFibers <- List
          .fill(stalledConcurrency)(ksqlClient.callPublic(HealthEndpoints.ready, ())(pollContext).start)
          .sequence
        _ <- arrived.await.timeout(10.seconds)
        healthyResult <- clusterClient
          .callPublic(HealthEndpoints.ready, ())(pollContext)
          .timeout(5.seconds)
        _ <- releaseStalled.complete(())
        _ <- stalledFibers.traverse_(_.joinWithNever)
      } yield assertEquals(healthyResult.map(_.ready), Right(true))
    }
  }

  test("GatewayWiring.over consults live clusterFlagsFor on every mutating request") {
    val targetCluster = ClusterId.unsafe("prod-eu")
    val config = GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      clusterFlags = Map(targetCluster -> ClusterFlags(readOnly = true))
    )

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      readOnlyRef <- Ref.of[IO, Boolean](false)
      wired = ServiceClients.of[IO](List(recordingClient(calls, GatewayWiring.TopicServiceId)))
      flagsLookup: (ClusterId => IO[ClusterFlags]) = _ => readOnlyRef.get.map(ClusterFlags(_))
      result <- (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.over[IO](
          config,
          Telemetry.noop[IO],
          logger,
          Resource.pure(wired),
          clusterFlagsFor = Some(flagsLookup)
        )
        binding <- KuiServer.resource[IO](
          config.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        val baseUrl = s"http://localhost:${binding.port}"
        val mutateUrl = Uri.unsafeParse(
          s"$baseUrl/api/v1/clusters/${targetCluster.value}/topics/orders" +
            s"?${kui.topic.contract.TopicAdminEndpoints.TokenParam}=plan-token"
        )

        def deleteWithCsrf(cookie: String, csrf: String): IO[Response[String]] =
          basicRequest
            .delete(mutateUrl)
            .header("Cookie", cookie)
            .header(kui.contracts.HttpHeaders.Csrf, csrf)
            .response(asStringAlways)
            .send(backend)

        for {
          // Establish a session and obtain the CSRF token via GET /api/v1/auth/me.
          seed <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/auth/me"))
            .response(asStringAlways)
            .send(backend)
          cookieHeader = seed
            .headers("Set-Cookie")
            .map(_.takeWhile(_ != ';'))
            .find(_.startsWith("kui_session="))
            .getOrElse(fail(s"missing session cookie: ${seed.headers("Set-Cookie")}"))
          csrf = io.circe.parser
            .parse(seed.body)
            .flatMap(_.hcursor.get[String]("csrfToken"))
            .fold(err => fail(s"missing csrfToken in ${seed.body}: $err"), identity)
          // Live flag is writable (overriding static config readOnly=true) -> reaches upstream (503).
          whenWritable <- deleteWithCsrf(cookieHeader, csrf)
          callsAfterWritable <- calls.get
          // Flip live flag to readOnly=true -> refused at gateway edge with 403, upstream untouched.
          _ <- readOnlyRef.set(true)
          whenReadOnly <- deleteWithCsrf(cookieHeader, csrf)
          callsAfterReadOnly <- calls.get
          // Flip live flag back to false -> admitted again immediately without restart.
          _ <- readOnlyRef.set(false)
          afterClear <- deleteWithCsrf(cookieHeader, csrf)
          callsAfterClear <- calls.get
        } yield (
          whenWritable.code.code,
          callsAfterWritable.size,
          whenReadOnly.code.code,
          callsAfterReadOnly.size,
          afterClear.code.code,
          callsAfterClear.size
        )
      }
    } yield result match {
      case (
            whenWritableCode,
            callsAfterWritable,
            whenReadOnlyCode,
            callsAfterReadOnly,
            afterClearCode,
            callsAfterClear
          ) =>
        assertEquals(whenWritableCode, 503)
        assertEquals(callsAfterWritable, 1)
        assertEquals(whenReadOnlyCode, 403)
        assertEquals(callsAfterReadOnly, 1)
        assertEquals(afterClearCode, 503)
        assertEquals(callsAfterClear, 2)
    }
  }

  test(
    "httpUpstreams uses finite-only clients for non-streaming services and streaming clients for StreamingServices"
  ) {
    val config = GatewayServiceConfig.Default.copy(
      gateway = GatewayConfig.Default.copy(
        services = Map(
          GatewayServices.Cluster -> UpstreamServiceConfig(
            url = kui.config.SafeUrl.unsafe("http://127.0.0.1:1"),
            timeout = 1.second,
            maxConcurrent = PositiveInt.unsafe(4)
          ),
          GatewayServices.Ksql -> UpstreamServiceConfig(
            url = kui.config.SafeUrl.unsafe("http://127.0.0.1:1"),
            timeout = 1.second,
            maxConcurrent = PositiveInt.unsafe(4)
          )
        )
      ),
      urlPolicy = UrlPolicy.Dev
    )

    (for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      clients <- GatewayWiring.httpUpstreams[IO](config, Telemetry.noop[IO], logger, PrincipalCodec.unsigned)
    } yield clients).use { clients =>
      val clusterClient = clients.get(GatewayServices.Cluster).getOrElse(fail("missing cluster client"))
      val ksqlClient = clients.get(GatewayServices.Ksql).getOrElse(fail("missing ksql client"))
      val streamEndpoint = kui.alerts.contract.AlertsStreamEndpoint.endpoint[IO]
      val clusterId = ClusterId.unsafe("prod-eu")

      for {
        clusterStream <- clusterClient
          .streamBytes(streamEndpoint, clusterId)(pollContext)
          .compile
          .drain
          .attempt
        ksqlStream <- ksqlClient.streamBytes(streamEndpoint, clusterId)(pollContext).compile.drain.attempt
      } yield {
        clusterStream match {
          case Left(SttpServiceClient.UpstreamRejection(error: ApplicationError.Unsupported)) =>
            assertEquals(error.code, ErrorCode.Unsupported)
          case other =>
            fail(s"non-streaming cluster client must be finite-only, got $other")
        }
        ksqlStream match {
          case Left(SttpServiceClient.UpstreamRejection(_: ApplicationError.Unsupported)) =>
            fail("streaming ksql client must not reject streamBytes as Unsupported")
          case Left(_) => ()
          case Right(_) => fail("expected connection failure to port 1")
        }
      }
    }
  }

  test("wired TopicOverviewRoutes enforces edge RBAC without calling topic or consumer upstreams") {
    val restrictedConfig = GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      rbac = kui.security.rbac.RbacPolicy(
        roles = Nil,
        defaultRole = Some(kui.security.rbac.DefaultRole(Nil))
      )
    )

    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val wired = ServiceClients.of[IO](
        List(
          recordingClient(calls, GatewayServices.Topic),
          recordingClient(calls, GatewayServices.Consumer)
        )
      )

      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.over[IO](restrictedConfig, Telemetry.noop[IO], logger, Resource.pure(wired))
        binding <- KuiServer.resource[IO](
          restrictedConfig.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        for {
          response <- basicRequest
            .get(
              Uri.unsafeParse(
                s"http://localhost:${binding.port}/api/v1/clusters/prod-eu/topics/orders/overview"
              )
            )
            .response(asStringAlways)
            .send(backend)
          called <- calls.get
        } yield {
          assertEquals(response.code.code, 403, response.body)
          val envelope =
            decode[ErrorEnvelope](response.body).fold(error => fail(s"${response.body} ($error)"), identity)
          assertEquals(envelope.code, "KUI-FORBIDDEN")
          assertEquals(called, Nil, "denied TopicOverview request must not call topic or consumer upstreams")
        }
      }
    }
  }

  test("wired SearchUseCase and AuthRoutes dim failing services in CapabilitySignals via decorator") {
    val config = GatewayServiceConfig.Default.copy(
      server = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour)
    )

    Ref.of[IO, List[String]](Nil).flatMap { calls =>
      val wired = ServiceClients.of[IO](
        List(
          recordingClient(calls, GatewayServices.Cluster),
          recordingClient(calls, GatewayServices.Identity)
        )
      )

      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        gateway <- GatewayWiring.over[IO](config, Telemetry.noop[IO], logger, Resource.pure(wired))
        binding <- KuiServer.resource[IO](
          config.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend)).use { case (binding, backend) =>
        val baseUrl = s"http://localhost:${binding.port}"
        for {
          // Establish session and CSRF token.
          seed <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/auth/me"))
            .response(asStringAlways)
            .send(backend)
          cookieHeader = seed
            .headers("Set-Cookie")
            .map(_.takeWhile(_ != ';'))
            .find(_.startsWith("kui_session="))
            .getOrElse(fail(s"missing session cookie: ${seed.headers("Set-Cookie")}"))
          csrf = io.circe.parser
            .parse(seed.body)
            .flatMap(_.hcursor.get[String]("csrfToken"))
            .fold(err => fail(s"missing csrfToken: $err"), identity)
          // Trigger SearchUseCase -> cluster call fails with InfrastructureError.Unreachable.
          searchResp <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/search?q=orders"))
            .response(asStringAlways)
            .send(backend)
          // Trigger AuthRoutes -> identity call fails with InfrastructureError.Unreachable.
          loginResp <- basicRequest
            .post(Uri.unsafeParse(s"$baseUrl/api/v1/auth/login"))
            .header("Cookie", cookieHeader)
            .header(kui.contracts.HttpHeaders.Csrf, csrf)
            .contentType("application/json")
            .body("""{"username":"ada","password":"secret"}""")
            .response(asStringAlways)
            .send(backend)
          capsResp <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/capabilities"))
            .response(asStringAlways)
            .send(backend)
        } yield {
          assertEquals(searchResp.code.code, 200, searchResp.body)
          assertEquals(loginResp.code.code, 503, loginResp.body)
          assertEquals(capsResp.code.code, 200, capsResp.body)
          val snapshot = decode[kui.contracts.capability.CapabilitySnapshot](capsResp.body)
            .fold(err => fail(s"bad capability snapshot: $err"), identity)
          val byService = snapshot.entries.collect {
            case entry if entry.key.cluster.isEmpty => entry.key.service -> entry.state
          }.toMap
          assert(
            byService.get(GatewayServices.Cluster).exists {
              case kui.contracts.capability.CapabilityState.Unavailable(_, _, _) => true
              case _ => false
            },
            s"expected SearchUseCase failure to dim cluster capability, got ${byService.get(GatewayServices.Cluster)}"
          )
          assert(
            byService.get(GatewayServices.Identity).exists {
              case kui.contracts.capability.CapabilityState.Unavailable(_, _, _) => true
              case _ => false
            },
            s"expected AuthRoutes failure to dim identity capability, got ${byService.get(GatewayServices.Identity)}"
          )
        }
      }
    }
  }

  test(
    "GatewayWiring constants and StreamingServices delegate to canonical GatewayServices and StreamRoutes"
  ) {
    assertEquals(GatewayWiring.ClusterServiceId, GatewayServices.Cluster)
    assertEquals(GatewayWiring.TopicServiceId, GatewayServices.Topic)
    assertEquals(GatewayWiring.ConsumerServiceId, GatewayServices.Consumer)
    assertEquals(GatewayWiring.MessageServiceId, GatewayServices.Message)
    assertEquals(GatewayWiring.AlertsServiceId, GatewayServices.Alerts)
    assertEquals(GatewayWiring.KsqlServiceId, GatewayServices.Ksql)
    assertEquals(GatewayWiring.IdentityServiceId, GatewayServices.Identity)
    assertEquals(GatewayWiring.StreamingServices, StreamRoutes.serviceIds)
  }
}
