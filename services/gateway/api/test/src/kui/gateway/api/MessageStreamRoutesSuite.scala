package kui.gateway.api

import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.DurationInt

import cats.effect.kernel.Resource
import cats.effect.{IO, Ref}
import fs2.Stream
import io.circe.Json
import io.circe.parser.decode
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.model.{Header, Method, QueryParams, Uri}
import sttp.tapir.model.{ConnectionInfo, ServerRequest}
import sttp.tapir.{AttributeKey, Endpoint, PublicEndpoint}

import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{
  CapabilityChange,
  CapabilityEntry,
  CapabilityKey,
  CapabilityState,
  ReasonCode
}
import kui.gateway.api.auth.SessionMiddleware
import kui.gateway.api.client.SttpServiceClient
import kui.gateway.api.routing.{PolicyRbacPreCheck, RbacPreCheck}
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.gateway.application.client.{CallContext, CapabilityReportingServiceClient, ServiceClient}
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, RoleName, ServiceId, UserName}
import kui.observability.Telemetry
import kui.security.rbac.{
  Action,
  ClusterFlags,
  DefaultRole,
  RbacPolicy,
  Resource as RbacResource,
  ResourcePattern,
  Role
}
import kui.security.{Principal, PrincipalKind, SignedPrincipal}
import kui.testkit.fakes.FakeStructuredLogger

/** The browse relay's terminal-event promise, driven through a real listener.
  *
  * The message browse is the **first** of this module's three relays and the one the other two were copied
  * from, and the rule all three are written around — a browser never sees an SSE connection just stop — was
  * held by nothing here: replacing `StreamProxy.withTerminalEvent(upstream, …)` in `relay` with a bare
  * `upstream` left all 44 gateway suites and 397 cases green, measured in wave 8. `StreamProxySuite` tests
  * the helper in isolation; this is the case that says the relay calls it.
  *
  * The rest of this relay's behaviour — cancellation, the prefix rewrite, the untouched frames — is asserted
  * through the full browse path in the message service's own suites and in `e2e/messages.spec.ts`, so this
  * file deliberately holds one case rather than a fourth copy of a rig.
  */
final class MessageStreamRoutesSuite extends CatsEffectSuite {

  private val message = ServiceId.unsafe("message")
  private val path = "/api/v1/clusters/prod-eu/topics/orders/messages/stream"

  private def client(source: Stream[IO, SseEvent]): IO[(ServiceClient[IO], Ref[IO, Int])] =
    Ref.of[IO, Int](0).map { opened =>
      val serviceClient = new ServiceClient[IO] {
        val service: ServiceId = message

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] =
          Stream.eval(opened.update(_ + 1)).drain ++ source

        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
      }

      (serviceClient, opened)
    }

  test("a browse that ends without a terminal event reaches the browser as an error frame") {
    // A browse whose upstream died mid-body is the exact failure ADR-035 exists for: the browser has read
    // some records and the connection stops, so it can only draw "the search finished, apparently" — and a
    // user then reads a truncated result as the whole of what is on the topic.
    val source = Stream.emit(SseEvent.data("record", Json.obj("offset" -> Json.fromInt(7)))).covary[IO]

    for {
      built <- client(source)
      (upstream, opened) = built
      answer <- GatewayTestServer
        .resource(extraRoutes = MessageStreamRoutes[IO](upstream))
        .use { server =>
          basicRequest
            .get(server.at(path))
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
            .send(server.backend)
            .flatMap(response => response.body.compile.to(Array).map(response.code.code -> _))
        }
      (status, body) = answer
      calls <- opened.get
    } yield {
      assertEquals(status, 200)
      assertEquals(calls, 1, "the relay did not open the upstream browse")

      val frames = SseFrames.parse(body)
      assertEquals(
        frames.map(_.name),
        List("record", "error"),
        "the upstream's own record must be relayed unchanged and the missing terminal supplied after it"
      )

      val envelope = SseFrames.terminalError(body)
      assertEquals(envelope.code, "KUI-UPSTREAM-UNAVAILABLE")
      assert(
        envelope.message.contains(MessageStreamRoutes.Upstream),
        s"the terminal frame does not say which upstream went away: ${envelope.message}"
      )
    }
  }

  test("an RBAC denial is answered with HTTP 403 KUI-FORBIDDEN before opening the upstream browse") {
    val source = Stream.never[IO]

    for {
      built <- client(source)
      upstream = built._1
      opened = built._2
      response <- GatewayTestServer
        .resource(extraRoutes = MessageStreamRoutes[IO](upstream, RbacPreCheck.denyAll[IO]("denied")))
        .use(_.get(path))
      calls <- opened.get
    } yield {
      assertEquals(response.code.code, 403, response.body)
      val envelope = decode[ErrorEnvelope](response.body).fold(error => fail(error.getMessage), identity)
      assertEquals(envelope.code, "KUI-FORBIDDEN")
      assertEquals(calls, 0, "the denied request opened an upstream browse stream")
    }
  }

  test("a principal without TOPIC:MESSAGES_READ is refused at the edge while an authorized caller succeeds") {
    val topicViewOnly = RbacPolicy(
      Nil,
      Some(
        DefaultRole(
          List(
            RbacPolicy.permission(RbacResource.Topic, Some(ResourcePattern.Everything), Set(Action.TopicView))
          )
        )
      )
    )
    val messagesReadOnly = RbacPolicy(
      Nil,
      Some(
        DefaultRole(
          List(
            RbacPolicy.permission(
              RbacResource.Topic,
              Some(ResourcePattern.Everything),
              Set(Action.TopicMessagesRead)
            )
          )
        )
      )
    )

    val source =
      Stream.emit(SseEvent.data("record", Json.obj("offset" -> Json.fromInt(1)))).covary[IO] ++
        Stream.never[IO]

    for {
      logger <- FakeStructuredLogger[IO]
      built <- client(source)
      upstream = built._1
      opened = built._2
      check = (policy: RbacPolicy) =>
        new PolicyRbacPreCheck[IO](policy, _ => IO.pure(ClusterFlags.Writable), logger)
      refused <- GatewayTestServer
        .resource(extraRoutes = MessageStreamRoutes[IO](upstream, check(topicViewOnly)))
        .use { server =>
          basicRequest
            .get(server.at(path))
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
            .send(server.backend)
            .flatMap(response =>
              response.body
                .interruptAfter(2.seconds)
                .compile
                .to(Array)
                .map(bytes => response.code.code -> new String(bytes, StandardCharsets.UTF_8))
            )
        }
      callsAfterRefusal <- opened.get
      allowedStatus <- GatewayTestServer
        .resource(extraRoutes = MessageStreamRoutes[IO](upstream, check(messagesReadOnly)))
        .use { server =>
          basicRequest
            .get(server.at(path))
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
            .send(server.backend)
            .flatMap(response => response.body.take(1).compile.drain.as(response.code.code))
        }
      callsAfterAllowance <- opened.get
    } yield {
      assertEquals(refused._1, 403, refused._2)
      val envelope = decode[ErrorEnvelope](refused._2).fold(error => fail(error.getMessage), identity)
      assertEquals(envelope.code, "KUI-FORBIDDEN")
      assertEquals(callsAfterRefusal, 0, "a caller with only TOPIC:VIEW opened an upstream browse")

      assertEquals(allowedStatus, 200)
      assertEquals(callsAfterAllowance, 1)
    }
  }

  test("relays raw streamBytes passthrough without invoking parsed stream") {
    val rawFrame =
      "event: record\ndata: {  \"offset\" : 7, \"kept\" : true  }\n\n" +
        "event: done\ndata: {\"reason\":\"exhausted\",\"cursor\":null}\n\n"

    for {
      rawCalls <- Ref.of[IO, Int](0)
      passthroughClient = new ServiceClient[IO] {
        val service: ServiceId = message

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] =
          Stream.raiseError[IO](new AssertionError("StreamRelay must use streamBytes rather than stream"))

        override def streamBytes[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, Byte] =
          Stream.eval(rawCalls.update(_ + 1)).drain ++
            Stream.emits(rawFrame.getBytes(StandardCharsets.UTF_8)).covary[IO]

        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
      }
      answer <- GatewayTestServer
        .resource(extraRoutes = MessageStreamRoutes[IO](passthroughClient))
        .use { server =>
          basicRequest
            .get(server.at(path))
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
            .send(server.backend)
            .flatMap(response =>
              response.body.compile
                .to(Array)
                .map(bytes => response.code.code -> new String(bytes, StandardCharsets.UTF_8))
            )
        }
      opened <- rawCalls.get
    } yield {
      assertEquals(answer._1, 200)
      assertEquals(answer._2, rawFrame)
      assertEquals(opened, 1)
    }
  }

  test(
    "relayed stream reports clean-close missing-terminal drop and pre-stream InfrastructureError while ignoring ApplicationError"
  ) {
    def runWith(source: Stream[IO, SseEvent]): IO[Option[ReadinessSignal]] =
      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(message)))
        _ <- Resource.eval(signals.updateService(message)(_.copy(readiness = Some(ReadinessSignal.Ready))))
        built <- Resource.eval(client(source))
        wrapped = CapabilityReportingServiceClient.wrap[IO](built._1, signals)
        server <- GatewayTestServer.resource(
          extraRoutes = MessageStreamRoutes[IO](wrapped, RbacPreCheck.allowAll[IO], signals)
        )
      } yield (server, signals)).use { case (server, signals) =>
        basicRequest
          .get(server.at(path))
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(server.backend)
          .flatMap(_.body.compile.drain) *>
          signals.inputs(CapabilityKey(message, None)).map(_.readiness)
      }

    for {
      cleanCloseDrop <- runWith(
        Stream.emit(SseEvent.data("record", Json.obj("offset" -> Json.fromInt(7)))).covary[IO]
      )
      infraTimeout <- runWith(
        Stream.raiseError[IO](
          SttpServiceClient.UpstreamRejection(InfrastructureError.Timeout("message", 5000L))
        )
      )
      appNotFound <- runWith(
        Stream.raiseError[IO](
          SttpServiceClient.UpstreamRejection(
            ApplicationError.NotFound("topic", "missing", ErrorCode.TopicNotFound)
          )
        )
      )
    } yield {
      cleanCloseDrop match {
        case Some(ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, _, _)) => ()
        case other => fail(s"clean-close drop must dim message as UpstreamUnavailable, got $other")
      }
      infraTimeout match {
        case Some(ReadinessSignal.NotReady(ReasonCode.UpstreamTimeout, _, _)) => ()
        case other => fail(s"pre-stream timeout must dim message as UpstreamTimeout, got $other")
      }
      assertEquals(appNotFound, Some(ReadinessSignal.Ready))
    }
  }

  test(
    "under basePath = /api/v1 a dev-only principal cannot bypass cluster-scoped RBAC to open a prod stream"
  ) {
    val devCluster = ClusterId.unsafe("dev")
    val devOnlyRole = RoleName.unsafe("dev-messages")
    val policy = RbacPolicy(
      roles = List(
        Role(
          name = devOnlyRole,
          clusters = Set(devCluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              RbacResource.Topic,
              Some(ResourcePattern.Everything),
              Set(Action.TopicMessagesRead)
            )
          )
        )
      ),
      defaultRole = None
    )
    val devPrincipal = Principal(UserName.unsafe("dev-user"), Set(devOnlyRole), PrincipalKind.Session)
    val source =
      Stream.emit(SseEvent.data("record", Json.obj("offset" -> Json.fromInt(1)))).covary[IO] ++
        Stream.never[IO]

    for {
      logger <- FakeStructuredLogger[IO]
      built <- client(source)
      upstream = built._1
      opened = built._2
      rbac = new PolicyRbacPreCheck[IO](policy, _ => IO.pure(ClusterFlags.Writable), logger)
      outcome <- GatewayTestServer
        .resource(basePath = "/api/v1", extraRoutes = MessageStreamRoutes[IO](upstream, rbac))
        .use { server =>
          for {
            now <- IO.realTimeInstant
            session <- server.sessions.create(devPrincipal, now)
            cookie = s"${SessionMiddleware.CookieName}=${session.id.value}"
            prodRefused <- basicRequest
              .get(server.at("/api/v1/api/v1/clusters/prod/topics/payments/messages/stream"))
              .header("Cookie", cookie)
              .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
              .send(server.backend)
              .flatMap(response =>
                response.body
                  .interruptAfter(2.seconds)
                  .compile
                  .to(Array)
                  .map(bytes => response.code.code -> new String(bytes, StandardCharsets.UTF_8))
              )
            callsAfterProd <- opened.get
            devAllowed <- basicRequest
              .get(server.at("/api/v1/api/v1/clusters/dev/topics/payments/messages/stream"))
              .header("Cookie", cookie)
              .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
              .send(server.backend)
              .flatMap(response => response.body.take(1).compile.drain.as(response.code.code))
            callsAfterDev <- opened.get
          } yield (prodRefused, callsAfterProd, devAllowed, callsAfterDev)
        }
    } yield {
      val ((prodStatus, prodBody), callsAfterProd, devStatus, callsAfterDev) = outcome
      assertEquals(prodStatus, 403, prodBody)
      val envelope = decode[ErrorEnvelope](prodBody).fold(error => fail(error.getMessage), identity)
      assertEquals(envelope.code, ErrorCode.Forbidden.wire)
      assertEquals(callsAfterProd, 0, "dev-only principal opened a prod stream under basePath = /api/v1")
      assertEquals(devStatus, 200)
      assertEquals(callsAfterDev, 1)
    }
  }

  test("clusterOf extracts the cluster id using right-aligned endpoint matching under basePath = /api/v1") {
    def requestWithSegments(segments: List[String]): ServerRequest = new ServerRequest {
      override def protocol: String = "HTTP/1.1"
      override def connectionInfo: ConnectionInfo = ConnectionInfo(None, None, None)
      override def underlying: Any = ()
      override def pathSegments: List[String] = segments
      override def queryParameters: QueryParams = QueryParams.fromSeq(Nil)
      override def method: Method = Method.GET
      override def uri: Uri = Uri.unsafeParse("http://localhost/" + segments.mkString("/"))
      override def headers: scala.collection.immutable.Seq[Header] = Nil
      override def attribute[T](k: AttributeKey[T]): Option[T] = None
      override def attribute[T](k: AttributeKey[T], v: T): ServerRequest = this
      override def withUnderlying(underlying: Any): ServerRequest = this
    }

    assertEquals(
      MessageStreamRoutes.clusterOf(
        requestWithSegments(
          List("api", "v1", "api", "v1", "clusters", "prod", "topics", "payments", "messages", "stream")
        )
      ),
      Some(ClusterId.unsafe("prod"))
    )
    assertEquals(
      MessageStreamRoutes.clusterOf(
        requestWithSegments(
          List("api", "v1", "", "clusters", "prod-eu", "topics", "orders", "messages", "stream", "")
        )
      ),
      Some(ClusterId.unsafe("prod-eu"))
    )
    assertEquals(
      MessageStreamRoutes.clusterOf(
        requestWithSegments(
          List("api", "v1", "clusters", "NOT A SLUG", "topics", "orders", "messages", "stream")
        )
      ),
      None
    )
  }

  test(
    "failing or synchronously throwing CapabilityRegistry.report never suppresses terminal SSE error frame"
  ) {
    def runCase(failAction: () => IO[Unit]): IO[(Int, Array[Byte], Int)] = {
      val armed = new AtomicReference[Option[() => IO[Unit]]](None)
      val reportCalls = new AtomicInteger(0)
      val source = Stream.emit(SseEvent.data("record", Json.obj("offset" -> Json.fromInt(42)))).covary[IO]

      for {
        failingRegistry <- IO.pure(new CapabilityRegistry[IO] {
          def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
          def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
          def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.Available)
          def changes: Stream[IO, CapabilityChange] = Stream.empty
          def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
          def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
            armed.get() match {
              case None => IO.unit
              case Some(action) =>
                val _ = reportCalls.incrementAndGet()
                action()
            }
          def probeNow(service: ServiceId): IO[Unit] = IO.unit
          def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
        })
        signals <- CapabilitySignals.make[IO](RegistryConfig.Default, failingRegistry, List(message))
        _ <- IO.delay(armed.set(Some(failAction)))
        built <- client(source)
        upstream = built._1
        answer <- GatewayTestServer
          .resource(extraRoutes = MessageStreamRoutes[IO](upstream, RbacPreCheck.allowAll[IO], signals))
          .use { server =>
            basicRequest
              .get(server.at(path))
              .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
              .send(server.backend)
              .flatMap(response => response.body.compile.to(Array).map(response.code.code -> _))
          }
        calls <- IO.delay(reportCalls.get())
      } yield (answer._1, answer._2, calls)
    }

    for {
      asyncFailed <- runCase(() => IO.raiseError(new RuntimeException("capability registry async failure")))
      syncThrown <- runCase(() => throw new RuntimeException("capability registry sync throw"))
    } yield List("async" -> asyncFailed, "sync" -> syncThrown).foreach {
      case (label, (status, body, calls)) =>
        assertEquals(status, 200, s"$label mode status")
        assert(calls >= 1, s"$label mode expected CapabilityRegistry.report to be invoked")
        val frames = SseFrames.parse(body)
        assertEquals(
          frames.map(_.name),
          List("record", "error"),
          s"$label mode must still emit ADR-035 terminal error frame after upstream clean close"
        )
        val envelope = SseFrames.terminalError(body)
        assertEquals(envelope.code, ErrorCode.UpstreamUnavailable.wire, s"$label mode error code")
    }
  }
}
