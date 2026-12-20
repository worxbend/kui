package kui.gateway.api

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.std.CountDownLatch
import cats.syntax.all.*
import io.circe.parser.decode
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}
import sttp.client4.*

import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{
  CapabilityChange,
  CapabilityEntry,
  CapabilityKey,
  CapabilitySnapshot,
  CapabilityState,
  ReasonCode
}
import kui.gateway.application.capability.{CapabilityRegistry, CapabilitySignals, RegistryConfig, Trigger}
import kui.gateway.contract.GatewayEndpoints
import kui.kernel.ServiceId
import kui.testkit.fakes.FakeStructuredLogger

/** That a browser can ask what works, and then be told about every change without asking again.
  *
  * Every assertion here goes over a real socket. The subject is the streaming wiring — whether the first
  * frame really is a snapshot, whether a second browser really gets its own copy, whether one disconnecting
  * really leaves the other alone — and a stub interpreter would be asserting the wiring it had replaced.
  */
final class CapabilityRoutesSuite extends CatsEffectSuite {

  private val cluster = ServiceId.unsafe("cluster")
  private val topic = ServiceId.unsafe("topic")
  private val clusterKey = CapabilityKey(cluster, None)
  private val topicKey = CapabilityKey(topic, None)

  private val outage: CapabilityState =
    CapabilityState.Unavailable(ReasonCode.UpstreamUnavailable, "refused", Instant.EPOCH)

  /** A gateway with the capability routes mounted, plus the registry behind them. */
  private def fixture(
      services: List[ServiceId] = List(cluster, topic),
      // Short by default, so the idle-heartbeat assertion does not take fifteen seconds. The tests that
      // are about *changes* turn it up, so a heartbeat cannot arrive before the change they are waiting
      // for and make them assert the wrong frame.
      heartbeat: scala.concurrent.duration.FiniteDuration = 200.millis
  ): Resource[IO, (GatewayTestServer.Running, CapabilityRegistry[IO], Ref[IO, List[ServiceId]])] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        // No debounce: the debounce is `CapabilityRegistrySuite`'s subject, and these assertions are
        // about frames on a wire.
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        GatewayTestServer.noTelemetry,
        logger
      )
      _ <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, services))
      probed <- Resource.eval(Ref.of[IO, List[ServiceId]](Nil))
      trigger = new Trigger[IO] {
        def probe(service: ServiceId): IO[Unit] = probed.update(_ :+ service)
      }
      routes = CapabilityRoutes[IO](
        registry,
        trigger,
        GatewayTestServer.noTelemetry,
        logger,
        kui.http.sse.SseConfig(heartbeatInterval = heartbeat)
      )
      server <- GatewayTestServer.resource(extraRoutes = routes)
    } yield (server, registry, probed)

  private def snapshotPath = s"${GatewayEndpoints.ApiPrefix}/capabilities"
  private def streamPath = s"${GatewayEndpoints.ApiPrefix}/capabilities/stream"

  /** Reads frames off the live stream until `count` of them have arrived, along with the HTTP response's
    * correlation header, then gives up the connection.
    */
  private def framesWithCorrelationId(
      server: GatewayTestServer.Running,
      count: Int,
      onFirstFrame: IO[Unit] = IO.unit
  ): IO[(Option[String], List[String])] =
    basicRequest
      .get(server.at(streamPath))
      .response(asStreamAlwaysUnsafe(sttp.capabilities.fs2.Fs2Streams[IO]))
      .send(server.backend)
      .flatMap { response =>
        val correlationHeader = response.header(kui.observability.Correlation.HeaderName)
        response.body
          .through(fs2.text.utf8.decode)
          .through(fs2.text.lines)
          .split(_.isEmpty)
          .map(_.toList.mkString("\n"))
          .filter(_.nonEmpty)
          .zipWithIndex
          .evalTap { case (_, index) => if index == 0L then onFirstFrame else IO.unit }
          .map(_._1)
          .take(count.toLong)
          .compile
          .toList
          .map(correlationHeader -> _)
      }
      .timeout(20.seconds)

  /** Reads frames off the live stream until `count` of them have arrived, then gives up the connection. */
  private def frames(
      server: GatewayTestServer.Running,
      count: Int,
      onFirstFrame: IO[Unit] = IO.unit
  ): IO[List[String]] =
    framesWithCorrelationId(server, count, onFirstFrame).map(_._2)

  /** A session and its CSRF token.
    *
    * The probe is a `POST`, so the edge's CSRF check applies to it like any other mutation (ADR-019). It is
    * not an exemption worth carving out: the endpoint makes the gateway call another service, and a page on
    * another origin must not be able to make it do that. UI-010 sends the token the same way, having read it
    * from `/api/v1/auth/me`.
    */
  private def session(server: GatewayTestServer.Running): IO[Map[String, String]] =
    server.get(s"${GatewayEndpoints.ApiPrefix}/auth/me").map { response =>
      val cookie = response.header("Set-Cookie").flatMap(_.split(";").headOption).getOrElse(fail("no cookie"))
      val token = decode[kui.gateway.contract.dto.AuthMeResponse](response.body)
        .fold(error => fail(error.getMessage), _.csrfToken)
      Map("Cookie" -> cookie, kui.gateway.api.auth.SessionMiddleware.CsrfHeaderName -> token)
    }

  private def eventNameOf(frame: String): String =
    frame.linesIterator.find(_.startsWith("event: ")).map(_.drop("event: ".length)).getOrElse("")

  private def dataOf(frame: String): String =
    frame.linesIterator.filter(_.startsWith("data: ")).map(_.drop("data: ".length)).mkString("\n")

  private def decodeSnapshot(frame: String): CapabilitySnapshot =
    decode[CapabilitySnapshot](dataOf(frame))
      .fold(error => fail(s"expected CapabilitySnapshot in '$frame': ${error.getMessage}"), identity)

  private def decodeChange(frame: String): CapabilityChange =
    decode[CapabilityChange](dataOf(frame))
      .fold(error => fail(s"expected CapabilityChange in '$frame': ${error.getMessage}"), identity)

  test("snapshotListsEveryConfiguredService") {
    fixture().use { (server, _, _) =>
      server.get(snapshotPath).map { response =>
        val snapshot =
          decode[CapabilitySnapshot](response.body).fold(error => fail(error.getMessage), identity)
        assertEquals(snapshot.entries.map(_.key.service.value).sorted, List("cluster", "topic"))
        // A service that is configured but has not been checked yet must be present and starting, not
        // missing. "We have not asked" and "it is not deployed" are different answers, and the browser
        // renders them differently.
        snapshot.entries.foreach {
          case CapabilityEntry(_, CapabilityState.Degraded(reason), _, _) =>
            assertEquals(reason.code, ReasonCode.Starting)
          case other => fail(s"expected degraded-starting before any poll, got $other")
        }
      }
    }
  }

  test("theSnapshotOfADeploymentWithNoServicesIsEmptyRatherThanAnError") {
    // The browser must be able to tell "nothing is configured" from "the gateway is not answering"; only
    // the second shows the full-screen error.
    fixture(services = Nil).use { (server, _, _) =>
      server.get(snapshotPath).map { response =>
        assertEquals(response.code.code, 200)
        assertEquals(decode[CapabilitySnapshot](response.body).map(_.entries), Right(Nil))
      }
    }
  }

  test("streamSendsAFullSnapshotAsTheFirstEvent") {
    // A long heartbeat, for the reason the change cases give: with the 200 ms default, a fully loaded test run
    // (sixteen forks sharing the CPU) was seen to deliver a heartbeat before the snapshot had been read, and
    // the frame under test here is the snapshot.
    fixture(heartbeat = 30.seconds).use { (server, _, _) =>
      frames(server, 1).map { received =>
        val first = received.head
        assertEquals(eventNameOf(first), CapabilityRoutes.EventName)
        val snapshot =
          decode[CapabilitySnapshot](dataOf(first)).fold(error => fail(error.getMessage), identity)
        assertEquals(snapshot.entries.map(_.key.service.value).sorted, List("cluster", "topic"))
        // The exact wire framing, byte for byte, because the browser's parser is tested against these
        // same bytes. Anything that changes the framing has to break here first.
        assert(first.startsWith(s"event: ${CapabilityRoutes.EventName}\ndata: {"), first.take(80))
      }
    }
  }

  test("streamSendsOneEventPerChangeAfterTheSnapshot") {
    fixture(heartbeat = 30.seconds).use { (server, registry, _) =>
      for {
        snapshotReceived <- Deferred[IO, Unit]
        received <- (
          frames(server, 3, onFirstFrame = snapshotReceived.complete(()).void),
          snapshotReceived.get *>
            registry.report(clusterKey, outage) *>
            registry.report(topicKey, CapabilityState.Available)
        ).parMapN((collected, _) => collected)
      } yield {
        assertEquals(received.size, 3)
        received.foreach(frame => assertEquals(eventNameOf(frame), CapabilityRoutes.EventName))
        // The snapshot, then exactly one frame per change, in the order the changes happened.
        val snapshot = decodeSnapshot(received.head)
        val initialByKey = snapshot.entries.map(entry => entry.key -> entry.state).toMap
        assertEquals(initialByKey.keySet, Set(clusterKey, topicKey))

        val firstChange = decodeChange(received(1))
        assertEquals(firstChange.entry.key, clusterKey)
        assertEquals(firstChange.entry.state, outage)
        assertEquals(firstChange.previous, initialByKey.get(clusterKey))

        val secondChange = decodeChange(received(2))
        assertEquals(secondChange.entry.key, topicKey)
        assertEquals(secondChange.entry.state, CapabilityState.Available)
        assertEquals(secondChange.previous, initialByKey.get(topicKey))
      }
    }
  }

  test("streamSendsAHeartbeatWhileIdle") {
    // A proxy that closes an idle connection would silently break the whole mechanism; the heartbeat is
    // what stops it, so its absence has to fail a test.
    fixture().use { (server, _, _) =>
      frames(server, 2).map { received =>
        assertEquals(eventNameOf(received.head), CapabilityRoutes.EventName)
        assertEquals(decodeSnapshot(received.head).entries.map(_.key).toSet, Set(clusterKey, topicKey))
        assertEquals(eventNameOf(received(1)), "heartbeat")
      }
    }
  }

  test("twoConcurrentSubscribersBothReceiveEveryChange") {
    fixture(heartbeat = 30.seconds).use { (server, registry, _) =>
      CountDownLatch[IO](2).flatMap { bothSubscribed =>
        (
          frames(server, 2, onFirstFrame = bothSubscribed.release),
          frames(server, 2, onFirstFrame = bothSubscribed.release),
          bothSubscribed.await *> registry.report(clusterKey, outage)
        ).parMapN { (first, second, _) =>
          List(first, second).foreach { received =>
            assertEquals(received.size, 2)
            received.foreach(frame => assertEquals(eventNameOf(frame), CapabilityRoutes.EventName))
            val snapshot = decodeSnapshot(received.head)
            val initialByKey = snapshot.entries.map(entry => entry.key -> entry.state).toMap
            assertEquals(initialByKey.keySet, Set(clusterKey, topicKey))

            val change = decodeChange(received(1))
            assertEquals(change.entry.key, clusterKey)
            assertEquals(change.entry.state, outage)
            assertEquals(change.previous, initialByKey.get(clusterKey))
          }
        }
      }
    }
  }

  test("disconnectingASubscriberDoesNotAffectTheOther") {
    fixture(heartbeat = 30.seconds).use { (server, registry, _) =>
      for {
        // One browser opens the stream, reads its snapshot, and goes away.
        disconnected <- frames(server, 1)
        _ = assertEquals(
          decodeSnapshot(disconnected.head).entries.map(_.key).toSet,
          Set(clusterKey, topicKey)
        )
        // The other is still there and still gets its changes.
        snapshotReceived <- Deferred[IO, Unit]
        received <- (
          frames(server, 2, onFirstFrame = snapshotReceived.complete(()).void),
          snapshotReceived.get *> registry.report(clusterKey, outage)
        ).parMapN((collected, _) => collected)
      } yield {
        assertEquals(received.size, 2)
        received.foreach(frame => assertEquals(eventNameOf(frame), CapabilityRoutes.EventName))
        val snapshot = decodeSnapshot(received.head)
        val initialByKey = snapshot.entries.map(entry => entry.key -> entry.state).toMap
        val change = decodeChange(received(1))
        assertEquals(change.entry.key, clusterKey)
        assertEquals(change.entry.state, outage)
        assertEquals(change.previous, initialByKey.get(clusterKey))
      }
    }
  }

  test("reconnectingWithLastEventIdStillReceivesAFullSnapshot") {
    // Documented behaviour, not an oversight: the capability stream carries no cursor, because capability
    // state is small and idempotent. Resending all of it costs one frame and cannot leave a client
    // holding a half-applied history.
    fixture().use { (server, registry, _) =>
      for {
        _ <- registry.report(clusterKey, outage)
        received <- basicRequest
          .get(server.at(streamPath))
          .header("Last-Event-ID", "whatever-a-browser-remembered")
          .response(asStreamAlwaysUnsafe(sttp.capabilities.fs2.Fs2Streams[IO]))
          .send(server.backend)
          .flatMap(
            _.body
              .through(fs2.text.utf8.decode)
              .through(fs2.text.lines)
              .split(_.isEmpty)
              .map(_.toList.mkString("\n"))
              .filter(_.nonEmpty)
              .take(1)
              .compile
              .toList
          )
          .timeout(20.seconds)
      } yield {
        assertEquals(eventNameOf(received.head), CapabilityRoutes.EventName)
        val snapshot = decodeSnapshot(received.head)
        val byKey = snapshot.entries.map(entry => entry.key -> entry.state).toMap
        assertEquals(byKey.keySet, Set(clusterKey, topicKey))
        assertEquals(byKey.get(clusterKey), Some(outage))
        byKey.get(topicKey) match {
          case Some(CapabilityState.Degraded(reason)) => assertEquals(reason.code, ReasonCode.Starting)
          case other => fail(s"expected degraded-starting for topic, got $other")
        }
      }
    }
  }

  test("probeReturnsTheRecomputedStateAndTriggersAPoll") {
    fixture().use { (server, registry, probed) =>
      for {
        _ <- registry.report(clusterKey, CapabilityState.Available)
        headers <- session(server)
        response <- server.post(s"$snapshotPath/cluster/probe", headers)
        asked <- probed.get
      } yield {
        assertEquals(response.code.code, 202)
        val entry = decode[CapabilityEntry](response.body).fold(error => fail(error.getMessage), identity)
        assertEquals(entry.key, clusterKey)
        assertEquals(entry.state, CapabilityState.Available)
        assertEquals(asked, List(cluster))
      }
    }
  }

  test("probeForAnUnknownServiceIsRejectedWithKuiValidation") {
    fixture().use { (server, _, probed) =>
      for {
        headers <- session(server)
        response <- server.post(s"$snapshotPath/not-a-service/probe", headers)
        asked <- probed.get
      } yield {
        val envelope = decode[ErrorEnvelope](response.body).fold(error => fail(error.getMessage), identity)
        assertEquals(envelope.code, "KUI-VALIDATION")
        // 400, not the 404 the task sketch named: `ErrorEnvelope.statusOf` is the one code-to-status
        // table in the system and maps KUI-VALIDATION to 400. The code is what the UI branches on.
        assertEquals(response.code.code, 400)
        assert(envelope.correlationId.nonEmpty, envelope.toString)
        assertEquals(
          Some(envelope.correlationId),
          response.header(kui.observability.Correlation.HeaderName)
        )
        assertEquals(asked, Nil, "an unknown service must not cause a poll")
      }
    }
  }

  test("aMidStreamFailureArrivesAsAnErrorEventRatherThanATruncatedConnection") {
    // ADR-035 exists because Kafbat closes the connection when something fails after the response
    // headers are already on the wire. A browser cannot tell that apart from a proxy timeout: it
    // reconnects, re-runs the same failing subscription, and loops with nothing on screen to say why.
    // Exactly one terminal event, and here it is the `error` half.
    val failing = new CapabilityRegistry[IO] {
      def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
      def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
      def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.NotConfigured)
      def changes: fs2.Stream[IO, kui.contracts.capability.CapabilityChange] = subscribeStream
      def subscribe: Resource[IO, fs2.Stream[IO, kui.contracts.capability.CapabilityChange]] =
        Resource.pure(subscribeStream)
      def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] = IO.unit
      def probeNow(service: ServiceId): IO[Unit] = IO.unit
      def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit

      // The subscription survives long enough for the snapshot frame to be written, then fails --
      // the shape of a registry subscription or a telemetry meter raising mid-stream.
      private def subscribeStream: fs2.Stream[IO, kui.contracts.capability.CapabilityChange] =
        fs2.Stream.sleep[IO](300.millis) >> fs2.Stream.raiseError[IO](new RuntimeException("boom"))
    }

    val resource = for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      trigger = new Trigger[IO] {
        def probe(service: ServiceId): IO[Unit] = IO.unit
      }
      routes = CapabilityRoutes[IO](
        failing,
        trigger,
        GatewayTestServer.noTelemetry,
        logger,
        kui.http.sse.SseConfig(heartbeatInterval = 30.seconds)
      )
      server <- GatewayTestServer.resource(extraRoutes = routes)
    } yield (server, logger)

    resource.use { (server, logger) =>
      for {
        (responseCorrelationId, received) <- framesWithCorrelationId(server, 2)
        // Written before the event is sent, so it is already there once the frame has arrived.
        errors <- logger.entries.map(_.filter(_.level == "error"))
      } yield {
        assertEquals(eventNameOf(received.head), CapabilityRoutes.EventName)
        assertEquals(eventNameOf(received(1)), "error")
        val envelope = decode[ErrorEnvelope](dataOf(received(1)))
          .fold(error => fail(s"${dataOf(received(1))} ($error)"), identity)
        assertEquals(envelope.code, "KUI-INTERNAL")
        assert(envelope.correlationId.nonEmpty, envelope.toString)
        assertEquals(responseCorrelationId, Some(envelope.correlationId))

        // The route's own comment says the id has to identify *this* stream in the logs, and with the
        // non-logging form it identified nothing: the cause was dropped and no entry carried the id. Exactly
        // one ERROR entry, under the id the browser was given, with the cause and the stream's name.
        assertEquals(errors.size, 1, errors.toString)
        val entry = errors.head
        assertEquals(
          entry.context.get(kui.observability.ContextKeys.CorrelationId),
          Some(envelope.correlationId)
        )
        assertEquals(
          entry.context.get(kui.observability.MetricNames.Attr.Stream),
          Some(CapabilityRoutes.EventName)
        )
        assertEquals(entry.throwable.map(_.getMessage), Some("boom"))
        // ...and the cause still goes nowhere near the wire (ADR-034).
        assert(!dataOf(received(1)).contains("boom"), dataOf(received(1)))
      }
    }
  }

  test("theStreamCarriesTheGatewaysCorrelationIdLikeEveryOtherResponse") {
    fixture().use { (server, _, _) =>
      basicRequest
        .get(server.at(streamPath))
        .response(asStreamAlwaysUnsafe(sttp.capabilities.fs2.Fs2Streams[IO]))
        .send(server.backend)
        .flatMap(response => response.body.take(1).compile.drain.as(response.header("X-Kui-Correlation-Id")))
        .map(id => assert(id.exists(_.nonEmpty), "the stream response carries no correlation id"))
    }
  }

  test("pre-allocated Sse.Instruments are reused across multiple capability SSE connections") {
    val resource = for {
      meterLookups <- Resource.eval(Ref.of[IO, Int](0))
      telemetry = new kui.observability.Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] =
          IO.whenA(name == "kui.stream")(meterLookups.update(_ + 1)) *>
            MeterProvider.noop[IO].get(name)
      }
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        GatewayTestServer.noTelemetry,
        logger
      )
      _ <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
      instruments <- Resource.eval(kui.http.sse.Sse.instruments[IO](telemetry, CapabilityRoutes.EventName))
      trigger = new Trigger[IO] {
        def probe(service: ServiceId): IO[Unit] = IO.unit
      }
      routes = CapabilityRoutes[IO](
        registry,
        trigger,
        instruments,
        logger,
        kui.http.sse.SseConfig(heartbeatInterval = 30.seconds),
        kui.security.rbac.RbacPolicy.Disabled
      )
      server <- GatewayTestServer.resource(extraRoutes = routes)
    } yield (server, meterLookups)

    resource.use { case (server, meterLookups) =>
      for {
        before <- meterLookups.get
        first <- frames(server, 1)
        second <- frames(server, 1)
        after <- meterLookups.get
      } yield {
        assertEquals(before, 1)
        assertEquals(after, 1, "connecting to /capabilities/stream must not re-allocate OTel instruments")
        assertEquals(eventNameOf(first.head), CapabilityRoutes.EventName)
        assertEquals(eventNameOf(second.head), CapabilityRoutes.EventName)
      }
    }
  }

  test("streamRoute returns a terminal error event when registry subscriber limit is reached") {
    val resource = for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        GatewayTestServer.noTelemetry,
        logger,
        maxSubscribers = 1
      )
      _ <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
      instruments <- Resource.eval(
        kui.http.sse.Sse.instruments[IO](GatewayTestServer.noTelemetry, CapabilityRoutes.EventName)
      )
      trigger = new Trigger[IO] {
        def probe(service: ServiceId): IO[Unit] = IO.unit
      }
      routes = CapabilityRoutes[IO](
        registry,
        trigger,
        instruments,
        logger,
        kui.http.sse.SseConfig(heartbeatInterval = 30.seconds),
        kui.security.rbac.RbacPolicy.Disabled
      )
      server <- GatewayTestServer.resource(extraRoutes = routes)
    } yield (server, registry, logger)

    resource.use { case (server, registry, logger) =>
      for {
        firstReady <- Deferred[IO, Unit]
        firstFiber <- frames(server, 2, onFirstFrame = firstReady.complete(()).void).start
        _ <- firstReady.get.timeout(10.seconds)
        // Second subscriber exceeds maxSubscribers = 1 and receives a terminal error event.
        (rejectedCorrelationId, rejected) <- framesWithCorrelationId(server, 1)
        entries <- logger.entries
        // Existing subscriber is unaffected and receives subsequent changes, then closes cleanly after frame 2.
        _ <- registry.report(clusterKey, outage)
        firstFrames <- firstFiber.joinWithNever
        // Wait for the server-side socket close to release the first subscriber's slot, then verify a new
        // subscriber can connect cleanly.
        recovered <- {
          def awaitSlot(remaining: Int): IO[Boolean] =
            registry.subscribe.use(_ => IO.pure(true)).attempt.flatMap {
              case Right(ok) => IO.pure(ok)
              case Left(_) if remaining > 0 => IO.sleep(25.millis) *> awaitSlot(remaining - 1)
              case Left(error) => IO.raiseError(error)
            }

          awaitSlot(80)
        }
      } yield {
        assertEquals(eventNameOf(rejected.head), "error")
        val rejectedEnvelope = decode[ErrorEnvelope](dataOf(rejected.head))
          .fold(error => fail(s"${dataOf(rejected.head)} ($error)"), identity)
        assertEquals(rejectedEnvelope.code, kui.kernel.error.ErrorCode.UpstreamUnavailable.wire)
        assertEquals(rejectedEnvelope.retryable, true)
        assertEquals(
          rejectedEnvelope.message,
          "capability stream subscriber limit reached; retry shortly"
        )
        assertEquals(rejectedCorrelationId, Some(rejectedEnvelope.correlationId))
        val errors = entries.filter(_.level == "error")
        assertEquals(errors, Nil, s"subscriber limit backpressure must not log ERROR: $errors")
        assert(
          entries.exists(entry =>
            entry.level == "warn" && entry.message.contains("capability subscriber limit")
          ),
          s"expected registry WARN entry, got: $entries"
        )
        assertEquals(firstFrames.size, 2)
        assertEquals(decodeChange(firstFrames(1)).entry.state, outage)
        assert(recovered)
      }
    }
  }
}
