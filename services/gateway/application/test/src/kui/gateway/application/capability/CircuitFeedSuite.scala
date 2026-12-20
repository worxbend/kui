package kui.gateway.application.capability

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger

import kui.contracts.capability.{
  CapabilityChange,
  CapabilityEntry,
  CapabilityKey,
  CapabilityState,
  ClusterCapability,
  ReasonCode
}
import kui.gateway.application.client.{CallContext, ServiceClient, ServiceClients, StubServiceClient}
import kui.http.sse.SseEvent
import kui.http.upstream.{CircuitBreaker, CircuitEvent, CircuitState}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, PositiveInt, ServiceId}
import kui.testkit.fakes.FakeStructuredLogger

/** That an open circuit reaches the user.
  *
  * This is the gap the feed exists to close. When a breaker opens, the gateway stops calling that service —
  * including the readiness poll — so without this the gateway would know a service was unusable and the
  * sidebar would still say it was fine until a poll eventually timed out.
  */
final class CircuitFeedSuite extends CatsEffectSuite {

  private val cluster = ServiceId.unsafe("cluster")
  private val key = CapabilityKey(cluster, None)

  private def event(state: CircuitState) =
    CircuitEvent(cluster.value, state, Instant.EPOCH, Some("connection refused"))

  private def feeding[A](events: List[CircuitEvent])(read: CapabilityRegistry[IO] => IO[A]): IO[A] = {
    val program = StubServiceClient[IO](cluster).flatMap { stub =>
      (for {
        logger <- cats.effect.kernel.Resource.eval(FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          kui.observability.Telemetry.noop[IO],
          logger
        )
        signals <- cats.effect.kernel.Resource.eval(
          CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster))
        )
        _ <- CircuitFeed.resource[IO](ServiceClients.of(List(stub)), signals)
      } yield registry).use { registry =>
        events.foldLeft(IO.unit)((acc, one) => acc *> stub.circuit(one)) *>
          IO.sleep(1.second) *>
          read(registry)
      }
    }
    TestControl.executeEmbed(program)
  }

  private def run(states: List[CircuitState]) =
    feeding(states.map(event))(_.state(key))

  test("anOpenCircuitIsReportedAsUnavailable") {
    run(List(CircuitState.Open)).map {
      case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
      case other => fail(s"expected unavailable, got $other")
    }
  }

  test("aCircuitEventForANameThatIsNotAServiceIdIsDropped") {
    // W13-A1: `report`'s comment says "an event for a name that is not a service id is dropped rather than
    // guessed at" and the code wrapped the name with `ServiceId.unsafe`, which validates nothing — so an
    // event for any string reached `CapabilitySignals.update`, whose `Map.updated` creates the key it is
    // given. The breaker's name would then appear in the registry as a capability of its own, unavailable,
    // and reach the browser beside the real ones. Nothing here drove a name that was not already a
    // configured service, so the sentence was true of nothing. `ServiceId.from` is now what decides.
    val stray = CircuitEvent("Not A Service", CircuitState.Open, Instant.EPOCH, Some("connection refused"))

    feeding(List(stray))(_.snapshot.map(_.keySet)).map(keys => assertEquals(keys, Set(key)))
  }

  test("aCircuitThatClosesAgainLeavesTheServiceStarting") {
    // Closed means "we are no longer refusing calls", not "we have checked that it works". The service
    // goes back to whatever the readiness poll last said, which here is nothing yet.
    run(List(CircuitState.Open, CircuitState.HalfOpen, CircuitState.Closed)).map {
      case CapabilityState.Degraded(reason) => assertEquals(reason.code, ReasonCode.Starting)
      case other => fail(s"expected degraded-starting, got $other")
    }
  }

  test("aTransientErrorHandlingOneEventIsLoggedAndDoesNotStopSubsequentTransitions") {
    val program = StubServiceClient[IO](cluster).flatMap { stub =>
      for {
        logger <- FakeStructuredLogger[IO]
        failNext <- Ref.of[IO, Boolean](false)
        outcome <- (for {
          backing <- CapabilityRegistry.resource[IO](
            RegistryConfig.Default.copy(debounce = 1.millisecond),
            kui.observability.Telemetry.noop[IO],
            logger
          )
          flaky = new CapabilityRegistry[IO] {
            def snapshot: IO[Map[CapabilityKey, CapabilityState]] = backing.snapshot
            def entries: IO[List[CapabilityEntry]] = backing.entries
            def state(k: CapabilityKey): IO[CapabilityState] = backing.state(k)
            def changes: Stream[IO, CapabilityChange] = backing.changes
            def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = backing.subscribe

            def report(k: CapabilityKey, s: CapabilityState, name: Option[String]): IO[Unit] =
              failNext.getAndSet(false).flatMap {
                case true => IO.raiseError(new RuntimeException("transient failure"))
                case false => backing.report(k, s, name)
              }

            def probeNow(service: ServiceId): IO[Unit] = backing.probeNow(service)
            def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = backing.attachProbe(probe)
          }
          signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, flaky, List(cluster)))
          _ <- CircuitFeed.resource[IO](ServiceClients.of(List(stub)), signals, logger)
        } yield backing).use { registry =>
          for {
            _ <- failNext.set(true)
            // First transition triggers the transient failure inside report.
            _ <- stub.circuit(event(CircuitState.HalfOpen))
            _ <- IO.sleep(100.millis)
            // Second transition must still be processed by the surviving feed fiber.
            _ <- stub.circuit(event(CircuitState.Open))
            _ <- IO.sleep(1.second)
            state <- registry.state(key)
            warnings <- logger.entries.map(_.filter(_.level == "warn"))
          } yield (state, warnings)
        }
      } yield outcome
    }

    TestControl.executeEmbed(program).map { case (state, warnings) =>
      state match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
        case other => fail(s"expected subsequent Open transition to apply, got $other")
      }
      assertEquals(warnings.size, 1, warnings.toString)
      assertEquals(warnings.head.throwable.map(_.getMessage), Some("transient failure"))
    }
  }

  test("aNonFatalStreamErrorFromCircuitStatesIsLoggedCleanly") {
    val failingClient = new ServiceClient[IO] {
      val service: ServiceId = cluster
      def circuitStates: Stream[IO, CircuitEvent] =
        Stream.raiseError[IO](new RuntimeException("circuit stream died"))
      def call[I, O](
          endpoint: sttp.tapir.Endpoint[kui.security.SignedPrincipal, I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def callPublic[I, O](
          endpoint: sttp.tapir.PublicEndpoint[I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def stream[I](
          endpoint: sttp.tapir.Endpoint[
            kui.security.SignedPrincipal,
            I,
            kui.contracts.ErrorEnvelope,
            Stream[IO, Byte],
            sttp.capabilities.fs2.Fs2Streams[IO]
          ],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

    val program = for {
      logger <- FakeStructuredLogger[IO]
      warnings <- (for {
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default,
          kui.observability.Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
        _ <- CircuitFeed.resource[IO](ServiceClients.of(List(failingClient)), signals, logger)
      } yield ()).use { _ =>
        IO.sleep(100.millis) *> logger.entries.map(_.filter(_.level == "warn"))
      }
    } yield warnings

    TestControl.executeEmbed(program).map { warnings =>
      assertEquals(warnings.size, 1, warnings.toString)
      assertEquals(warnings.head.throwable.map(_.getMessage), Some("circuit stream died"))
    }
  }

  test("a failing client circuit stream is isolated and never cancels sibling client feeds") {
    val topic = ServiceId.unsafe("topic")
    val topicKey = CapabilityKey(topic, None)
    val failingClient = new ServiceClient[IO] {
      val service: ServiceId = cluster
      def circuitStates: Stream[IO, CircuitEvent] =
        Stream.raiseError[IO](new RuntimeException("cluster feed failed"))
      def call[I, O](
          endpoint: sttp.tapir.Endpoint[kui.security.SignedPrincipal, I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def callPublic[I, O](
          endpoint: sttp.tapir.PublicEndpoint[I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def stream[I](
          endpoint: sttp.tapir.Endpoint[
            kui.security.SignedPrincipal,
            I,
            kui.contracts.ErrorEnvelope,
            Stream[IO, Byte],
            sttp.capabilities.fs2.Fs2Streams[IO]
          ],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

    val program = StubServiceClient[IO](topic).flatMap { healthyTopic =>
      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- (for {
          registry <- CapabilityRegistry.resource[IO](
            RegistryConfig.Default.copy(debounce = 1.millisecond),
            kui.observability.Telemetry.noop[IO],
            logger
          )
          signals <- Resource.eval(
            CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster, topic))
          )
          _ <- CircuitFeed.resource[IO](ServiceClients.of(List(failingClient, healthyTopic)), signals, logger)
        } yield registry).use { registry =>
          for {
            _ <- IO.sleep(100.millis)
            _ <- healthyTopic.circuit(
              CircuitEvent(topic.value, CircuitState.Open, Instant.EPOCH, Some("connection refused"))
            )
            _ <- IO.sleep(1.second)
            topicState <- registry.state(topicKey)
            warnings <- logger.entries.map(_.filter(_.level == "warn"))
          } yield (topicState, warnings)
        }
      } yield outcome
    }

    TestControl.executeEmbed(program).map { case (topicState, warnings) =>
      topicState match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
        case other => fail(s"sibling topic feed was killed by cluster feed failure: $other")
      }
      assertEquals(warnings.size, 1, warnings.toString)
      assertEquals(warnings.head.context.get("service"), Some(cluster.value))
    }
  }

  test("Topic-backed subscribedCircuitStates receives an Open transition emitted immediately after startup") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      breaker <- CircuitBreaker.make[IO](cluster.value, PositiveInt.unsafe(1), 30.seconds)
      topicBackedClient = new ServiceClient[IO] {
        val service: ServiceId = cluster
        def circuitStates: Stream[IO, CircuitEvent] = breaker.events
        override def subscribedCircuitStates: Resource[IO, Stream[IO, CircuitEvent]] = breaker.subscribed
        def call[I, O](
            endpoint: sttp.tapir.Endpoint[
              kui.security.SignedPrincipal,
              I,
              kui.contracts.ErrorEnvelope,
              O,
              Any
            ],
            input: I
        )(ctx: CallContext): IO[Either[KuiError, O]] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def callPublic[I, O](
            endpoint: sttp.tapir.PublicEndpoint[I, kui.contracts.ErrorEnvelope, O, Any],
            input: I
        )(ctx: CallContext): IO[Either[KuiError, O]] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def stream[I](
            endpoint: sttp.tapir.Endpoint[
              kui.security.SignedPrincipal,
              I,
              kui.contracts.ErrorEnvelope,
              Stream[IO, Byte],
              sttp.capabilities.fs2.Fs2Streams[IO]
            ],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }
      state <- (for {
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          kui.observability.Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
        _ <- CircuitFeed.resource[IO](ServiceClients.of(List(topicBackedClient)), signals, logger)
      } yield registry).use { registry =>
        // Trip the breaker immediately with zero sleep: subscription must already be registered.
        breaker.protect(IO.raiseError[Unit](new RuntimeException("upstream down"))).attempt *>
          IO.sleep(1.second) *>
          registry.state(key)
      }
    } yield state

    TestControl.executeEmbed(program).map {
      case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
      case other => fail(s"early Topic Open transition was lost during startup: $other")
    }
  }

  test(
    "circuit Open and Closed transitions propagate to already-known per-cluster keys and preserve NotConfigured"
  ) {
    val prodKey = CapabilityKey(cluster, Some(ClusterId.unsafe("prod-eu")))
    val retiredKey = CapabilityKey(cluster, Some(ClusterId.unsafe("retired")))

    val program = StubServiceClient[IO](cluster).flatMap { stub =>
      (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          kui.observability.Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
        _ <- CircuitFeed.resource[IO](ServiceClients.of(List(stub)), signals, logger)
      } yield (registry, signals)).use { case (registry, signals) =>
        for {
          _ <- signals.updateService(cluster)(_.copy(readiness = Some(ReadinessSignal.Ready)))
          _ <- signals.update(prodKey)(
            _.copy(
              readiness = Some(ReadinessSignal.Ready),
              serviceReport = Some(ClusterCapability(configured = true, Nil, "available"))
            )
          )
          _ <- signals.update(retiredKey)(
            _.copy(
              readiness = Some(ReadinessSignal.Ready),
              serviceReport = Some(ClusterCapability(configured = false, Nil, "not_configured"))
            )
          )
          _ <- stub.circuit(event(CircuitState.Open))
          _ <- IO.sleep(100.millis)
          serviceOpen <- registry.state(key)
          prodOpen <- registry.state(prodKey)
          retiredOpen <- registry.state(retiredKey)
          _ <- stub.circuit(event(CircuitState.Closed))
          _ <- IO.sleep(100.millis)
          serviceClosed <- registry.state(key)
          prodClosed <- registry.state(prodKey)
          retiredClosed <- registry.state(retiredKey)
        } yield (serviceOpen, prodOpen, retiredOpen, serviceClosed, prodClosed, retiredClosed)
      }
    }

    TestControl.executeEmbed(program).map {
      case (serviceOpen, prodOpen, retiredOpen, serviceClosed, prodClosed, retiredClosed) =>
        serviceOpen match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
          case other => fail(s"expected service Unavailable(CircuitOpen), got $other")
        }
        prodOpen match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
          case other => fail(s"expected prod cluster Unavailable(CircuitOpen), got $other")
        }
        assertEquals(retiredOpen, CapabilityState.NotConfigured)
        assertEquals(serviceClosed, CapabilityState.Available)
        assertEquals(prodClosed, CapabilityState.Available)
        assertEquals(retiredClosed, CapabilityState.NotConfigured)
    }
  }

  test("a synchronously throwing logger in CircuitFeed cannot kill event processing or sibling feeds") {
    val topic = ServiceId.unsafe("topic")
    val topicKey = CapabilityKey(topic, None)
    val throwingLogger = new StructuredLogger[IO] {
      def trace(message: => String): IO[Unit] = IO.unit
      def debug(message: => String): IO[Unit] = IO.unit
      def info(message: => String): IO[Unit] = IO.unit
      def warn(message: => String): IO[Unit] = IO.unit
      def error(message: => String): IO[Unit] = IO.unit
      def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
        throw new IllegalStateException("logger exploded synchronously")
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
    }

    val failingStreamClient = new ServiceClient[IO] {
      val service: ServiceId = cluster
      def circuitStates: Stream[IO, CircuitEvent] =
        Stream.raiseError[IO](new RuntimeException("cluster feed failed"))
      def call[I, O](
          endpoint: sttp.tapir.Endpoint[kui.security.SignedPrincipal, I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def callPublic[I, O](
          endpoint: sttp.tapir.PublicEndpoint[I, kui.contracts.ErrorEnvelope, O, Any],
          input: I
      )(ctx: CallContext): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def stream[I](
          endpoint: sttp.tapir.Endpoint[
            kui.security.SignedPrincipal,
            I,
            kui.contracts.ErrorEnvelope,
            Stream[IO, Byte],
            sttp.capabilities.fs2.Fs2Streams[IO]
          ],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

    val program = StubServiceClient[IO](topic).flatMap { healthyTopic =>
      for {
        regLogger <- FakeStructuredLogger[IO]
        failNext <- Ref.of[IO, Boolean](false)
        topicState <- (for {
          backing <- CapabilityRegistry.resource[IO](
            RegistryConfig.Default.copy(debounce = 1.millisecond),
            kui.observability.Telemetry.noop[IO],
            regLogger
          )
          flaky = new CapabilityRegistry[IO] {
            def snapshot: IO[Map[CapabilityKey, CapabilityState]] = backing.snapshot
            def entries: IO[List[CapabilityEntry]] = backing.entries
            def state(k: CapabilityKey): IO[CapabilityState] = backing.state(k)
            def changes: Stream[IO, CapabilityChange] = backing.changes
            def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = backing.subscribe
            def report(k: CapabilityKey, s: CapabilityState, name: Option[String]): IO[Unit] =
              failNext.getAndSet(false).flatMap {
                case true => IO.raiseError(new RuntimeException("transient event failure"))
                case false => backing.report(k, s, name)
              }
            def probeNow(service: ServiceId): IO[Unit] = backing.probeNow(service)
            def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = backing.attachProbe(probe)
          }
          signals <- Resource.eval(
            CapabilitySignals.make[IO](RegistryConfig.Default, flaky, List(cluster, topic))
          )
          _ <- CircuitFeed.resource[IO](
            ServiceClients.of(List(failingStreamClient, healthyTopic)),
            signals,
            throwingLogger
          )
        } yield backing).use { registry =>
          for {
            // Allow failingStreamClient's stream error to invoke logStreamFailure with throwingLogger.
            _ <- IO.sleep(100.millis)
            // Trigger event error on healthyTopic to invoke logEventFailure with throwingLogger.
            _ <- failNext.set(true)
            _ <- healthyTopic.circuit(
              CircuitEvent(topic.value, CircuitState.HalfOpen, Instant.EPOCH, Some("flaky"))
            )
            _ <- IO.sleep(100.millis)
            // Subsequent Open event must still be applied.
            _ <- healthyTopic.circuit(
              CircuitEvent(topic.value, CircuitState.Open, Instant.EPOCH, Some("connection refused"))
            )
            _ <- IO.sleep(1.second)
            state <- registry.state(topicKey)
          } yield state
        }
      } yield topicState
    }

    TestControl.executeEmbed(program).map {
      case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
      case other => fail(s"expected surviving topic feed to report CircuitOpen, got $other")
    }
  }
}
