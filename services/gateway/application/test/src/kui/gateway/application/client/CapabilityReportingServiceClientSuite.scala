package kui.gateway.application.client

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.{CancellationException, TimeoutException}

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import io.circe.Json
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{stringToPath, Endpoint, PublicEndpoint}

import kui.cluster.contract.ClusterEndpoints
import kui.cluster.contract.dto.ClustersResponse
import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{
  CapabilityChange,
  CapabilityEntry,
  CapabilityKey,
  CapabilityState,
  ClusterCapability,
  ReasonCode
}
import kui.gateway.application.GatewayServices
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.http.health.HealthEndpoints
import kui.http.sse.SseEvent
import kui.http.upstream.{CircuitEvent, CircuitState, UpstreamFailure}
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, CorrelationId, ServiceId}
import kui.observability.Telemetry
import kui.security.{Principal, SignedPrincipal}
import kui.testkit.fakes.FakeStructuredLogger

final class CapabilityReportingServiceClientSuite extends CatsEffectSuite {

  private val serviceId = GatewayServices.Cluster
  private val serviceKey = CapabilityKey(serviceId, None)
  private val clusterKey = CapabilityKey(serviceId, Some(ClusterId.unsafe("prod-eu")))
  private val ctx = CallContext(
    Principal.Anonymous,
    CorrelationId.unsafe("0123456789abcdef"),
    Some(ClusterId.unsafe("prod-eu"))
  )

  private val dummyStreamEndpoint
      : Endpoint[SignedPrincipal, Unit, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]] =
    kui.contracts.KuiEndpoint.internal.get
      .in("internal" / "v1" / "dummy" / "stream")
      .out(kui.http.sse.Sse.body[IO])

  final private case class TestRejection(error: KuiError)
      extends Exception(error.message)
      with TypedStreamRejection

  private def makeRawClient(
      id: ServiceId = serviceId,
      callAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(ApplicationError.NotFound("c", "x", ErrorCode.ClusterNotFound))),
      publicAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(InfrastructureError.Unreachable("cluster", "down"))),
      streamSource: Stream[IO, SseEvent] = Stream.empty,
      streamBytesSource: Option[Stream[IO, Byte]] = None,
      circuitStream: Stream[IO, CircuitEvent] = Stream.empty,
      subscribedCircuits: Option[Resource[IO, Stream[IO, CircuitEvent]]] = None
  ): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = id
      def circuitStates: Stream[IO, CircuitEvent] = circuitStream
      override def subscribedCircuitStates: Resource[IO, Stream[IO, CircuitEvent]] =
        subscribedCircuits.getOrElse(super.subscribedCircuitStates)
      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = callAnswer.map(_.map(_.asInstanceOf[O]))
      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = publicAnswer.map(_.map(_.asInstanceOf[O]))
      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = streamSource
      override def streamBytes[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, Byte] =
        streamBytesSource.getOrElse(super.streamBytes(endpoint, input)(ctx))
    }

  private def fixture(
      callAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(ApplicationError.NotFound("c", "x", ErrorCode.ClusterNotFound))),
      publicAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(InfrastructureError.Unreachable("cluster", "down"))),
      streamSource: Stream[IO, SseEvent] = Stream.empty,
      streamBytesSource: Option[Stream[IO, Byte]] = None,
      circuitStream: Stream[IO, CircuitEvent] = Stream.empty,
      subscribedCircuits: Option[Resource[IO, Stream[IO, CircuitEvent]]] = None
  ): Resource[IO, (ServiceClient[IO], CapabilityRegistry[IO], CapabilitySignals[IO])] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        Telemetry.noop[IO],
        logger
      )
      signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(serviceId)))
      _ <- Resource.eval(
        signals.updateService(serviceId)(_.copy(readiness = Some(ReadinessSignal.Ready))) *>
          signals.update(clusterKey)(
            _.copy(
              readiness = Some(ReadinessSignal.Ready),
              serviceReport = Some(ClusterCapability(configured = true, Nil, "available"))
            )
          )
      )
      raw = makeRawClient(
        serviceId,
        callAnswer,
        publicAnswer,
        streamSource,
        streamBytesSource,
        circuitStream,
        subscribedCircuits
      )
      wrapped = CapabilityReportingServiceClient.wrap[IO](raw, signals)
    } yield (wrapped, registry, signals)

  private def assertSameThrowable(outcome: Either[Throwable, ?], expected: Throwable): Unit =
    outcome match {
      case Left(actual) =>
        assert(actual eq expected, s"expected exact Throwable identity $expected, got $actual")
      case Right(value) =>
        fail(s"expected Left($expected), got Right($value)")
    }

  test("call reports InfrastructureError while passing Right, ApplicationError, and DomainError untouched") {
    val infraErr: KuiError = InfrastructureError.Timeout("cluster", 2000L)
    val appErr: KuiError = ApplicationError.NotFound("cluster", "missing", ErrorCode.ClusterNotFound)
    val domainErr: KuiError = DomainError.InvariantViolation("cluster invariant violated")
    val okPayload = ClustersResponse(Nil, Instant.parse("2026-09-03T10:11:12Z"))

    def runCall(
        answer: Either[KuiError, Any]
    ): IO[(Either[KuiError, ClustersResponse], CapabilityState, CapabilityState)] =
      fixture(callAnswer = IO.pure(answer)).use { case (client, registry, _) =>
        for {
          result <- client.call(ClusterEndpoints.listClusters, ())(ctx)
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
          cls <- registry.state(clusterKey)
        } yield (result, svc, cls)
      }

    val program = for {
      infraOutcome <- runCall(Left(infraErr))
      appOutcome <- runCall(Left(appErr))
      domainOutcome <- runCall(Left(domainErr))
      okOutcome <- runCall(Right(okPayload))
    } yield (infraOutcome, appOutcome, domainOutcome, okOutcome)

    TestControl.executeEmbed(program).map {
      case (
            (infraAnswer, infraSvc, infraCls),
            (appAnswer, appSvc, appCls),
            (domainAnswer, domainSvc, domainCls),
            (okAnswer, okSvc, okCls)
          ) =>
        assertEquals(infraAnswer, Left(infraErr))
        infraSvc match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected service Unavailable(UpstreamTimeout), got $other")
        }
        infraCls match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected cluster Unavailable(UpstreamTimeout), got $other")
        }

        assertEquals(appAnswer, Left(appErr))
        assertEquals(appSvc, CapabilityState.Available)
        assertEquals(appCls, CapabilityState.Available)

        assertEquals(domainAnswer, Left(domainErr))
        assertEquals(domainSvc, CapabilityState.Available)
        assertEquals(domainCls, CapabilityState.Available)

        assertEquals(okAnswer, Right(okPayload))
        assertEquals(okSvc, CapabilityState.Available)
        assertEquals(okCls, CapabilityState.Available)
    }
  }

  test("callPublic delegates untouched without reporting transport failures") {
    val expected: KuiError = InfrastructureError.Unreachable("cluster", "refused")
    val program =
      fixture(publicAnswer = IO.pure(Left(expected))).use { case (client, registry, _) =>
        for {
          answer <- client.callPublic(HealthEndpoints.ready, ())(ctx)
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
        } yield (answer, svc)
      }

    TestControl.executeEmbed(program).map { case (answer, svc) =>
      assertEquals(answer, Left(expected))
      assertEquals(svc, CapabilityState.Available)
    }
  }

  test(
    "streamBytes preserves exact Throwable identity and reports transport failures while ignoring business errors and cancellations"
  ) {
    val authErr = TestRejection(InfrastructureError.AuthFailed("cluster"))
    val appErr = TestRejection(ApplicationError.Forbidden("denied"))
    val domainErr = TestRejection(DomainError.InvariantViolation("bad rule"))
    val upstreamErr = UpstreamFailure(InfrastructureError.Timeout("cluster", 1000L))
    val ioErr = new IOException("connection reset")
    val timeoutErr = new TimeoutException("read timed out")
    val cancelErr = new CancellationException("canceled")

    def runStreamBytesError(
        error: Throwable
    ): IO[(Either[Throwable, Unit], CapabilityState, CapabilityState)] =
      fixture(streamBytesSource = Some(Stream.raiseError[IO](error))).use { case (client, registry, _) =>
        for {
          outcome <- client.streamBytes(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
          cls <- registry.state(clusterKey)
        } yield (outcome, svc, cls)
      }

    val program = for {
      authRejection <- runStreamBytesError(authErr)
      appRejection <- runStreamBytesError(appErr)
      domainRejection <- runStreamBytesError(domainErr)
      upstreamFailure <- runStreamBytesError(upstreamErr)
      ioFailure <- runStreamBytesError(ioErr)
      timeoutFailure <- runStreamBytesError(timeoutErr)
      cancelFailure <- runStreamBytesError(cancelErr)
    } yield (
      authRejection,
      appRejection,
      domainRejection,
      upstreamFailure,
      ioFailure,
      timeoutFailure,
      cancelFailure
    )

    TestControl.executeEmbed(program).map {
      case (authRej, appRej, domRej, upFail, ioFail, toFail, cancelFail) =>
        assertSameThrowable(authRej._1, authErr)
        assertEquals(
          authRej._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamAuth)
        )
        assertEquals(
          authRej._3 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamAuth)
        )

        assertSameThrowable(appRej._1, appErr)
        assertEquals(appRej._2, CapabilityState.Available)
        assertEquals(appRej._3, CapabilityState.Available)

        assertSameThrowable(domRej._1, domainErr)
        assertEquals(domRej._2, CapabilityState.Available)
        assertEquals(domRej._3, CapabilityState.Available)

        assertSameThrowable(upFail._1, upstreamErr)
        assertEquals(
          upFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamTimeout)
        )

        assertSameThrowable(ioFail._1, ioErr)
        assertEquals(
          ioFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamUnavailable)
        )

        assertSameThrowable(toFail._1, timeoutErr)
        assertEquals(
          toFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamTimeout)
        )

        assertSameThrowable(cancelFail._1, cancelErr)
        assertEquals(cancelFail._2, CapabilityState.Available)
    }
  }

  test("stream passes SseEvents through and reports transport failures while preserving exact Throwable") {
    val events = List(
      SseEvent("message", Json.obj("n" -> Json.fromInt(1)), Some("1")),
      SseEvent("done", Json.obj(), None)
    )
    val ioErr = new IOException("peer reset")
    val appErr = TestRejection(ApplicationError.Forbidden("denied"))

    val program = for {
      okEvents <- fixture(streamSource = Stream.emits(events).covary[IO]).use { case (client, registry, _) =>
        for {
          collected <- client.stream(dummyStreamEndpoint, ())(ctx).compile.toList
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
        } yield (collected, svc)
      }
      ioOutcome <- fixture(streamSource = Stream.raiseError[IO](ioErr)).use { case (client, registry, _) =>
        for {
          outcome <- client.stream(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
          cls <- registry.state(clusterKey)
        } yield (outcome, svc, cls)
      }
      appOutcome <- fixture(streamSource = Stream.raiseError[IO](appErr)).use { case (client, registry, _) =>
        for {
          outcome <- client.stream(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
        } yield (outcome, svc)
      }
    } yield (okEvents, ioOutcome, appOutcome)

    TestControl.executeEmbed(program).map {
      case ((collected, okSvc), (ioRes, ioSvc, ioCls), (appRes, appSvc)) =>
        assertEquals(collected, events)
        assertEquals(okSvc, CapabilityState.Available)

        assertSameThrowable(ioRes, ioErr)
        assertEquals(
          ioSvc match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamUnavailable)
        )
        assertEquals(
          ioCls match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
          Some(ReasonCode.UpstreamUnavailable)
        )

        assertSameThrowable(appRes, appErr)
        assertEquals(appSvc, CapabilityState.Available)
    }
  }

  test(
    "streamBytes delegates directly to delegate.streamBytes and wrap/isReportingTo handle same vs distinct signals"
  ) {
    val payload = "event: done\ndata: {}\n\n"
    val program = for {
      parsedCalled <- Ref.of[IO, Int](0)
      result <- fixture(
        streamSource = Stream.eval(parsedCalled.update(_ + 1)).drain,
        streamBytesSource = Some(Stream.emits(payload.getBytes(StandardCharsets.UTF_8)).covary[IO])
      ).use { case (client, registry, signals) =>
        val raw = makeRawClient()
        for {
          otherSignals <- CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(serviceId))
          wrappedSame = CapabilityReportingServiceClient.wrap[IO](client, signals)
          wrappedOther = CapabilityReportingServiceClient.wrap[IO](client, otherSignals)
          bytes <- wrappedSame.streamBytes(dummyStreamEndpoint, ())(ctx).compile.to(Array)
          parsedCount <- parsedCalled.get
        } yield (
          CapabilityReportingServiceClient.isReportingTo(raw, signals),
          CapabilityReportingServiceClient.isReportingTo(client, signals),
          CapabilityReportingServiceClient.isReportingTo(client, otherSignals),
          wrappedSame eq client,
          !(wrappedOther eq client) && CapabilityReportingServiceClient.isReportingTo(
            wrappedOther,
            otherSignals
          ),
          new String(bytes, StandardCharsets.UTF_8),
          parsedCount
        )
      }
    } yield result

    TestControl.executeEmbed(program).map {
      case (
            rawReporting,
            sameReporting,
            otherReporting,
            sameInstance,
            rewrappedForOther,
            text,
            parsedCount
          ) =>
        assert(!rawReporting, "unwrapped client must report isReportingTo == false")
        assert(sameReporting, "wrapped client must report isReportingTo == true for its own signals")
        assert(!otherReporting, "wrapped client must report isReportingTo == false for distinct signals")
        assert(sameInstance, "wrap must be idempotent for the same CapabilitySignals instance")
        assert(rewrappedForOther, "wrap must wrap again when targeting a distinct CapabilitySignals instance")
        assertEquals(text, payload)
        assertEquals(parsedCount, 0)
    }
  }

  test("wrapAll wraps every client in ServiceClients and preserves service routing and transport reporting") {
    val topicId = GatewayServices.Topic
    val topicErr: KuiError = InfrastructureError.Unreachable("topic", "refused")

    val program = (for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        Telemetry.noop[IO],
        logger
      )
      signals <- Resource.eval(
        CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(serviceId, topicId))
      )
      _ <- Resource.eval(
        signals.updateService(serviceId)(_.copy(readiness = Some(ReadinessSignal.Ready))) *>
          signals.updateService(topicId)(_.copy(readiness = Some(ReadinessSignal.Ready)))
      )
    } yield (registry, signals)).use { case (registry, signals) =>
      val clusterRaw = makeRawClient(id = serviceId)
      val topicRaw = makeRawClient(id = topicId, callAnswer = IO.pure(Left(topicErr)))
      val wrappedAll = CapabilityReportingServiceClient.wrapAll[IO](
        ServiceClients.of[IO](List(clusterRaw, topicRaw)),
        signals
      )
      val topicClient = wrappedAll.get(topicId).getOrElse(fail("missing topic client"))
      for {
        answer <- topicClient.call(ClusterEndpoints.listClusters, ())(ctx)
        _ <- IO.sleep(10.millis)
        clusterState <- registry.state(CapabilityKey(serviceId, None))
        topicState <- registry.state(CapabilityKey(topicId, None))
      } yield (wrappedAll.all, answer, clusterState, topicState)
    }

    TestControl.executeEmbed(program).map { case (clients, answer, clusterState, topicState) =>
      assertEquals(clients.map(_.service).toSet, Set(serviceId, topicId))
      assertEquals(answer, Left(topicErr))
      assertEquals(clusterState, CapabilityState.Available)
      topicState match {
        case CapabilityState.Unavailable(reason, _, _) =>
          assertEquals(reason, ReasonCode.UpstreamUnavailable)
        case other => fail(s"expected topic Unavailable(UpstreamUnavailable), got $other")
      }
    }
  }

  test("circuitStates and subscribedCircuitStates delegate faithfully to the underlying client") {
    val at = Instant.parse("2026-09-03T10:11:12Z")
    val directEvent = CircuitEvent("cluster", CircuitState.Open, at, Some("timeout"))
    val subscribedEvent = CircuitEvent("cluster", CircuitState.HalfOpen, at.plusSeconds(5), None)

    val program = fixture(
      circuitStream = Stream.emit(directEvent).covary[IO],
      subscribedCircuits = Some(Resource.pure(Stream.emit(subscribedEvent).covary[IO]))
    ).use { case (client, _, _) =>
      for {
        direct <- client.circuitStates.compile.toList
        subscribed <- client.subscribedCircuitStates.use(_.compile.toList)
      } yield (direct, subscribed)
    }

    TestControl.executeEmbed(program).map { case (direct, subscribed) =>
      assertEquals(direct, List(directEvent))
      assertEquals(subscribed, List(subscribedEvent))
    }
  }

  test(
    "reportStreamFailure recovers from non-fatal reporting errors and preserves the original stream error"
  ) {
    val originalError = new IOException("upstream socket closed")

    val program = for {
      shouldFail <- Ref.of[IO, Boolean](false)
      reportAttempts <- Ref.of[IO, Int](0)
      failingRegistry = new CapabilityRegistry[IO] {
        def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
        def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
        def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.NotConfigured)
        def changes: Stream[IO, CapabilityChange] = Stream.empty
        def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
        def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
          shouldFail.get.flatMap {
            case true =>
              reportAttempts.update(_ + 1) *> IO.raiseError(new RuntimeException("registry write failed"))
            case false => IO.unit
          }
        def probeNow(service: ServiceId): IO[Unit] = IO.unit
        def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
      }
      signals <- CapabilitySignals.make[IO](RegistryConfig.Default, failingRegistry, List(serviceId))
      _ <- shouldFail.set(true)
      raw = makeRawClient(
        streamSource = Stream.raiseError[IO](originalError),
        streamBytesSource = Some(Stream.raiseError[IO](originalError))
      )
      wrapped = CapabilityReportingServiceClient.wrap[IO](raw, signals)
      streamOutcome <- wrapped.stream(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
      bytesOutcome <- wrapped.streamBytes(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
      attempts <- reportAttempts.get
    } yield (streamOutcome, bytesOutcome, attempts)

    TestControl.executeEmbed(program).map { case (streamOutcome, bytesOutcome, attempts) =>
      assertEquals(attempts, 2, "both stream and streamBytes must have attempted reporting before recovering")
      assertSameThrowable(streamOutcome, originalError)
      assertSameThrowable(bytesOutcome, originalError)
    }
  }

  test(
    "local transport pool, shutdown, and policy refusals never dim a healthy service or its clusters"
  ) {
    final case class LocalTestRejection(error: KuiError)
        extends Exception(error.message)
        with TypedStreamRejection {
      override def isLocalRefusal: Boolean = true
    }

    val capacityErr = kui.http.upstream.HttpTls.CapacityExceeded()
    val closedErr = kui.http.upstream.HttpTls.TransportClosed()
    val addressErr = kui.http.upstream.HttpTls.AddressRejected()
    val wrappedCapacity = new RuntimeException("outer", capacityErr)
    val localRejection = LocalTestRejection(
      InfrastructureError.Timeout("cluster (transport queue full)", 0L)
    )

    val causes: List[(String, Throwable)] = List(
      "HttpTls.CapacityExceeded" -> capacityErr,
      "wrapped CapacityExceeded" -> wrappedCapacity,
      "HttpTls.TransportClosed" -> closedErr,
      "HttpTls.AddressRejected" -> addressErr,
      "TypedStreamRejection(isLocalRefusal=true)" -> localRejection
    )

    val program = causes.foldLeft(
      IO.pure(List.empty[(String, Throwable, Either[Throwable, Unit], CapabilityState, CapabilityState)])
    ) { (accIO, entry) =>
      val label = entry._1
      val cause = entry._2
      for {
        acc <- accIO
        res <- fixture(streamBytesSource = Some(Stream.raiseError[IO](cause))).use {
          case (client, registry, _) =>
            for {
              outcome <- client.streamBytes(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
              _ <- IO.sleep(10.millis)
              svc <- registry.state(serviceKey)
              cls <- registry.state(clusterKey)
            } yield (label, cause, outcome, svc, cls)
        }
      } yield acc :+ res
    }

    TestControl.executeEmbed(program).map { results =>
      results.foreach { case (label, cause, outcome, svc, cls) =>
        assertSameThrowable(outcome, cause)
        assertEquals(svc, CapabilityState.Available, s"$label must not dim healthy service")
        assertEquals(cls, CapabilityState.Available, s"$label must not dim healthy cluster")
      }
    }
  }

  test(
    "call and reportStreamFailure isolate both F-failing and synchronously throwing reporting errors"
  ) {
    val infraErr: KuiError = InfrastructureError.Timeout("cluster", 2000L)
    val streamErr = new IOException("upstream socket closed")
    val eagerThrowingRejection = new Exception("bad rejection") with TypedStreamRejection {
      def error: KuiError = throw new IllegalStateException("sync throw from TypedStreamRejection.error")
    }

    def runWithRegistryFailure(
        failEffect: () => IO[Unit]
    ): IO[
      (
          Either[KuiError, ClustersResponse],
          String,
          Either[Throwable, Unit],
          Either[Throwable, Unit],
          Either[Throwable, Unit],
          Int
      )
    ] =
      for {
        shouldFail <- IO(new java.util.concurrent.atomic.AtomicBoolean(false))
        attempts <- IO(new java.util.concurrent.atomic.AtomicInteger(0))
        failingRegistry = new CapabilityRegistry[IO] {
          def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
          def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
          def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.Available)
          def changes: Stream[IO, CapabilityChange] = Stream.empty
          def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
          def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
            if shouldFail.get() then {
              val _ = attempts.incrementAndGet()
              failEffect()
            } else IO.unit
          def probeNow(service: ServiceId): IO[Unit] = IO.unit
          def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
        }
        signals <- CapabilitySignals.make[IO](RegistryConfig.Default, failingRegistry, List(serviceId))
        _ <- IO(shouldFail.set(true))
        raw = makeRawClient(
          callAnswer = IO.pure(Left(infraErr)),
          streamSource = Stream.raiseError[IO](streamErr),
          streamBytesSource = Some(Stream.raiseError[IO](streamErr))
        )
        wrapped = CapabilityReportingServiceClient.wrap[IO](raw, signals)
        paired <- IO.both(
          wrapped.call(ClusterEndpoints.listClusters, ())(ctx),
          IO.sleep(10.millis).as("sibling-ok")
        )
        streamOutcome <- wrapped.stream(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
        bytesOutcome <- wrapped.streamBytes(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
        eagerOutcome <- CapabilityReportingServiceClient
          .reportStreamFailure[IO](serviceId, signals, eagerThrowingRejection)
          .attempt
        count <- IO(attempts.get())
      } yield (paired._1, paired._2, streamOutcome, bytesOutcome, eagerOutcome, count)

    val program = for {
      asyncRes <- runWithRegistryFailure(() => IO.raiseError(new RuntimeException("registry F-failure")))
      syncRes <- runWithRegistryFailure(() => throw new IllegalStateException("registry sync throw"))
    } yield (asyncRes, syncRes)

    TestControl.executeEmbed(program).map { case (asyncRes, syncRes) =>
      List("F-failure" -> asyncRes, "sync-throw" -> syncRes).foreach {
        case (label, (callAnswer, sibling, streamOutcome, bytesOutcome, eagerOutcome, count)) =>
          assertEquals(callAnswer, Left(infraErr), label)
          assertEquals(sibling, "sibling-ok", label)
          assertSameThrowable(streamOutcome, streamErr)
          assertSameThrowable(bytesOutcome, streamErr)
          assertEquals(eagerOutcome, Right(()), label)
          assertEquals(count, 3, s"$label must attempt reporting on call, stream, and streamBytes")
      }
    }
  }
}
