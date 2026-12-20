package kui.gateway.application.client

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.{CancellationException, TimeoutException}

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{stringToPath, Endpoint, PublicEndpoint}

import kui.cluster.contract.ClusterEndpoints
import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{CapabilityKey, CapabilityState, ClusterCapability, ReasonCode}
import kui.gateway.application.GatewayServices
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.http.health.HealthEndpoints
import kui.http.sse.SseEvent
import kui.http.upstream.{CircuitEvent, UpstreamFailure}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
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

  private def fixture(
      callAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(ApplicationError.NotFound("c", "x", ErrorCode.ClusterNotFound))),
      publicAnswer: IO[Either[KuiError, Any]] =
        IO.pure(Left(InfrastructureError.Unreachable("cluster", "down"))),
      streamSource: Stream[IO, SseEvent] = Stream.empty,
      streamBytesSource: Option[Stream[IO, Byte]] = None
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
      raw = new ServiceClient[IO] {
        val service: ServiceId = serviceId
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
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
      wrapped = CapabilityReportingServiceClient.wrap[IO](raw, signals)
    } yield (wrapped, registry, signals)

  test("call reports InfrastructureError to service and cluster keys while ignoring ApplicationError") {
    val program = for {
      infraOutcome <- fixture(callAnswer = IO.pure(Left(InfrastructureError.Timeout("cluster", 2000L)))).use {
        case (client, registry, _) =>
          for {
            answer <- client.call(ClusterEndpoints.listClusters, ())(ctx)
            _ <- IO.sleep(10.millis)
            svc <- registry.state(serviceKey)
            cls <- registry.state(clusterKey)
          } yield (answer, svc, cls)
      }
      appOutcome <- fixture(
        callAnswer = IO.pure(Left(ApplicationError.NotFound("cluster", "missing", ErrorCode.ClusterNotFound)))
      ).use { case (client, registry, _) =>
        for {
          answer <- client.call(ClusterEndpoints.listClusters, ())(ctx)
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
          cls <- registry.state(clusterKey)
        } yield (answer, svc, cls)
      }
    } yield (infraOutcome, appOutcome)

    TestControl.executeEmbed(program).map {
      case ((infraAnswer, infraSvc, infraCls), (appAnswer, appSvc, appCls)) =>
        assert(infraAnswer.isLeft)
        infraSvc match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected service Unavailable(UpstreamTimeout), got $other")
        }
        infraCls match {
          case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected cluster Unavailable(UpstreamTimeout), got $other")
        }

        assert(appAnswer.isLeft)
        assertEquals(appSvc, CapabilityState.Available)
        assertEquals(appCls, CapabilityState.Available)
    }
  }

  test("callPublic delegates untouched without reporting transport failures") {
    val program =
      fixture(publicAnswer = IO.pure(Left(InfrastructureError.Unreachable("cluster", "refused")))).use {
        case (client, registry, _) =>
          for {
            answer <- client.callPublic(HealthEndpoints.ready, ())(ctx)
            _ <- IO.sleep(10.millis)
            svc <- registry.state(serviceKey)
          } yield (answer, svc)
      }

    TestControl.executeEmbed(program).map { case (answer, svc) =>
      assert(answer.isLeft)
      assertEquals(svc, CapabilityState.Available)
    }
  }

  test(
    "streamBytes reports TypedStreamRejection(InfrastructureError), UpstreamFailure, and IOException/TimeoutException while ignoring ApplicationError and CancellationException"
  ) {
    def runStreamError(error: Throwable): IO[(Either[Throwable, Unit], CapabilityState, CapabilityState)] =
      fixture(streamBytesSource = Some(Stream.raiseError[IO](error))).use { case (client, registry, _) =>
        for {
          outcome <- client.streamBytes(dummyStreamEndpoint, ())(ctx).compile.drain.attempt
          _ <- IO.sleep(10.millis)
          svc <- registry.state(serviceKey)
          cls <- registry.state(clusterKey)
        } yield (outcome, svc, cls)
      }

    val program = for {
      authRejection <- runStreamError(TestRejection(InfrastructureError.AuthFailed("cluster")))
      appRejection <- runStreamError(TestRejection(ApplicationError.Forbidden("denied")))
      upstreamFailure <- runStreamError(UpstreamFailure(InfrastructureError.Timeout("cluster", 1000L)))
      ioFailure <- runStreamError(new IOException("connection reset"))
      timeoutFailure <- runStreamError(new TimeoutException("read timed out"))
      cancelFailure <- runStreamError(new CancellationException("canceled"))
    } yield (authRejection, appRejection, upstreamFailure, ioFailure, timeoutFailure, cancelFailure)

    TestControl.executeEmbed(program).map { case (authRej, appRej, upFail, ioFail, toFail, cancelFail) =>
      assert(authRej._1.isLeft)
      assertEquals(
        authRej._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
        Some(ReasonCode.UpstreamAuth)
      )
      assertEquals(
        authRej._3 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
        Some(ReasonCode.UpstreamAuth)
      )

      assert(appRej._1.isLeft)
      assertEquals(appRej._2, CapabilityState.Available)
      assertEquals(appRej._3, CapabilityState.Available)

      assert(upFail._1.isLeft)
      assertEquals(
        upFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
        Some(ReasonCode.UpstreamTimeout)
      )

      assert(ioFail._1.isLeft)
      assertEquals(
        ioFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
        Some(ReasonCode.UpstreamUnavailable)
      )

      assert(toFail._1.isLeft)
      assertEquals(
        toFail._2 match { case CapabilityState.Unavailable(r, _, _) => Some(r); case _ => None },
        Some(ReasonCode.UpstreamTimeout)
      )

      assert(cancelFail._1.isLeft)
      assertEquals(cancelFail._2, CapabilityState.Available)
    }
  }

  test("streamBytes delegates directly to delegate.streamBytes and wrap is idempotent") {
    val payload = "event: done\ndata: {}\n\n"
    val program = for {
      parsedCalled <- Ref.of[IO, Int](0)
      result <- fixture(
        streamSource = Stream.eval(parsedCalled.update(_ + 1)).drain,
        streamBytesSource = Some(Stream.emits(payload.getBytes(StandardCharsets.UTF_8)).covary[IO])
      ).use { case (client, _, signals) =>
        val wrappedAgain = CapabilityReportingServiceClient.wrap[IO](client, signals)
        for {
          bytes <- wrappedAgain.streamBytes(dummyStreamEndpoint, ())(ctx).compile.to(Array)
          parsedCount <- parsedCalled.get
        } yield (wrappedAgain eq client, new String(bytes, StandardCharsets.UTF_8), parsedCount)
      }
    } yield result

    TestControl.executeEmbed(program).map { case (sameInstance, text, parsedCount) =>
      assert(sameInstance, "wrap must be idempotent for the same CapabilitySignals instance")
      assertEquals(text, payload)
      assertEquals(parsedCount, 0)
    }
  }
}
