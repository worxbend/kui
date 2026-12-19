package kui.gateway.application.capability

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.effect.testkit.TestControl
import munit.CatsEffectSuite

import kui.contracts.capability.{CapabilityKey, CapabilityState, ReasonCode}
import kui.kernel.ServiceId
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError}
import kui.observability.Telemetry
import kui.testkit.fakes.FakeStructuredLogger

final class CapabilitySignalsSuite extends CatsEffectSuite {

  private val cluster = ServiceId.unsafe("cluster")
  private val clusterKey = CapabilityKey(cluster, None)
  private val at = Instant.parse("2026-09-03T10:11:12Z")

  test("reasonOf classifies direct infrastructure errors and remote wire infrastructure codes") {
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.CircuitOpen("cluster", at)),
      ReasonCode.CircuitOpen
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Timeout("cluster", 1000L)),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.AuthFailed("cluster")),
      ReasonCode.UpstreamAuth
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Unreachable("cluster", "refused")),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Upstream("cluster", 502)),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.SerdeUnavailable("avro", "down")),
      ReasonCode.UpstreamUnavailable
    )

    // Remote infrastructure errors decoded from upstream ErrorEnvelopes retain timeout/auth classification.
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Remote(ErrorCode.Timeout, "timed out", Nil)),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      CapabilitySignals.reasonOf(
        InfrastructureError.Remote(ErrorCode.StoreReplayTimeout, "replay timed out", Nil)
      ),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Remote(ErrorCode.UpstreamAuth, "bad creds", Nil)),
      ReasonCode.UpstreamAuth
    )
    assertEquals(
      CapabilitySignals.reasonOf(
        InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "unreachable", Nil)
      ),
      ReasonCode.UpstreamUnavailable
    )
    // InfrastructureError.Remote codes whose ReasonCode.ofCode is Unknown map to UpstreamUnavailable.
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Remote(ErrorCode.Internal, "boom", Nil)),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      CapabilitySignals.reasonOf(InfrastructureError.Remote(ErrorCode.StoreCrypto, "decrypt failed", Nil)),
      ReasonCode.UpstreamUnavailable
    )
    // Non-infrastructure errors fall back to UpstreamUnavailable if passed directly.
    assertEquals(
      CapabilitySignals.reasonOf(DomainError.InvariantViolation("bad")),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      CapabilitySignals.reasonOf(ApplicationError.Invalid("bad", Nil)),
      ReasonCode.UpstreamUnavailable
    )
  }

  test("reportTransportFailure preserves UpstreamTimeout and UpstreamAuth for InfrastructureError.Remote") {
    def reportedReason(error: InfrastructureError): IO[ReasonCode] = {
      val fixture = for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster)))
      } yield (registry, signals)

      fixture.use { case (registry, signals) =>
        for {
          _ <- signals.updateService(cluster)(_.copy(readiness = Some(ReadinessSignal.Ready)))
          _ <- signals.reportTransportFailure(cluster, error)
          _ <- IO.sleep(10.millis)
          state <- registry.state(clusterKey)
        } yield state match {
          case CapabilityState.Unavailable(reason, _, _) => reason
          case other => fail(s"expected Unavailable for $error, got $other")
        }
      }
    }

    val program = for {
      timeout <- reportedReason(InfrastructureError.Remote(ErrorCode.Timeout, "upstream timed out", Nil))
      replay <- reportedReason(
        InfrastructureError.Remote(ErrorCode.StoreReplayTimeout, "replay timed out", Nil)
      )
      auth <- reportedReason(InfrastructureError.Remote(ErrorCode.UpstreamAuth, "rejected", Nil))
      internal <- reportedReason(InfrastructureError.Remote(ErrorCode.Internal, "boom", Nil))
    } yield (timeout, replay, auth, internal)

    TestControl.executeEmbed(program).map { case (timeout, replay, auth, internal) =>
      assertEquals(timeout, ReasonCode.UpstreamTimeout)
      assertEquals(replay, ReasonCode.UpstreamTimeout)
      assertEquals(auth, ReasonCode.UpstreamAuth)
      assertEquals(internal, ReasonCode.UpstreamUnavailable)
    }
  }
}
