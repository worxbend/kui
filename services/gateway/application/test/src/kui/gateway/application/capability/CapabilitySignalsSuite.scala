package kui.gateway.application.capability

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import munit.CatsEffectSuite

import kui.contracts.capability.{
  CapabilityChange,
  CapabilityEntry,
  CapabilityKey,
  CapabilityState,
  ClusterCapability,
  ReasonCode
}
import kui.http.upstream.CircuitState
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, ServiceId}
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

  test("concurrent update calls are serialized so a stale fold cannot overwrite a newer state") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      reported <- Ref.of[IO, Vector[CapabilityState]](Vector.empty)
      snapshotCalls <- Ref.of[IO, Int](0)
      stateCalls <- Ref.of[IO, Int](0)
      staleInsideState <- Deferred[IO, Unit]
      result <- CapabilityRegistry
        .resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        .use { backing =>
          // Wraps the real registry so that the first non-initial state lookup (from the failing writer)
          // pauses for 100ms of virtual time. Without serialization in CapabilitySignals.update, the
          // concurrent recovery writer overtakes it, commits Available, and is then overwritten by the
          // stale Unavailable fold.
          val spying = new CapabilityRegistry[IO] {
            def snapshot: IO[Map[CapabilityKey, CapabilityState]] =
              snapshotCalls.update(_ + 1) *> backing.snapshot

            def entries: IO[List[CapabilityEntry]] = backing.entries
            def state(key: CapabilityKey): IO[CapabilityState] =
              stateCalls.updateAndGet(_ + 1).flatMap { call =>
                // Call 1 is the initial registration inside CapabilitySignals.make; call 2 is writer A.
                if call == 2 then staleInsideState.complete(()) *> IO.sleep(100.millis) *> backing.state(key)
                else backing.state(key)
              }
            def changes: Stream[IO, CapabilityChange] = backing.changes
            def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = backing.subscribe

            def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
              reported.update(_ :+ state) *> backing.report(key, state, name)

            def probeNow(service: ServiceId): IO[Unit] = backing.probeNow(service)
            def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = backing.attachProbe(probe)
          }

          for {
            signals <- CapabilitySignals.make[IO](RegistryConfig.Default, spying, List(cluster))
            _ <- reported.set(Vector.empty)
            writerA <- signals
              .updateService(cluster)(
                _.copy(readiness =
                  Some(ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, "refused", at))
                )
              )
              .start
            _ <- staleInsideState.get
            writerB <- signals
              .updateService(cluster)(_.copy(readiness = Some(ReadinessSignal.Ready)))
              .start
            _ <- writerA.joinWithNever
            _ <- writerB.joinWithNever
            _ <- IO.sleep(10.millis)
            finalState <- backing.state(clusterKey)
            finalInputs <- signals.inputs(clusterKey)
            sequence <- reported.get
            snapshots <- snapshotCalls.get
          } yield (finalState, finalInputs.readiness, sequence.toList, snapshots)
        }
    } yield result

    TestControl.executeEmbed(program).map { case (finalState, finalReadiness, sequence, snapshots) =>
      assertEquals(snapshots, 0, "update must use O(1) registry.state(key), never full registry.snapshot")
      assertEquals(finalReadiness, Some(ReadinessSignal.Ready))
      assertEquals(finalState, CapabilityState.Available)
      assertEquals(sequence.size, 2, s"expected two serialized reports, got $sequence")
      assert(
        sequence.head match {
          case CapabilityState.Unavailable(_, _, _) => true
          case _ => false
        },
        s"expected writer A's Unavailable first, got $sequence"
      )
      assertEquals(sequence(1), CapabilityState.Available)
    }
  }

  test("canceling update mid-critical-section completes registry report so store and registry stay in sync") {
    val program = for {
      logger <- FakeStructuredLogger[IO]
      stateCalls <- Ref.of[IO, Int](0)
      enteredState <- Deferred[IO, Unit]
      releaseState <- Deferred[IO, Unit]
      result <- CapabilityRegistry
        .resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        .use { backing =>
          val gating = new CapabilityRegistry[IO] {
            def snapshot: IO[Map[CapabilityKey, CapabilityState]] = backing.snapshot
            def entries: IO[List[CapabilityEntry]] = backing.entries
            def state(key: CapabilityKey): IO[CapabilityState] =
              stateCalls.updateAndGet(_ + 1).flatMap { call =>
                if call == 2 then enteredState.complete(()) *> releaseState.get *> backing.state(key)
                else backing.state(key)
              }
            def changes: Stream[IO, CapabilityChange] = backing.changes
            def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = backing.subscribe
            def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
              backing.report(key, state, name)
            def probeNow(service: ServiceId): IO[Unit] = backing.probeNow(service)
            def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = backing.attachProbe(probe)
          }

          for {
            signals <- CapabilitySignals.make[IO](RegistryConfig.Default, gating, List(cluster))
            writer <- signals
              .updateService(cluster)(_.copy(readiness = Some(ReadinessSignal.Ready)))
              .start
            _ <- enteredState.get
            // A second waiter blocked on `lock.permit` remains cancelable while writer holds the lock.
            waiter <- signals
              .updateService(cluster)(
                _.copy(readiness =
                  Some(ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, "refused", at))
                )
              )
              .start
            _ <- IO.sleep(10.millis)
            _ <- waiter.cancel.timeout(1.second)
            // Canceling writer after `store` was updated must let `registry.report` finish atomically.
            cancelWriter <- writer.cancel.start
            _ <- IO.sleep(10.millis)
            _ <- releaseState.complete(())
            _ <- cancelWriter.joinWithNever
            finalInputs <- signals.inputs(clusterKey)
            finalState <- backing.state(clusterKey)
          } yield (finalInputs.readiness, finalState)
        }
    } yield result

    TestControl.executeEmbed(program).map { case (finalReadiness, finalState) =>
      assertEquals(finalReadiness, Some(ReadinessSignal.Ready))
      assertEquals(finalState, CapabilityState.Available)
    }
  }

  test(
    "updateServiceScope propagates service-wide updates to known cluster keys without inventing unknown ones"
  ) {
    val prodKey = CapabilityKey(cluster, Some(ClusterId.unsafe("prod-eu")))
    val retiredKey = CapabilityKey(cluster, Some(ClusterId.unsafe("retired")))
    val unknownKey = CapabilityKey(cluster, Some(ClusterId.unsafe("never-seen")))

    val program = for {
      logger <- FakeStructuredLogger[IO]
      result <- CapabilityRegistry
        .resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        .use { registry =>
          for {
            signals <- CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster))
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
            _ <- signals.updateServiceScope(cluster)(_.copy(circuit = Some(CircuitState.Open)))
            _ <- IO.sleep(10.millis)
            serviceState <- registry.state(clusterKey)
            prodState <- registry.state(prodKey)
            retiredState <- registry.state(retiredKey)
            knownKeys <- signals.keysOf(cluster)
          } yield (serviceState, prodState, retiredState, knownKeys)
        }
    } yield result

    TestControl.executeEmbed(program).map { case (serviceState, prodState, retiredState, knownKeys) =>
      serviceState match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
        case other => fail(s"expected service Unavailable(CircuitOpen), got $other")
      }
      prodState match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.CircuitOpen)
        case other => fail(s"expected prod cluster Unavailable(CircuitOpen), got $other")
      }
      assertEquals(retiredState, CapabilityState.NotConfigured)
      assertEquals(knownKeys, Set(clusterKey, prodKey, retiredKey))
      assert(!knownKeys.contains(unknownKey))
    }
  }

  test(
    "reportTransportFailure dims both the service key and already-known cluster keys while keeping NotConfigured"
  ) {
    val prodKey = CapabilityKey(cluster, Some(ClusterId.unsafe("prod-eu")))
    val retiredKey = CapabilityKey(cluster, Some(ClusterId.unsafe("retired")))

    val program = for {
      logger <- FakeStructuredLogger[IO]
      result <- CapabilityRegistry
        .resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        .use { registry =>
          for {
            signals <- CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(cluster))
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
            _ <- signals.reportTransportFailure(cluster, InfrastructureError.Timeout("cluster", 5000L))
            _ <- IO.sleep(10.millis)
            serviceState <- registry.state(clusterKey)
            prodState <- registry.state(prodKey)
            retiredState <- registry.state(retiredKey)
          } yield (serviceState, prodState, retiredState)
        }
    } yield result

    TestControl.executeEmbed(program).map { case (serviceState, prodState, retiredState) =>
      serviceState match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
        case other => fail(s"expected service Unavailable(UpstreamTimeout), got $other")
      }
      prodState match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
        case other => fail(s"expected prod cluster Unavailable(UpstreamTimeout), got $other")
      }
      assertEquals(retiredState, CapabilityState.NotConfigured)
    }
  }

  test("updateBatch updates service, live clusters, and retired clusters without calling registry.snapshot") {
    val liveKey = CapabilityKey(cluster, Some(ClusterId.unsafe("prod-eu")))
    val goneKey = CapabilityKey(cluster, Some(ClusterId.unsafe("gone")))

    val program = for {
      logger <- FakeStructuredLogger[IO]
      snapshotCalls <- Ref.of[IO, Int](0)
      stateCalls <- Ref.of[IO, Int](0)
      result <- CapabilityRegistry
        .resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        .use { backing =>
          val spying = new CapabilityRegistry[IO] {
            def snapshot: IO[Map[CapabilityKey, CapabilityState]] =
              snapshotCalls.update(_ + 1) *> backing.snapshot
            def entries: IO[List[CapabilityEntry]] = backing.entries
            def state(key: CapabilityKey): IO[CapabilityState] =
              stateCalls.update(_ + 1) *> backing.state(key)
            def changes: Stream[IO, CapabilityChange] = backing.changes
            def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = backing.subscribe
            def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
              backing.report(key, state, name)
            def probeNow(service: ServiceId): IO[Unit] = backing.probeNow(service)
            def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = backing.attachProbe(probe)
          }

          for {
            signals <- CapabilitySignals.make[IO](RegistryConfig.Default, spying, List(cluster))
            _ <- signals.update(goneKey)(
              _.copy(
                readiness = Some(ReadinessSignal.Ready),
                serviceReport = Some(ClusterCapability(configured = true, Nil, "available"))
              )
            )
            _ <- stateCalls.set(0)
            _ <- signals.updateBatch { (_, _) =>
              List(
                clusterKey -> (_.copy(readiness = Some(ReadinessSignal.Ready))),
                liveKey -> (_.copy(
                  readiness = Some(ReadinessSignal.Ready),
                  serviceReport =
                    Some(ClusterCapability(configured = true, Nil, "available", Some("Prod EU")))
                )),
                goneKey -> (_.copy(serviceReport =
                  Some(ClusterCapability(configured = false, Nil, "not_configured"))
                ))
              )
            }
            snapshots <- snapshotCalls.get
            states <- stateCalls.get
            serviceState <- backing.state(clusterKey)
            liveState <- backing.state(liveKey)
            goneState <- backing.state(goneKey)
          } yield (snapshots, states, serviceState, liveState, goneState)
        }
    } yield result

    TestControl.executeEmbed(program).map { case (snapshots, states, serviceState, liveState, goneState) =>
      assertEquals(snapshots, 0)
      assertEquals(states, 3)
      assertEquals(serviceState, CapabilityState.Available)
      assertEquals(liveState, CapabilityState.Available)
      assertEquals(goneState, CapabilityState.NotConfigured)
    }
  }
}
