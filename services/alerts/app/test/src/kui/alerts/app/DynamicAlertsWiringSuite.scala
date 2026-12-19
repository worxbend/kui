package kui.alerts.app

import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.{Deferred, IO, Ref}
import fs2.Stream
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}

import kui.config.{AlertsConfig, ClusterConfig, StoreConfig}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.{ClusterId, Secret}
import kui.observability.Telemetry
import kui.security.rbac.RbacPolicy
import kui.security.{JwsPrincipalCodec, SigningKey}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class DynamicAlertsWiringSuite extends KuiIOSuite {
  test("the wired alerts profile and capabilities follow additions, read-only edits and removals") {
    val cluster = ClusterConfig(
      ClusterId.unsafe("dynamic"),
      "Dynamic",
      BootstrapServers.unsafe("127.0.0.1:1"),
      ClusterSecurity.Plaintext,
      ClientProperties.empty,
      false,
      AdminTuning.default
    )
    val key = SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
    val codec = JwsPrincipalCodec.make[IO](NonEmptyList.one(key), "kui-gateway").toOption.get
    for {
      added <- Deferred[IO, Unit]
      change <- Deferred[IO, Unit]
      changed <- Deferred[IO, Unit]
      remove <- Deferred[IO, Unit]
      removed <- Deferred[IO, Unit]
      logger <- FakeStructuredLogger[IO]
      changes = Stream.emit(List(cluster)) ++ Stream.exec(added.complete(()).void *> change.get) ++
        Stream.emit(List(cluster.copy(name = "renamed", readOnly = true))) ++
        Stream.exec(changed.complete(()).void *> remove.get) ++ Stream.emit(Nil) ++
        Stream.exec(removed.complete(()).void) ++ Stream.never[IO]
      _ <- AlertsWiring
        .make[IO](
          Nil,
          AlertsConfig.Default,
          StoreConfig.Default,
          RbacPolicy.Disabled,
          Telemetry.noop[IO],
          codec,
          logger,
          Some(changes)
        )
        .use { service =>
          for {
            _ <- added.get
            first <- service.capabilities
            _ = assertEquals(first.clusters.keySet, Set(cluster.id))
            _ = assert(first.clusters(cluster.id).features.contains("alerts.acknowledge"))
            _ <- change.complete(())
            _ <- changed.get
            next <- service.capabilities
            _ = assertEquals(next.clusters(cluster.id).name, Some("renamed"))
            _ = assert(!next.clusters(cluster.id).features.contains("alerts.acknowledge"))
            _ <- remove.complete(())
            _ <- removed.get
            last <- service.capabilities
            _ = assertEquals(last.clusters.size, 0)
          } yield ()
        }
    } yield ()
  }

  test("empty initial clusters logs once at startup and AdminMetrics is allocated once across reconciles") {
    val first = ClusterConfig(
      ClusterId.unsafe("alpha"),
      "Alpha",
      BootstrapServers.unsafe("127.0.0.1:1"),
      ClusterSecurity.Plaintext,
      ClientProperties.empty,
      false,
      AdminTuning.default
    )
    val second = first.copy(id = ClusterId.unsafe("beta"), name = "Beta")
    val key = SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
    val codec = JwsPrincipalCodec.make[IO](NonEmptyList.one(key), "kui-gateway").toOption.get

    for {
      reconciled <- Deferred[IO, Unit]
      meterCalls <- Ref.of[IO, List[String]](Nil)
      telemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] =
          meterCalls.update(_ :+ name) *> MeterProvider.noop[IO].get(name)
      }
      logger <- FakeStructuredLogger[IO]
      changes = Stream.emit(List(first, second)) ++
        Stream.emit(List(first.copy(name = "Alpha 2"), second)) ++
        Stream.exec(reconciled.complete(()).void) ++ Stream.never[IO]
      _ <- AlertsWiring
        .make[IO](
          Nil,
          AlertsConfig.Default,
          StoreConfig.Default,
          RbacPolicy.Disabled,
          telemetry,
          codec,
          logger,
          Some(changes)
        )
        .use(_ => reconciled.get)
      meters <- meterCalls.get
      entries <- logger.entries
    } yield {
      assertEquals(meters.count(_ == "kui.kafka"), 1, clue = meters)
      assertEquals(meters.count(_ == "kui.stream"), 1, clue = meters)
      assertEquals(
        entries.count(e => e.level == "info" && e.message.contains("no cluster is configured")),
        1,
        clue = entries.map(_.message)
      )
    }
  }
}
