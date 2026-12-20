package kui.cluster.client

import cats.effect.{IO, Ref, Resource}

import kui.config.{KuiConfig, UrlPolicy}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.{ClusterId, UserName}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class RemoteClusterProfilesSuite extends KuiIOSuite {

  private def profile(id: String, name: String, readOnly: Boolean, version: Long): ClusterProfile = {
    val clusterId = ClusterId.unsafe(id)
    ClusterProfile(
      id = clusterId,
      name = name,
      readOnly = readOnly,
      connection = ClusterConnection(
        id = clusterId,
        bootstrapServers = BootstrapServers.unsafe(s"$id:9092"),
        security = ClusterSecurity.Plaintext,
        overrides = ClientProperties.empty,
        admin = AdminTuning.default
      ),
      version = version
    )
  }

  test("toClusterConfig preserves identity, connection, and readOnly fields") {
    val source = profile("prod", "Production", readOnly = true, version = 3L)
    val converted = RemoteClusterProfiles.toClusterConfig(source)

    assertEquals(converted.id, source.id)
    assertEquals(converted.name, "Production")
    assertEquals(converted.bootstrapServers, source.connection.bootstrapServers)
    assertEquals(converted.security, source.connection.security)
    assertEquals(converted.properties, source.connection.overrides)
    assertEquals(converted.readOnly, true)
    assertEquals(converted.admin, source.connection.admin)
  }

  test("snapshot returns sorted ClusterConfig values from ClusterProfiles") {
    val pB = profile("b-cluster", "B", readOnly = false, version = 1L)
    val pA = profile("a-cluster", "A", readOnly = true, version = 2L)
    val stub = new ClusterProfiles[IO] {
      def all: IO[Map[ClusterId, ClusterProfile]] = IO.pure(Map(pB.id -> pB, pA.id -> pA))
      def get(id: ClusterId): IO[Option[ClusterProfile]] = all.map(_.get(id))
      def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
      def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
    }

    RemoteClusterProfiles.snapshot[IO](stub).map { configs =>
      assertEquals(configs.map(_.id.value), List("a-cluster", "b-cluster"))
      assertEquals(configs.map(_.readOnly), List(true, false))
    }
  }

  test("resource fails with an informative error naming the standalone service when no cluster URL is set") {
    for {
      logger <- FakeStructuredLogger[IO]
      result <- RemoteClusterProfiles
        .resource[IO](
          config = KuiConfig.Default,
          serviceName = "metrics",
          identity = UserName.unsafe("kui-metrics"),
          telemetry = Telemetry.noop[IO],
          principals = PrincipalCodec.inProcess[IO],
          logger = logger,
          policy = UrlPolicy.Strict
        )
        .use_
        .attempt
    } yield {
      assert(result.left.exists(_.isInstanceOf[IllegalArgumentException]), clue = result)
      assert(
        result.left.exists(_.getMessage.contains("the standalone metrics service requires")),
        clue = result
      )
    }
  }

  test("collectors keys entries by ClusterConfig.id and respects custom rebuild keys") {
    val c1 = RemoteClusterProfiles.toClusterConfig(profile("c1", "First", readOnly = false, version = 1L))
    val c1Renamed =
      RemoteClusterProfiles.toClusterConfig(profile("c1", "Renamed", readOnly = true, version = 2L))

    for {
      opens <- Ref.of[IO, Int](0)
      _ <- RemoteClusterProfiles
        .collectors[IO, ClusterId, String](List(c1), _.id)(cfg =>
          Resource.eval(opens.update(_ + 1).as(cfg.id.value))
        )
        .use { owner =>
          for {
            _ <- owner.reconcile(List(c1Renamed))
            current <- owner.current
            openCount <- opens.get
          } yield {
            assertEquals(openCount, 1)
            assertEquals(current.get(c1.id).map(_._1.name), Some("Renamed"))
            assertEquals(current.get(c1.id).map(_._1.readOnly), Some(true))
          }
        }
    } yield ()
  }
}
