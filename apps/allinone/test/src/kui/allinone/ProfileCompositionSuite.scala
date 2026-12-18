package kui.allinone

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.cluster.app.ClusterServiceConfig
import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
import kui.config.*
import kui.gateway.application.client.{ServiceClient, ServiceClients}
import kui.http.health.HealthEndpoints
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, ServiceId, TopicName}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.security.rbac.RbacPolicy
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.api.TopicApi
import kui.topic.contract.TopicAdminEndpoints

final class ProfileCompositionSuite extends KuiIOSuite {

  private val cluster = ClusterConfig(
    ClusterId.unsafe("authoritative"),
    "Authoritative",
    BootstrapServers.unsafe("127.0.0.1:1"),
    ClusterSecurity.Plaintext,
    ClientProperties.empty,
    false,
    AdminTuning.default.copy(requestTimeout = 50.millis, apiTimeout = 100.millis)
  )

  /** Every service, with the cluster service holding `resolved` and the bootstrap list holding `bootstrap`.
    *
    * The two lists differ on purpose. In a running deployment the cluster service's view moves away from the
    * file when an operator edits a cluster in the UI; handing the two sides different lists is that
    * divergence without a metadata store, and it is the only way to tell which list a service followed.
    */
  private def services(
      resolved: List[ClusterConfig],
      bootstrap: List[ClusterConfig],
      logger: FakeStructuredLogger[IO]
  ) =
    AllInOneWiring
      .services[IO](
        ClusterServiceConfig.Default.copy(clusters = resolved),
        bootstrap,
        TopicsConfig.Default,
        ConsumersConfig.Default,
        StreamingConfig.Default,
        AuthConfig.Default,
        RbacPolicy.Disabled,
        StoreConfig.Default,
        MetricsConfig.Default,
        AlertsConfig.Default,
        Telemetry.noop[IO],
        PrincipalCodec.inProcess[IO],
        logger
      )

  private def client(clients: ServiceClients[IO], id: ServiceId): ServiceClient[IO] =
    clients.get(id).getOrElse(fail(s"missing ${id.value}"))

  /** A topic delete with a token nothing minted. It touches no broker on either branch: the service guard
    * refuses it first on a read-only cluster, and the token check refuses it first on a writable one.
    */
  private def deleteTopic(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, TopicApi.Id)
      .call(
        TopicAdminEndpoints.deleteTopic,
        ("csrf", cluster.id, TopicName.unsafe("orders"), "not-a-plan-token")
      )(AllInOneFixture.context)

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(20.millis) >> eventually(read)(holds)
      )
      .timeout(10.seconds)

  test("all-in-one collectors use the cluster service's resolved snapshot, not the bootstrap list") {
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- services(List(cluster), Nil, logger)
        .use { clients =>
          List("alerts", "consumer", "metrics").traverse_ { name =>
            val service = client(clients, ServiceId.unsafe(name))
            service.callPublic(HealthEndpoints.capabilities, ())(AllInOneFixture.context).map { result =>
              val document = result.toOption.getOrElse(fail(s"$name capabilities failed"))
              assertEquals(document.clusters.keySet, Set(cluster.id))
            }
          }
        }
    } yield ()
  }

  test("all-in-one topic writes follow the cluster service's live read-only flag, not the bootstrap list") {
    // The file says writable; the cluster service resolves the cluster read-only, which is what a stored
    // override from the UI produces. The topic service used to read the file alone and accepted the
    // delete; it now refuses it the moment the cluster service's view reaches it.
    for {
      logger <- FakeStructuredLogger[IO]
      refused <- services(List(cluster.copy(readOnly = true)), List(cluster), logger).use { clients =>
        eventually(deleteTopic(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
      }
    } yield assertEquals(refused.left.map(_.code), Left(ErrorCode.Forbidden))
  }

  test("a static-only all-in-one topic service is unchanged: a writable cluster is not refused as read-only") {
    for {
      logger <- FakeStructuredLogger[IO]
      answered <- services(List(cluster), List(cluster), logger).use(deleteTopic)
    } yield {
      // Refused for its token, which is the use case answering — not the guard, and not as read-only.
      assert(answered.isLeft, s"a delete with a forged token succeeded: $answered")
      assertNotEquals(answered.left.map(_.code), Left(ErrorCode.Forbidden))
      assertNotEquals(answered.left.map(_.code), Left(ErrorCode.ReadOnly))
    }
  }

  test("the topic service's live lookup answers only for the clusters the cluster service holds") {
    // `None` for anything else, which leaves the topic service's static flag in force — including before
    // the profile client's first fetch has completed, when the snapshot is empty.
    val known = ClusterId.unsafe("known")
    val other = ClusterId.unsafe("other")

    def profileOf(readOnly: Boolean): ClusterProfile =
      ClusterProfile(known, "Known", readOnly, cluster.copy(id = known).connection, 1L)

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
      }
      beforeFetch <- AllInOneWiring.liveReadOnly[IO](profiles)
      _ <- state.set(Map(known -> profileOf(readOnly = true)))
      readOnly <- AllInOneWiring.liveReadOnly[IO](profiles)
      _ <- state.set(Map(known -> profileOf(readOnly = false)))
      writable <- AllInOneWiring.liveReadOnly[IO](profiles)
    } yield {
      assertEquals(beforeFetch(known), None)
      assertEquals(readOnly(known), Some(true))
      assertEquals(readOnly(other), None)
      assertEquals(writable(known), Some(false))
    }
  }
}
