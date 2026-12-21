package kui.topic.infrastructure

import java.time.Instant

import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.cluster.client.{
  ClusterProfile,
  ClusterProfiles as ClientProfiles,
  ProfileChange,
  ProfileClientHealth
}
import kui.config.ClusterConfig
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity,
  SaslMechanism,
  SaslProtocol
}
import kui.kernel.{ClusterId, Secret}
import kui.testkit.KuiIOSuite
import kui.topic.domain.ClusterRef

/** Unit tests for `ClusterProfileAdapter` and `ConfiguredClusterProfiles`. */
final class ClusterProfileAdapterSuite extends KuiIOSuite {

  private val alpha = ClusterId.unsafe("alpha")
  private val mid = ClusterId.unsafe("mid")
  private val zeta = ClusterId.unsafe("zeta")
  private val missing = ClusterId.unsafe("missing")
  private val at = Instant.parse("2026-09-06T12:00:00Z")

  private def connection(id: ClusterId, host: String, secret: String): ClusterConnection =
    ClusterConnection(
      id = id,
      bootstrapServers = BootstrapServers.unsafe(s"$host:9093"),
      security = ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.ScramSha512("kui-user", Secret(secret)),
        tls = None
      ),
      overrides = ClientProperties.fromRaw(Map("ssl.keystore.password" -> secret)),
      admin = AdminTuning.default
    )

  private def profile(
      id: ClusterId,
      name: String,
      readOnly: Boolean,
      host: String,
      secret: String,
      version: Long
  ): ClusterProfile =
    ClusterProfile(id, name, readOnly, connection(id, host, secret), version)

  private def clusterConfig(
      id: ClusterId,
      name: String,
      readOnly: Boolean,
      host: String
  ): ClusterConfig =
    ClusterConfig(
      id = id,
      name = name,
      bootstrapServers = BootstrapServers.unsafe(s"$host:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = readOnly,
      admin = AdminTuning.default
    )

  private case class FakeClientProfiles(
      state: Ref[IO, Map[ClusterId, ClusterProfile]],
      handlers: Ref[IO, Vector[ProfileChange => IO[Unit]]],
      profiles: ClientProfiles[IO]
  ) {
    def emit(change: ProfileChange): IO[Unit] =
      handlers.get.flatMap(_.traverse_(handler => handler(change)))
  }

  private def makeClientProfiles(initial: Map[ClusterId, ClusterProfile]): IO[FakeClientProfiles] =
    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](initial)
      handlers <- Ref.of[IO, Vector[ProfileChange => IO[Unit]]](Vector.empty)
      profiles = new ClientProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          handlers.update(_ :+ handler).as(handlers.update(_.filterNot(_ eq handler)))
        def health: IO[ProfileClientHealth] =
          IO.pure(ProfileClientHealth(Some(at), None, None, subscribed = true))
      }
    } yield FakeClientProfiles(state, handlers, profiles)

  test(
    "adapt sorts all by ClusterId, maps get across updates without leaking credentials, and handles absence"
  ) {
    val secretToken = "top-secret-scram-canary"
    val initial = Map(
      zeta -> profile(zeta, "Zeta Display", readOnly = true, "zeta.internal", secretToken, 1L),
      alpha -> profile(alpha, "Alpha Display", readOnly = false, "alpha.internal", secretToken, 1L),
      mid -> profile(mid, "Mid Display", readOnly = false, "mid.internal", secretToken, 1L)
    )

    for {
      fake <- makeClientProfiles(initial)
      domain = ClusterProfileAdapter.adapt[IO](fake.profiles)
      allInitial <- domain.all
      gotAlpha <- domain.get(alpha)
      gotMissing <- domain.get(missing)
      // Update alpha metadata & remove mid.
      _ <- fake.state.set(
        Map(
          zeta -> profile(zeta, "Zeta Display", readOnly = true, "zeta.internal", secretToken, 1L),
          alpha -> profile(alpha, "Alpha Updated", readOnly = true, "alpha-2.internal", secretToken, 2L)
        )
      )
      allAfter <- domain.all
      gotAlphaAfter <- domain.get(alpha)
      gotMidAfter <- domain.get(mid)
    } yield {
      assertEquals(
        allInitial,
        List(
          ClusterRef(alpha, "Alpha Display", readOnly = false),
          ClusterRef(mid, "Mid Display", readOnly = false),
          ClusterRef(zeta, "Zeta Display", readOnly = true)
        )
      )
      assertEquals(gotAlpha, Some(ClusterRef(alpha, "Alpha Display", readOnly = false)))
      assertEquals(gotMissing, None)
      assertEquals(
        allAfter,
        List(
          ClusterRef(alpha, "Alpha Updated", readOnly = true),
          ClusterRef(zeta, "Zeta Display", readOnly = true)
        )
      )
      assertEquals(gotAlphaAfter, Some(ClusterRef(alpha, "Alpha Updated", readOnly = true)))
      assertEquals(gotMidAfter, None)

      val rendered = allInitial.map(_.toString).mkString(" ")
      assert(!rendered.contains(secretToken), rendered)
      assert(!rendered.contains("alpha.internal"), rendered)
      assert(!rendered.contains("zeta.internal"), rendered)
    }
  }

  test(
    "adapt onChange forwards the full ClusterId set and deregistration stops notifications for that handler"
  ) {
    val initial = Map(
      alpha -> profile(alpha, "Alpha", readOnly = false, "alpha.internal", "sec", 1L)
    )

    for {
      fake <- makeClientProfiles(initial)
      domain = ClusterProfileAdapter.adapt[IO](fake.profiles)
      seenFirst <- Ref.of[IO, List[Set[ClusterId]]](Nil)
      seenSecond <- Ref.of[IO, List[Set[ClusterId]]](Nil)
      deregisterFirst <- domain.onChange(ids => seenFirst.update(_ :+ ids))
      deregisterSecond <- domain.onChange(ids => seenSecond.update(_ :+ ids))

      // Add zeta and emit update: both handlers observe {alpha, zeta}.
      _ <- fake.state.update(
        _ + (zeta -> profile(zeta, "Zeta", readOnly = true, "zeta.internal", "sec", 1L))
      )
      _ <- fake.emit(ProfileChange.Updated(zeta, None, 1L))

      // Deregister the first handler, then remove alpha: only the second handler observes {zeta}.
      _ <- deregisterFirst
      _ <- fake.state.update(_ - alpha)
      _ <- fake.emit(ProfileChange.Removed(alpha))

      // Deregister the second handler too, then add mid: neither handler is notified again.
      _ <- deregisterSecond
      _ <- fake.state.update(
        _ + (mid -> profile(mid, "Mid", readOnly = false, "mid.internal", "sec", 1L))
      )
      _ <- fake.emit(ProfileChange.Updated(mid, None, 1L))

      firstEvents <- seenFirst.get
      secondEvents <- seenSecond.get
      remainingHandlers <- fake.handlers.get
    } yield {
      assertEquals(firstEvents, List(Set(alpha, zeta)))
      assertEquals(secondEvents, List(Set(alpha, zeta), Set(zeta)))
      assertEquals(remainingHandlers, Vector.empty)
    }
  }

  test("connectionLookup tracks added, updated, and removed ClusterConnections live") {
    val connAlphaV1 = connection(alpha, "alpha-1.internal", "sec-1")
    val connAlphaV2 = connection(alpha, "alpha-2.internal", "sec-2")
    val connZeta = connection(zeta, "zeta.internal", "sec-z")

    for {
      fake <- makeClientProfiles(
        Map(alpha -> ClusterProfile(alpha, "Alpha", readOnly = false, connAlphaV1, 1L))
      )
      lookup = ClusterProfileAdapter.connectionLookup[IO](fake.profiles)

      initialAlpha <- lookup(alpha)
      initialZeta <- lookup(zeta)

      // Add zeta and update alpha's connection.
      _ <- fake.state.set(
        Map(
          alpha -> ClusterProfile(alpha, "Alpha", readOnly = true, connAlphaV2, 2L),
          zeta -> ClusterProfile(zeta, "Zeta", readOnly = false, connZeta, 1L)
        )
      )
      updatedAlpha <- lookup(alpha)
      addedZeta <- lookup(zeta)

      // Remove alpha.
      _ <- fake.state.update(_ - alpha)
      removedAlpha <- lookup(alpha)
      keptZeta <- lookup(zeta)
    } yield {
      assertEquals(initialAlpha, Some(connAlphaV1))
      assertEquals(initialZeta, None)
      assertEquals(updatedAlpha, Some(connAlphaV2))
      assertEquals(addedZeta, Some(connZeta))
      assertEquals(removedAlpha, None)
      assertEquals(keptZeta, Some(connZeta))
    }
  }

  test("ConfiguredClusterProfiles returns sorted refs and ids, resolves connections, and supports onChange") {
    val zetaCfg = clusterConfig(zeta, "Zeta", readOnly = true, "zeta.local")
    val alphaCfg = clusterConfig(alpha, "Alpha", readOnly = false, "alpha.local")
    val midCfg = clusterConfig(mid, "Mid", readOnly = false, "mid.local")

    for {
      configured <- ConfiguredClusterProfiles.of[IO](List(zetaCfg, alphaCfg, midCfg))
      allRefs <- configured.all
      gotAlpha <- configured.get(alpha)
      gotZeta <- configured.get(zeta)
      gotMissing <- configured.get(missing)
      notified <- Ref.of[IO, Int](0)
      deregister1 <- configured.onChange(_ => notified.update(_ + 1))
      deregister2 <- configured.onChange(_ => notified.update(_ + 10))
      _ <- deregister1
      // Repeated deregistration is idempotent.
      _ <- deregister1
      _ <- deregister2
      notifications <- notified.get
      empty <- ConfiguredClusterProfiles.of[IO](Nil)
      emptyAll <- empty.all
      emptyGet <- empty.get(alpha)
    } yield {
      assertEquals(
        allRefs,
        List(
          ClusterRef(alpha, "Alpha", readOnly = false),
          ClusterRef(mid, "Mid", readOnly = false),
          ClusterRef(zeta, "Zeta", readOnly = true)
        )
      )
      assertEquals(configured.ids, List(alpha, mid, zeta))
      assertEquals(gotAlpha, Some(ClusterRef(alpha, "Alpha", readOnly = false)))
      assertEquals(gotZeta, Some(ClusterRef(zeta, "Zeta", readOnly = true)))
      assertEquals(gotMissing, None)
      assertEquals(configured.connectionFor(alpha), Some(alphaCfg.connection))
      assertEquals(configured.connectionFor(zeta), Some(zetaCfg.connection))
      assertEquals(configured.connectionFor(missing), None)
      assertEquals(notifications, 0)

      assertEquals(emptyAll, Nil)
      assertEquals(empty.ids, Nil)
      assertEquals(emptyGet, None)
      assertEquals(empty.connectionFor(alpha), None)
    }
  }

  test("ConfiguredClusterProfiles deduplicates duplicate ClusterIds consistently with first-wins order") {
    val firstAlpha = clusterConfig(alpha, "Alpha Primary", readOnly = true, "alpha-primary.local")
    val secondAlpha = clusterConfig(alpha, "Alpha Duplicate", readOnly = false, "alpha-duplicate.local")
    val firstZeta = clusterConfig(zeta, "Zeta Primary", readOnly = false, "zeta-primary.local")
    val secondZeta = clusterConfig(zeta, "Zeta Duplicate", readOnly = true, "zeta-duplicate.local")

    for {
      configured <- ConfiguredClusterProfiles.of[IO](List(firstZeta, firstAlpha, secondAlpha, secondZeta))
      allRefs <- configured.all
      gotAlpha <- configured.get(alpha)
      gotZeta <- configured.get(zeta)
    } yield {
      assertEquals(
        allRefs,
        List(
          ClusterRef(alpha, "Alpha Primary", readOnly = true),
          ClusterRef(zeta, "Zeta Primary", readOnly = false)
        )
      )
      assertEquals(configured.ids, List(alpha, zeta))
      assertEquals(gotAlpha, Some(ClusterRef(alpha, "Alpha Primary", readOnly = true)))
      assertEquals(gotZeta, Some(ClusterRef(zeta, "Zeta Primary", readOnly = false)))
      assertEquals(configured.connectionFor(alpha), Some(firstAlpha.connection))
      assertEquals(configured.connectionFor(zeta), Some(firstZeta.connection))
    }
  }
}
