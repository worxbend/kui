package kui.consumer.infrastructure

import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
import kui.kernel.ClusterId
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.ErrorCode
import kui.testkit.KuiIOSuite

/** Pins the dynamic `ClusterProfiles` adapter for the consumer service (ADR-046). */
final class ClusterProfileSourceAdapterSuite extends KuiIOSuite {

  private def profile(id: String, bootstrap: String, readOnly: Boolean, version: Long = 1L): ClusterProfile =
    ClusterProfile(
      id = ClusterId.unsafe(id),
      name = s"Cluster $id",
      readOnly = readOnly,
      connection = ClusterConnection(
        id = ClusterId.unsafe(id),
        bootstrapServers = BootstrapServers.unsafe(bootstrap),
        security = ClusterSecurity.Plaintext,
        overrides = ClientProperties.empty,
        admin = AdminTuning.default
      ),
      version = version
    )

  final private class FakeClusterProfiles(
      val state: Ref[IO, Map[ClusterId, ClusterProfile]],
      val handlers: Ref[IO, Map[Int, ProfileChange => IO[Unit]]],
      nextId: Ref[IO, Int]
  ) extends ClusterProfiles[IO] {

    def all: IO[Map[ClusterId, ClusterProfile]] = state.get

    def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))

    def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
      nextId.getAndUpdate(_ + 1).flatMap { id =>
        handlers.update(_ + (id -> handler)).as(handlers.update(_ - id))
      }

    def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)

    def emit(change: ProfileChange): IO[Unit] =
      handlers.get.flatMap(_.values.toList.traverse_(h => h(change)))
  }

  private def fakeProfiles(initial: List[ClusterProfile]): IO[FakeClusterProfiles] =
    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](initial.map(p => p.id -> p).toMap)
      handlers <- Ref.of[IO, Map[Int, ProfileChange => IO[Unit]]](Map.empty)
      nextId <- Ref.of[IO, Int](0)
    } yield new FakeClusterProfiles(state, handlers, nextId)

  test("profileOf and all project ClusterProfile views without exposing credentials, sorted by cluster id") {
    val staging = profile("staging", "staging:9092", readOnly = false)
    val prod = profile("prod", "prod:9092", readOnly = true)

    for {
      profiles <- fakeProfiles(List(staging, prod))
      result <- ClusterProfileSourceAdapter.resource[IO](profiles).use { source =>
        for {
          listed <- source.all
          prodView <- source.profileOf(prod.id)
          missing <- source.profileOf(ClusterId.unsafe("missing"))
        } yield (listed, prodView, missing)
      }
    } yield {
      assertEquals(result._1.map(_.cluster.value), List("prod", "staging"))
      assertEquals(result._2.map(v => (v.displayName, v.readOnly)), Right(("Cluster prod", true)))
      assertEquals(result._3.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  test("connectionOf resolves live ClusterConnection and reflects updates and removals") {
    val prodV1 = profile("prod", "broker-1:9092", readOnly = false, version = 1L)
    val prodV2 = profile("prod", "broker-2:9092", readOnly = true, version = 2L)

    for {
      profiles <- fakeProfiles(List(prodV1))
      first <- ClusterProfileSourceAdapter.connectionOf[IO](profiles, prodV1.id)
      _ <- profiles.state.set(Map(prodV2.id -> prodV2))
      second <- ClusterProfileSourceAdapter.connectionOf[IO](profiles, prodV1.id)
      _ <- profiles.state.set(Map.empty)
      removed <- ClusterProfileSourceAdapter.connectionOf[IO](profiles, prodV1.id)
    } yield {
      assertEquals(first.map(_.bootstrapServers.value), Right("broker-1:9092"))
      assertEquals(second.map(_.bootstrapServers.value), Right("broker-2:9092"))
      assertEquals(removed.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  test("changes stream emits Updated and Removed cluster ids and deregisters on release") {
    val alpha = ClusterId.unsafe("alpha")
    val beta = ClusterId.unsafe("beta")

    for {
      profiles <- fakeProfiles(Nil)
      observed <- ClusterProfileSourceAdapter.resource[IO](profiles).use { source =>
        for {
          registered <- profiles.handlers.get.map(_.size)
          _ <- profiles.emit(ProfileChange.Updated(alpha, None, 1L))
          _ <- profiles.emit(ProfileChange.Removed(beta))
          emitted <- source.changes.take(2).compile.toList
        } yield (registered, emitted)
      }
      remainingHandlers <- profiles.handlers.get.map(_.size)
    } yield {
      assertEquals(observed._1, 1)
      assertEquals(observed._2, List(alpha, beta))
      assertEquals(remainingHandlers, 0)
    }
  }

  test("changes stream signals clean EOF on Resource release after delivering buffered events") {
    val alpha = ClusterId.unsafe("alpha")
    val beta = ClusterId.unsafe("beta")

    for {
      profiles <- fakeProfiles(Nil)
      allocated <- ClusterProfileSourceAdapter.resource[IO](profiles).allocated
      source = allocated._1
      release = allocated._2
      // Buffer one event before subscribing to verify pre-subscription buffering is preserved.
      _ <- profiles.emit(ProfileChange.Updated(alpha, None, 1L))
      subscriber <- source.changes.compile.toList.start
      _ <- profiles.emit(ProfileChange.Removed(beta))
      _ <- release
      // Events emitted after release must not be delivered because deregister runs before EOF.
      _ <- profiles.emit(ProfileChange.Updated(ClusterId.unsafe("gamma"), None, 2L))
      emitted <- subscriber.joinWithNever
      remainingHandlers <- profiles.handlers.get.map(_.size)
    } yield {
      assertEquals(emitted, List(alpha, beta))
      assertEquals(remainingHandlers, 0)
    }
  }

  test("Resource release signals EOF without blocking even when the circular buffer is full") {
    for {
      profiles <- fakeProfiles(Nil)
      allocated <- ClusterProfileSourceAdapter.resource[IO](profiles).allocated
      source = allocated._1
      release = allocated._2
      _ <- (1 to 100).toList.traverse_(i =>
        profiles.emit(ProfileChange.Updated(ClusterId.unsafe(s"cluster-$i"), None, i.toLong))
      )
      _ <- release
      emitted <- source.changes.compile.toList
    } yield {
      assertEquals(emitted.size, 63)
      assertEquals(emitted.last, ClusterId.unsafe("cluster-100"))
    }
  }
}
