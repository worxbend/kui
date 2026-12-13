package kui.cluster.application

import java.time.Instant

import scala.concurrent.duration.*

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.cache.{CacheMetrics, SnapshotStatus}
import kui.cluster.application.fakes.FakeClusterConfigStore
import kui.cluster.domain.*
import kui.kernel.error.KuiError
import kui.kernel.{BrokerId, ClusterId}
import kui.testkit.fakes.{FakeClock, FakeStructuredLogger}

final class SnapshotOwnershipSuite extends munit.CatsEffectSuite {
  test("cancellation between allocation and registration cannot orphan finalizers") {
    for {
      acquired <- Deferred[IO, Unit]
      proceed <- Deferred[IO, Unit]
      released <- Ref.of[IO, Int](0)
      owner <- Ref.of[IO, IO[Unit]](IO.unit)
      resource = Resource.make(IO.unit)(_ => released.update(_ + 1))
      fiber <- ClusterSnapshots
        .handoff(resource) { (_, release) =>
          acquired.complete(()) >> proceed.get >> owner.set(release)
        }
        .start
      _ <- acquired.get
      cancelling <- fiber.cancel.start
      _ <- IO.cede
      _ <- proceed.complete(())
      _ <- cancelling.joinWithNever
      _ <- owner.get.flatten
      count <- released.get
    } yield assertEquals(count, 1)
  }

  test("partial acquisition and failed registration unwind every acquired cell") {
    for {
      released <- Ref.of[IO, Int](0)
      cell = Resource.make(IO.unit)(_ => released.update(_ + 1))
      partial = cell *> Resource.eval(IO.raiseError[Unit](new RuntimeException("acquire failed")))
      first <- ClusterSnapshots.handoff(partial)((_, _) => IO.unit).attempt
      second <- ClusterSnapshots
        .handoff(cell)((_, _) => IO.raiseError(new RuntimeException("register failed")))
        .attempt
      count <- released.get
    } yield {
      assert(first.isLeft)
      assert(second.isLeft)
      assertEquals(count, 2)
    }
  }

  test("closing during dynamic replacement cancels reconciliation before draining its cells") {
    TestControl.executeEmbed(for {
      allocated <- ClusterRig.resource(Nil, delay = 1.hour).allocated
      (rig, close) = allocated
      profile = ClusterProfileFixtures.plaintext("prod", "Production")
      _ <- rig.store.setProfiles(List(profile))
      _ <- rig.registry.reload
      _ <- ClusterRig.eventually(rig.admin.calls)(_.nonEmpty)
      _ <- rig.store.setProfiles(List(ClusterProfileFixtures.at(profile, "replacement:9092")))
      _ <- rig.registry.reload
      _ <- close
      before <- rig.admin.calls
      _ <- IO.sleep(3.hours)
      after <- rig.admin.calls
      cells <- rig.snapshots.topologyOf(profile.id)
    } yield {
      assertEquals(after, before)
      assertEquals(cells, None)
    })
  }

  List("removal", "rotation").foreach { mode =>
    test(s"inFlightRequestRefreshIsCancelledOnCluster-$mode") {
      val profile = ClusterProfileFixtures.plaintext("prod", "Production")
      val rotated = ClusterProfileFixtures.at(profile, "rotated:9092")

      TestControl.executeEmbed(for {
        clock <- FakeClock[IO]()
        logger <- FakeStructuredLogger[IO]
        store <- FakeClusterConfigStore.make[IO](List(profile))
        blockSweep <- Ref.of[IO, Boolean](false)
        sweepStarted <- Deferred[IO, ClusterProfile]
        sweepCancelled <- Deferred[IO, ClusterProfile]
        admin = new ClusterAdmin[IO] {
          def describeCluster(p: ClusterProfile): IO[Either[KuiError, ClusterDescription]] =
            IO.pure(Right(TopologyFixtures.defaultDescription))
          def detectVersion(p: ClusterProfile): IO[Either[KuiError, Option[KafkaVersion]]] =
            IO.pure(Right(TopologyFixtures.defaultVersion))
          def describeQuorum(p: ClusterProfile): IO[Either[KuiError, Option[QuorumInfo]]] =
            IO.pure(Right(None))
          def brokerConfigs(
              p: ClusterProfile,
              broker: BrokerId,
              docs: Boolean
          ): IO[Either[KuiError, List[ConfigEntry]]] =
            IO.pure(Right(Nil))
          def describeLogDirs(
              p: ClusterProfile,
              brokers: NonEmptyList[BrokerId]
          ): IO[Either[KuiError, PartialResult[BrokerId, List[LogDir]]]] =
            IO.pure(Right(PartialResult.empty[BrokerId, List[LogDir]]))
          def sweepPartitions(p: ClusterProfile): IO[Either[KuiError, TopicSweep]] =
            blockSweep.get.flatMap { blocking =>
              if blocking && p.bootstrap == profile.bootstrap then
                sweepStarted.complete(p) >>
                  IO.never.onCancel(sweepCancelled.complete(p).void)
              else IO.pure(Right(TopicSweep.emptyCluster))
            }
          def capabilities(p: ClusterProfile): IO[ClusterFeatures] =
            IO.pure(TopologyFixtures.allFeatures)
        }
        clockPort = new ClockPort[IO] {
          def now: IO[Instant] = clock.now
        }
        _ <- ClusterRegistry.make[IO](Nil, store, clockPort, logger).use { registry =>
          ClusterSnapshots
            .resource[IO](registry, admin, CacheMetrics.noop[IO], ClusterRig.Tuning, logger)
            .use { snapshots =>
              for {
                _ <- ClusterRig.eventually(
                  snapshots
                    .partitionsOf(profile.id)
                    .flatMap(_.fold(IO.pure(false))(_.get.map(_.status == SnapshotStatus.Online)))
                )(identity)
                _ <- blockSweep.set(true)
                requested <- snapshots.requestRefresh(profile.id)
                startedFor <- sweepStarted.get
                _ <-
                  if mode == "removal" then store.setProfiles(Nil)
                  else store.setProfiles(List(rotated))
                _ <- registry.reload
                cancelledFor <- sweepCancelled.get
              } yield {
                assert(requested)
                assertEquals(startedFor.bootstrap, profile.bootstrap)
                assertEquals(cancelledFor.bootstrap, profile.bootstrap)
              }
            }
        }
      } yield ())
    }
  }

  test("releaseEntriesIsolatesFailingFinalizersAndReleasesRemainingCells") {
    val first = ClusterId.unsafe("first")
    val second = ClusterId.unsafe("second")
    val third = ClusterId.unsafe("third")

    for {
      logger <- FakeStructuredLogger[IO]
      released <- Ref.of[IO, List[ClusterId]](Nil)
      entries = List(
        first -> IO.raiseError[Unit](new RuntimeException("boom")),
        second -> released.update(_ :+ second),
        third -> released.update(_ :+ third)
      )
      _ <- ClusterSnapshots.releaseEntries[IO](entries, logger)
      done <- released.get
      logs <- logger.entries
    } yield {
      assertEquals(done, List(second, third))
      assertEquals(logs.count(_.level == "warn"), 1)
      assert(logs.exists(_.context.get("cluster.id").contains("first")), logs.toString)
    }
  }
}
