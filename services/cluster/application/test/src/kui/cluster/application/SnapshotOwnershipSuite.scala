package kui.cluster.application

import java.time.Instant

import scala.concurrent.duration.*

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.cache.{CacheMetrics, Snapshot, SnapshotCell, SnapshotStatus}
import kui.cluster.application.fakes.{FakeClusterAdmin, FakeClusterConfigStore}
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

  test("syncIsolatesFailingStartsInSortedOrderAndKeepsChangesLoopAlive") {
    val alpha = ClusterProfileFixtures.plaintext("alpha", "Alpha")
    val beta = ClusterProfileFixtures.plaintext("beta", "Beta")
    val gamma = ClusterProfileFixtures.plaintext("gamma", "Gamma")
    val delta = ClusterProfileFixtures.plaintext("delta", "Delta")

    TestControl.executeEmbed(for {
      clock <- FakeClock[IO]()
      logger <- FakeStructuredLogger[IO]
      store <- FakeClusterConfigStore.make[IO](List(beta, alpha))
      admin <- FakeClusterAdmin.make[IO](TopologyFixtures.defaultDescription)
      attempted <- Ref.of[IO, List[String]](Nil)
      failing = Set("alpha", "gamma")
      clockPort = new ClockPort[IO] {
        def now: IO[Instant] = clock.now
      }
      outcome <- ClusterRegistry.make[IO](Nil, store, clockPort, logger).use { registry =>
        ClusterSnapshots
          .resourceWith[IO](
            registry,
            admin,
            CacheMetrics.noop[IO],
            ClusterRig.Tuning,
            logger,
            beforeStart = profile =>
              attempted.update(_ :+ profile.id.value) *>
                IO.whenA(failing.contains(profile.id.value))(
                  IO.raiseError(new RuntimeException(s"start failed for ${profile.id.value}"))
                )
          )
          .use { snapshots =>
            for {
              alphaInitial <- snapshots.topologyOf(alpha.id)
              betaInitial <- snapshots.topologyOf(beta.id)
              // Trigger a second sync through registry.changes where gamma fails and delta succeeds.
              _ <- store.setProfiles(List(beta, delta, gamma))
              _ <- registry.reload
              deltaCell <- ClusterRig.eventually(snapshots.topologyOf(delta.id))(_.isDefined)
              gammaCell <- snapshots.topologyOf(gamma.id)
              order <- attempted.get
              logs <- logger.entries
            } yield (alphaInitial, betaInitial, gammaCell, deltaCell, order, logs)
          }
      }
    } yield outcome match {
      case (alphaInitial, betaInitial, gammaCell, deltaCell, order, logs) =>
        assertEquals(alphaInitial, None)
        assert(betaInitial.isDefined, "healthy sibling beta must start even when alpha fails")
        assertEquals(gammaCell, None)
        assert(deltaCell.isDefined, "changes watch loop must survive start failures and register delta")
        assertEquals(order.take(2), List("alpha", "beta"))
        assertEquals(order.drop(2), List("delta", "gamma"))
        val warnings = logs.filter(_.level == "warn")
        assert(warnings.exists(_.context.get("cluster.id").contains("alpha")), warnings.toString)
        assert(warnings.exists(_.context.get("cluster.id").contains("gamma")), warnings.toString)
    })
  }

  test("forcedAndCapabilitiesRefreshesIsolateErrorsAndStillRefreshTopology") {
    val id = ClusterId.unsafe("prod")
    val emptyTopology = ClusterTopology(
      cluster = ClusterProfileFixtures.plaintext("prod", "Production").ref,
      description = TopologyFixtures.defaultDescription,
      version = None,
      quorum = None,
      features = TopologyFixtures.allFeatures,
      load = Map.empty,
      census = None,
      topics = None,
      controllerUptime = None
    )

    for {
      logger <- FakeStructuredLogger[IO]
      topologyRefreshes <- Ref.of[IO, Int](0)
      failingPartitions = new SnapshotCell[IO, TopicSweep] {
        def get: IO[Snapshot[TopicSweep]] = IO.pure(Snapshot.initializing)
        def refresh: IO[Snapshot[TopicSweep]] = IO.raiseError(new RuntimeException("partitions boom"))
        def invalidate: IO[Snapshot[TopicSweep]] = refresh
        def updates: fs2.Stream[IO, Snapshot[TopicSweep]] = fs2.Stream.empty
      }
      healthyTopology = new SnapshotCell[IO, ClusterTopology] {
        private val snap = Snapshot.online(emptyTopology, Instant.EPOCH)
        def get: IO[Snapshot[ClusterTopology]] = IO.pure(snap)
        def refresh: IO[Snapshot[ClusterTopology]] = topologyRefreshes.update(_ + 1).as(snap)
        def invalidate: IO[Snapshot[ClusterTopology]] = refresh
        def updates: fs2.Stream[IO, Snapshot[ClusterTopology]] = fs2.Stream.empty
      }
      _ <- ClusterSnapshots.runForcedRefresh[IO](id, failingPartitions, healthyTopology, logger)
      _ <- ClusterSnapshots.guardRefresh[IO, Unit](
        id,
        "capabilities",
        IO.raiseError[Unit](new IllegalStateException("caps boom")),
        logger
      )
      refreshes <- topologyRefreshes.get
      logs <- logger.entries
    } yield {
      assertEquals(refreshes, 1, "topology refresh must still run after partitions refresh fails")
      val warnings = logs.filter(_.level == "warn")
      assertEquals(warnings.size, 2, warnings.toString)
      assert(warnings.exists(_.context.get("refresh.target").contains("partitions")), warnings.toString)
      assert(warnings.exists(_.context.get("refresh.target").contains("capabilities")), warnings.toString)
    }
  }

  test("requestRefreshFibersAreCancelledBeforeSweepAndTopologyCellsFinalize") {
    val profile = ClusterProfileFixtures.plaintext("prod", "Production")

    TestControl.executeEmbed(for {
      clock <- FakeClock[IO]()
      logger <- FakeStructuredLogger[IO]
      store <- FakeClusterConfigStore.make[IO](List(profile))
      blockSweep <- Ref.of[IO, Boolean](false)
      cellsRef <- Ref.of[IO, Option[(SnapshotCell[IO, ClusterTopology], SnapshotCell[IO, TopicSweep])]](None)
      sweepStarted <- Deferred[IO, Unit]
      openAtCancel <- Deferred[IO, (Boolean, Boolean)]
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
            if blocking then
              sweepStarted.complete(()) >>
                IO.never.onCancel {
                  cellsRef.get.flatMap {
                    case Some((topoCell, sweepCell)) =>
                      for {
                        topoOpen <- IO.race(topoCell.updates.compile.drain, IO.sleep(1.second)).map(_.isRight)
                        sweepOpen <-
                          IO.race(sweepCell.updates.compile.drain, IO.sleep(1.second)).map(_.isRight)
                        _ <- openAtCancel.complete((topoOpen, sweepOpen))
                      } yield ()
                    case None =>
                      openAtCancel.complete((false, false)).void
                  }
                }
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
              topoCell <- snapshots.topologyOf(profile.id).map(_.get)
              sweepCell <- snapshots.partitionsOf(profile.id).map(_.get)
              _ <- cellsRef.set(Some((topoCell, sweepCell)))
              _ <- blockSweep.set(true)
              requested <- snapshots.requestRefresh(profile.id)
              _ <- sweepStarted.get
              _ <- store.setProfiles(Nil)
              _ <- registry.reload
              stateAtCancel <- openAtCancel.get
              topoAfter <- topoCell.updates.compile.toList
              sweepAfter <- sweepCell.updates.compile.toList
            } yield {
              assert(requested)
              assertEquals(
                stateAtCancel,
                (true, true),
                "requestRefresh fiber must be cancelled before topologyCell and sweepCell finalize"
              )
              assertEquals(topoAfter, Nil)
              assertEquals(sweepAfter, Nil)
            }
          }
      }
    } yield ())
  }

  test("requestRefreshDeduplicatesWhilePhaseTwoTopologyRefreshIsInFlightAndResetsAfterwards") {
    val profile = ClusterProfileFixtures.plaintext("prod", "Production")

    TestControl.executeEmbed(for {
      clock <- FakeClock[IO]()
      logger <- FakeStructuredLogger[IO]
      store <- FakeClusterConfigStore.make[IO](List(profile))
      gateActive <- Ref.of[IO, Boolean](false)
      forcedSweeps <- Ref.of[IO, Int](0)
      forcedDescribes <- Ref.of[IO, Int](0)
      phaseTwoStarted <- Deferred[IO, Unit]
      releasePhaseTwo <- Deferred[IO, Unit]
      secondSweepDone <- Deferred[IO, Unit]
      secondDescribeDone <- Deferred[IO, Unit]
      admin = new ClusterAdmin[IO] {
        def describeCluster(p: ClusterProfile): IO[Either[KuiError, ClusterDescription]] =
          gateActive.get.flatMap { gated =>
            if !gated then IO.pure(Right(TopologyFixtures.defaultDescription))
            else
              forcedDescribes.updateAndGet(_ + 1).flatMap { count =>
                if count == 1 then
                  phaseTwoStarted.complete(()) >>
                    releasePhaseTwo.get >>
                    IO.pure(Right(TopologyFixtures.defaultDescription))
                else
                  secondDescribeDone.complete(()) >>
                    IO.pure(Right(TopologyFixtures.defaultDescription))
              }
          }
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
          gateActive.get.flatMap { gated =>
            if !gated then IO.pure(Right(TopicSweep.emptyCluster))
            else
              forcedSweeps.updateAndGet(_ + 1).flatMap { count =>
                (if count >= 2 then secondSweepDone.complete(()).void else IO.unit)
                  .as(Right(TopicSweep.emptyCluster))
              }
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
                  .topologyOf(profile.id)
                  .flatMap(_.fold(IO.pure(false))(_.get.map(_.status == SnapshotStatus.Online)))
              )(identity)
              _ <- ClusterRig.eventually(
                snapshots
                  .partitionsOf(profile.id)
                  .flatMap(_.fold(IO.pure(false))(_.get.map(_.status == SnapshotStatus.Online)))
              )(identity)
              _ <- gateActive.set(true)
              first <- snapshots.requestRefresh(profile.id)
              // Phase 1 (`partitions.refresh`) has finished and phase 2 (`topology.refresh`) is now gated.
              _ <- phaseTwoStarted.get
              // Overlapping requests during phase 2 must deduplicate and NOT start a second phase-1 sweep.
              second <- snapshots.requestRefresh(profile.id)
              third <- snapshots.requestRefresh(profile.id)
              _ <- IO.sleep(1.second)
              sweepsWhileGated <- forcedSweeps.get
              describesWhileGated <- forcedDescribes.get
              // Release phase 2; once complete, a subsequent request must run a fresh forced refresh.
              _ <- releasePhaseTwo.complete(())
              _ <- IO.sleep(1.second)
              afterComplete <- snapshots.requestRefresh(profile.id)
              _ <- secondSweepDone.get
              _ <- secondDescribeDone.get
              sweepsAfter <- forcedSweeps.get
              describesAfter <- forcedDescribes.get
            } yield {
              assert(first)
              assert(second)
              assert(third)
              assertEquals(
                sweepsWhileGated,
                1,
                "a second requestRefresh during phase 2 must not start an overlapping partition sweep"
              )
              assertEquals(describesWhileGated, 1)
              assert(afterComplete)
              assertEquals(sweepsAfter, 2)
              assertEquals(describesAfter, 2)
            }
          }
      }
    } yield ())
  }
}
