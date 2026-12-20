package kui.cluster.application

import java.time.Instant

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.cluster.application.fakes.FakeClusterConfigStore
import kui.cluster.domain.*
import kui.kernel.cluster.{ClusterSecurity, SaslMechanism, SaslProtocol}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, Secret}
import kui.testkit.fakes.{FailingStructuredLogger, FakeClock, FakeStructuredLogger}

/** Which clusters this KUI knows about, and which of two sources wins when they disagree.
  *
  * The first six tests are the overlay table, asserted on the pure function with no effect at all. The rest
  * are about the two promises the registry makes when the store is not there: it still answers, and it says
  * so in `storeHealth` rather than in an error.
  */
final class ClusterRegistrySuite extends munit.CatsEffectSuite {

  private val prod = ClusterProfileFixtures.plaintext("prod", "Production")
  private val staging = ClusterProfileFixtures.plaintext("staging", "Staging")

  private def registry(
      static: List[ClusterProfile],
      store: FakeClusterConfigStore[IO]
  ): Resource[IO, (ClusterRegistry[IO], FakeStructuredLogger[IO])] =
    for {
      clock <- Resource.eval(FakeClock[IO]())
      logger <- Resource.eval(FakeStructuredLogger[IO])
      built <- ClusterRegistry.make[IO](static, store, clockPort(clock), logger)
    } yield (built, logger)

  private def clockPort(clock: FakeClock[IO]): ClockPort[IO] =
    new ClockPort[IO] {
      def now: IO[Instant] = clock.now
    }

  test("staticOnlyClusterIsServedAsStatic") {
    val resolved = ClusterRegistry.overlay(List(prod), Nil)

    assertEquals(resolved.keySet, Set(prod.id))
    assertEquals(resolved(prod.id).origin, ProfileOrigin.Static)
  }

  test("storedOnlyClusterIsAdded") {
    // The exit criterion: a cluster the configuration file has never heard of must appear, not be
    // ignored. It is the whole point of storing clusters at all.
    val resolved = ClusterRegistry.overlay(Nil, List(staging))

    assertEquals(resolved.keySet, Set(staging.id))
    assertEquals(resolved(staging.id).origin, ProfileOrigin.Stored)
  }

  test("storedProfileWinsWholesale") {
    val configured = ClusterProfileFixtures.saslScram("prod", "Production")
    val stored = ClusterProfileFixtures.build("prod", "Production", ClusterSecurityFixture, "b:9092")

    val resolved = ClusterRegistry.overlay(List(configured), List(stored))

    // Both fields, because `security` is the one a field-level merge would have silently kept.
    assertEquals(resolved(stored.id).bootstrap.value, "b:9092")
    assertEquals(resolved(stored.id).security, ClusterSecurityFixture)
  }

  test("originIsStaticThenStoredWhenBothDescribeIt") {
    val stored = ClusterProfileFixtures.at(prod, "b:9092")
    val resolved = ClusterRegistry.overlay(List(prod), List(stored))

    assertEquals(resolved(prod.id).origin, ProfileOrigin.StaticThenStored)
  }

  test("removingTheStoreRecordFallsBackToStatic") {
    val stored = ClusterProfileFixtures.at(prod, "b:9092")

    assertEquals(ClusterRegistry.overlay(List(prod), List(stored))(prod.id).bootstrap.value, "b:9092")
    assertEquals(ClusterRegistry.overlay(List(prod), Nil)(prod.id).bootstrap.value, "broker-1:9092")
    assertEquals(ClusterRegistry.overlay(List(prod), Nil)(prod.id).origin, ProfileOrigin.Static)
  }

  test("overlayIsDeterministicUnderInputOrder") {
    val static = List(prod, staging)
    val stored = List(ClusterProfileFixtures.at(prod, "b:9092"))

    assertEquals(
      ClusterRegistry.overlay(static, stored),
      ClusterRegistry.overlay(static.reverse, stored.reverse)
    )
  }

  test("snapshotIsServedFromMemoryWhileTheStoreIsUnreachable") {
    FakeClusterConfigStore.make[IO](List(prod, staging)).flatMap { store =>
      registry(Nil, store).use { (registryUnderTest, _) =>
        for {
          before <- registryUnderTest.snapshot
          _ <- store.fail(InfrastructureError.Unreachable("the metadata store", "connection refused"))
          after <- registryUnderTest.reload
        } yield {
          assertEquals(after.profiles.keySet, before.profiles.keySet, "the last known set keeps resolving")
          assert(after.storeHealth.isDegraded, s"expected degraded, got ${after.storeHealth}")
        }
      }
    }
  }

  test("constructionSucceedsWithAFailingStore") {
    for {
      store <- FakeClusterConfigStore.make[IO](Nil)
      _ <- store.fail(InfrastructureError.Unreachable("the metadata store", "no route"))
      _ <- registry(List(prod), store).use { (registryUnderTest, logger) =>
        for {
          resolved <- registryUnderTest.snapshot
          entries <- logger.entries
        } yield {
          assertEquals(resolved.profiles.keySet, Set(prod.id))
          assert(resolved.storeHealth.isDegraded)
          // WARN and not ERROR: an ERROR here would page someone for a state the product is designed,
          // and tested, to serve through.
          assertEquals(entries.count(_.level == "warn"), 1)
          assertEquals(entries.count(_.level == "error"), 0)
        }
      }
    } yield ()
  }

  test("noStoreConfiguredReportsNotConfiguredAndNotDegraded") {
    FakeClusterConfigStore.make[IO](Nil, StoreHealth.NotConfigured).flatMap { store =>
      registry(List(prod), store).use { (registryUnderTest, _) =>
        registryUnderTest.snapshot
          .map(resolved => assertEquals(resolved.storeHealth, StoreHealth.NotConfigured))
      }
    }
  }

  test("applyStoredResolvesAnAlreadyDecodedListWithoutListingTheStoreAgain") {
    // The change feed hands the registry the full decoded list; reloading from it would decode every
    // `cluster/<id>` record a second time for an answer already in hand.
    FakeClusterConfigStore.make[IO](List(prod)).flatMap { store =>
      registry(List(staging), store).use { (registryUnderTest, _) =>
        for {
          before <- registryUnderTest.snapshot
          listedBefore <- store.calls.map(_.count(_ == "list"))
          removed <- registryUnderTest.applyStored(Nil)
          unchanged <- registryUnderTest.applyStored(Nil)
          listedAfter <- store.calls.map(_.count(_ == "list"))
        } yield {
          assertEquals(before.profiles.keySet, Set(prod.id, staging.id))
          assertEquals(removed.profiles.keySet, Set(staging.id))
          assertEquals(removed.version.value, before.version.value + 1L)
          assertEquals(unchanged.version, removed.version, "an identical list must not move the ETag")
          assertEquals(listedAfter, listedBefore, "the store must not be listed again")
        }
      }
    }
  }

  test("versionBumpsOnlyOnARealChange") {
    FakeClusterConfigStore.make[IO](List(prod)).flatMap { store =>
      registry(Nil, store).use { (registryUnderTest, _) =>
        for {
          first <- registryUnderTest.reload
          second <- registryUnderTest.reload
          _ <- store.setProfiles(List(ClusterProfileFixtures.at(prod, "b:9092")))
          third <- registryUnderTest.reload
        } yield {
          assertEquals(second.version, first.version, "an identical reload must not move the ETag")
          assertEquals(third.version.value, first.version.value + 1L)
        }
      }
    }
  }

  test("changesEmitsCurrentThenOnlyRealChanges") {
    FakeClusterConfigStore.make[IO](List(prod)).flatMap { store =>
      registry(Nil, store).use { (registryUnderTest, _) =>
        // The changes are triggered *from inside* the stream, after the first element has arrived, so
        // the test cannot pass or fail on whether the subscription won a race with the reload.
        registryUnderTest.changes.zipWithIndex
          .evalTap { (_, index) =>
            if index == 0L then
              // A reload that resolves to the same profiles must emit nothing; only the second one
              // may wake the subscriber.
              registryUnderTest.reload >>
                store.setProfiles(List(prod, staging)) >>
                registryUnderTest.reload.void
            else IO.unit
          }
          .map(_._1)
          .take(2)
          .compile
          .toList
          .map { collected =>
            assertEquals(collected.head.profiles.keySet, Set(prod.id), "the current value arrives first")
            assertEquals(collected(1).profiles.keySet, Set(prod.id, staging.id))
          }
      }
    }
  }

  test("concurrentReloadsProduceOneStateAndAtMostOneBump") {
    val scenario = FakeClusterConfigStore.make[IO](List(prod)).flatMap { store =>
      registry(Nil, store).use { (registryUnderTest, _) =>
        for {
          before <- registryUnderTest.registryVersion
          _ <- store.setProfiles(List(prod, staging))
          results <- List.fill(20)(registryUnderTest.reload).parSequence
          after <- registryUnderTest.registryVersion
        } yield {
          // The test that fails if `reload` is written as read-then-write on a `Ref` with no semaphore.
          assert(after.value <= before.value + 1L, s"version moved from $before to $after")
          assertEquals(results.map(_.profiles).distinct.size, 1)
        }
      }
    }

    TestControl.executeEmbed(scenario)
  }

  test("aPausedSubscriberCannotBlockReloadsAndObservesTheLatestSnapshot") {
    val analytics = ClusterProfileFixtures.plaintext("analytics", "Analytics")

    val scenario = for {
      store <- FakeClusterConfigStore.make[IO](List(prod))
      clock <- FakeClock[IO]()
      logger <- FakeStructuredLogger[IO]
      firstSeen <- Deferred[IO, Unit]
      resume <- Deferred[IO, Unit]
      latestSeen <- Deferred[IO, Unit]
      observed <- Ref.of[IO, List[RegistrySnapshot]](Nil)
      allocated <- ClusterRegistry.make[IO](Nil, store, clockPort(clock), logger).allocated
      registryUnderTest = allocated._1
      release = allocated._2
      subscriber <- registryUnderTest.changes
        .evalTap { snap =>
          observed.update(_ :+ snap) >>
            firstSeen.tryGet.flatMap {
              case None => firstSeen.complete(()) >> resume.get
              case Some(_) =>
                if snap.profiles.keySet == Set(analytics.id) then latestSeen.complete(()).void
                else IO.unit
            }
        }
        .compile
        .drain
        .start
      _ <- firstSeen.get
      // Trigger multiple reloads while the subscriber is paused. With a bounded Topic this would
      // block `reload` inside `gate`; with `SignallingRef` every reload completes immediately.
      _ <- store.setProfiles(List(prod, staging))
      _ <- registryUnderTest.reload
      _ <- store.setProfiles(List(prod, staging, analytics))
      _ <- registryUnderTest.reload
      _ <- store.setProfiles(List(analytics))
      finalSnap <- registryUnderTest.reload
      _ <- resume.complete(())
      _ <- latestSeen.get
      _ <- release
      _ <- subscriber.joinWithNever
      snapshots <- observed.get
    } yield {
      assertEquals(snapshots.head.profiles.keySet, Set(prod.id))
      assertEquals(snapshots.last.profiles.keySet, Set(analytics.id))
      assertEquals(snapshots.last.version, finalSnap.version)
    }

    TestControl.executeEmbed(scenario)
  }

  test("resolveOfAnUnknownIdIsANotFoundApplicationError") {
    FakeClusterConfigStore.make[IO](Nil).flatMap { store =>
      registry(List(prod), store).use { (registryUnderTest, _) =>
        registryUnderTest.resolve(ClusterId.unsafe("nope")).map {
          case Left(error: ApplicationError) => assertEquals(error.code, ErrorCode.ClusterNotFound)
          case other => fail(s"expected an ApplicationError, got $other")
        }
      }
    }
  }

  test("refsAreSortedByDisplayNameAndCarryNoSecrets") {
    val secretive = ClusterProfileFixtures.saslScram("secure", "Alpha")

    FakeClusterConfigStore.make[IO](Nil).flatMap { store =>
      registry(List(prod, staging, secretive), store).use { (registryUnderTest, _) =>
        registryUnderTest.refs.map { refs =>
          assertEquals(refs.map(_.displayName), List("Alpha", "Production", "Staging"))
          assert(!refs.mkString.contains(ClusterProfileFixtures.Canary))
        }
      }
    }
  }

  test("cancellingReloadOrFailingLoggerDuringLogChangeStillPublishesCommittedSnapshot") {
    val scenario = for {
      store <- FakeClusterConfigStore.make[IO](List(prod))
      clock <- FakeClock[IO]()
      failingLogger = new FailingStructuredLogger[IO](new RuntimeException("log appender full"))
      failingResult <- ClusterRegistry.make[IO](Nil, store, clockPort(clock), failingLogger).use { reg =>
        for {
          _ <- store.setProfiles(List(prod, staging))
          reloaded <- reg.reload
          latest <- reg.snapshot
          emitted <- reg.changes.head.compile.lastOrError
        } yield (reloaded, latest, emitted)
      }

      // Now test cancellation right inside `logChange` after `state.modify` + `signal.update`.
      store2 <- FakeClusterConfigStore.make[IO](List(prod))
      blockLog <- Ref.of[IO, Boolean](false)
      logEntered <- Deferred[IO, Unit]
      blockingLogger = new org.typelevel.log4cats.StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(message: => String): IO[Unit] =
          blockLog.get.flatMap { shouldBlock =>
            if shouldBlock && message.contains("the resolved cluster set changed") then
              logEntered.complete(()) *> IO.never
            else IO.unit
          }
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
      cancelResult <- ClusterRegistry.make[IO](Nil, store2, clockPort(clock), blockingLogger).use { reg =>
        for {
          observed <- Ref.of[IO, List[RegistrySnapshot]](Nil)
          firstSeen <- Deferred[IO, Unit]
          secondSeen <- Deferred[IO, RegistrySnapshot]
          watcher <- reg.changes
            .evalTap { snap =>
              observed.update(_ :+ snap) >>
                firstSeen.tryGet.flatMap {
                  case None => firstSeen.complete(()).void
                  case Some(_) => secondSeen.complete(snap).void
                }
            }
            .compile
            .drain
            .start
          _ <- firstSeen.get
          _ <- blockLog.set(true)
          _ <- store2.setProfiles(List(prod, staging))
          reloadFiber <- reg.reload.start
          _ <- logEntered.get
          _ <- reloadFiber.cancel
          emitted <- secondSeen.get
          current <- reg.snapshot
          _ <- watcher.cancel
        } yield (current, emitted)
      }
    } yield {
      assertEquals(failingResult._1.profiles.keySet, Set(prod.id, staging.id))
      assertEquals(failingResult._2, failingResult._1)
      assertEquals(failingResult._3, failingResult._1)

      assertEquals(cancelResult._1.profiles.keySet, Set(prod.id, staging.id))
      assertEquals(cancelResult._2, cancelResult._1)
    }

    TestControl.executeEmbed(scenario)
  }

  /** A security setting that is visibly different from the fixture's default, so that
    * `storedProfileWinsWholesale` is asserting a replacement rather than a coincidence.
    */
  private val ClusterSecurityFixture: ClusterSecurity =
    ClusterSecurity.Sasl(
      SaslProtocol.SaslPlaintext,
      SaslMechanism.Plain("stored", Secret("stored-password")),
      None
    )
}
