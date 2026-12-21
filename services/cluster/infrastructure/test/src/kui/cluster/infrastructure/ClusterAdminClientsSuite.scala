package kui.cluster.infrastructure

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import org.apache.kafka.clients.admin.Admin
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.AdminClientPool
import kui.kernel.ClusterId
import kui.kernel.cluster.ClusterConnection
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The registry that keeps each cluster's admin client in step with the profile it was built from.
  *
  * The client lifecycle itself is `libs/kafka`'s `AdminClientPool` and is tested there. What is asserted here
  * is the one thing the pool cannot know: that a profile whose version moved is a different connection
  * wearing the same cluster id, and that its client is thrown away before anything talks through it again.
  */
final class ClusterAdminClientsSuite extends KuiIOSuite {

  private def registry[A](use: (ClusterAdminClients[IO], RecordingAdminPool) => IO[A]): IO[A] =
    for {
      pool <- RecordingAdminPool()
      logger <- FakeStructuredLogger[IO]
      result <- ClusterAdminClients.resource[IO](pool, logger).use(clients => use(clients, pool))
    } yield result

  test("generationSelectionAndUseAreAtomicAndOlderCallsCannotRestoreOldSettings") {
    TestControl.executeEmbed(registry { (clients, pool) =>
      for {
        entered <- cats.effect.Deferred[IO, Unit]
        resume <- cats.effect.Deferred[IO, Unit]
        old = TestProfiles.profile(version = 1L)
        latest = TestProfiles.profile(version = 2L, bootstrap = "new-broker:9092")
        first <- clients.withConnection(old)(_ => entered.complete(()) >> resume.get).start
        _ <- entered.get
        next <- clients.withConnection(latest)(c => IO.pure(c.bootstrapServers.value)).start
        _ <- IO.sleep(1.millisecond)
        before <- pool.events.get
        _ <- resume.complete(())
        _ <- first.joinWithNever
        selected <- next.joinWithNever
        delayed <- clients.withConnection(old)(c => IO.pure(c.bootstrapServers.value))
      } yield {
        assertEquals(before, Nil, "must not evict while an old generation is being acquired/used")
        assertEquals(selected, "new-broker:9092")
        assertEquals(delayed, "new-broker:9092")
      }
    })
  }

  test("closeWaitsForActiveGenerationAndCancelledWaiterCannotAcquire") {
    TestControl.executeEmbed(for {
      pool <- RecordingAdminPool()
      logger <- FakeStructuredLogger[IO]
      allocated <- ClusterAdminClients.resource[IO](pool, logger).allocated
      (clients, release) = allocated
      entered <- cats.effect.Deferred[IO, Unit]
      resume <- cats.effect.Deferred[IO, Unit]
      active <- clients.withConnection(TestProfiles.profile())(_ => entered.complete(()) >> resume.get).start
      _ <- entered.get
      waiter <- clients.withConnection(TestProfiles.profile(version = 2L))(_ => IO.unit).start
      _ <- IO.sleep(1.millisecond)
      _ <- waiter.cancel
      closing <- release.start
      _ <- IO.sleep(1.millisecond)
      before <- pool.events.get
      _ <- resume.complete(())
      _ <- active.joinWithNever
      _ <- closing.joinWithNever
      after <- pool.events.get
    } yield {
      assertEquals(before, Nil)
      assertEquals(after, List("evict:local"))
    })
  }

  test("sameVersionConnectionChangeStillRebuilds") {
    registry { (clients, pool) =>
      for {
        _ <- clients.withConnection(TestProfiles.profile())(_ => IO.unit)
        _ <- clients.withConnection(TestProfiles.profile(bootstrap = "replacement:9092"))(_ => IO.unit)
        events <- pool.events.get
      } yield assertEquals(events, List("evict:local"))
    }
  }

  test("authoritativeRegistryFencesRemovedAndRecreatedProfilesEvenWhenVersionRestarts") {
    val old = TestProfiles.profile(version = 8L)
    val replacement = TestProfiles.profile(version = 1L, bootstrap = "recreated:9092")
    for {
      current <- cats.effect.Ref.of[IO, Option[kui.cluster.domain.ClusterProfile]](Some(old))
      pool <- RecordingAdminPool()
      logger <- FakeStructuredLogger[IO]
      _ <- ClusterAdminClients.resource[IO](pool, logger, Some(_ => current.get)).use { clients =>
        for {
          _ <- clients.withConnection(old)(_ => IO.unit)
          _ <- current.set(None)
          removed <- clients.withConnection(old)(_ => IO.unit).attempt
          _ <- current.set(Some(replacement))
          selected <- clients.withConnection(old)(c => IO.pure(c.bootstrapServers.value))
        } yield {
          assert(removed.isLeft)
          assertEquals(selected, "recreated:9092")
        }
      }
    } yield ()
  }

  test("releasedRegistryCannotAcquireAgain") {
    for {
      pool <- RecordingAdminPool()
      logger <- FakeStructuredLogger[IO]
      pair <- ClusterAdminClients.resource[IO](pool, logger).allocated
      (clients, release) = pair
      _ <- clients.withConnection(TestProfiles.profile())(_ => IO.unit)
      _ <- release
      result <- clients.withConnection(TestProfiles.profile())(_ => IO.unit).attempt
    } yield assert(result.isLeft)
  }

  test("theFirstCallRegistersTheClusterAndEvictsNothing") {
    registry { (clients, pool) =>
      for {
        connection <- clients.connectionFor(TestProfiles.profile())
        open <- clients.openClients
        events <- pool.events.get
      } yield {
        assertEquals(connection.id.value, "local")
        assertEquals(open, 1)
        assertEquals(events, Nil)
      }
    }
  }

  test("tenConcurrentCallsForOneClusterEvictNothing") {
    // The pool's own per-cluster gate makes ten concurrent first calls create one client. What must not
    // happen here is ten *evictions*: an eviction storm on a cluster that is merely busy would rebuild the
    // client under every one of those calls.
    registry { (clients, pool) =>
      for {
        _ <- List.fill(10)(TestProfiles.profile()).parTraverse(clients.connectionFor)
        open <- clients.openClients
        events <- pool.events.get
      } yield {
        assertEquals(open, 1)
        assertEquals(events, Nil)
      }
    }
  }

  test("aNewerProfileVersionEvictsTheClient") {
    // The whole reason this component exists. Without it, a cluster whose bootstrap list or credentials were
    // edited in the metadata store would keep being served by the client built from the old ones.
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile(version = 1L))
        _ <- clients.connectionFor(TestProfiles.profile(version = 2L, bootstrap = "broker-9:9092"))
        events <- pool.events.get
        open <- clients.openClients
      } yield {
        assertEquals(events, List("evict:local"))
        assertEquals(open, 1)
      }
    }
  }

  test("anOlderOrEqualProfileVersionDoesNotEvict") {
    // A replica that replays the log sees records it has already applied. Evicting on each of them would
    // reconnect every cluster on every store reconnect.
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile(version = 5L))
        _ <- clients.connectionFor(TestProfiles.profile(version = 5L))
        _ <- clients.connectionFor(TestProfiles.profile(version = 3L))
        events <- pool.events.get
      } yield assertEquals(events, Nil)
    }
  }

  test("everyClusterIsTrackedSeparately") {
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile(id = "prod"))
        _ <- clients.connectionFor(TestProfiles.profile(id = "staging"))
        _ <- clients.connectionFor(TestProfiles.profile(id = "prod", version = 2L))
        open <- clients.openClients
        events <- pool.events.get
      } yield {
        assertEquals(open, 2)
        // Only the cluster whose profile moved is rebuilt. A dead or edited cluster must never cost a
        // healthy one its connection.
        assertEquals(events, List("evict:prod"))
      }
    }
  }

  test("invalidateAsksThePoolToRebuildAndKeepsTheRegistration") {
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile())
        _ <- clients.invalidate(kui.kernel.ClusterId.unsafe("local"))
        events <- pool.events.get
        open <- clients.openClients
      } yield {
        assertEquals(events, List("invalidate:local"))
        // The cluster is still configured; only its socket was thrown away. Forgetting the version here
        // would make the next call look like a profile change and evict a client that was just rebuilt.
        assertEquals(open, 1)
      }
    }
  }

  test("releasingTheResourceEvictsEveryRegisteredCluster") {
    for {
      pool <- RecordingAdminPool()
      logger <- FakeStructuredLogger[IO]
      _ <- ClusterAdminClients
        .resource[IO](pool, logger)
        .use { clients =>
          clients.connectionFor(TestProfiles.profile(id = "prod")) *>
            clients.connectionFor(TestProfiles.profile(id = "staging")).void
        }
      events <- pool.events.get
    } yield assertEquals(events.sorted, List("evict:prod", "evict:staging"))
  }

  test("aCancelledConnectionForLeavesTheRegistryAndThePoolInStep") {
    // The `Ref` update and the eviction are one uncancelable step. If a cancellation could land between
    // them, the registry would believe the client matches the profile while the pool still held the one
    // built from the old credentials — a stale connection nothing would ever evict again.
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile(version = 1L))
        fiber <- clients.connectionFor(TestProfiles.profile(version = 2L)).start
        _ <- fiber.cancel
        events <- pool.events.get
        // Whatever the cancellation did, the two must agree: either nothing moved, or the version moved and
        // the old client is gone.
        open <- clients.openClients
        _ <- clients.connectionFor(TestProfiles.profile(version = 2L))
        after <- pool.events.get
      } yield {
        assertEquals(open, 1)
        assert(events.size <= 1, s"at most one eviction can have happened, got $events")
        assertEquals(
          after,
          List("evict:local"),
          s"exactly one eviction for the move to version 2, got $after"
        )
      }
    }
  }

  test("sameGenerationCallsOverlapConcurrentlyAndRotationWaitsForAllReaders") {
    TestControl.executeEmbed(registry { (clients, pool) =>
      val v1 = TestProfiles.profile(version = 1L)
      val v2 = TestProfiles.profile(version = 2L, bootstrap = "rotated:9092")

      for {
        _ <- clients.connectionFor(v1)
        firstEntered <- Deferred[IO, Unit]
        secondEntered <- Deferred[IO, Unit]
        releaseReaders <- Deferred[IO, Unit]
        // Both readers synchronize with each other while holding connections: this deadlocks under an
        // exclusive per-cluster Semaphore(1) and succeeds only when same-generation calls overlap.
        first <- clients
          .withConnection(v1)(_ => firstEntered.complete(()) >> secondEntered.get >> releaseReaders.get)
          .start
        second <- clients
          .withConnection(v1)(_ => secondEntered.complete(()) >> firstEntered.get >> releaseReaders.get)
          .start
        _ <- firstEntered.get
        _ <- secondEntered.get
        rotation <- clients.withConnection(v2)(c => IO.pure(c.bootstrapServers.value)).start
        _ <- IO.sleep(1.millisecond)
        eventsWhileReading <- pool.events.get
        _ <- releaseReaders.complete(())
        _ <- first.joinWithNever
        _ <- second.joinWithNever
        rotatedBootstrap <- rotation.joinWithNever
        eventsAfter <- pool.events.get
      } yield {
        assertEquals(eventsWhileReading, Nil, "rotation must wait for all active readers to drain")
        assertEquals(rotatedBootstrap, "rotated:9092")
        assertEquals(eventsAfter, List("evict:local"))
      }
    })
  }

  test("releaseAllIsolatesFailingEvictionsAndStillEvictsRemainingClusters") {
    for {
      evicted <- Ref.of[IO, List[String]](Nil)
      logger <- FakeStructuredLogger[IO]
      failingPool = new AdminClientPool[IO] {
        def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def invalidate(id: ClusterId): IO[Unit] = IO.unit
        def evict(id: ClusterId): IO[Unit] =
          if id.value == "alpha" then IO.raiseError(new RuntimeException("evict failed"))
          else evicted.update(_ :+ id.value)
      }
      allocated <- ClusterAdminClients.resource[IO](failingPool, logger).allocated
      clients = allocated._1
      release = allocated._2
      _ <- clients.connectionFor(TestProfiles.profile(id = "alpha"))
      _ <- clients.connectionFor(TestProfiles.profile(id = "beta"))
      _ <- clients.connectionFor(TestProfiles.profile(id = "gamma"))
      _ <- release
      done <- evicted.get
      openAfter <- clients.openClients
      logs <- logger.entries
    } yield {
      assertEquals(done.sorted, List("beta", "gamma"))
      assertEquals(openAfter, 0)
      assertEquals(logs.count(_.level == "warn"), 1)
      assert(logs.exists(_.message.contains("alpha")), logs.toString)
    }
  }

  test("queuedReaderBehindActiveWriterCancelsImmediatelyWithoutDeadlocking") {
    TestControl.executeEmbed(for {
      evictEntered <- Deferred[IO, Unit]
      releaseEvict <- Deferred[IO, Unit]
      logger <- FakeStructuredLogger[IO]
      blockingPool = new AdminClientPool[IO] {
        def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def invalidate(id: ClusterId): IO[Unit] = IO.unit
        def evict(id: ClusterId): IO[Unit] =
          evictEntered.complete(()) >> releaseEvict.get
      }
      v1 = TestProfiles.profile(version = 1L)
      v2 = TestProfiles.profile(version = 2L, bootstrap = "v2-broker:9092")
      _ <- ClusterAdminClients.resource[IO](blockingPool, logger).use { clients =>
        for {
          _ <- clients.connectionFor(v1)
          writer <- clients.withConnection(v2)(c => IO.pure(c.bootstrapServers.value)).start
          _ <- evictEntered.get
          // Queued in `readLease` behind the active writer; cancelling must return immediately
          // (without waiting for `releaseEvict`) and leave the gate healthy afterwards.
          queuedReader <- clients.withConnection(v2)(c => IO.pure(c.bootstrapServers.value)).start
          _ <- IO.sleep(1.millisecond)
          beforeCancel <- IO.monotonic
          _ <- queuedReader.cancel
          afterCancel <- IO.monotonic
          _ <- releaseEvict.complete(())
          writerResult <- writer.joinWithNever
          afterResult <- clients.withConnection(v2)(c => IO.pure(c.bootstrapServers.value))
        } yield {
          assertEquals(afterCancel - beforeCancel, Duration.Zero)
          assertEquals(writerResult, "v2-broker:9092")
          assertEquals(afterResult, "v2-broker:9092")
        }
      }
    } yield ())
  }

  test("evictRemovesKnownProfileEvictsPoolAndDropsOpenClientsToZero") {
    registry { (clients, pool) =>
      for {
        _ <- clients.connectionFor(TestProfiles.profile(id = "prod"))
        _ <- clients.connectionFor(TestProfiles.profile(id = "staging"))
        before <- clients.openClients
        _ <- clients.evict(ClusterId.unsafe("prod"))
        afterFirst <- clients.openClients
        _ <- clients.evict(ClusterId.unsafe("staging"))
        afterSecond <- clients.openClients
        events <- pool.events.get
      } yield {
        assertEquals(before, 2)
        assertEquals(afterFirst, 1)
        assertEquals(afterSecond, 0)
        assertEquals(events.reverse, List("evict:prod", "evict:staging"))
      }
    }
  }

  test("evictWaitsForActiveReadersBeforeEvictingFromPool") {
    TestControl.executeEmbed(registry { (clients, pool) =>
      val profile = TestProfiles.profile(id = "prod")
      for {
        _ <- clients.connectionFor(profile)
        entered <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        reader <- clients.withConnection(profile)(_ => entered.complete(()) >> release.get).start
        _ <- entered.get
        evicting <- clients.evict(profile.id).start
        _ <- IO.sleep(1.millisecond)
        eventsWhileReading <- pool.events.get
        openWhileReading <- clients.openClients
        _ <- release.complete(())
        _ <- reader.joinWithNever
        _ <- evicting.joinWithNever
        eventsAfter <- pool.events.get
        openAfter <- clients.openClients
      } yield {
        assertEquals(eventsWhileReading, Nil, "evict must wait for active readers to finish")
        assertEquals(openWhileReading, 1)
        assertEquals(eventsAfter, List("evict:prod"))
        assertEquals(openAfter, 0)
      }
    })
  }

  test("failingAndThrowingLoggerDoNotBlockClientRotationOrLeakShutdownEvictions") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("logger threw synchronously")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

    val loggers: List[(String, StructuredLogger[IO])] = List(
      "raising-logger" -> new FailingStructuredLogger[IO](new RuntimeException("logger failed")),
      "throwing-logger" -> throwingLogger
    )

    loggers.traverse_ { case (label, badLogger) =>
      for {
        evicted <- Ref.of[IO, List[String]](Nil)
        failAlphaOnShutdown <- Ref.of[IO, Boolean](false)
        pool = new AdminClientPool[IO] {
          def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
            IO.raiseError(new UnsupportedOperationException("unused"))
          def invalidate(id: ClusterId): IO[Unit] = IO.unit
          def evict(id: ClusterId): IO[Unit] =
            failAlphaOnShutdown.get.flatMap { shouldFail =>
              if shouldFail && id.value == "alpha" then IO.raiseError(new RuntimeException("evict failed"))
              else evicted.update(_ :+ id.value)
            }
        }
        allocated <- ClusterAdminClients.resource[IO](pool, badLogger).allocated
        clients = allocated._1
        release = allocated._2
        // 1. Rotation under failing/throwing logger still evicts old client and updates connection.
        _ <- clients.connectionFor(TestProfiles.profile(id = "alpha", version = 1L))
        rotated <- clients.connectionFor(
          TestProfiles.profile(id = "alpha", version = 2L, bootstrap = "rotated:9092")
        )
        evictedAfterRotate <- evicted.get
        _ <- evicted.set(Nil)
        // 2. Shutdown eviction failure on alpha + failing/throwing logger still evicts beta and gamma.
        _ <- clients.connectionFor(TestProfiles.profile(id = "beta"))
        _ <- clients.connectionFor(TestProfiles.profile(id = "gamma"))
        _ <- failAlphaOnShutdown.set(true)
        _ <- release
        evictedOnShutdown <- evicted.get
        openAfter <- clients.openClients
      } yield {
        assertEquals(rotated.bootstrapServers.value, "rotated:9092", label)
        assertEquals(evictedAfterRotate, List("alpha"), label)
        assertEquals(evictedOnShutdown.sorted, List("beta", "gamma"), label)
        assertEquals(openAfter, 0, label)
      }
    }
  }
}
