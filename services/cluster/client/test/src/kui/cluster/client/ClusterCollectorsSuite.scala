package kui.cluster.client

import cats.effect.std.Queue
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream

import kui.config.ClusterConfig
import kui.kernel.ClusterId
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

final class ClusterCollectorsSuite extends KuiIOSuite {
  final private case class SampleProfile(
      id: ClusterId,
      name: String,
      readOnly: Boolean,
      endpoint: String
  )

  private def sample(id: String, name: String = "", readOnly: Boolean = false, endpoint: String = "b:9092") =
    SampleProfile(ClusterId.unsafe(id), if name.isEmpty then id else name, readOnly, endpoint)

  test("rebuildKey updates stored profile metadata in place without tearing down or rebuilding resources") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      build = (p: SampleProfile) =>
        Resource.make(events.update(_ :+ s"open:${p.id.value}:${p.endpoint}").as(s"res:${p.endpoint}"))(r =>
          events.update(_ :+ s"close:${p.id.value}:$r")
        )
      _ <- ClusterCollectors
        .resource[IO, SampleProfile, (ClusterId, String), String](
          List(sample("a", name = "Alpha", readOnly = false, endpoint = "b1:9092")),
          _.id,
          p => (p.id, p.endpoint)
        )(build)
        .use { live =>
          for {
            // Metadata-only update: name and readOnly change, rebuildKey stays identical.
            _ <- live.reconcile(
              List(sample("a", name = "Alpha Renamed", readOnly = true, endpoint = "b1:9092"))
            )
            afterMeta <- live.current
            logAfterMeta <- events.get
            _ = assertEquals(afterMeta(ClusterId.unsafe("a"))._1.name, "Alpha Renamed")
            _ = assertEquals(afterMeta(ClusterId.unsafe("a"))._1.readOnly, true)
            _ = assertEquals(afterMeta(ClusterId.unsafe("a"))._2, "res:b1:9092")
            _ = assertEquals(logAfterMeta, List("open:a:b1:9092"))

            // Connection endpoint changes -> rebuildKey changes -> old resource closes before new opens.
            _ <- live.reconcile(
              List(sample("a", name = "Alpha Renamed", readOnly = true, endpoint = "b2:9092"))
            )
            afterConn <- live.current
            logAfterConn <- events.get
            _ = assertEquals(afterConn(ClusterId.unsafe("a"))._2, "res:b2:9092")
            _ = assertEquals(
              logAfterConn,
              List("open:a:b1:9092", "close:a:res:b1:9092", "open:a:b2:9092")
            )
          } yield ()
        }
      finalLog <- events.get
    } yield assertEquals(
      finalLog,
      List("open:a:b1:9092", "close:a:res:b1:9092", "open:a:b2:9092", "close:a:res:b2:9092")
    )
  }

  test("default identity overload tears down and rebuilds on any profile field change") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      build = (p: SampleProfile) =>
        Resource.make(events.update(_ :+ s"open:${p.name}").as(p.name))(name =>
          events.update(_ :+ s"close:$name")
        )
      _ <- ClusterCollectors.resource[IO, SampleProfile, String](List(sample("a")), _.id)(build).use { live =>
        for {
          _ <- live.reconcile(List(sample("a", name = "renamed")))
          snapshot <- live.current
          _ = assertEquals(snapshot(ClusterId.unsafe("a"))._2, "renamed")
        } yield ()
      }
      log <- events.get
    } yield assertEquals(log, List("open:a", "close:a", "open:renamed", "close:renamed"))
  }

  test("cancelled acquisition releases partial resources and leaves current untouched") {
    for {
      entered <- Deferred[IO, Unit]
      released <- Ref.of[IO, Int](0)
      build = (_: SampleProfile) =>
        Resource.make(IO.unit)(_ => released.update(_ + 1)) *>
          Resource.eval(entered.complete(()).void *> IO.never[String])
      _ <- ClusterCollectors.resource[IO, SampleProfile, String](Nil, _.id)(build).use { live =>
        for {
          fiber <- live.reconcile(List(sample("a"))).start
          _ <- entered.get
          _ <- fiber.cancel
          snapshot <- live.current
          _ = assertEquals(snapshot.size, 0)
        } yield ()
      }
      count <- released.get
    } yield assertEquals(count, 1)
  }

  test("ClusterProfileSnapshots emits initial sorted snapshot, reacts to updates, and unsubscribes") {
    val beta = ClusterProfile(
      ClusterId.unsafe("beta"),
      "Beta",
      readOnly = false,
      ClusterConnection(
        ClusterId.unsafe("beta"),
        BootstrapServers.unsafe("b:9092"),
        ClusterSecurity.Plaintext,
        ClientProperties.empty,
        AdminTuning.default
      ),
      1L
    )
    val alpha = beta.copy(
      id = ClusterId.unsafe("alpha"),
      name = "Alpha",
      connection = beta.connection.copy(id = ClusterId.unsafe("alpha"))
    )

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map(beta.id -> beta, alpha.id -> alpha))
      callback <- Ref.of[IO, Option[ProfileChange => IO[Unit]]](None)
      unsubscribed <- Ref.of[IO, Int](0)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          callback.set(Some(handler)).as(callback.set(None) *> unsubscribed.update(_ + 1))
      }
      initial <- ClusterProfileSnapshots.snapshot(profiles)(_.name)
      _ = assertEquals(initial, List("Alpha", "Beta"))
      seen <- Ref.of[IO, List[List[String]]](Nil)
      firstSeen <- Deferred[IO, Unit]
      secondSeen <- Deferred[IO, Unit]
      stream = ClusterProfileSnapshots.changes(profiles)(_.name).evalTap { names =>
        seen.update(_ :+ names) *>
          (if names == List("Alpha", "Beta") then firstSeen.complete(()).void
           else secondSeen.complete(()).void)
      }
      _ <- stream.compile.drain.background.use { _ =>
        for {
          _ <- firstSeen.get
          _ <- state.set(Map(alpha.id -> alpha.copy(name = "Alpha 2")))
          _ <- callback.get.flatMap(_.traverse_(_(ProfileChange.Updated(alpha.id, Some(1L), 2L))))
          _ <- secondSeen.get
        } yield ()
      }
      allSeen <- seen.get
      unsubCount <- unsubscribed.get
      cbAfter <- callback.get
      _ = assertEquals(allSeen, List(List("Alpha", "Beta"), List("Alpha 2")))
      _ = assertEquals(unsubCount, 1)
      _ = assertEquals(cbAfter, None)
    } yield ()
  }

  test("ClusterProfileSnapshots 1-arg overloads emit sorted ClusterProfiles and react to updates") {
    val beta = ClusterProfile(
      ClusterId.unsafe("beta"),
      "Beta",
      readOnly = false,
      ClusterConnection(
        ClusterId.unsafe("beta"),
        BootstrapServers.unsafe("b:9092"),
        ClusterSecurity.Plaintext,
        ClientProperties.empty,
        AdminTuning.default
      ),
      1L
    )
    val alpha = beta.copy(
      id = ClusterId.unsafe("alpha"),
      name = "Alpha",
      connection = beta.connection.copy(id = ClusterId.unsafe("alpha"))
    )
    val alphaUpdated = alpha.copy(name = "Alpha 2", version = 2L)

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map(beta.id -> beta, alpha.id -> alpha))
      callback <- Ref.of[IO, Option[ProfileChange => IO[Unit]]](None)
      unsubscribed <- Ref.of[IO, Int](0)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          callback.set(Some(handler)).as(callback.set(None) *> unsubscribed.update(_ + 1))
      }
      initial <- ClusterProfileSnapshots.snapshot(profiles)
      _ = assertEquals(initial, List(alpha, beta))
      seen <- Ref.of[IO, List[List[ClusterProfile]]](Nil)
      firstSeen <- Deferred[IO, Unit]
      secondSeen <- Deferred[IO, Unit]
      stream = ClusterProfileSnapshots.changes(profiles).evalTap { current =>
        seen.update(_ :+ current) *>
          (if current == List(alpha, beta) then firstSeen.complete(()).void
           else secondSeen.complete(()).void)
      }
      _ <- stream.compile.drain.background.use { _ =>
        for {
          _ <- firstSeen.get
          _ <- state.set(Map(alpha.id -> alphaUpdated))
          _ <- callback.get.flatMap(_.traverse_(_(ProfileChange.Updated(alpha.id, Some(1L), 2L))))
          _ <- secondSeen.get
        } yield ()
      }
      allSeen <- seen.get
      unsubCount <- unsubscribed.get
      cbAfter <- callback.get
    } yield {
      assertEquals(allSeen, List(List(alpha, beta), List(alphaUpdated)))
      assertEquals(unsubCount, 1)
      assertEquals(cbAfter, None)
    }
  }

  test("watch logs reconcile errors and continues reconciling subsequent healthy snapshots") {
    val badProfile = sample("bad")
    val goodProfile = sample("good")
    val build = (p: SampleProfile) =>
      if p.id.value == "bad" then Resource.eval(IO.raiseError[String](new RuntimeException("boom-bad")))
      else Resource.pure[IO, String](s"res:${p.id.value}")

    for {
      logger <- FakeStructuredLogger[IO]
      queue <- Queue.synchronous[IO, List[SampleProfile]]
      outcome <- ClusterCollectors.resource[IO, SampleProfile, String](Nil, _.id)(build).use { live =>
        live.watch(Stream.repeatEval(queue.take), logger).use { _ =>
          for {
            // Offer the failing snapshot; watch pulls it and runs reconcile -> handleErrorWith -> logger.error.
            _ <- queue.offer(List(badProfile))
            // Synchronous handoff of the empty snapshot completes only after the failing snapshot's
            // reconcile + error logging has finished.
            _ <- queue.offer(Nil)
            entriesAfterFailure <- logger.entries
            currentAfterFailure <- live.current
            // Now push a healthy snapshot, followed by an identical no-op handoff to ensure reconcile
            // for `goodProfile` has committed to `live.current`.
            _ <- queue.offer(List(goodProfile))
            _ <- queue.offer(List(goodProfile))
            currentAfterRecovery <- live.current
          } yield (entriesAfterFailure, currentAfterFailure, currentAfterRecovery)
        }
      }
    } yield outcome match {
      case (entriesAfterFailure, currentAfterFailure, currentAfterRecovery) =>
        assertEquals(currentAfterFailure, Map.empty[ClusterId, (SampleProfile, String)])
        assert(
          entriesAfterFailure.exists(entry =>
            entry.level == "error" &&
              entry.message == "could not reconcile cluster collectors" &&
              entry.throwable.exists(_.getMessage == "boom-bad")
          ),
          s"expected reconcile error log entry, got $entriesAfterFailure"
        )
        assertEquals(
          currentAfterRecovery,
          Map(goodProfile.id -> (goodProfile, "res:good"))
        )
    }
  }

  test("reconcile isolates failing cluster builds in sorted order and registers all healthy siblings") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      build = (p: SampleProfile) =>
        Resource.eval(events.update(_ :+ s"attempt:${p.id.value}")) *> (
          if p.id.value == "a" then Resource.eval(IO.raiseError[String](new RuntimeException("boom-a")))
          else
            Resource.make(events.update(_ :+ s"open:${p.id.value}").as(s"res:${p.id.value}"))(r =>
              events.update(_ :+ s"close:${p.id.value}:$r")
            )
        )
      outcome <- ClusterCollectors.resource[IO, SampleProfile, String](Nil, _.id)(build).use { live =>
        for {
          reconcileResult <- live.reconcile(List(sample("c"), sample("a"), sample("b"))).attempt
          snapshot <- live.current
        } yield (reconcileResult, snapshot)
      }
      log <- events.get
    } yield outcome match {
      case (reconcileResult, snapshot) =>
        assertEquals(reconcileResult.left.map(_.getMessage), Left("boom-a"))
        assertEquals(snapshot.keySet.map(_.value), Set("b", "c"))
        assertEquals(
          log.filter(_.startsWith("attempt:")),
          List("attempt:a", "attempt:b", "attempt:c")
        )
        assert(log.contains("close:b:res:b"), log.toString)
        assert(log.contains("close:c:res:c"), log.toString)
    }
  }

  test("reconcile preserves secondary cluster failures as suppressed exceptions") {
    for {
      buildErrorA <- IO.pure(new RuntimeException("boom-a"))
      buildErrorC <- IO.pure(new RuntimeException("boom-c"))
      build = (p: SampleProfile) =>
        p.id.value match {
          case "a" => Resource.eval(IO.raiseError[String](buildErrorA))
          case "c" => Resource.eval(IO.raiseError[String](buildErrorC))
          case other => Resource.pure[IO, String](s"res:$other")
        }
      outcome <- ClusterCollectors.resource[IO, SampleProfile, String](Nil, _.id)(build).use { live =>
        for {
          reconcileResult <- live.reconcile(List(sample("c"), sample("a"), sample("b"))).attempt
          snapshot <- live.current
        } yield (reconcileResult, snapshot)
      }
    } yield outcome match {
      case (Left(primary), snapshot) =>
        assertEquals(primary.getMessage, "boom-a")
        assertEquals(primary.getSuppressed.toList.map(_.getMessage), List("boom-c"))
        assertEquals(snapshot.keySet.map(_.value), Set("b"))
      case (Right(()), _) =>
        fail("expected reconcile to fail when two clusters failed to build")
    }
  }

  test("reconcile preserves both stale release failure and missing build failure") {
    for {
      failRelease <- Ref.of[IO, Boolean](true)
      build = (p: SampleProfile) =>
        p.id.value match {
          case "a" =>
            Resource.make(IO.pure("res:a"))(_ =>
              failRelease.get.flatMap { shouldFail =>
                if shouldFail then IO.raiseError(new RuntimeException("release-a-failed"))
                else IO.unit
              }
            )
          case "b" =>
            Resource.eval(IO.raiseError[String](new RuntimeException("build-b-failed")))
          case other =>
            Resource.pure[IO, String](s"res:$other")
        }
      outcome <- ClusterCollectors.resource[IO, SampleProfile, String](List(sample("a")), _.id)(build).use {
        live =>
          for {
            reconcileResult <- live.reconcile(List(sample("b"), sample("c"))).attempt
            snapshot <- live.current
          } yield (reconcileResult, snapshot)
      }
    } yield outcome match {
      case (Left(primary), snapshot) =>
        assertEquals(primary.getMessage, "release-a-failed")
        assertEquals(primary.getSuppressed.toList.map(_.getMessage), List("build-b-failed"))
        assertEquals(snapshot.keySet.map(_.value), Set("c"))
      case (Right(()), _) =>
        fail("expected reconcile to fail with both release and build errors")
    }
  }

  private def clusterConfig(name: String): ClusterConfig = ClusterConfig(
    ClusterId.unsafe(name),
    name,
    BootstrapServers.unsafe("localhost:9092"),
    ClusterSecurity.Plaintext,
    ClientProperties.empty,
    false,
    AdminTuning.default
  )

  test("runtime additions, changes and removals release only their own collectors") {
    for {
      events <- Ref.of[IO, List[String]](Nil)
      build = (c: ClusterConfig) =>
        Resource.make(events.update(_ :+ s"open:${c.name}").as(c.name))(name =>
          events.update(_ :+ s"close:$name")
        )
      _ <- RemoteClusterProfiles
        .collectors[IO, String](List(clusterConfig("a"), clusterConfig("b")))(build)
        .use { live =>
          for {
            _ <- live.reconcile(
              List(clusterConfig("a").copy(name = "changed"), clusterConfig("b"), clusterConfig("c"))
            )
            snapshot <- live.current
            _ = assertEquals(snapshot.values.map(_._2).toSet, Set("changed", "b", "c"))
            _ <- live.reconcile(List(clusterConfig("b")))
            remaining <- live.current
            _ = assertEquals(remaining.keySet, Set(clusterConfig("b").id))
            log <- events.get
            _ = assertEquals(log.count(_ == "open:b"), 1)
            _ = assertEquals(log.count(_ == "close:b"), 0)
            _ = assertEquals(log.count(_ == "close:a"), 1)
            _ = assertEquals(log.count(_ == "close:changed"), 1)
            _ = assertEquals(log.count(_ == "close:c"), 1)
          } yield ()
        }
      log <- events.get
    } yield assertEquals(log.count(_ == "close:b"), 1)
  }

  test("shutdown cancels the subscription and an in-flight acquisition before draining collectors") {
    for {
      acquiring <- Deferred[IO, Unit]
      subscribed <- Ref.of[IO, Boolean](false)
      closed <- Ref.of[IO, Set[String]](Set.empty)
      logger <- FakeStructuredLogger[IO]
      changes = Stream.bracket(subscribed.set(true))(_ => subscribed.set(false)) >>
        Stream.emit(List(clusterConfig("a"), clusterConfig("b"))) ++ Stream.never[IO]
      build = (c: ClusterConfig) =>
        Resource
          .make(IO.pure(c.name))(name => closed.update(_ + name))
          .evalTap(name => if name == "b" then acquiring.complete(()).void *> IO.never else IO.unit)
      _ <- (for {
        live <- RemoteClusterProfiles.collectors[IO, String](List(clusterConfig("a")))(build)
        _ <- live.watch(changes, logger)
      } yield live).use(_ => acquiring.get)
      released <- closed.get
      listening <- subscribed.get
    } yield {
      assertEquals(released, Set("a", "b"))
      assertEquals(listening, false)
    }
  }

  test("duplicate ClusterIds in reconcile profiles acquire once and leak no resources") {
    for {
      opened <- Ref.of[IO, List[String]](Nil)
      closed <- Ref.of[IO, List[String]](Nil)
      build = (c: ClusterConfig) =>
        Resource.make(opened.update(_ :+ c.name).as(c.name))(name => closed.update(_ :+ name))
      _ <- RemoteClusterProfiles.collectors[IO, String](Nil)(build).use { live =>
        for {
          _ <- live.reconcile(
            List(clusterConfig("a").copy(name = "first"), clusterConfig("a").copy(name = "second"))
          )
          snapshot <- live.current
          _ = assertEquals(snapshot.values.map(_._2).toList, List("second"))
        } yield ()
      }
      wasOpened <- opened.get
      wasClosed <- closed.get
    } yield {
      assertEquals(wasOpened, List("second"))
      assertEquals(wasClosed, List("second"))
    }
  }

  test("a failing stale release still closes remaining stale collectors and creates healthy replacements") {
    val boom = new IllegalStateException("release failed")
    for {
      closed <- Ref.of[IO, Set[String]](Set.empty)
      build = (c: ClusterConfig) =>
        Resource.make(IO.pure(c.name)) { name =>
          closed.update(_ + name) *>
            IO.whenA(name == "a")(IO.raiseError(boom))
        }
      _ <- RemoteClusterProfiles
        .collectors[IO, String](List(clusterConfig("a"), clusterConfig("b")))(build)
        .use { live =>
          for {
            outcome <- live
              .reconcile(List(clusterConfig("a").copy(name = "a-next"), clusterConfig("c")))
              .attempt
            snapshot <- live.current
            released <- closed.get
          } yield {
            assert(outcome.left.exists(_ eq boom), clue = outcome)
            assertEquals(released, Set("a", "b"))
            assertEquals(snapshot.values.map(_._2).toSet, Set("a-next", "c"))
          }
        }
      finalReleased <- closed.get
    } yield assertEquals(finalReleased, Set("a", "b", "a-next", "c"))
  }

  test("cancelling reconcile right as acquisition completes never leaks the acquired resource") {
    for {
      acquired <- Ref.of[IO, Int](0)
      released <- Ref.of[IO, Int](0)
      _ <- (1 to 25).toList.traverse_ { idx =>
        for {
          justAcquired <- Deferred[IO, Unit]
          build = (_: ClusterConfig) =>
            Resource.make(acquired.update(_ + 1) *> justAcquired.complete(()).as(s"v-$idx"))(_ =>
              released.update(_ + 1)
            )
          _ <- RemoteClusterProfiles.collectors[IO, String](Nil)(build).use { live =>
            for {
              fiber <- live.reconcile(List(clusterConfig("a"))).start
              _ <- justAcquired.get
              _ <- fiber.cancel
            } yield ()
          }
        } yield ()
      }
      totalAcquired <- acquired.get
      totalReleased <- released.get
    } yield assertEquals(totalReleased, totalAcquired)
  }

  test("watch continues reconciling after reconcile error even when logger fails or throws synchronously") {
    val badProfile = sample("bad")
    val goodProfile = sample("good")
    val build = (p: SampleProfile) =>
      if p.id.value == "bad" then Resource.eval(IO.raiseError[String](new RuntimeException("boom-bad")))
      else Resource.pure[IO, String](s"res:${p.id.value}")

    val throwingLogger = new org.typelevel.log4cats.StructuredLogger[IO] {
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

    val loggers = List(
      "raising-logger" -> new FailingStructuredLogger[IO](new RuntimeException("logger failed")),
      "throwing-logger" -> throwingLogger
    )

    loggers.traverse_ { case (label, badLogger) =>
      for {
        queue <- Queue.synchronous[IO, List[SampleProfile]]
        currentAfterRecovery <- ClusterCollectors
          .resource[IO, SampleProfile, String](Nil, _.id)(build)
          .use { live =>
            live.watch(Stream.repeatEval(queue.take), badLogger).use { _ =>
              for {
                _ <- queue.offer(List(badProfile))
                _ <- queue.offer(List(goodProfile))
                _ <- queue.offer(List(goodProfile))
                current <- live.current
              } yield current
            }
          }
      } yield assertEquals(
        currentAfterRecovery,
        Map(goodProfile.id -> (goodProfile, "res:good")),
        label
      )
    }
  }
}
