package kui.cluster.app

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import munit.CatsEffectSuite
import org.apache.kafka.clients.admin.Admin

import kui.cluster.application.{ClusterRegistry, RegistrySnapshot}
import kui.cluster.domain.{ClusterConfigStore, ClusterProfile, ProfileOrigin, ProfileVersion, StoreHealth}
import kui.cluster.infrastructure.ClusterAdminClients
import kui.config.{ClusterConfig, StoreConfig, UrlPolicy}
import kui.http.health.HealthEndpoints
import kui.kafka.AdminClientPool
import kui.kernel.ClusterId
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.observability.Telemetry
import kui.testkit.fakes.FakeStructuredLogger

/** That the service starts in the order ADR-042 fixes, and starts at all when there is nothing to start
  * against.
  *
  * The store-less path is the one a first run takes and the one the all-in-one deployment uses, so it is
  * asserted here in process. The Kafka-backed path - topic bootstrap, replay, the bounded replay failure - is
  * asserted against a real broker by the store's own integration suite, which owns those behaviours;
  * duplicating them here would be a second container per build for a second copy of the same assertions.
  */
final class ClusterBootstrapSuite extends CatsEffectSuite {

  private def cluster(id: String, bootstrap: String): ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe(id),
      name = id,
      bootstrapServers = BootstrapServers.unsafe(bootstrap),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )

  private def bootstrappedWith(
      clusters: List[ClusterConfig],
      logger: FakeStructuredLogger[IO],
      store: StoreConfig = StoreConfig.Default
  ) = {
    given org.typelevel.log4cats.LoggerFactory[IO] = kui.http.ProcessLoggerFactory.of(logger)

    ClusterBootstrap.resource[IO](clusters, store, Telemetry.noop[IO], logger)
  }

  private def bootstrapped(clusters: List[ClusterConfig], store: StoreConfig = StoreConfig.Default) =
    FakeStructuredLogger[IO].toResource.flatMap(logger => bootstrappedWith(clusters, logger, store))

  test("withNoStoreConfiguredTheFileAdapterIsNotNeededAndTheServiceStarts") {
    // A KUI with clusters in its configuration file and no metadata store is a supported deployment, not a
    // half-configured one: it is what a first run looks like, and it must start.
    bootstrapped(List(cluster("local", "localhost:9092"))).use { started =>
      for {
        snapshot <- started.registry.snapshot
        report <- HealthEndpoints.report[IO](ClusterBootstrap.readiness[IO](started))
        appearance <- started.uiSettings.get(kui.security.Principal.Anonymous, ClusterId.unsafe("local"))
        browser <- started.uiSettings.getMessageBrowser(
          kui.security.Principal.Anonymous,
          ClusterId.unsafe("local")
        )
      } yield {
        assertEquals(snapshot.size, 1)
        assertEquals(started.storeMode, "none")
        assertEquals(report.ready, true)
        assertEquals(report.checks.map(_.name), List("process", "config", "store"))
        assertEquals(appearance, Right(kui.cluster.application.UiAppearance.Default))
        assertEquals(browser, Right(kui.cluster.application.MessageBrowserSettings.Default))
      }
    }
  }

  test("theStoreCheckReportsWhatKindOfStoreThereIsRatherThanFailing") {
    // Readiness is what the gateway polls, so it must not fail for a fault that costs this service nothing.
    // A deployment with no store can still serve every cluster in its configuration file.
    bootstrapped(Nil).use { started =>
      HealthEndpoints.report[IO](ClusterBootstrap.readiness[IO](started)).map { report =>
        val store = report.checks.find(_.name == "store").getOrElse(fail("no store check"))

        assertEquals(store.healthy, true)
        assert(store.detail.exists(_.contains("no metadata store")), store.detail.toString)
      }
    }
  }

  test("noPerClusterReadinessCheckIsAdded") {
    // Decision, not an omission: an unready cluster service dims the `cluster` capability for *every*
    // cluster at once, so one unreachable broker would take the others' pages down with it. Per-cluster
    // health is reported per cluster, in /capabilities and in each row's section.
    val three = List(
      cluster("one", "localhost:9092"),
      cluster("two", "localhost:9093"),
      cluster("three", "localhost:9094")
    )

    bootstrapped(three).use { started =>
      HealthEndpoints.report[IO](ClusterBootstrap.readiness[IO](started)).map { report =>
        assertEquals(report.checks.map(_.name), List("process", "config", "store"))
        assertEquals(report.ready, true)
      }
    }
  }

  test("anUnreachableManagedClusterDoesNotPreventStartup") {
    // Port 1 is not listening. Refusing to start would let one mistyped address take down access to nine
    // healthy clusters; the row renders unavailable instead, which is the milestone's whole promise.
    val clusters = List(cluster("healthy", "localhost:9092"), cluster("dead", "localhost:1"))

    bootstrapped(clusters).use { started =>
      for {
        snapshot <- started.registry.snapshot
        views <- started.topology.viewAll
      } yield {
        assertEquals(snapshot.size, 2)
        // Neither has a topology yet: the refresh loop has been asked, not awaited. Startup does not wait
        // on a broker, which is what keeps a dead cluster out of the startup path.
        assertEquals(views.count(_.isRenderable), 0)
      }
    }
  }

  test("configurationThatCannotBecomeAProfileStopsTheProcess, with every failure named") {
    // The one failure in the chain that is about what the operator *wrote*. ADR-013's rule applies: an
    // operator who made two mistakes is told about both, in one message, rather than one restart at a time.
    val secretCanary = "super-secret-jaas-canary-value"
    val broken = List(
      cluster("one", "localhost:9092").copy(
        name = "",
        properties = ClientProperties.fromRaw(Map("sasl.jaas.config" -> secretCanary)),
        admin = AdminTuning.default.copy(topicChunkSize = 0)
      ),
      cluster("two", "localhost:9093").copy(name = " ")
    )

    ClusterBootstrap.profilesOf[IO](broken).attempt.map {
      case Left(failure) =>
        val msg = failure.getMessage
        assert(msg.contains("one"), msg)
        assert(msg.contains("two"), msg)
        assert(msg.contains("displayName"), msg)
        assert(msg.contains("properties"), msg)
        assert(msg.contains("sasl.jaas.config"), msg)
        assert(msg.contains("topicChunkSize"), msg)
        assert(!msg.contains(secretCanary), s"secret value must not appear in startup failure: $msg")
      case Right(profiles) => fail(s"a blank display name must not produce a profile: $profiles")
    }
  }

  test("everyValidClusterBecomesAProfileAtTheStaticVersion") {
    // Version zero is the precedence rule expressed as a number: a store record starts at one, so it always
    // wins the overlay against the configuration file it was copied from.
    ClusterBootstrap.profilesOf[IO](List(cluster("local", "localhost:9092"))).map { profiles =>
      assertEquals(profiles.map(_.id.value), List("local"))
      assertEquals(profiles.map(_.version.value), List(0L))
      assertEquals(profiles.map(_.origin), List(kui.cluster.domain.ProfileOrigin.Static))
    }
  }

  test("releasingTheResourceStopsEveryFiberAndClosesEveryClient") {
    // Observe the live `Bootstrapped` handle across `allocated` -> `release`: `registry.changes` must stay
    // open while acquired and terminate cleanly on release, snapshot cells must be torn down so no further
    // refresh work can run, and no trailing logs may appear from leaked fibers.
    for {
      logger <- FakeStructuredLogger[IO]
      allocated <- bootstrappedWith(List(cluster("local", "localhost:9092")), logger).allocated
      started = allocated._1
      release = allocated._2
      firstSeen <- Deferred[IO, RegistrySnapshot]
      streamEnded <- Deferred[IO, Unit]
      watcher <- started.registry.changes
        .evalTap(snapshot => firstSeen.complete(snapshot).void)
        .compile
        .drain
        .guarantee(streamEnded.complete(()).void)
        .start
      initial <- firstSeen.get.timeout(5.seconds)
      endedBeforeRelease <- streamEnded.tryGet
      _ <- release
      _ <- watcher.joinWithNever.timeout(5.seconds)
      endedAfterRelease <- streamEnded.tryGet
      postReleaseChanges <- started.registry.changes.compile.toList.timeout(5.seconds)
      postReleaseRefresh <- started.topology.forceRefresh(ClusterId.unsafe("local"))
      _ <- logger.reset
      _ <- IO.cede.replicateA_(20)
      logsAfterRelease <- logger.entries
    } yield {
      assertEquals(initial.size, 1)
      assertEquals(endedBeforeRelease, None, "registry.changes must stay open while acquired")
      assertEquals(endedAfterRelease, Some(()), "registry.changes must terminate on release")
      assertEquals(postReleaseChanges, Nil)
      assertEquals(postReleaseRefresh.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(logsAfterRelease, Nil, s"no background work may log after release: $logsAfterRelease")
    }
  }

  test("cancellingTheAllocationLeavesNothingRunning") {
    // The cancellation path, not the failure path: a start that is interrupted - a SIGTERM during a slow
    // replay - must release whatever it had acquired rather than leave a consumer or a fiber behind.
    for {
      acquired <- Deferred[IO, ClusterBootstrap.Bootstrapped[IO]]
      released <- Ref.of[IO, Boolean](false)
      resource = bootstrapped(List(cluster("local", "localhost:9092")))
        .onFinalize(released.set(true))
      fiber <- resource.use(started => acquired.complete(started) *> IO.never).start
      started <- acquired.get.timeout(5.seconds)
      _ <- fiber.cancel
      done <- released.get
      afterCancelChanges <- started.registry.changes.compile.toList.timeout(5.seconds)
      afterCancelRefresh <- started.topology.forceRefresh(ClusterId.unsafe("local"))
    } yield {
      assertEquals(done, true)
      assertEquals(afterCancelChanges, Nil)
      assertEquals(afterCancelRefresh.left.map(_.code), Left(ErrorCode.InvalidState))
    }
  }

  test("bootstrappedProbeEnforcesStrictUrlPolicyByDefault") {
    val metadataProfile = kui.cluster.domain.ClusterProfile
      .from(
        id = ClusterId.unsafe("ssrf-probe"),
        displayName = "SSRF Probe",
        bootstrap = BootstrapServers.unsafe("169.254.169.254:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = kui.cluster.domain.ProfileVersion.Static,
        origin = kui.cluster.domain.ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

    bootstrapped(Nil).use { started =>
      started.probe.probe(metadataProfile).map { verdict =>
        assertEquals(
          verdict,
          Right(
            kui.cluster.domain.Connectivity.Unreachable(
              kui.cluster.infrastructure.ConnectivityProbeAdapter.CouldNotConnect
            )
          )
        )
      }
    }
  }

  test("bootstrappedWriteEnforcesStrictUrlPolicyByDefaultWhileStaticYamlStartupStaysUnaffected") {
    def candidate(id: String, bootstrap: String): ClusterProfile =
      ClusterProfile
        .from(
          id = ClusterId.unsafe(id),
          displayName = id,
          bootstrap = BootstrapServers.unsafe(bootstrap),
          security = ClusterSecurity.Plaintext,
          properties = ClientProperties.empty,
          admin = AdminTuning.default,
          readOnly = false,
          colour = None,
          version = ProfileVersion.Static,
          origin = ProfileOrigin.Stored
        )
        .fold(error => fail(error.message), identity)

    // Static YAML `kui.clusters[]` pointing at localhost still starts normally under default Strict policy.
    bootstrapped(List(cluster("local-static", "localhost:9092"))).use { started =>
      for {
        snapshot <- started.registry.snapshot
        metadataWrite <- started.write.put(
          candidate("ssrf-meta", "169.254.169.254:9092"),
          ProfileVersion.Static
        )
        loopbackWrite <- started.write.put(
          candidate("ssrf-loop", "127.0.0.1:6379"),
          ProfileVersion.Static
        )
        privateWrite <- started.write.put(
          candidate("ssrf-priv", "10.0.0.5:9092"),
          ProfileVersion.Static
        )
      } yield {
        assertEquals(snapshot.size, 1)
        List(metadataWrite, loopbackWrite, privateWrite).foreach {
          case Left(invalid: kui.kernel.error.ApplicationError.Invalid) =>
            assertEquals(invalid.code, ErrorCode.Validation)
            assertEquals(invalid.details.flatMap(_.field), List("bootstrapServers"))
          case other =>
            fail(s"expected Validation refusal before reaching store, got $other")
        }
      }
    }
  }

  test("bootstrappedWriteWithDevUrlPolicyAdmitsPrivateTargetsToTheStore") {
    val privateCandidate = ClusterProfile
      .from(
        id = ClusterId.unsafe("dev-local"),
        displayName = "Dev Local",
        bootstrap = BootstrapServers.unsafe("127.0.0.1:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.Static,
        origin = ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

    FakeStructuredLogger[IO].toResource
      .flatMap { logger =>
        given org.typelevel.log4cats.LoggerFactory[IO] = kui.http.ProcessLoggerFactory.of(logger)
        ClusterBootstrap.resource[IO](Nil, StoreConfig.Default, Telemetry.noop[IO], logger, UrlPolicy.Dev)
      }
      .use { started =>
        // With no store configured, passing UrlPolicy.Dev reaches the store and gets StoreNotConfigured
        // rather than Validation (400).
        started.write.put(privateCandidate, ProfileVersion.Static).map { result =>
          assertEquals(result.left.map(_.code), Left(ErrorCode.StoreNotConfigured))
        }
      }
  }

  private def storedProfile(id: String): ClusterProfile =
    ClusterProfile
      .from(
        id = ClusterId.unsafe(id),
        displayName = id,
        bootstrap = BootstrapServers.unsafe(s"$id:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(1L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => fail(error.message), identity)

  private def stubStore(state: Ref[IO, List[ClusterProfile]]): ClusterConfigStore[IO] =
    new ClusterConfigStore[IO] {
      def list: IO[Either[KuiError, List[ClusterProfile]]] = state.get.map(Right(_))
      def get(id: ClusterId): IO[Either[KuiError, Option[ClusterProfile]]] =
        state.get.map(all => Right(all.find(_.id == id)))
      def put(
          profile: ClusterProfile,
          expected: ProfileVersion
      ): IO[Either[KuiError, ClusterProfile]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def delete(id: ClusterId, expectedVersion: ProfileVersion): IO[Either[KuiError, Unit]] =
        IO.raiseError(new UnsupportedOperationException("unused"))
      def onChange(handler: List[ClusterProfile] => IO[Unit]): IO[IO[Unit]] =
        IO.pure(IO.unit)
      def health: IO[StoreHealth] = IO.pure(StoreHealth.Online)
    }

  private def eventually[A](read: IO[A])(pred: A => Boolean): IO[A] = {
    def loop(attempts: Int): IO[A] =
      read.flatMap { value =>
        if pred(value) || attempts <= 0 then IO.pure(value)
        else IO.sleep(10.millis) >> loop(attempts - 1)
      }
    loop(100)
  }

  test("watchRemovedClustersEvictsDeletedClustersFromClientsAndPool") {
    val prod = storedProfile("prod")
    val staging = storedProfile("staging")

    TestControl.executeEmbed(for {
      logger <- FakeStructuredLogger[IO]
      stored <- Ref.of[IO, List[ClusterProfile]](List(prod, staging))
      evicted <- Ref.of[IO, List[String]](Nil)
      pool = new AdminClientPool[IO] {
        def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def invalidate(id: ClusterId): IO[Unit] = IO.unit
        def evict(id: ClusterId): IO[Unit] = evicted.update(_ :+ id.value)
      }
      _ <- ClusterRegistry.make[IO](Nil, stubStore(stored), ClusterBootstrap.clock[IO], logger).use {
        registry =>
          ClusterAdminClients
            .resource[IO](pool, logger, resolve = Some(id => registry.resolve(id).map(_.toOption)))
            .use { clients =>
              ClusterBootstrap.watchRemovedClusters[IO](registry, clients, logger).use { _ =>
                for {
                  _ <- clients.connectionFor(prod)
                  _ <- clients.connectionFor(staging)
                  openBefore <- clients.openClients
                  _ <- stored.set(List(staging))
                  _ <- registry.reload
                  openAfterFirst <- eventually(clients.openClients)(_ == 1)
                  evictedAfterFirst <- evicted.get
                  _ <- stored.set(Nil)
                  _ <- registry.reload
                  openAfterSecond <- eventually(clients.openClients)(_ == 0)
                  evictedAfterSecond <- evicted.get
                } yield {
                  assertEquals(openBefore, 2)
                  assertEquals(openAfterFirst, 1)
                  assertEquals(evictedAfterFirst, List("prod"))
                  assertEquals(openAfterSecond, 0)
                  assertEquals(evictedAfterSecond, List("prod", "staging"))
                }
              }
            }
      }
    } yield ())
  }

  test("watchRemovedClustersIsolatesEvictionFailureAndContinuesEvictingRemainingClusters") {
    val alpha = storedProfile("alpha")
    val beta = storedProfile("beta")
    val gamma = storedProfile("gamma")

    TestControl.executeEmbed(for {
      logger <- FakeStructuredLogger[IO]
      stored <- Ref.of[IO, List[ClusterProfile]](List(alpha, beta, gamma))
      evicted <- Ref.of[IO, List[String]](Nil)
      pool = new AdminClientPool[IO] {
        def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def invalidate(id: ClusterId): IO[Unit] = IO.unit
        def evict(id: ClusterId): IO[Unit] =
          if id.value == "alpha" then IO.raiseError(new RuntimeException("pool evict boom"))
          else evicted.update(_ :+ id.value)
      }
      _ <- ClusterRegistry.make[IO](Nil, stubStore(stored), ClusterBootstrap.clock[IO], logger).use {
        registry =>
          ClusterAdminClients
            .resource[IO](pool, logger, resolve = Some(id => registry.resolve(id).map(_.toOption)))
            .use { clients =>
              ClusterBootstrap.watchRemovedClusters[IO](registry, clients, logger).use { _ =>
                for {
                  _ <- clients.connectionFor(alpha)
                  _ <- clients.connectionFor(beta)
                  _ <- clients.connectionFor(gamma)
                  _ <- stored.set(List(gamma))
                  _ <- registry.reload
                  _ <- eventually(evicted.get)(_.contains("beta"))
                  _ <- stored.set(Nil)
                  _ <- registry.reload
                  evictedAll <- eventually(evicted.get)(_.contains("gamma"))
                  openAfter <- clients.openClients
                  logs <- logger.entries
                } yield {
                  assertEquals(evictedAll, List("beta", "gamma"))
                  assertEquals(openAfter, 0)
                  assert(
                    logs.exists(e => e.level == "warn" && e.context.get("cluster.id").contains("alpha")),
                    logs.toString
                  )
                }
              }
            }
      }
    } yield ())
  }
}
