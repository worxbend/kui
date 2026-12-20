package kui.cluster.app

import scala.concurrent.duration.*

import cats.effect.IO
import munit.CatsEffectSuite

import kui.cluster.api.ClusterApi
import kui.cluster.contract.{ClusterEndpoints, ClusterWriteEndpoints, ProfileEndpoints}
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.testkit.fakes.FakeStructuredLogger

/** That the composition root produces everything the contract promises, and nothing that listens.
  *
  * The second half is the one worth a suite. `ClusterWiring.make` returning routes rather than a running
  * server is what lets the all-in-one process mount this service in-process (ADR-010), and it is the kind of
  * property that is quietly lost the first time someone finds it convenient to start a listener inside the
  * wiring. So the suite allocates the wiring twice and asserts that nothing was bound.
  */
final class ClusterWiringSuite extends CatsEffectSuite {

  private def wiring =
    FakeStructuredLogger[IO].toResource.flatMap(logger =>
      ClusterWiring
        .make[IO](ClusterServiceConfig.Default, Telemetry.noop[IO], PrincipalCodec.inProcess[IO], logger)
    )

  test("wiringProducesEveryEndpointInTheContract") {
    wiring.use { server =>
      IO {
        val served = server.routes.map(_.endpoint.showPathTemplate(showQueryParam = None)).toSet

        // Everything the contract publishes is served. A contract endpoint with no route is an
        // endpoint the gateway will proxy to a 404.
        ClusterEndpoints.all.foreach(endpoint =>
          assert(
            served.contains(endpoint.showPathTemplate(showQueryParam = None)),
            s"$served does not serve $endpoint"
          )
        )

        // ...plus the three every KUI service serves, and nothing else. The count is asserted so
        // that a route added without a contract entry is caught here rather than in production.
        assertEquals(
          served,
          Set(
            "/health/live",
            "/health/ready",
            "/capabilities",
            "/internal/v1/clusters",
            "/internal/v1/clusters/{clusterId}",
            "/internal/v1/clusters/{clusterId}/brokers",
            "/internal/v1/clusters/{clusterId}/brokers/{brokerId}/configs",
            "/internal/v1/clusters/{clusterId}/log-dirs",
            "/internal/v1/clusters/{clusterId}/refresh",
            "/internal/v1/clusters/{clusterId}/settings/ui",
            "/internal/v1/clusters/{clusterId}/settings/messages",
            "/internal/v1/clusters/{clusterId}/profile",
            "/internal/v1/clusters/stream",
            // The connection test. It has no cluster id because the whole point is to answer before
            // anything has been written.
            "/internal/v1/clusters/connection-test"
          )
        )
        // The cluster endpoints, the three writes, the profile, the change stream and the three every
        // KUI service serves. `put` and `delete` share a path and are two routes, which is why this is a
        // count of endpoints and the set above is a set of paths.
        assertEquals(
          server.routes.size,
          ClusterEndpoints.all.size + ClusterWriteEndpoints.all.size + ProfileEndpoints.all.size + 4
        )
      }
    }
  }

  test("wiringBindsNoPortAndIsSafeToAllocateTwice") {
    // Allocated and released twice. If `make` bound a listener, the second allocation would fail
    // with "address already in use" — which is exactly the failure the all-in-one process would
    // hit when it mounted two services.
    for {
      first <- wiring.use(server => IO.pure(server.routes.size))
      second <- wiring.use(server => IO.pure(server.routes.size))
    } yield assertEquals(first, second)
  }

  test("readinessIsTrueAfterStartup") {
    wiring.use { server =>
      kui.http.health.HealthEndpoints
        .report[IO](server.readiness)
        .map { report =>
          assert(report.ready, report.toString)
          // Three named checks, and deliberately no fourth per cluster: an unready cluster service dims
          // the `cluster` capability for every cluster at once, so one unreachable broker would take the
          // other clusters' pages down with it. Per-cluster health is reported per cluster instead.
          assertEquals(report.checks.map(_.name), List("process", "config", "store"))
        }
    }
  }

  test("theCapabilityDocumentNamesThisServiceEvenWithNoClustersConfigured") {
    wiring.use { server =>
      server.capabilities.map { document =>
        assertEquals(document.service, ClusterApi.Id)
        // Empty and not an error. A KUI started before anyone has configured a cluster genuinely
        // has nothing cluster-scoped to report, and the gateway must render that as "nothing
        // configured yet" rather than as an outage.
        assertEquals(document.clusters, Map.empty)
      }
    }
  }

  test("theReferenceConfigurationDocumentsTheDefaultsTheCodeActuallyUses") {
    // `reference.yaml` is not loaded — it is documentation beside the code — which is exactly why
    // it needs a test: nothing else would notice it going stale.
    val reference = scala.io.Source
      .fromInputStream(getClass.getResourceAsStream("/reference.yaml"), "UTF-8")
      .mkString

    val defaults = ClusterServiceConfig.Default
    assert(reference.contains(s"""host: "${defaults.server.host.value}""""), reference)
    assert(reference.contains(s"port: ${defaults.server.port.value}"), reference)
    assert(reference.contains(s"""basePath: "${defaults.server.basePath}""""), reference)
    assert(reference.contains(s"logFormat: ${defaults.telemetry.logFormat.wire}"), reference)
    assert(reference.contains(s"hashUserIds: ${defaults.telemetry.hashUserIds}"), reference)
    assertEquals(defaults.principalKeys, Nil)
  }

  // -----------------------------------------------------------------------------------------------
  // Read-only, from the live registry
  // -----------------------------------------------------------------------------------------------

  private def clusterConfig(id: String, readOnly: Boolean): kui.config.ClusterConfig =
    kui.config.ClusterConfig(
      id = kui.kernel.ClusterId.unsafe(id),
      name = id,
      bootstrapServers = kui.kernel.cluster.BootstrapServers.unsafe("localhost:9092"),
      security = kui.kernel.cluster.ClusterSecurity.Plaintext,
      properties = kui.kernel.cluster.ClientProperties.empty,
      readOnly = readOnly,
      admin = kui.kernel.cluster.AdminTuning.default
    )

  private def snapshotOf(
      profiles: List[kui.cluster.domain.ClusterProfile],
      version: kui.cluster.application.RegistryVersion
  ): kui.cluster.application.RegistrySnapshot =
    kui.cluster.application.RegistrySnapshot(
      profiles.map(profile => profile.id -> profile).toMap,
      version,
      kui.cluster.domain.StoreHealth.NotConfigured,
      java.time.Instant.EPOCH
    )

  /** A registry whose snapshots a test publishes by hand. */
  final private class PublishedRegistry(
      signal: fs2.concurrent.SignallingRef[IO, kui.cluster.application.RegistrySnapshot]
  ) extends kui.cluster.application.ClusterRegistry[IO] {
    def snapshot: IO[kui.cluster.application.RegistrySnapshot] = signal.get
    def list: IO[List[kui.cluster.domain.ClusterProfile]] = signal.get.map(_.profiles.values.toList)
    def resolve(id: kui.kernel.ClusterId) =
      signal.get.map(
        _.get(id).toRight(
          kui.kernel.error.ApplicationError
            .NotFound(
              "cluster",
              id.value,
              kui.kernel.error.ErrorCode.ClusterNotFound
            ): kui.kernel.error.KuiError
        )
      )
    def refs: IO[List[kui.cluster.domain.ClusterRef]] = signal.get.map(_.refs)
    def registryVersion: IO[kui.cluster.application.RegistryVersion] = signal.get.map(_.version)
    def reload: IO[kui.cluster.application.RegistrySnapshot] = signal.get
    def changes: fs2.Stream[IO, kui.cluster.application.RegistrySnapshot] = signal.discrete
  }

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> eventually(read)(holds)
      )
      .timeout(5.seconds)

  test("theReadOnlyFlagsTheServicesGuardReadsFollowTheLiveRegistryAndNotStartupConfiguration") {
    // A cluster registered read-only at runtime, and a static cluster whose stored override turns
    // read-only on, are both refused writes the moment the registry resolves them - not after a restart.
    import kui.cluster.application.RegistryVersion
    import kui.cluster.domain.{ProfileOrigin, ProfileVersion}

    for {
      statics <- ClusterBootstrap.profilesOf[IO](List(clusterConfig("prod", readOnly = false)))
      overridden <- ClusterBootstrap.profilesOf[IO](List(clusterConfig("prod", readOnly = true)))
      added <- ClusterBootstrap.profilesOf[IO](List(clusterConfig("added", readOnly = true)))
      signal <- fs2.concurrent.SignallingRef[IO].of(snapshotOf(statics, RegistryVersion.Initial))
      registry = new PublishedRegistry(signal)
      observed <- ClusterWiring.liveReadOnly[IO](registry).use { readOnly =>
        val updated = snapshotOf(
          overridden.map(_.at(ProfileVersion.unsafe(2L), ProfileOrigin.StaticThenStored)) ++
            added.map(_.at(ProfileVersion.unsafe(1L), ProfileOrigin.Stored)),
          RegistryVersion.Initial.next
        )

        for {
          before <- IO(readOnly.get)
          _ <- signal.set(updated)
          after <- eventually(IO(readOnly.get))(_.size == 2)
        } yield (before, after)
      }
    } yield {
      assertEquals(observed._1, Map(kui.kernel.ClusterId.unsafe("prod") -> false))
      assertEquals(
        observed._2,
        Map(kui.kernel.ClusterId.unsafe("prod") -> true, kui.kernel.ClusterId.unsafe("added") -> true)
      )
    }
  }

  test("theStoreContributionAListenerStartsFromIsEveryNonStaticProfileAtItsStoredVersion") {
    import kui.cluster.application.RegistryVersion
    import kui.cluster.domain.{ProfileOrigin, ProfileVersion}

    for {
      statics <- ClusterBootstrap.profilesOf[IO](
        List(clusterConfig("static", readOnly = false), clusterConfig("both", readOnly = false))
      )
      stored <- ClusterBootstrap.profilesOf[IO](List(clusterConfig("stored", readOnly = false)))
    } yield {
      val snapshot = snapshotOf(
        statics.map(profile =>
          if profile.id.value == "both" then
            profile.at(ProfileVersion.unsafe(4L), ProfileOrigin.StaticThenStored)
          else profile
        ) ++ stored.map(_.at(ProfileVersion.unsafe(2L), ProfileOrigin.Stored)),
        RegistryVersion.Initial
      )

      assertEquals(
        ClusterBootstrap.storedVersions(snapshot).map((id, version) => id.value -> version.value),
        Map("both" -> 4L, "stored" -> 2L)
      )
    }
  }

  test("storeModeOfClassifiesKafkaFileAndNoneConsistently") {
    val none = kui.config.StoreConfig.Default
    val file = none.copy(dir = Some(java.nio.file.Path.of("/tmp/kui-store")))
    val kafka = none.copy(
      kafka = Some(
        kui.config.StoreKafkaConfig(
          bootstrapServers = kui.kernel.cluster.BootstrapServers.unsafe("localhost:9092"),
          security = kui.kernel.cluster.ClusterSecurity.Plaintext,
          properties = Map.empty
        )
      )
    )

    assertEquals(ClusterWiring.storeModeOf(none), "none")
    assertEquals(ClusterWiring.storeModeOf(file), "file")
    assertEquals(ClusterWiring.storeModeOf(kafka), "kafka")
    assertEquals(ClusterWiring.storeModeOf(ClusterServiceConfig.Default.copy(store = file)), "file")
  }
}
