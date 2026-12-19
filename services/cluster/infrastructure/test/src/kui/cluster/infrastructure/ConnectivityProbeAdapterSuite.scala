package kui.cluster.infrastructure

import java.net.InetAddress

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.cluster.domain.Connectivity
import kui.config.UrlPolicy
import kui.kernel.error.{ApplicationError, InfrastructureError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The cheapest question KUI asks a cluster, and the three answers it is allowed to give.
  *
  * Two of these cases are about what the probe must *not* do: take longer than its own bound, and put a
  * broker's words on a screen.
  */
final class ConnectivityProbeAdapterSuite extends KuiIOSuite {

  private val profile = TestProfiles.profile()

  private def probeWith(stub: IO[StubKafkaClusterAdmin]): IO[Connectivity] =
    for {
      admin <- stub
      logger <- FakeStructuredLogger[IO]
      verdict <- new ConnectivityProbeAdapter[IO](cats.effect.Resource.pure(admin), logger).probe(profile)
    } yield verdict

  test("aHealthyClusterIsReachable") {
    probeWith(StubKafkaClusterAdmin()).assertEquals(Connectivity.Reachable)
  }

  test("rejectedCredentialsAreAuthenticationFailedAndNotUnreachable") {
    // The distinction is the whole value of the probe. "Unavailable" alone sends an operator to the logs;
    // "the cluster rejected KUI's credentials" sends them to the configuration.
    probeWith(StubKafkaClusterAdmin(describeCluster = Left(InfrastructureError.AuthFailed("kafka:local"))))
      .assertEquals(Connectivity.AuthenticationFailed(ConnectivityProbeAdapter.CredentialsRejected))
  }

  test("aRefusedRequestIsNotReportedAsAnUnreachableCluster") {
    // The cluster answered. Reporting it as unreachable would send an operator to the network when the
    // answer is an ACL, and would grey out a row that is in fact working.
    probeWith(StubKafkaClusterAdmin(describeCluster = Left(ApplicationError.Forbidden("no DESCRIBE"))))
      .assertEquals(Connectivity.AuthenticationFailed(ConnectivityProbeAdapter.NotAuthorized))
  }

  test("anUnreachableClusterIsUnreachable") {
    probeWith(
      StubKafkaClusterAdmin(describeCluster =
        Left(InfrastructureError.Unreachable("kafka:local", "TimeoutException"))
      )
    ).assertEquals(Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))
  }

  test("theProbeGivesUpOnItsOwnBoundAndNotTheAdminClients") {
    // The admin client's `default.api.timeout.ms` is a minute. A probe that inherited it would make the
    // dashboard exactly as slow as the dead cluster, which is the failure the milestone's exit criterion
    // forbids. Asserted with simulated time, so a regression that lets the bound grow fails the test rather
    // than merely slowing it.
    val bound = ConnectivityProbeAdapter.timeoutFor(profile)

    TestControl
      .executeEmbed(
        probeWith(StubKafkaClusterAdmin(describeClusterDelay = 10.minutes)).timed
      )
      .map { (elapsed, verdict) =>
        assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.timedOutDetail(bound)))
        assertEquals(elapsed, bound)
      }
  }

  test("theBoundIsFiveSecondsOrTheClustersOwnRequestTimeoutWhicheverIsSmaller") {
    assertEquals(ConnectivityProbeAdapter.timeoutFor(profile), 5.seconds)
    assertEquals(ConnectivityProbeAdapter.DefaultProbeTimeout, 5.seconds)
  }

  test("noVerdictEverCarriesAHostAPasswordOrAnExceptionMessage") {
    // `detail` is display text drawn from a fixed set of sentences with at most one substitution — the
    // bound, which is KUI's own number. Nothing derived from a Kafka exception reaches it: a Kafka message
    // routinely carries the bootstrap string and, on some SASL paths, the principal.
    val leaky = Left(InfrastructureError.Unreachable("kafka:local", "broker-secret.internal:9092 refused"))

    probeWith(StubKafkaClusterAdmin(describeCluster = leaky)).map {
      case Connectivity.Reachable => fail("expected a failure verdict")
      case Connectivity.AuthenticationFailed(detail) => assertNoLeak(detail)
      case Connectivity.Unreachable(detail) => assertNoLeak(detail)
    }
  }

  private def assertNoLeak(detail: String): Unit = {
    assert(!detail.contains("broker-secret"), s"the verdict leaked a host: $detail")
    assert(!detail.contains("9092"), s"the verdict leaked a port: $detail")
    assert(!detail.contains("local"), s"the verdict leaked the cluster's connection details: $detail")
  }

  test("aRaisedExceptionIsAVerdictAndNotACrash") {
    // A dashboard row must never be able to take the page down. An exception here is a defect in
    // `libs/kafka`, and it still has to come back as an answer rather than as a failed effect.
    val exploding = new kui.kafka.admin.ClusterAdmin[IO] {
      def describeCluster(c: kui.kernel.cluster.ClusterConnection) =
        IO.raiseError(new IllegalStateException("bootstrap=broker-secret.internal:9092"))
      def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
      def describeQuorum(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(None))
      def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) =
        IO.pure(Right(Nil))
      def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[kui.kernel.BrokerId]) =
        IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
      def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
    }

    for {
      logger <- FakeStructuredLogger[IO]
      verdict <- new ConnectivityProbeAdapter[IO](cats.effect.Resource.pure(exploding), logger).probe(profile)
    } yield {
      assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))
      assertNoLeak(ConnectivityProbeAdapter.CouldNotConnect)
    }
  }

  List(
    "IPv4 loopback" -> "127.0.0.1:9092",
    "IPv6 loopback" -> "[::1]:9092",
    "AWS metadata IP" -> "169.254.169.254:9092",
    "localhost name" -> "localhost:9092",
    "RFC1918 private IP" -> "10.0.0.5:9092"
  ).foreach { case (label, bootstrap) =>
    test(s"strictUrlPolicyRejectsDirectDisallowedAddressWithoutAcquiringAdmin-$label") {
      for {
        logger <- FakeStructuredLogger[IO]
        acquisitions <- Ref.of[IO, Int](0)
        stub <- StubKafkaClusterAdmin()
        admin = Resource.eval(acquisitions.update(_ + 1).as(stub))
        verdict <- ConnectivityProbeAdapter
          .resource[IO](admin, logger, maxConcurrentProbes = 2, urlPolicy = UrlPolicy.Strict)
          .use(_.probe(TestProfiles.profile(bootstrap = bootstrap)))
        count <- acquisitions.get
      } yield {
        assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect))
        assertEquals(count, 0, s"admin resource must never be acquired for refused $bootstrap")
      }
    }
  }

  test("strictUrlPolicyRejectsDnsResolutionToLoopbackOrMetadataWithoutAcquiringAdmin") {
    val cases = List(
      "loopback DNS" -> Array(InetAddress.getByAddress(Array(127.toByte, 0, 0, 1))),
      "metadata DNS" -> Array(InetAddress.getByAddress(Array(169.toByte, 254.toByte, 169.toByte, 254.toByte)))
    )

    cases.traverse_ { case (label, resolved) =>
      for {
        logger <- FakeStructuredLogger[IO]
        acquisitions <- Ref.of[IO, Int](0)
        stub <- StubKafkaClusterAdmin()
        admin = Resource.eval(acquisitions.update(_ + 1).as(stub))
        verdict <- ConnectivityProbeAdapter
          .resourceWithResolver[IO](
            admin,
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = _ => resolved
          )
          .use(_.probe(TestProfiles.profile(bootstrap = "kafka.example.com:9092")))
        count <- acquisitions.get
      } yield {
        assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect), label)
        assertEquals(count, 0, s"admin must not be acquired when $label resolves to disallowed address")
      }
    }
  }

  test("strictUrlPolicyAllowsPubliclyRoutableResolvedAddress") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))
    for {
      logger <- FakeStructuredLogger[IO]
      stub <- StubKafkaClusterAdmin()
      verdict <- ConnectivityProbeAdapter
        .resourceWithResolver[IO](
          Resource.pure(stub),
          logger,
          maxConcurrentProbes = 2,
          urlPolicy = UrlPolicy.Strict,
          resolve = _ => publicIp
        )
        .use(_.probe(TestProfiles.profile(bootstrap = "kafka.example.com:9092")))
    } yield assertEquals(verdict, Connectivity.Reachable)
  }

  test("concurrencyBulkheadCapsSimultaneousProbesAndBoundsWaitingProbes") {
    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        active <- Ref.of[IO, Int](0)
        maxSeen <- Ref.of[IO, Int](0)
        gate <- Deferred[IO, Unit]
        enteredTwo <- Deferred[IO, Unit]
        blockingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
          def describeCluster(c: kui.kernel.cluster.ClusterConnection) =
            Resource
              .make(
                active.updateAndGet(_ + 1).flatTap { current =>
                  maxSeen.update(prev => math.max(prev, current)) *>
                    IO.whenA(current == 2)(enteredTwo.complete(()).void)
                }
              )(_ => active.update(_ - 1))
              .use(_ => gate.get.as(Right(KafkaFixtures.description)))
          def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
          def describeQuorum(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(None))
          def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) =
            IO.pure(Right(Nil))
          def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[kui.kernel.BrokerId]) =
            IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
          def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
        }
        outcome <- ConnectivityProbeAdapter
          .resource[IO](
            Resource.pure(blockingAdmin),
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Dev
          )
          .use { adapter =>
            for {
              f1 <- adapter.probe(profile).start
              f2 <- adapter.probe(profile).start
              _ <- enteredTwo.get
              f3 <- adapter.probe(profile).start
              f4 <- adapter.probe(profile).start
              // Advance 1 second: f3 and f4 must still be queued behind the 2-permit bulkhead.
              _ <- IO.sleep(1.second)
              peakWhileBlocked <- maxSeen.get
              _ <- gate.complete(())
              results <- List(f1, f2, f3, f4).traverse(_.joinWithNever)
              peakOverall <- maxSeen.get
            } yield (peakWhileBlocked, peakOverall, results)
          }
      } yield {
        val (peakWhileBlocked, peakOverall, results) = outcome
        assertEquals(peakWhileBlocked, 2)
        assertEquals(peakOverall, 2)
        assertEquals(results, List.fill(4)(Connectivity.Reachable))
      }
    }
  }
}
