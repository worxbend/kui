package kui.cluster.infrastructure

import java.net.{InetAddress, UnknownHostException}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.{ClusterProfile, Connectivity, ProfileOrigin, ProfileVersion}
import kui.config.UrlPolicy
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity,
  SaslMechanism,
  SaslProtocol,
  TlsConfig
}
import kui.kernel.error.{ApplicationError, InfrastructureError}
import kui.kernel.{ClusterId, Secret}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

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
      } yield outcome match {
        case (peakWhileBlocked, peakOverall, results) =>
          assertEquals(peakWhileBlocked, 2)
          assertEquals(peakOverall, 2)
          assertEquals(results, List.fill(4)(Connectivity.Reachable))
      }
    }
  }

  test("dnsResolutionRunsInsideConcurrencyBulkheadAndDeduplicatesHosts") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))

    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        stub <- StubKafkaClusterAdmin()
        activeDns <- Ref.of[IO, Int](0)
        maxDns <- Ref.of[IO, Int](0)
        totalLookups <- Ref.of[IO, Int](0)
        twoEntered <- Deferred[IO, Unit]
        releaseDns <- Deferred[IO, Unit]
        blockingResolver = (_: String) =>
          Resource
            .make(
              totalLookups.update(_ + 1) *>
                activeDns.updateAndGet(_ + 1).flatTap { current =>
                  maxDns.update(prev => math.max(prev, current)) *>
                    IO.whenA(current == 2)(twoEntered.complete(()).void)
                }
            )(_ => activeDns.update(_ - 1))
            .use(_ => releaseDns.get.as(publicIp))
        target = TestProfiles.profile(bootstrap = "kafka.example.com:9092,kafka.example.com:9093")
        outcome <- ConnectivityProbeAdapter
          .resourceWithEffectResolver[IO](
            Resource.pure(stub),
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = blockingResolver
          )
          .use { adapter =>
            for {
              fibers <- List.fill(4)(adapter.probe(target).start).sequence
              _ <- twoEntered.get
              // Advance virtual time while the two bulkhead permits are held in DNS resolution:
              // queued fibers must remain blocked behind the 2-permit bulkhead.
              _ <- IO.sleep(1.second)
              peakWhileHeld <- maxDns.get
              _ <- releaseDns.complete(())
              verdicts <- fibers.traverse(_.joinWithNever)
              peakOverall <- maxDns.get
              lookups <- totalLookups.get
            } yield (peakWhileHeld, peakOverall, lookups, verdicts)
          }
      } yield outcome match {
        case (peakWhileHeld, peakOverall, lookups, verdicts) =>
          assertEquals(peakWhileHeld, 2, "DNS resolution must be bounded by maxConcurrentProbes")
          assertEquals(peakOverall, 2, "peak concurrent DNS resolutions exceeded bulkhead cap")
          // 4 probes * 1 deduplicated host per probe = 4 lookups (not 8).
          assertEquals(lookups, 4, "duplicate hostnames in bootstrap servers must be deduplicated")
          assertEquals(verdicts, List.fill(4)(Connectivity.Reachable))
      }
    }
  }

  test("strictUrlPolicyTreatsUnresolvableHostAndEmptyDnsResultAsUnreachableWithoutAcquiringAdmin") {
    val cases: List[(String, String => IO[Array[InetAddress]])] = List(
      "UnknownHostException" -> (host => IO.raiseError(new UnknownHostException(host))),
      "empty address array" -> (_ => IO.pure(Array.empty[InetAddress]))
    )

    cases.traverse_ { case (label, resolver) =>
      for {
        logger <- FakeStructuredLogger[IO]
        acquisitions <- Ref.of[IO, Int](0)
        stub <- StubKafkaClusterAdmin()
        admin = Resource.eval(acquisitions.update(_ + 1).as(stub))
        verdict <- ConnectivityProbeAdapter
          .resourceWithEffectResolver[IO](
            admin,
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = resolver
          )
          .use(_.probe(TestProfiles.profile(bootstrap = "missing.example.com:9092")))
        count <- acquisitions.get
        entries <- logger.entries
      } yield {
        assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect), label)
        assertEquals(count, 0, s"admin must not be acquired on $label")
        assert(
          entries.exists(e =>
            e.level == "info" && e.message == "connectivity probe could not resolve bootstrap host"
          ),
          s"expected unresolvable info log for $label, got $entries"
        )
      }
    }
  }

  test("strictUrlPolicyShortCircuitsMultiHostBootstrapOnFirstDisallowedOrUnresolvableHost") {
    val loopbackIp = Array(InetAddress.getByAddress(Array(127.toByte, 0, 0, 1)))
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))

    val scenarios: List[(String, String => IO[Array[InetAddress]])] = List(
      "disallowed first host" -> (host =>
        if host == "first.example.com" then IO.pure(loopbackIp) else IO.pure(publicIp)
      ),
      "unresolvable first host" -> (host =>
        if host == "first.example.com" then IO.raiseError(new UnknownHostException(host))
        else IO.pure(publicIp)
      )
    )

    scenarios.traverse_ { case (label, baseResolver) =>
      for {
        logger <- FakeStructuredLogger[IO]
        acquisitions <- Ref.of[IO, Int](0)
        resolvedHosts <- Ref.of[IO, List[String]](Nil)
        stub <- StubKafkaClusterAdmin()
        admin = Resource.eval(acquisitions.update(_ + 1).as(stub))
        verdict <- ConnectivityProbeAdapter
          .resourceWithEffectResolver[IO](
            admin,
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = host => resolvedHosts.update(_ :+ host) *> baseResolver(host)
          )
          .use(_.probe(TestProfiles.profile(bootstrap = "first.example.com:9092,second.example.com:9092")))
        count <- acquisitions.get
        hosts <- resolvedHosts.get
      } yield {
        assertEquals(verdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect), label)
        assertEquals(count, 0, s"admin must not be acquired for $label")
        assertEquals(hosts, List("first.example.com"), s"second host must not be resolved for $label")
      }
    }
  }

  test("resourceRejectsNonPositiveMaxConcurrentProbes") {
    for {
      logger <- FakeStructuredLogger[IO]
      stub <- StubKafkaClusterAdmin()
    } yield List(0, -1).foreach { invalid =>
      val fromResource = intercept[IllegalArgumentException] {
        val _ = ConnectivityProbeAdapter.resource[IO](
          Resource.pure(stub),
          logger,
          maxConcurrentProbes = invalid,
          urlPolicy = UrlPolicy.Strict
        )
      }
      val fromResolver = intercept[IllegalArgumentException] {
        val _ = ConnectivityProbeAdapter.resourceWithResolver[IO](
          Resource.pure(stub),
          logger,
          maxConcurrentProbes = invalid,
          urlPolicy = UrlPolicy.Strict,
          resolve = _ => Array.empty
        )
      }
      val fromEffectResolver = intercept[IllegalArgumentException] {
        val _ = ConnectivityProbeAdapter.resourceWithEffectResolver[IO](
          Resource.pure(stub),
          logger,
          maxConcurrentProbes = invalid,
          urlPolicy = UrlPolicy.Strict,
          resolve = _ => IO.pure(Array.empty)
        )
      }
      assert(fromResource.getMessage.contains("maxConcurrentProbes"))
      assert(fromResolver.getMessage.contains("maxConcurrentProbes"))
      assert(fromEffectResolver.getMessage.contains("maxConcurrentProbes"))
    }
  }

  test("probeClampsKafkaAdminTuningTimeoutsToTheProbeDeadline") {
    def profileWithTuning(requestTimeout: FiniteDuration, apiTimeout: FiniteDuration): ClusterProfile =
      ClusterProfile
        .from(
          id = ClusterId.unsafe("clamped"),
          displayName = "Clamped",
          bootstrap = BootstrapServers.unsafe("broker-1:9092"),
          security = ClusterSecurity.Plaintext,
          properties = ClientProperties.empty,
          admin = AdminTuning.default.copy(requestTimeout = requestTimeout, apiTimeout = apiTimeout),
          readOnly = false,
          colour = None,
          version = ProfileVersion.unsafe(1L),
          origin = ProfileOrigin.Static
        )
        .fold(error => throw new IllegalStateException(error.message), identity)

    for {
      logger <- FakeStructuredLogger[IO]
      captured <- Ref.of[IO, List[ClusterConnection]](Nil)
      recordingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
        def describeCluster(c: ClusterConnection) =
          captured.update(_ :+ c).as(Right(KafkaFixtures.description))
        def version(c: ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
        def describeQuorum(c: ClusterConnection) = IO.pure(Right(None))
        def brokerConfigs(c: ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) = IO.pure(Right(Nil))
        def describeLogDirs(c: ClusterConnection, b: Set[kui.kernel.BrokerId]) =
          IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
        def capabilities(c: ClusterConnection) = IO.pure(KafkaFixtures.features)
      }
      adapter = new ConnectivityProbeAdapter[IO](Resource.pure(recordingAdmin), logger)
      defaultVerdict <- adapter.probe(profileWithTuning(30.seconds, 60.seconds))
      shortVerdict <- adapter.probe(profileWithTuning(2.seconds, 10.seconds))
      seen <- captured.get
    } yield {
      assertEquals(defaultVerdict, Connectivity.Reachable)
      assertEquals(shortVerdict, Connectivity.Reachable)
      assertEquals(seen.size, 2)
      assertEquals(seen.head.admin.requestTimeout, 5.seconds)
      assertEquals(seen.head.admin.apiTimeout, 5.seconds)
      assertEquals(seen(1).admin.requestTimeout, 2.seconds)
      assertEquals(seen(1).admin.apiTimeout, 2.seconds)
    }
  }

  test("strictUrlPolicyPinsResolvedIpv4LiteralForPlaintextSaslPlaintextAndUnverifiedTls") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))

    val securities: List[(String, ClusterSecurity)] = List(
      "Plaintext" -> ClusterSecurity.Plaintext,
      "SaslPlaintext" -> ClusterSecurity.Sasl(
        SaslProtocol.SaslPlaintext,
        SaslMechanism.Plain("alice", Secret("pw")),
        None
      ),
      "Ssl(verifyHostname=false)" -> ClusterSecurity.Ssl(TlsConfig.default.copy(verifyHostname = false)),
      "SaslSsl(verifyHostname=false)" -> ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.Plain("alice", Secret("pw")),
        Some(TlsConfig.default.copy(verifyHostname = false))
      )
    )

    securities.traverse_ { case (label, security) =>
      val target = ClusterProfile
        .from(
          id = ClusterId.unsafe("pinned"),
          displayName = "Pinned",
          bootstrap = BootstrapServers.unsafe("kafka.example.com:9092,KAFKA.EXAMPLE.COM:9093"),
          security = security,
          properties = ClientProperties.empty,
          admin = AdminTuning.default,
          readOnly = false,
          colour = None,
          version = ProfileVersion.unsafe(1L),
          origin = ProfileOrigin.Stored
        )
        .fold(error => fail(error.message), identity)

      for {
        logger <- FakeStructuredLogger[IO]
        captured <- Ref.of[IO, List[ClusterConnection]](Nil)
        recordingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
          def describeCluster(c: ClusterConnection) =
            captured.update(_ :+ c).as(Right(KafkaFixtures.description))
          def version(c: ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
          def describeQuorum(c: ClusterConnection) = IO.pure(Right(None))
          def brokerConfigs(c: ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) = IO.pure(Right(Nil))
          def describeLogDirs(c: ClusterConnection, b: Set[kui.kernel.BrokerId]) =
            IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
          def capabilities(c: ClusterConnection) = IO.pure(KafkaFixtures.features)
        }
        verdict <- ConnectivityProbeAdapter
          .resourceWithResolver[IO](
            Resource.pure(recordingAdmin),
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = _ => publicIp
          )
          .use(_.probe(target))
        seen <- captured.get
      } yield {
        assertEquals(verdict, Connectivity.Reachable, label)
        assertEquals(seen.size, 1, label)
        assertEquals(
          seen.head.bootstrapServers.value,
          "93.184.216.34:9092,93.184.216.34:9093",
          s"$label must pin validated IPv4 literal"
        )
      }
    }
  }

  test("strictUrlPolicyPinsResolvedIpv6LiteralAndDeduplicatesSameIpHosts") {
    val publicIpv6 = InetAddress.getByName("2606:2800:220:1:248:1893:25c8:1946")
    val target = TestProfiles.profile(bootstrap = "a.example.com:9092,b.example.com:9092")

    for {
      logger <- FakeStructuredLogger[IO]
      captured <- Ref.of[IO, List[ClusterConnection]](Nil)
      recordingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
        def describeCluster(c: ClusterConnection) =
          captured.update(_ :+ c).as(Right(KafkaFixtures.description))
        def version(c: ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
        def describeQuorum(c: ClusterConnection) = IO.pure(Right(None))
        def brokerConfigs(c: ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) = IO.pure(Right(Nil))
        def describeLogDirs(c: ClusterConnection, b: Set[kui.kernel.BrokerId]) =
          IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
        def capabilities(c: ClusterConnection) = IO.pure(KafkaFixtures.features)
      }
      verdict <- ConnectivityProbeAdapter
        .resourceWithResolver[IO](
          Resource.pure(recordingAdmin),
          logger,
          maxConcurrentProbes = 2,
          urlPolicy = UrlPolicy.Strict,
          resolve = _ => Array(publicIpv6)
        )
        .use(_.probe(target))
      seen <- captured.get
    } yield {
      assertEquals(verdict, Connectivity.Reachable)
      assertEquals(seen.size, 1)
      assertEquals(seen.head.bootstrapServers.value, s"[${publicIpv6.getHostAddress}]:9092")
    }
  }

  test("strictUrlPolicyPreservesHostnameWhenTlsVerifyHostnameIsEnabled") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))

    val verifiedSecurities: List[(String, ClusterSecurity)] = List(
      "Ssl(verifyHostname=true)" -> ClusterSecurity.Ssl(TlsConfig.default),
      "SaslSsl(default)" -> ClusterSecurity.Sasl(
        SaslProtocol.SaslSsl,
        SaslMechanism.Plain("alice", Secret("pw")),
        None
      )
    )

    verifiedSecurities.traverse_ { case (label, security) =>
      val target = ClusterProfile
        .from(
          id = ClusterId.unsafe("tls-verified"),
          displayName = "TLS Verified",
          bootstrap = BootstrapServers.unsafe("kafka.example.com:9093"),
          security = security,
          properties = ClientProperties.empty,
          admin = AdminTuning.default,
          readOnly = false,
          colour = None,
          version = ProfileVersion.unsafe(1L),
          origin = ProfileOrigin.Stored
        )
        .fold(error => fail(error.message), identity)

      for {
        logger <- FakeStructuredLogger[IO]
        captured <- Ref.of[IO, List[ClusterConnection]](Nil)
        recordingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
          def describeCluster(c: ClusterConnection) =
            captured.update(_ :+ c).as(Right(KafkaFixtures.description))
          def version(c: ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
          def describeQuorum(c: ClusterConnection) = IO.pure(Right(None))
          def brokerConfigs(c: ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) = IO.pure(Right(Nil))
          def describeLogDirs(c: ClusterConnection, b: Set[kui.kernel.BrokerId]) =
            IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
          def capabilities(c: ClusterConnection) = IO.pure(KafkaFixtures.features)
        }
        verdict <- ConnectivityProbeAdapter
          .resourceWithResolver[IO](
            Resource.pure(recordingAdmin),
            logger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = _ => publicIp
          )
          .use(_.probe(target))
        seen <- captured.get
      } yield {
        assertEquals(verdict, Connectivity.Reachable, label)
        assertEquals(seen.head.bootstrapServers.value, "kafka.example.com:9093", label)
      }
    }
  }

  test("formatPinnedHostStripsIpv6ScopeSuffix") {
    val scoped = java.net.Inet6Address.getByAddress(
      "ipv6.example.com",
      InetAddress.getByName("2606:2800:220:1:248:1893:25c8:1946").getAddress,
      7
    )
    assert(scoped.getHostAddress.contains("%"), s"expected scoped host address, got ${scoped.getHostAddress}")
    assertEquals(
      UrlBootstrapPolicy.formatPinnedHost(scoped),
      "[2606:2800:220:1:248:1893:25c8:1946]"
    )
  }

  test("failingAndThrowingLoggerPreserveConnectivityProbeTotalityAcrossAllPaths") {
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

    val explodingAdmin = new kui.kafka.admin.ClusterAdmin[IO] {
      def describeCluster(c: ClusterConnection) =
        IO.raiseError(new IllegalStateException("boom"))
      def version(c: ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
      def describeQuorum(c: ClusterConnection) = IO.pure(Right(None))
      def brokerConfigs(c: ClusterConnection, b: kui.kernel.BrokerId, d: Boolean) = IO.pure(Right(Nil))
      def describeLogDirs(c: ClusterConnection, b: Set[kui.kernel.BrokerId]) =
        IO.pure(Right(kui.kafka.BatchResult(Map.empty, Map.empty)))
      def capabilities(c: ClusterConnection) = IO.pure(KafkaFixtures.features)
    }

    val loggers: List[(String, StructuredLogger[IO])] = List(
      "raising-logger" -> new FailingStructuredLogger[IO](new RuntimeException("logger failed")),
      "throwing-logger" -> throwingLogger
    )

    loggers.traverse_ { case (label, badLogger) =>
      for {
        authStub <- StubKafkaClusterAdmin(describeCluster =
          Left(InfrastructureError.AuthFailed("kafka:local"))
        )
        // 1. policyRefused (syntactic)
        policyVerdict <- ConnectivityProbeAdapter
          .resource[IO](
            Resource.pure(authStub),
            badLogger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict
          )
          .use(_.probe(TestProfiles.profile(bootstrap = "127.0.0.1:9092")))
        // 2. Unresolvable DNS
        unresolvableVerdict <- ConnectivityProbeAdapter
          .resourceWithEffectResolver[IO](
            Resource.pure(authStub),
            badLogger,
            maxConcurrentProbes = 2,
            urlPolicy = UrlPolicy.Strict,
            resolve = host => IO.raiseError(new UnknownHostException(host))
          )
          .use(_.probe(TestProfiles.profile(bootstrap = "missing.example.com:9092")))
        // 3. refused (Left(KuiError))
        authVerdict <- new ConnectivityProbeAdapter[IO](Resource.pure(authStub), badLogger).probe(profile)
        // 4. raised exception Left(failure)
        raisedVerdict <- new ConnectivityProbeAdapter[IO](Resource.pure(explodingAdmin), badLogger)
          .probe(profile)
      } yield {
        assertEquals(policyVerdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect), label)
        assertEquals(
          unresolvableVerdict,
          Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect),
          label
        )
        assertEquals(
          authVerdict,
          Connectivity.AuthenticationFailed(ConnectivityProbeAdapter.CredentialsRejected),
          label
        )
        assertEquals(raisedVerdict, Connectivity.Unreachable(ConnectivityProbeAdapter.CouldNotConnect), label)
      }
    }
  }

  test("stalledBlockingDnsIsInterruptedOnProbeTimeoutAndReleasesBulkheadPermit") {
    val publicIp = Array(InetAddress.getByAddress(Array(93.toByte, 184.toByte, 216.toByte, 34.toByte)))
    val started = new CountDownLatch(1)
    val unblock = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)

    val shortProfile = ClusterProfile
      .from(
        id = ClusterId.unsafe("slow-dns"),
        displayName = "Slow DNS",
        bootstrap = BootstrapServers.unsafe("stalled.example.com:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        admin = AdminTuning.default.copy(requestTimeout = 100.millis, apiTimeout = 100.millis),
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(1L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => throw new IllegalStateException(error.message), identity)

    val fastProfile = ClusterProfile
      .from(
        id = ClusterId.unsafe("fast-dns"),
        displayName = "Fast DNS",
        bootstrap = BootstrapServers.unsafe("healthy.example.com:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        admin = AdminTuning.default,
        readOnly = false,
        colour = None,
        version = ProfileVersion.unsafe(1L),
        origin = ProfileOrigin.Stored
      )
      .fold(error => throw new IllegalStateException(error.message), identity)

    val resolver: String => Array[InetAddress] = {
      case "stalled.example.com" =>
        started.countDown()
        try {
          val _ = unblock.await(10L, TimeUnit.SECONDS)
          publicIp
        } catch {
          case e: InterruptedException =>
            interrupted.set(true)
            throw e
        }
      case _ => publicIp
    }

    (for {
      logger <- FakeStructuredLogger[IO]
      stub <- StubKafkaClusterAdmin()
      outcome <- ConnectivityProbeAdapter
        .resourceWithResolver[IO](
          Resource.pure(stub),
          logger,
          maxConcurrentProbes = 1,
          urlPolicy = UrlPolicy.Strict,
          resolve = resolver
        )
        .use { adapter =>
          for {
            first <- adapter.probe(shortProfile).timeout(2.seconds)
            // With maxConcurrentProbes = 1, the second probe can succeed promptly only if the
            // interrupted first probe released its bulkhead permit.
            second <- adapter.probe(fastProfile).timeout(2.seconds)
          } yield (first, second)
        }
    } yield {
      assertEquals(started.getCount, 0L, "stalled DNS resolver must have started")
      assert(interrupted.get(), "stalled blocking DNS must be interrupted on probe timeout")
      assertEquals(
        outcome._1,
        Connectivity.Unreachable(ConnectivityProbeAdapter.timedOutDetail(100.millis))
      )
      assertEquals(outcome._2, Connectivity.Reachable)
    }).guarantee(IO.delay(unblock.countDown()))
  }
}
