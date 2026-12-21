package kui.cluster.infrastructure

import scala.concurrent.duration.*

import cats.arrow.FunctionK
import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.SpanKind
import org.typelevel.otel4s.metrics.MeterProvider
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.{ClusterInfraTestFailingTracer, Tracer}

import kui.cluster.domain.{ClusterAdmin as ClusterAdminPort, ClusterProfile, ControllerMode}
import kui.kafka.admin as adm
import kui.kernel.BrokerId
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.observability.{MetricNames, Telemetry}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** `ClusterAdminContract` against a stubbed `libs/kafka`, plus the cases a live cluster cannot be asked to
  * produce on cue: a controller failover, ACLs switched off, a managed service refusing a call.
  */
final class ClusterAdminAdapterSuite extends ClusterAdminContract {

  val profile: ClusterProfile = TestProfiles.profile()

  def port: Resource[IO, ClusterAdminPort[IO]] =
    Resource.eval(StubKafkaClusterAdmin()).flatMap(adapterFor)

  private def adapterFor(stub: adm.ClusterAdmin[IO]): Resource[IO, ClusterAdminPort[IO]] =
    for {
      pool <- Resource.eval(RecordingAdminPool())
      logger <- Resource.eval(FakeStructuredLogger[IO])
      clients <- ClusterAdminClients.resource[IO](pool, logger)
      adapter <- Resource.eval(
        ClusterAdminAdapter.create[IO](
          stub,
          // The recording pool opens no client, so the sweeper here can only fail — which is the one
          // thing worth asserting about it at this level: a sweep that cannot run is a `Left`, not a
          // raised exception. What it counts when it *can* run is `KafkaPartitionSweeperSuite`'s question.
          new KafkaPartitionSweeper[IO](pool, logger),
          clients,
          Telemetry.noop[IO],
          logger
        )
      )
    } yield adapter

  test("aSweepThatCannotOpenAClientIsALeftAndNeverARaisedException") {
    // The port's totality, at the one method that does not go through `libs/kafka`'s own mapper. An
    // exception escaping here would reach `SnapshotCell` as an unclassified `Throwable` and the cluster
    // would go offline with no code on the screen saying why.
    StubKafkaClusterAdmin()
      .flatMap(stub => adapterFor(stub).use(_.sweepPartitions(profile).attempt))
      .map {
        case Left(raised) => fail(s"the adapter must not raise, it raised $raised")
        case Right(Right(swept)) => fail(s"the recording pool opens nothing, so this cannot succeed: $swept")
        case Right(Left(error)) => assertEquals(error.code, ErrorCode.UpstreamUnusable)
      }
  }

  /** The adapter under test together with the pool it will ask to invalidate. */
  private def wired(
      stub: adm.ClusterAdmin[IO]
  ): Resource[IO, (ClusterAdminPort[IO], RecordingAdminPool)] =
    for {
      pool <- Resource.eval(RecordingAdminPool())
      logger <- Resource.eval(FakeStructuredLogger[IO])
      clients <- ClusterAdminClients.resource[IO](pool, logger)
      adapter <- Resource.eval(
        ClusterAdminAdapter.create[IO](
          stub,
          new KafkaPartitionSweeper[IO](pool, logger),
          clients,
          Telemetry.noop[IO],
          logger
        )
      )
    } yield (adapter, pool)

  test("describeClusterWithNoControllerIsAnswered") {
    // The KRaft failover window: `controller()` was `null`. `Right`, with `controller = None`.
    val headless = KafkaFixtures.description.copy(controller = None)

    StubKafkaClusterAdmin(describeCluster = Right(headless))
      .flatMap(stub => adapterFor(stub).use(_.describeCluster(profile)))
      .map {
        case Left(error) => fail(s"a cluster mid-failover must still describe: ${error.code.wire}")
        case Right(description) =>
          assertEquals(description.controller, Option.empty[kui.cluster.domain.Broker])
      }
  }

  test("describeClusterWithNoAuthorizedOperationsIsAnswered") {
    val noAcls = KafkaFixtures.description.copy(authorizedOperations = None)

    StubKafkaClusterAdmin(describeCluster = Right(noAcls))
      .flatMap(stub => adapterFor(stub).use(_.describeCluster(profile)))
      .map {
        case Left(error) => fail(s"a cluster with no authorizer must still describe: ${error.code.wire}")
        // `None` is "ACLs are off", and it must not become an empty set, which would read as "you may do
        // nothing" and hide every action from a user who is in fact allowed everything.
        case Right(description) => assertEquals(description.authorizedOperations, Option.empty[Set[String]])
      }
  }

  test("aBlankRackBecomesNone") {
    // Broker 3's fixture rack is two spaces, which is what one managed service actually sends. A blank cell
    // in the rack column reads as a rendering bug rather than as "this cluster is not rack-aware".
    StubKafkaClusterAdmin()
      .flatMap(stub => adapterFor(stub).use(_.describeCluster(profile)))
      .map {
        case Left(error) => fail(s"describeCluster failed: ${error.code.wire}")
        case Right(description) =>
          assertEquals(description.broker(BrokerId.unsafe(3)).flatMap(_.rack), None)
          assertEquals(description.broker(BrokerId.unsafe(2)).flatMap(_.rack), None)
          assertEquals(
            description.broker(BrokerId.unsafe(1)).flatMap(_.rack).map(_.value),
            Some("rack-a")
          )
      }
  }

  test("theControllerModeComesFromTheQuorumAndIsNeverGuessed") {
    for {
      kraft <- StubKafkaClusterAdmin(quorum = Right(Some(KafkaFixtures.quorum)))
        .flatMap(stub => adapterFor(stub).use(_.describeCluster(profile)))
      refused <- StubKafkaClusterAdmin(quorum = Right(None))
        .flatMap(stub => adapterFor(stub).use(_.describeCluster(profile)))
    } yield {
      assertEquals(kraft.map(_.controllerMode), Right(ControllerMode.KRaft))
      // Not `ZooKeeper`. `libs/kafka` reports "this is a ZooKeeper cluster" and "KUI is not allowed to ask"
      // identically, and announcing ZooKeeper because a call was refused is a guess printed as a fact.
      assertEquals(refused.map(_.controllerMode), Right(ControllerMode.Unknown))
    }
  }

  test("detectVersionReturnsRightNoneWhenTheClusterSaysNothing") {
    val silent = adm.BrokerVersion(None, None, adm.VersionSource.Unknown)

    StubKafkaClusterAdmin(version = Right(silent))
      .flatMap(stub => adapterFor(stub).use(_.detectVersion(profile)))
      .map(result => assertEquals(result, Right(None)))
  }

  test("aReconnectClassFailureInvalidatesTheClient") {
    val broken = Left(InfrastructureError.Unreachable("kafka:local", "TimeoutException"))

    StubKafkaClusterAdmin(describeCluster = broken)
      .flatMap { stub =>
        wired(stub).use { (adapter, pool) =>
          adapter.describeCluster(profile) *> pool.events.get
        }
      }
      .map(events => assert(events.contains("invalidate:local"), s"expected an invalidation, got $events"))
  }

  test("aRequestLevelFailureDoesNotInvalidateTheClient") {
    // An authorization failure says nothing about the socket. Reconnecting on it makes an unauthorized user
    // into a denial of service for everybody sharing the cluster.
    val refused = Left(ApplicationError.Forbidden("no DESCRIBE on the cluster"))

    StubKafkaClusterAdmin(describeCluster = refused)
      .flatMap { stub =>
        wired(stub).use { (adapter, pool) =>
          adapter.describeCluster(profile) *> pool.events.get
        }
      }
      .map(events => assertEquals(events.filter(_.startsWith("invalidate")), Nil))
  }

  test("unsupportedBrokerConfigsStayALeftAndAreNotSwallowedToAnEmptyList") {
    // The assertion that KUI does not repeat the reference product's swallow-to-empty defect: `Right(Nil)`
    // renders a table of no settings, which reads as "this broker has no configuration" and is never true.
    val unsupported = Left(ApplicationError.Unsupported("broker configuration"))

    StubKafkaClusterAdmin(brokerConfigs = unsupported)
      .flatMap(stub => adapterFor(stub).use(_.brokerConfigs(profile, BrokerId.unsafe(1), docs = true)))
      .map {
        case Left(error) => assertEquals(error.code, ErrorCode.Unsupported)
        case Right(entries) => fail(s"a refused call must not become an empty list, got $entries")
      }
  }

  test("rightNilFromUnderlyingBrokerConfigsBecomesUnsupportedAndLogsDowngrade") {
    val resource =
      for {
        stub <- Resource.eval(StubKafkaClusterAdmin(brokerConfigs = Right(Nil)))
        pool <- Resource.eval(RecordingAdminPool())
        logger <- Resource.eval(FakeStructuredLogger[IO])
        clients <- ClusterAdminClients.resource[IO](pool, logger)
        adapter <- Resource.eval(
          ClusterAdminAdapter.create[IO](
            stub,
            new KafkaPartitionSweeper[IO](pool, logger),
            clients,
            Telemetry.noop[IO],
            logger
          )
        )
      } yield (adapter, pool, logger)

    resource.use { case (adapter, pool, logger) =>
      for {
        result <- adapter.brokerConfigs(profile, BrokerId.unsafe(1), docs = false)
        events <- pool.events.get
        entries <- logger.entries
      } yield {
        assertEquals(result, Left(ApplicationError.Unsupported("broker configuration")))
        assertEquals(events.filter(_.startsWith("invalidate")), Nil)
        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, s"downgrade must log exactly one warning, got $warnings")
        assert(
          warnings.exists(entry =>
            entry.message.contains("broker configs unavailable") &&
              entry.message.contains(ErrorCode.Unsupported.wire)
          ),
          s"expected downgradeNoted warning, got $warnings"
        )
      }
    }
  }

  test("forbiddenLogDirsLogsExactlyOneDowngradeWarning") {
    val refused = Left(ApplicationError.Forbidden("describeLogDirs is forbidden"))
    val resource =
      for {
        stub <- Resource.eval(StubKafkaClusterAdmin(logDirs = refused))
        pool <- Resource.eval(RecordingAdminPool())
        logger <- Resource.eval(FakeStructuredLogger[IO])
        clients <- ClusterAdminClients.resource[IO](pool, logger)
        adapter <- Resource.eval(
          ClusterAdminAdapter.create[IO](
            stub,
            new KafkaPartitionSweeper[IO](pool, logger),
            clients,
            Telemetry.noop[IO],
            logger
          )
        )
      } yield (adapter, logger)

    resource.use { case (adapter, logger) =>
      for {
        result <- adapter.describeLogDirs(profile, NonEmptyList.of(BrokerId.unsafe(1)))
        entries <- logger.entries
      } yield {
        assertEquals(result.left.map(_.code), Left(ErrorCode.Forbidden))
        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, s"downgrade must log exactly one warning, got $warnings")
        assert(
          warnings.head.message.contains("log dirs unavailable") &&
            warnings.head.message.contains(ErrorCode.Forbidden.wire),
          warnings.toString
        )
      }
    }
  }

  test("capabilitiesRecordsClientSpanWithOutcomeForSuccessAndFailure") {
    val clusterAttr = AttributeKey.stringKey(MetricNames.Attr.Cluster)
    val operationAttr = AttributeKey.stringKey("kui.kafka.operation")
    val outcomeAttr = AttributeKey.stringKey(MetricNames.Attr.Outcome)

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      def adapterWith(stub: adm.ClusterAdmin[IO]): Resource[IO, ClusterAdminPort[IO]] =
        for {
          pool <- Resource.eval(RecordingAdminPool())
          logger <- Resource.eval(FakeStructuredLogger[IO])
          clients <- ClusterAdminClients.resource[IO](pool, logger)
          adapter <- Resource.eval(
            ClusterAdminAdapter.create[IO](
              stub,
              new KafkaPartitionSweeper[IO](pool, logger),
              clients,
              telemetry,
              logger
            )
          )
        } yield adapter

      for {
        okStub <- StubKafkaClusterAdmin()
        _ <- adapterWith(okStub).use(_.capabilities(profile))
        failStub <- StubKafkaClusterAdmin(capabilities = IO.raiseError(new RuntimeException("boom")))
        _ <- adapterWith(failStub).use(_.capabilities(profile))
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(
          spans.map(_.getName),
          List("kui.cluster.admin.capabilities", "kui.cluster.admin.capabilities")
        )
        assertEquals(spans.map(_.getKind), List(SpanKind.CLIENT, SpanKind.CLIENT))
        assertEquals(
          spans.map(_.getAttributes.get(clusterAttr)),
          List(profile.id.value, profile.id.value)
        )
        assertEquals(
          spans.map(_.getAttributes.get(operationAttr)),
          List(ClusterAdminAdapter.Operations.Capabilities, ClusterAdminAdapter.Operations.Capabilities)
        )
        assertEquals(spans.map(_.getAttributes.get(outcomeAttr)), List("ok", "unprobed"))
      }
    }
  }

  test("brokerConfigsAreSortedByNameAndKeepASensitiveValueAbsent") {
    StubKafkaClusterAdmin()
      .flatMap(stub => adapterFor(stub).use(_.brokerConfigs(profile, BrokerId.unsafe(1), docs = true)))
      .map {
        case Left(error) => fail(s"brokerConfigs failed: ${error.code.wire}")
        case Right(entries) =>
          assertEquals(entries.map(_.name), entries.map(_.name).sorted)
          // Kafka sends `null` for a sensitive value. Rendering it as an empty string would show a password
          // field that looks unset, and an operator would conclude the setting is missing.
          val sensitive = entries.find(_.isSensitive)
          assert(sensitive.isDefined, "the fixture has a sensitive entry")
          assertEquals(sensitive.flatMap(_.value), None)
      }
  }

  test("aTimeoutOnLogDirsStaysALeft") {
    val timedOut = Left(InfrastructureError.Timeout("describeLogDirs", 30000L))

    StubKafkaClusterAdmin(logDirs = timedOut)
      .flatMap(stub => adapterFor(stub).use(_.describeLogDirs(profile, NonEmptyList.of(BrokerId.unsafe(1)))))
      .map {
        case Left(error) => assertEquals(error.code, ErrorCode.Timeout)
        case Right(result) => fail(s"a timeout is a retryable failure, not an empty disk: $result")
      }
  }

  test("capabilitiesNeverFails") {
    // The port's own contract. A probe that raises must still produce a value, and that value is
    // "everything unknown" — not "everything absent", which would switch screens off for an hour for a
    // reason that was never true.
    StubKafkaClusterAdmin(capabilities = IO.raiseError(new RuntimeException("the probe exploded")))
      .flatMap(stub => adapterFor(stub).use(_.capabilities(profile)))
      .map { features =>
        assert(features.isTotal)
        assertEquals(features.present, Set.empty)
        assertEquals(features.unknown, kui.cluster.domain.ClusterFeature.All)
      }
  }

  test("aRaisedExceptionBecomesAnUnreachableAndNeverEscapes") {
    // `KafkaErrorMapper` should already have caught this; the adapter catches it as a last resort, and
    // records the exception's *class name* — the message is the field that carries a bootstrap string.
    val exploding = new adm.ClusterAdmin[IO] {
      def describeCluster(c: kui.kernel.cluster.ClusterConnection) =
        IO.raiseError(new IllegalStateException("bootstrap=secret-host:9092"))
      def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
      def describeQuorum(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(None))
      def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: BrokerId, d: Boolean) =
        IO.pure(Right(Nil))
      def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[BrokerId]) =
        IO.pure(Right(kui.kafka.BatchResult[BrokerId, List[adm.LogDir]](Map.empty, Map.empty)))
      def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
    }

    adapterFor(exploding).use(_.describeCluster(profile).attempt).map {
      case Left(raised) => fail(s"the adapter must not raise, it raised $raised")
      case Right(Right(description)) => fail(s"expected a failure, got $description")
      case Right(Left(error)) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(!error.message.contains("secret-host"), s"the message leaked the bootstrap string: $error")
    }
  }

  test("aWithConnectionFailureLogsWarningAndInvalidatesTheClient") {
    val resource =
      for {
        stub <- Resource.eval(StubKafkaClusterAdmin())
        pool <- Resource.eval(RecordingAdminPool())
        logger <- Resource.eval(FakeStructuredLogger[IO])
        clients <- ClusterAdminClients.resource[IO](
          pool,
          logger,
          resolve = Some(_ => IO.raiseError(new IllegalStateException("bootstrap=secret-host:9092")))
        )
        adapter <- Resource.eval(
          ClusterAdminAdapter.create[IO](
            stub,
            new KafkaPartitionSweeper[IO](pool, logger),
            clients,
            Telemetry.noop[IO],
            logger
          )
        )
      } yield (adapter, pool, logger)

    resource.use { case (adapter, pool, logger) =>
      for {
        result <- adapter.describeCluster(profile)
        events <- pool.events.get
        entries <- logger.entries
      } yield {
        assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assert(
          events.contains(s"invalidate:${profile.id.value}"),
          s"expected client invalidation after withConnection failure, got $events"
        )
        val warnings = entries.filter(_.level == "warn")
        assert(
          warnings.exists(_.message.contains("java.lang.IllegalStateException")),
          s"expected warning with exception class name, got $warnings"
        )
        assert(!entries.mkString("\n").contains("secret-host"), s"log leaked secret message: $entries")
      }
    }
  }

  // ------------------------------------------------------------------ description and quorum together

  test("describeClusterAndQuorumAsksForTheQuorumExactlyOnceAndDerivesBothAnswersFromIt") {
    // `describeCluster` already sends `describeMetadataQuorum` for the controller mode; composing it with
    // `describeQuorum` sent it twice on every refresh of a KRaft cluster.
    for {
      stub <- StubKafkaClusterAdmin(quorum = Right(Some(KafkaFixtures.quorum)))
      answer <- adapterFor(stub).use(_.describeClusterAndQuorum(profile, includeQuorum = true))
      calls <- stub.calls.get
    } yield {
      assertEquals(calls.count(_ == "describeQuorum"), 1, calls.toString)
      assertEquals(calls.count(_ == "describeCluster"), 1, calls.toString)
      answer match {
        case Left(error) => fail(s"a reachable KRaft cluster must describe: ${error.code.wire}")
        case Right((description, quorum)) =>
          assertEquals(description.controllerMode, ControllerMode.KRaft)
          assert(quorum.exists(_.isDefined), quorum.toString)
      }
    }
  }

  test("describeClusterAndQuorumSendsNoQuorumCallWhenTheFeatureGateSaysNo") {
    // A ZooKeeper cluster, or one that refuses the call: the probed feature set says there is no quorum, so
    // `describeMetadataQuorum` is not sent at all, and the mode is what such a cluster always derived.
    for {
      stub <- StubKafkaClusterAdmin(quorum = Right(Some(KafkaFixtures.quorum)))
      answer <- adapterFor(stub).use(_.describeClusterAndQuorum(profile, includeQuorum = false))
      calls <- stub.calls.get
    } yield {
      assertEquals(calls.count(_ == "describeQuorum"), 0, calls.toString)
      answer match {
        case Left(error) => fail(s"the description must not depend on the quorum: ${error.code.wire}")
        case Right((description, quorum)) =>
          assertEquals(description.controllerMode, ControllerMode.Unknown)
          assertEquals(quorum, Right(None))
      }
    }
  }

  test("aFailedQuorumCostsTheQuorumAndTheModeButNeverTheDescription") {
    val refused = ApplicationError.Forbidden("describeMetadataQuorum is not allowed")

    for {
      stub <- StubKafkaClusterAdmin(quorum = Left(refused))
      answer <- adapterFor(stub).use(_.describeClusterAndQuorum(profile, includeQuorum = true))
    } yield answer match {
      case Left(error) => fail(s"the description must survive a refused quorum: ${error.code.wire}")
      case Right((description, quorum)) =>
        assertEquals(description.controllerMode, ControllerMode.Unknown)
        assertEquals(quorum.left.map(_.code), Left(ErrorCode.Forbidden))
    }
  }

  test("anUnreachableClusterFailsTheCombinedDescribeAsALeft") {
    val down = InfrastructureError.Unreachable("kafka:local", "connection refused")

    StubKafkaClusterAdmin(describeCluster = Left(down))
      .flatMap(stub => adapterFor(stub).use(_.describeClusterAndQuorum(profile, includeQuorum = true)))
      .map(answer => assertEquals(answer.left.map(_.code), Left(down.code)))
  }

  test("failingLoggerStillInvalidatesClientPreservesTotalityAndRecordsSpanOutcome") {
    val outcomeAttr = AttributeKey.stringKey(MetricNames.Attr.Outcome)
    val broken = Left(InfrastructureError.Unreachable("kafka:local", "TimeoutException"))
    val failingLogger = new FailingStructuredLogger[IO](new RuntimeException("logger broken"))

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val resource = for {
        stub <- Resource.eval(
          StubKafkaClusterAdmin(
            describeCluster = broken,
            capabilities = IO.raiseError(new RuntimeException("caps boom"))
          )
        )
        pool <- Resource.eval(RecordingAdminPool())
        clients <- ClusterAdminClients.resource[IO](pool, failingLogger)
        adapter <- Resource.eval(
          ClusterAdminAdapter.create[IO](
            stub,
            new KafkaPartitionSweeper[IO](pool, failingLogger),
            clients,
            telemetry,
            failingLogger
          )
        )
      } yield (adapter, pool)

      for {
        outcome <- resource.use { case (adapter, pool) =>
          for {
            describeResult <- adapter.describeCluster(profile).attempt
            capsResult <- adapter.capabilities(profile).attempt
            events <- pool.events.get
          } yield (describeResult, capsResult, events)
        }
        spans <- testkit.finishedSpans
      } yield {
        assertEquals(outcome._1.map(_.left.map(_.code)), Right(Left(ErrorCode.UpstreamUnavailable)))
        assert(outcome._2.isRight, s"capabilities must stay total even when logger fails: ${outcome._2}")
        assertEquals(outcome._2.toOption.map(_.unknown), Some(kui.cluster.domain.ClusterFeature.All))
        assert(
          outcome._3.contains(s"invalidate:${profile.id.value}"),
          s"failing logger must not skip client invalidation: ${outcome._3}"
        )
        assertEquals(
          spans.map(_.getAttributes.get(outcomeAttr)),
          List(ErrorCode.UpstreamUnavailable.wire, "unprobed")
        )
      }
    }
  }

  test("throwingDescribeQuorumDegradesToUnknownControllerModeWithoutFailingDescribeCluster") {
    val throwingQuorumAdmin = new adm.ClusterAdmin[IO] {
      def describeCluster(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.description))
      def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
      def describeQuorum(c: kui.kernel.cluster.ClusterConnection) =
        IO.raiseError(new IllegalStateException("bootstrap=secret-host:9092"))
      def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: BrokerId, d: Boolean) =
        IO.pure(Right(Nil))
      def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[BrokerId]) =
        IO.pure(Right(kui.kafka.BatchResult[BrokerId, List[adm.LogDir]](Map.empty, Map.empty)))
      def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
    }

    adapterFor(throwingQuorumAdmin).use { adapter =>
      for {
        described <- adapter.describeCluster(profile)
        combined <- adapter.describeClusterAndQuorum(profile, includeQuorum = true)
      } yield {
        assertEquals(described.map(_.controllerMode), Right(ControllerMode.Unknown))
        combined match {
          case Left(error) => fail(s"describeClusterAndQuorum must not fail on quorum throw: $error")
          case Right((description, quorum)) =>
            assertEquals(description.controllerMode, ControllerMode.Unknown)
            assertEquals(quorum.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
            assert(
              quorum.left.exists(err => !err.message.contains("secret-host")),
              s"quorum error leaked secret message: $quorum"
            )
        }
      }
    }
  }

  test("fastDescribeClusterLeftCancelsInFlightDescribeQuorumImmediately") {
    val down = InfrastructureError.Unreachable("kafka:local", "connection refused")

    def slowQuorumAdmin(
        quorumStarted: Deferred[IO, Unit],
        quorumCancelled: Deferred[IO, Unit]
    ): adm.ClusterAdmin[IO] =
      new adm.ClusterAdmin[IO] {
        def describeCluster(c: kui.kernel.cluster.ClusterConnection) =
          quorumStarted.get.as(Left(down))
        def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
        def describeQuorum(c: kui.kernel.cluster.ClusterConnection) =
          (quorumStarted.complete(()) *> IO.sleep(30.seconds).as(Right(Some(KafkaFixtures.quorum))))
            .onCancel(quorumCancelled.complete(()).void)
        def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: BrokerId, d: Boolean) =
          IO.pure(Right(Nil))
        def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[BrokerId]) =
          IO.pure(Right(kui.kafka.BatchResult[BrokerId, List[adm.LogDir]](Map.empty, Map.empty)))
        def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
      }

    TestControl.executeEmbed(
      for {
        quorumStarted1 <- Deferred[IO, Unit]
        quorumCancelled1 <- Deferred[IO, Unit]
        quorumStarted2 <- Deferred[IO, Unit]
        quorumCancelled2 <- Deferred[IO, Unit]
        admin1 = slowQuorumAdmin(quorumStarted1, quorumCancelled1)
        admin2 = slowQuorumAdmin(quorumStarted2, quorumCancelled2)
        t0 <- IO.monotonic
        r1 <- adapterFor(admin1).use(_.describeCluster(profile))
        t1 <- IO.monotonic
        _ <- quorumCancelled1.get
        r2 <- adapterFor(admin2).use(_.describeClusterAndQuorum(profile, includeQuorum = true))
        t2 <- IO.monotonic
        _ <- quorumCancelled2.get
      } yield {
        assertEquals(r1.left.map(_.code), Left(down.code))
        assertEquals(r2.left.map(_.code), Left(down.code))
        assertEquals(t1 - t0, Duration.Zero, "describeCluster must not wait for stalled describeQuorum")
        assertEquals(
          t2 - t1,
          Duration.Zero,
          "describeClusterAndQuorum must not wait for stalled describeQuorum"
        )
      }
    )
  }

  private def adapterWithTracer(
      stub: adm.ClusterAdmin[IO],
      tracer: Tracer[IO]
  ): Resource[IO, ClusterAdminPort[IO]] =
    for {
      pool <- Resource.eval(RecordingAdminPool())
      logger <- Resource.eval(FakeStructuredLogger[IO])
      clients <- ClusterAdminClients.resource[IO](pool, logger)
    } yield new ClusterAdminAdapter[IO](
      stub,
      new KafkaPartitionSweeper[IO](pool, logger),
      clients,
      tracer,
      logger
    )

  test("failingAndThrowingTracersPreserveTotalityAndCompletedKafkaOutcomes") {
    val throwingTraceFn = new FunctionK[IO, IO] {
      def apply[A](fa: IO[A]): IO[A] = throw new IllegalStateException("spanRes.trace threw synchronously")
    }
    val failingTraceFn = new FunctionK[IO, IO] {
      def apply[A](fa: IO[A]): IO[A] = fa *> IO.raiseError(new RuntimeException("spanRes.trace post-failure"))
    }

    val tracers: List[(String, Tracer[IO])] = List(
      "spanBuilder-throws" -> ClusterInfraTestFailingTracer.tracer(
        onSpanBuilder = Some(() => throw new IllegalStateException("spanBuilder boom"))
      ),
      "span-acquire-raises" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () => Resource.eval(IO.raiseError(new RuntimeException("span acquire boom")))
      ),
      "span-addAttributes-raises" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () =>
          Resource.pure(
            ClusterInfraTestFailingTracer.spanRes(
              ClusterInfraTestFailingTracer.failingSpan(() =>
                IO.raiseError(new RuntimeException("addAttributes boom"))
              )
            )
          )
      ),
      "span-addAttributes-throws" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () =>
          Resource.pure(
            ClusterInfraTestFailingTracer.spanRes(
              ClusterInfraTestFailingTracer.failingSpan(() =>
                throw new IllegalStateException("sync addAttributes boom")
              )
            )
          )
      ),
      "span-release-raises" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () =>
          Resource.make(
            IO.pure(ClusterInfraTestFailingTracer.spanRes(ClusterInfraTestFailingTracer.noopSpan))
          )(_ => IO.raiseError(new RuntimeException("span release boom")))
      ),
      "span-trace-throws" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () =>
          Resource.pure(
            ClusterInfraTestFailingTracer.spanRes(ClusterInfraTestFailingTracer.noopSpan, throwingTraceFn)
          )
      ),
      "span-trace-post-failure" -> ClusterInfraTestFailingTracer.tracer(
        acquire = () =>
          Resource.pure(
            ClusterInfraTestFailingTracer.spanRes(ClusterInfraTestFailingTracer.noopSpan, failingTraceFn)
          )
      )
    )

    tracers.traverse_ { case (label, badTracer) =>
      StubKafkaClusterAdmin().flatMap { stub =>
        adapterWithTracer(stub, badTracer).use { adapter =>
          for {
            described <- adapter.describeCluster(profile)
            combined <- adapter.describeClusterAndQuorum(profile, includeQuorum = true)
            configs <- adapter.brokerConfigs(profile, BrokerId.unsafe(1), docs = false)
            dirs <- adapter.describeLogDirs(profile, NonEmptyList.one(BrokerId.unsafe(1)))
            caps <- adapter.capabilities(profile)
          } yield {
            assert(described.isRight, s"$label describeCluster: $described")
            assert(combined.isRight, s"$label describeClusterAndQuorum: $combined")
            assert(configs.isRight, s"$label brokerConfigs: $configs")
            assert(dirs.isRight, s"$label describeLogDirs: $dirs")
            assert(caps.isTotal, s"$label capabilities: $caps")
            assert(caps.present.nonEmpty, s"$label capabilities must preserve probed features: $caps")
          }
        }
      }
    }
  }

  test("createFallsBackToNoopTracerWhenTelemetryTracerLookupFails") {
    val badTelemetry = Telemetry.fromProviders(
      ClusterInfraTestFailingTracer.failingProvider(new RuntimeException("tracer lookup failed")),
      MeterProvider.noop[IO]
    )

    val resource = for {
      stub <- Resource.eval(StubKafkaClusterAdmin())
      pool <- Resource.eval(RecordingAdminPool())
      logger <- Resource.eval(FakeStructuredLogger[IO])
      clients <- ClusterAdminClients.resource[IO](pool, logger)
      adapter <- Resource.eval(
        ClusterAdminAdapter.create[IO](
          stub,
          new KafkaPartitionSweeper[IO](pool, logger),
          clients,
          badTelemetry,
          logger
        )
      )
    } yield adapter

    resource.use { adapter =>
      for {
        described <- adapter.describeCluster(profile)
        caps <- adapter.capabilities(profile)
      } yield {
        assert(described.isRight, described.toString)
        assert(caps.present.nonEmpty, caps.toString)
      }
    }
  }

  test("synchronouslyThrowingDescribeQuorumDegradesToUnknownModeWithoutFailingDescribeCluster") {
    val syncThrowingQuorumAdmin = new adm.ClusterAdmin[IO] {
      def describeCluster(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.description))
      def version(c: kui.kernel.cluster.ClusterConnection) = IO.pure(Right(KafkaFixtures.version))
      def describeQuorum(c: kui.kernel.cluster.ClusterConnection) =
        throw new IllegalStateException("sync quorum throw with bootstrap=secret:9092")
      def brokerConfigs(c: kui.kernel.cluster.ClusterConnection, b: BrokerId, d: Boolean) =
        IO.pure(Right(Nil))
      def describeLogDirs(c: kui.kernel.cluster.ClusterConnection, b: Set[BrokerId]) =
        IO.pure(Right(kui.kafka.BatchResult[BrokerId, List[adm.LogDir]](Map.empty, Map.empty)))
      def capabilities(c: kui.kernel.cluster.ClusterConnection) = IO.pure(KafkaFixtures.features)
    }

    adapterFor(syncThrowingQuorumAdmin).use { adapter =>
      for {
        described <- adapter.describeCluster(profile)
        combined <- adapter.describeClusterAndQuorum(profile, includeQuorum = true)
      } yield {
        assertEquals(described.map(_.controllerMode), Right(ControllerMode.Unknown))
        combined match {
          case Left(error) => fail(s"describeClusterAndQuorum must survive sync quorum throw: $error")
          case Right((description, quorum)) =>
            assertEquals(description.controllerMode, ControllerMode.Unknown)
            assertEquals(quorum.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
            assert(quorum.left.exists(!_.message.contains("secret:9092")), quorum.toString)
        }
      }
    }
  }
}
