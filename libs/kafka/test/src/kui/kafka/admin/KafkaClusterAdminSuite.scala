package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.time.Instant
import java.util.concurrent.{CompletableFuture, CompletionException, CopyOnWriteArrayList}
import java.util.{List as JList, Map as JMap, Set as JSet}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref, Resource}
import org.apache.kafka.clients.admin.{
  Admin,
  Config,
  ConfigEntry as JConfigEntry,
  DescribeClusterOptions,
  DescribeConfigsOptions,
  FinalizedVersionRange,
  KuiTestAdminResults,
  LogDirDescription
}
import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.*
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node}

import kui.kafka.{AdminClientPool, AdminMetrics, SkipReason}
import kui.kernel.cluster.*
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{BrokerId, ClusterId, KafkaClusterId}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Unit tests for `KafkaClusterAdmin`'s `describeLogDirs` partial-failure propagation and `capabilities`
  * deadline/short-circuit behavior.
  */
final class KafkaClusterAdminSuite extends KuiIOSuite {

  private val clusterId: ClusterId = ClusterId.unsafe("prod")

  private def connection(
      requestTimeout: FiniteDuration = 30.seconds,
      apiTimeout: FiniteDuration = 60.seconds
  ): ClusterConnection = ClusterConnection(
    id = clusterId,
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default.copy(
      requestTimeout = requestTimeout,
      apiTimeout = apiTimeout
    )
  )

  private def adminWith(
      answers: PartialFunction[(String, List[AnyRef]), AnyRef]
  ): Admin =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef = {
            val argList = if args == null then Nil else args.toList
            answers.applyOrElse(
              (method.getName, argList),
              (call: (String, List[AnyRef])) => throw new AssertionError(s"unexpected Admin call: ${call._1}")
            )
          }
        }
      )
      .asInstanceOf[Admin]

  private def recordingPool(
      calls: Ref[IO, List[String]],
      handler: (String, Admin => IO[Any]) => IO[Any]
  ): AdminClientPool[IO] = new AdminClientPool[IO] {
    def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
      calls.update(_ :+ operation) >> handler(operation, call.asInstanceOf[Admin => IO[Any]]).map(
        _.asInstanceOf[A]
      )

    def invalidate(id: ClusterId): IO[Unit] = IO.unit
    def evict(id: ClusterId): IO[Unit] = IO.unit
  }

  private val broker1: BrokerId = BrokerId.unsafe(1)
  private val broker2: BrokerId = BrokerId.unsafe(2)

  private def emptyLogDirMap: JMap[String, LogDirDescription] =
    JMap.of("/var/lib/kafka", new LogDirDescription(null, JMap.of(), 1000L, 500L))

  // ---------------------------------------------------------------- describeLogDirs

  test("describeLogDirsReturnsLeftWithConfiguredTimeoutWhenEveryBrokerTimesOut") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .map(id =>
          id.asInstanceOf[Integer] ->
            KuiTestAdminResults.failed[JMap[String, LogDirDescription]](
              new TimeoutException("timed out")
            )
        )
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin))
    val conn = connection(apiTimeout = 42.seconds)

    clusterAdmin.describeLogDirs(conn, Set(broker1, broker2)).map {
      case Right(batch) =>
        fail(s"expected Left(Timeout) on total outage, got Right($batch)")
      case Left(error) =>
        assertEquals(error, InfrastructureError.Timeout("describeLogDirs", 42000L))
        assert(error.message.contains("42000ms"), error.message)
    }
  }

  test("describeLogDirsReturnsLeftWhenEveryBrokerFailsAuth") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .map(id =>
          id.asInstanceOf[Integer] ->
            KuiTestAdminResults.failed[JMap[String, LogDirDescription]](
              new SaslAuthenticationException("bad credentials")
            )
        )
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin))

    clusterAdmin.describeLogDirs(connection(), Set(broker1, broker2)).map {
      case Right(batch) => fail(s"expected Left(AuthFailed), got Right($batch)")
      case Left(error) => assertEquals(error, InfrastructureError.AuthFailed("kafka"))
    }
  }

  test("describeLogDirsReturnsAllSkippedBatchWhenEveryFailureIsSuppressible") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .map { rawId =>
          val id = rawId.asInstanceOf[Integer]
          val failure: Throwable =
            if id.intValue() == 1 then new UnsupportedVersionException("old broker")
            else new ClusterAuthorizationException("no DESCRIBE")
          id -> KuiTestAdminResults.failed[JMap[String, LogDirDescription]](failure)
        }
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin))

    clusterAdmin.describeLogDirs(connection(), Set(broker1, broker2)).map {
      case Left(error) => fail(s"expected Right(BatchResult), got Left($error)")
      case Right(batch) =>
        assertEquals(batch.values, Map.empty[BrokerId, List[LogDir]])
        assertEquals(
          batch.skipped,
          Map(
            broker1 -> SkipReason.Unsupported("UnsupportedVersion"),
            broker2 -> SkipReason.NotAuthorized("ClusterAuthorization")
          )
        )
    }
  }

  test("describeLogDirsReturnsPartialBatchWithConfiguredTimeoutWhenOneBrokerSucceedsAndOneTimesOut") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .map { rawId =>
          val id = rawId.asInstanceOf[Integer]
          val future: KafkaFuture[JMap[String, LogDirDescription]] =
            if id.intValue() == 1 then KafkaFuture.completedFuture(emptyLogDirMap)
            else
              KuiTestAdminResults.failed[JMap[String, LogDirDescription]](
                new TimeoutException("broker 2 slow")
              )
          id -> future
        }
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin))
    val conn = connection(apiTimeout = 25.seconds)

    clusterAdmin.describeLogDirs(conn, Set(broker1, broker2)).map {
      case Left(error) => fail(s"expected partial Right(BatchResult), got Left($error)")
      case Right(batch) =>
        assertEquals(batch.values.keySet, Set(broker1))
        assertEquals(
          batch.skipped,
          Map(
            broker2 -> SkipReason.Failed(
              ErrorCode.Timeout,
              "describeLogDirs did not finish within 25000ms"
            )
          )
        )
    }
  }

  test("describeLogDirsReturnsLeftWhenNoBrokerSucceedsAndOneFailureIsNonSuppressible") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .map { rawId =>
          val id = rawId.asInstanceOf[Integer]
          val failure: Throwable =
            if id.intValue() == 1 then new KafkaStorageException("offline dir")
            else new BrokerNotAvailableException("down")
          id -> KuiTestAdminResults.failed[JMap[String, LogDirDescription]](failure)
        }
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin))

    clusterAdmin.describeLogDirs(connection(), Set(broker1, broker2)).map {
      case Right(batch) => fail(s"expected Left(Unreachable), got Right($batch)")
      case Left(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
    }
  }

  test("describeLogDirsRecordsOmittedBrokerAsNotFoundSkipWithoutFailingHealthyBrokersOrInvalidatingPool") {
    val admin = adminWith { case ("describeLogDirs", (brokers: java.util.Collection[?]) :: _) =>
      val map = brokers.asScala
        .collect {
          case rawId if rawId.asInstanceOf[Integer].intValue() == 1 =>
            rawId.asInstanceOf[Integer] -> KafkaFuture.completedFuture(emptyLogDirMap)
        }
        .toMap
        .asJava
      KuiTestAdminResults.describeLogDirs(map)
    }

    for {
      created <- Ref.of[IO, Int](0)
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(created.update(_ + 1).as(admin))(_ => IO.unit)
      outcome <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).use { pool =>
        val clusterAdmin = KafkaClusterAdmin[IO](pool)
        for {
          first <- clusterAdmin.describeLogDirs(connection(), Set(broker1, broker2))
          second <- clusterAdmin.describeLogDirs(connection(), Set(broker1))
        } yield (first, second)
      }
      totalCreated <- created.get
    } yield {
      outcome._1 match {
        case Left(error) => fail(s"expected Right(BatchResult), got Left($error)")
        case Right(batch) =>
          assertEquals(batch.values.keySet, Set(broker1))
          assertEquals(batch.skipped, Map(broker2 -> SkipReason.NotFound("LogDirNotFound")))
      }
      assertEquals(outcome._2.map(_.values.keySet), Right(Set(broker1)))
      assertEquals(totalCreated, 1, "omitted broker entry must not invalidate the pooled AdminClient")
    }
  }

  test("describeLogDirsRecordsNullDescriptionsMapAndNullResultAsNotFoundSkip") {
    val nullDescriptionsAdmin = adminWith { case ("describeLogDirs", _) =>
      KuiTestAdminResults.describeLogDirs(null)
    }
    val nullResultAdmin = adminWith { case ("describeLogDirs", _) =>
      null
    }

    for {
      nullDescriptions <- KafkaClusterAdmin[IO](StubAdmin.pool(nullDescriptionsAdmin))
        .describeLogDirs(connection(), Set(broker1))
      nullResult <- KafkaClusterAdmin[IO](StubAdmin.pool(nullResultAdmin))
        .describeLogDirs(connection(), Set(broker1))
    } yield {
      assertEquals(nullDescriptions.map(_.values), Right(Map.empty[BrokerId, List[LogDir]]))
      assertEquals(
        nullDescriptions.map(_.skipped),
        Right(Map(broker1 -> SkipReason.NotFound("LogDirNotFound")))
      )
      assertEquals(nullResult.map(_.values), Right(Map.empty[BrokerId, List[LogDir]]))
      assertEquals(
        nullResult.map(_.skipped),
        Right(Map(broker1 -> SkipReason.NotFound("LogDirNotFound")))
      )
    }
  }

  test("describeLogDirs cancels pending KafkaFuture when fiber is cancelled") {
    val registered = new CompletableFuture[Unit]()
    val pendingFuture = new KafkaFutureImpl[JMap[String, LogDirDescription]]() {
      override def whenComplete(
          biConsumer: KafkaFuture.BiConsumer[? >: JMap[String, LogDirDescription], ? >: Throwable]
      ): KafkaFuture[JMap[String, LogDirDescription]] = {
        val next = super.whenComplete(biConsumer)
        val _ = registered.complete(())
        next
      }
    }

    val admin = adminWith { case ("describeLogDirs", _) =>
      KuiTestAdminResults.describeLogDirs(JMap.of(Integer.valueOf(broker1.value), pendingFuture))
    }

    for {
      fiber <- KafkaClusterAdmin[IO](StubAdmin.pool(admin))
        .describeLogDirs(connection(), Set(broker1))
        .start
      _ <- IO.fromCompletableFuture(IO.pure(registered))
      _ <- fiber.cancel
      cancelled <- IO(pendingFuture.isCancelled)
    } yield assert(cancelled, "pending describeLogDirs future was not cancelled on fiber cancellation")
  }

  test("describeLogDirs cancels stray pending futures when requested broker is absent") {
    for {
      strayFuture <- IO(new KafkaFutureImpl[JMap[String, LogDirDescription]]())
      admin = adminWith { case ("describeLogDirs", _) =>
        KuiTestAdminResults.describeLogDirs(JMap.of(Integer.valueOf(broker2.value), strayFuture))
      }
      result <- KafkaClusterAdmin[IO](StubAdmin.pool(admin)).describeLogDirs(connection(), Set(broker1))
      strayCancelled <- IO(strayFuture.isCancelled)
    } yield {
      assertEquals(result.map(_.values), Right(Map.empty[BrokerId, List[LogDir]]))
      assertEquals(result.map(_.skipped), Right(Map(broker1 -> SkipReason.NotFound("LogDirNotFound"))))
      assert(strayCancelled, "stray pending future for another broker was left uncancelled")
    }
  }

  // ---------------------------------------------------------------- capabilities

  test("capabilitiesShortCircuitsOnHangingUnreachableClusterWithinProbeTimeout") {
    val conn = connection(requestTimeout = 30.seconds, apiTimeout = 60.seconds)
    val budget = CapabilityProbe.probeTimeout(conn.admin)

    val program = for {
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(calls, (_, _) => IO.sleep(1.hour))
      features <- KafkaClusterAdmin[IO](pool).capabilities(conn)
      made <- calls.get
    } yield (features, made)

    TestControl.executeEmbed(program.timed).map { case (elapsed, (features, made)) =>
      assertEquals(elapsed, budget)
      assertEquals(features, ClusterFeatures.unprobed(Instant.ofEpochMilli(budget.toMillis)))
      assertEquals(made, List("describeCluster"))
    }
  }

  test("capabilitiesShortCircuitsImmediatelyOnInfrastructureError") {
    val conn = connection()

    val program = for {
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(
        calls,
        (_, _) => IO.raiseError(new BrokerNotAvailableException("broker down"))
      )
      features <- KafkaClusterAdmin[IO](pool).capabilities(conn)
      made <- calls.get
    } yield (features, made)

    TestControl.executeEmbed(program.timed).map { case (elapsed, (features, made)) =>
      assertEquals(elapsed, 0.millis)
      assertEquals(features.unknown, ClusterFeature.all)
      assertEquals(features.present, Set.empty[ClusterFeature])
      assertEquals(features.absent, Set.empty[ClusterFeature])
      assertEquals(made, List("describeCluster"))
    }
  }

  test("capabilitiesReusesDescribeClusterAndReadsBrokerConfigsOnceOnPre30Cluster") {
    val node1 = new Node(1, "b1", 9092)
    val brokerResource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val brokerConfig = new Config(
      JList.of(
        new JConfigEntry("inter.broker.protocol.version", "2.8"),
        new JConfigEntry("delete.topic.enable", "true")
      )
    )

    val admin = adminWith {
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(
          JList.of(node1),
          node1,
          "cluster-1",
          JSet.of(AclOperation.ALTER)
        )
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeaturesFailed(new UnsupportedVersionException("pre-3.0"))
      case ("describeConfigs", _) =>
        KuiTestAdminResults.describeConfigs(
          JMap.of(brokerResource, KafkaFuture.completedFuture(brokerConfig))
        )
      case ("describeAcls", _) =>
        KuiTestAdminResults.describeAcls(JList.of())
      case ("describeLogDirs", _) =>
        KuiTestAdminResults.describeLogDirs(
          JMap.of(Integer.valueOf(1), KafkaFuture.completedFuture(emptyLogDirMap))
        )
      case ("describeMetadataQuorum", _) =>
        KuiTestAdminResults.describeMetadataQuorum(new UnsupportedVersionException("zk cluster"))
    }

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(calls, (_, call) => call(admin))
      features <- KafkaClusterAdmin[IO](pool).capabilities(connection())
      made <- calls.get
    } yield {
      assert(features.isTotal)
      assertEquals(made.count(_ == "describeCluster"), 1, s"redundant describeCluster calls: $made")
      assertEquals(made.count(_ == "describeConfigs"), 1, s"redundant describeConfigs calls: $made")
      assertEquals(made.count(_ == "describeFeatures"), 1, s"unexpected describeFeatures calls: $made")
      assert(features.has(ClusterFeature.ProducersAndTransactions), features.toString)
      assert(features.absent.contains(ClusterFeature.TieredStorage), features.toString)
      assert(features.has(ClusterFeature.TopicDeletion), features.toString)
      assert(features.has(ClusterFeature.AclManagement), features.toString)
      assert(features.has(ClusterFeature.AclEdit), features.toString)
      assert(features.has(ClusterFeature.LogDirs), features.toString)
      assert(features.absent.contains(ClusterFeature.KRaftQuorum), features.toString)
    }
  }

  test("capabilitiesBoundsSlowPrerequisiteCallsByProbeTimeout") {
    val node1 = new Node(1, "b1", 9092)
    val conn = connection(requestTimeout = 30.seconds, apiTimeout = 60.seconds)
    val budget = CapabilityProbe.probeTimeout(conn.admin)

    val admin = adminWith {
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(
          JList.of(node1),
          node1,
          "cluster-1",
          JSet.of(AclOperation.ALTER)
        )
      case ("describeAcls", _) =>
        KuiTestAdminResults.describeAcls(JList.of())
      case ("describeLogDirs", _) =>
        KuiTestAdminResults.describeLogDirs(
          JMap.of(Integer.valueOf(1), KafkaFuture.completedFuture(emptyLogDirMap))
        )
      case ("describeMetadataQuorum", _) =>
        KuiTestAdminResults.describeMetadataQuorum(new UnsupportedVersionException("zk cluster"))
    }

    val program = for {
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(
        calls,
        (op, call) =>
          if op == "describeFeatures" || op == "describeConfigs" then IO.sleep(1.hour)
          else call(admin)
      )
      features <- KafkaClusterAdmin[IO](pool).capabilities(conn)
      made <- calls.get
    } yield (features, made)

    TestControl.executeEmbed(program.timed).map { case (elapsed, (features, made)) =>
      assertEquals(elapsed, budget * 2)
      assert(features.isTotal)
      assert(features.unknown.contains(ClusterFeature.TopicDeletion), features.toString)
      assert(features.unknown.contains(ClusterFeature.ProducersAndTransactions), features.toString)
      assert(features.has(ClusterFeature.AclManagement), features.toString)
      assert(features.has(ClusterFeature.LogDirs), features.toString)
      assertEquals(made.count(_ == "describeCluster"), 1)
    }
  }

  // ---------------------------------------------------------------- describeQuorum

  test("describeQuorumYieldsNoneRatherThanFailingWhenTheQuorumFutureCompletesWithNull") {
    val admin = adminWith { case ("describeMetadataQuorum", _) =>
      KuiTestAdminResults.describeMetadataQuorumCompleted(null)
    }

    KafkaClusterAdmin[IO](StubAdmin.pool(admin))
      .describeQuorum(connection())
      .map(result => assertEquals(result, Right(None)))
  }

  test("describeQuorumConvertsAReportedQuorumAndDropsNeverFetchedSentinels") {
    val quorum = KuiTestAdminResults.quorumInfo(
      leaderId = 1,
      leaderEpoch = 7L,
      highWatermark = 100L,
      voters = JList.of(
        KuiTestAdminResults.replicaState(1, 100L, 1_000L, 1_000L),
        KuiTestAdminResults.replicaState(2, 90L, -1L, -1L)
      ),
      observers = JList.of()
    )
    val admin = adminWith { case ("describeMetadataQuorum", _) =>
      KuiTestAdminResults.describeMetadataQuorumCompleted(quorum)
    }

    KafkaClusterAdmin[IO](StubAdmin.pool(admin))
      .describeQuorum(connection())
      .map(result =>
        assertEquals(
          result,
          Right(
            Some(
              QuorumInfo(
                leaderId = broker1,
                leaderEpoch = 7L,
                highWatermark = 100L,
                voters = List(
                  QuorumVoter(broker1, 100L, Some(1_000L), Some(1_000L)),
                  QuorumVoter(broker2, 90L, None, None)
                ),
                observers = Nil
              )
            )
          )
        )
      )
  }

  test("describeQuorumTreatsAnUnsupportedBrokerAsAbsentQuorum") {
    val cases: List[Throwable] = List(
      new UnsupportedVersionException("zk cluster"),
      new InvalidRequestException("MSK Serverless"),
      new CompletionException(new InvalidRequestException("wrapped MSK Serverless"))
    )

    cases.foldLeft(IO.unit) { (acc, failure) =>
      acc >> {
        val admin = adminWith { case ("describeMetadataQuorum", _) =>
          KuiTestAdminResults.describeMetadataQuorum(failure)
        }

        KafkaClusterAdmin[IO](StubAdmin.pool(admin))
          .describeQuorum(connection())
          .map(result => assertEquals(result, Right(None), clue = failure.toString))
      }
    }
  }

  test("describeQuorumReturnsNoneWhenLeaderIdIsNegativeDuringKraftElection") {
    List(-1, -2, Int.MinValue).foldLeft(IO.unit) { (acc, negativeLeaderId) =>
      acc >> {
        val quorum = KuiTestAdminResults.quorumInfo(
          leaderId = negativeLeaderId,
          leaderEpoch = 7L,
          highWatermark = 100L,
          voters = JList.of(
            KuiTestAdminResults.replicaState(1, 100L, 1_000L, 1_000L),
            KuiTestAdminResults.replicaState(2, 95L, 900L, 900L)
          ),
          observers = JList.of()
        )
        val admin = adminWith { case ("describeMetadataQuorum", _) =>
          KuiTestAdminResults.describeMetadataQuorumCompleted(quorum)
        }

        KafkaClusterAdmin[IO](StubAdmin.pool(admin))
          .describeQuorum(connection())
          .map(result => assertEquals(result, Right(None)))
      }
    }
  }

  test("describeQuorumDropsVotersAndObserversWithNegativeReplicaIds") {
    val quorum = KuiTestAdminResults.quorumInfo(
      leaderId = 1,
      leaderEpoch = 7L,
      highWatermark = 100L,
      voters = JList.of(
        KuiTestAdminResults.replicaState(1, 100L, 1_000L, 1_000L),
        KuiTestAdminResults.replicaState(-1, 50L, 500L, 500L)
      ),
      observers = JList.of(
        KuiTestAdminResults.replicaState(-2, 40L, 400L, 400L),
        KuiTestAdminResults.replicaState(2, 90L, 800L, 800L)
      )
    )
    val admin = adminWith { case ("describeMetadataQuorum", _) =>
      KuiTestAdminResults.describeMetadataQuorumCompleted(quorum)
    }

    KafkaClusterAdmin[IO](StubAdmin.pool(admin))
      .describeQuorum(connection())
      .map(result =>
        assertEquals(
          result,
          Right(
            Some(
              QuorumInfo(
                leaderId = broker1,
                leaderEpoch = 7L,
                highWatermark = 100L,
                voters = List(QuorumVoter(broker1, 100L, Some(1_000L), Some(1_000L))),
                observers = List(QuorumVoter(broker2, 90L, Some(800L), Some(800L)))
              )
            )
          )
        )
      )
  }

  test("describeClusterCancelsPendingSiblingFuturesWhenNodesFutureFails") {
    for {
      pendingController <- IO(new KafkaFutureImpl[Node]())
      pendingClusterId <- IO(new KafkaFutureImpl[String]())
      pendingOps <- IO(new KafkaFutureImpl[JSet[AclOperation]]())
      admin = adminWith { case ("describeCluster", _) =>
        KuiTestAdminResults.describeClusterFutures(
          KuiTestAdminResults.failed[java.util.Collection[Node]](new TimeoutException("nodes timed out")),
          pendingController,
          pendingClusterId,
          pendingOps
        )
      }
      outcome <- KafkaClusterAdmin[IO](StubAdmin.pool(admin)).describeCluster(connection())
      controllerCancelled <- IO(pendingController.isCancelled)
      clusterIdCancelled <- IO(pendingClusterId.isCancelled)
      opsCancelled <- IO(pendingOps.isCancelled)
    } yield {
      assertEquals(outcome, Left(InfrastructureError.Timeout("describeCluster", 60000L)))
      assert(controllerCancelled, "pending controller future was not cancelled on nodes failure")
      assert(clusterIdCancelled, "pending clusterId future was not cancelled on nodes failure")
      assert(opsCancelled, "pending authorizedOperations future was not cancelled on nodes failure")
    }
  }

  // ---------------------------------------------------------------- describeCluster downgrades

  test("describeClusterRetriesWithoutAuthorizedOperationsOnPre23UnsupportedVersion") {
    val node1 = new Node(1, "b1", 9092)
    val seenFlags = new CopyOnWriteArrayList[Boolean]()

    val admin = adminWith { case ("describeCluster", (opts: DescribeClusterOptions) :: Nil) =>
      val includeOps = opts.includeAuthorizedOperations()
      val _ = seenFlags.add(includeOps)
      if includeOps then
        KuiTestAdminResults.describeClusterFutures(
          KuiTestAdminResults.failed[java.util.Collection[Node]](
            new UnsupportedVersionException("pre-2.3 broker")
          ),
          KuiTestAdminResults.failed[Node](new UnsupportedVersionException("pre-2.3 broker")),
          KuiTestAdminResults.failed[String](new UnsupportedVersionException("pre-2.3 broker")),
          KuiTestAdminResults.failed[JSet[AclOperation]](
            new UnsupportedVersionException("pre-2.3 broker")
          )
        )
      else KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-pre23", null)
    }

    for {
      logger <- FakeStructuredLogger[IO]
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(calls, (_, call) => call(admin))
      result <- KafkaClusterAdmin[IO](pool, Some(logger)).describeCluster(connection())
      made <- calls.get
      logs <- logger.entries
    } yield {
      assertEquals(made, List("describeCluster", "describeCluster"))
      assertEquals(seenFlags.asScala.toList, List(true, false))
      assertEquals(
        result,
        Right(
          ClusterDescription(
            kafkaClusterId = Some(KafkaClusterId.unsafe("cluster-pre23")),
            controller = Some(KafkaNode(broker1, "b1", 9092, None)),
            nodes = List(KafkaNode(broker1, "b1", 9092, None)),
            authorizedOperations = None
          )
        )
      )
      assert(
        logs.exists(e => e.level == "debug" && e.message.contains("does not support authorized operations")),
        s"expected debug downgrade log, got $logs"
      )
    }
  }

  test("describeClusterRetriesWithoutAuthorizedOperationsOnInvalidRequestException") {
    val node1 = new Node(1, "b1", 9092)
    val failures: List[Throwable] = List(
      new InvalidRequestException("MSK Serverless"),
      new CompletionException(new InvalidRequestException("wrapped MSK Serverless"))
    )

    failures.foldLeft(IO.unit) { (acc, failure) =>
      acc >> {
        val seenFlags = new CopyOnWriteArrayList[Boolean]()
        val admin = adminWith { case ("describeCluster", (opts: DescribeClusterOptions) :: Nil) =>
          val includeOps = opts.includeAuthorizedOperations()
          val _ = seenFlags.add(includeOps)
          if includeOps then
            KuiTestAdminResults.describeClusterFutures(
              KuiTestAdminResults.failed[java.util.Collection[Node]](failure),
              KuiTestAdminResults.failed[Node](failure),
              KuiTestAdminResults.failed[String](failure),
              KuiTestAdminResults.failed[JSet[AclOperation]](failure)
            )
          else KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-msk", null)
        }

        for {
          logger <- FakeStructuredLogger[IO]
          calls <- Ref.of[IO, List[String]](Nil)
          pool = recordingPool(calls, (_, call) => call(admin))
          result <- KafkaClusterAdmin[IO](pool, Some(logger)).describeCluster(connection())
          made <- calls.get
          logs <- logger.entries
        } yield {
          assertEquals(made, List("describeCluster", "describeCluster"), failure.toString)
          assertEquals(seenFlags.asScala.toList, List(true, false), failure.toString)
          assertEquals(
            result,
            Right(
              ClusterDescription(
                kafkaClusterId = Some(KafkaClusterId.unsafe("cluster-msk")),
                controller = Some(KafkaNode(broker1, "b1", 9092, None)),
                nodes = List(KafkaNode(broker1, "b1", 9092, None)),
                authorizedOperations = None
              )
            )
          )
          assert(
            logs.exists(e =>
              e.level == "debug" && e.message.contains("does not support authorized operations")
            ),
            s"expected debug downgrade log, got $logs"
          )
        }
      }
    }
  }

  test("describeClusterDoesNotRetryOnNonUnsupportedFailure") {
    val admin = adminWith { case ("describeCluster", _) =>
      KuiTestAdminResults.describeClusterFutures(
        KuiTestAdminResults.failed[java.util.Collection[Node]](new BrokerNotAvailableException("down")),
        KafkaFuture.completedFuture(null),
        KafkaFuture.completedFuture(null),
        KafkaFuture.completedFuture(null)
      )
    }

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      pool = recordingPool(calls, (_, call) => call(admin))
      result <- KafkaClusterAdmin[IO](pool).describeCluster(connection())
      made <- calls.get
    } yield {
      assertEquals(made, List("describeCluster"))
      assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
    }
  }

  // ---------------------------------------------------------------- version

  test("versionResolvesKnownMetadataVersionFeatureWithoutFallingBackToBrokerConfig") {
    val admin = adminWith { case ("describeFeatures", _) =>
      KuiTestAdminResults.describeFeatures(
        JMap.of("metadata.version", new FinalizedVersionRange(21.toShort, 21.toShort))
      )
    }

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      logger <- FakeStructuredLogger[IO]
      pool = recordingPool(calls, (_, call) => call(admin))
      result <- KafkaClusterAdmin[IO](pool, Some(logger)).version(connection())
      made <- calls.get
      logs <- logger.entries
    } yield {
      assertEquals(made, List("describeFeatures"))
      assertEquals(
        result,
        Right(BrokerVersion(Some(KafkaVersion(3, 9, 0)), Some("level 21"), VersionSource.Features))
      )
      assert(logs.exists(e => e.level == "info" && e.message.contains("3.9")), logs.toString)
      assert(!logs.exists(_.level == "warn"), s"unexpected WARN log: $logs")
    }
  }

  test("versionFloorsAboveTableMetadataLevelAndLogsWarnWithoutFallingBack") {
    val futureLevel: Short = (MetadataVersions.highestKnownLevel + 5).toShort
    val expectedFloor = MetadataVersions.table(MetadataVersions.highestKnownLevel)

    val admin = adminWith { case ("describeFeatures", _) =>
      KuiTestAdminResults.describeFeatures(
        JMap.of("metadata.version", new FinalizedVersionRange(futureLevel, futureLevel))
      )
    }

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      logger <- FakeStructuredLogger[IO]
      pool = recordingPool(calls, (_, call) => call(admin))
      result <- KafkaClusterAdmin[IO](pool, Some(logger)).version(connection())
      made <- calls.get
      logs <- logger.entries
    } yield {
      assertEquals(made, List("describeFeatures"))
      assertEquals(
        result,
        Right(
          BrokerVersion(Some(expectedFloor), Some(s"level $futureLevel"), VersionSource.FeaturesAtLeast)
        )
      )
      assert(
        logs.exists(e =>
          e.level == "warn" &&
            e.message.contains(s"level $futureLevel") &&
            e.message.contains("newer than this build of KUI knows about")
        ),
        s"expected WARN for future metadata.version, got $logs"
      )
      assert(logs.exists(e => e.level == "info" && e.message.contains(expectedFloor.render)), logs.toString)
    }
  }

  test("versionFallsBackToLowestBrokerConfigOnPre30ClusterWhenControllerIsAbsent") {
    val node1 = new Node(1, "b1", 9092)
    val node2 = new Node(2, "b2", 9092)
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val broker1Config = new Config(JList.of(new JConfigEntry("inter.broker.protocol.version", "3.5-IV2")))

    val admin = adminWith {
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeaturesFailed(new UnsupportedVersionException("pre-3.0"))
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(JList.of(node2, node1), null, "cluster-zk", null)
      case ("describeConfigs", (resources: java.util.Collection[?]) :: _) =>
        assertEquals(resources.asScala.toList, List[Any](broker1Resource))
        KuiTestAdminResults.describeConfigs(
          JMap.of(broker1Resource, KafkaFuture.completedFuture(broker1Config))
        )
    }

    for {
      calls <- Ref.of[IO, List[String]](Nil)
      logger <- FakeStructuredLogger[IO]
      pool = recordingPool(calls, (_, call) => call(admin))
      result <- KafkaClusterAdmin[IO](pool, Some(logger)).version(connection())
      made <- calls.get
      logs <- logger.entries
    } yield {
      assertEquals(made, List("describeFeatures", "describeCluster", "describeConfigs"))
      assertEquals(
        result,
        Right(
          BrokerVersion(Some(KafkaVersion(3, 5, 0)), Some("3.5-IV2"), VersionSource.InterBrokerProtocol)
        )
      )
      assert(logs.exists(e => e.level == "info" && e.message.contains("3.5")), logs.toString)
      assert(!logs.exists(_.level == "warn"), s"unexpected WARN log: $logs")
    }
  }

  test("versionFallsBackWhenMetadataVersionFeatureIsAbsentAndWarnsWhenBelowMinimum") {
    val node1 = new Node(1, "b1", 9092)
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val broker1Config = new Config(JList.of(new JConfigEntry("inter.broker.protocol.version", "2.7")))

    val admin = adminWith {
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeatures(JMap.of())
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-27", null)
      case ("describeConfigs", _) =>
        KuiTestAdminResults.describeConfigs(
          JMap.of(broker1Resource, KafkaFuture.completedFuture(broker1Config))
        )
    }

    for {
      logger <- FakeStructuredLogger[IO]
      result <- KafkaClusterAdmin[IO](StubAdmin.pool(admin), Some(logger)).version(connection())
      logs <- logger.entries
    } yield {
      assertEquals(
        result,
        Right(BrokerVersion(Some(KafkaVersion(2, 7, 0)), Some("2.7"), VersionSource.InterBrokerProtocol))
      )
      assertEquals(result.toOption.flatMap(_.meetsMinimum), Some(false))
      assert(
        logs.exists(e => e.level == "warn" && e.message.contains("below the supported minimum")),
        s"expected below-minimum WARN log, got $logs"
      )
    }
  }

  test("versionReturnsUnknownWhenBrokerConfigDowngradesOnManagedService") {
    val node1 = new Node(1, "b1", 9092)
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")

    val admin = adminWith {
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeaturesFailed(new UnsupportedVersionException("no features"))
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-msk", null)
      case ("describeConfigs", _) =>
        KuiTestAdminResults.describeConfigs(
          JMap.of(broker1Resource, KuiTestAdminResults.failed[Config](new InvalidRequestException("msk")))
        )
    }

    KafkaClusterAdmin[IO](StubAdmin.pool(admin))
      .version(connection())
      .map(result => assertEquals(result, Right(BrokerVersion(None, None, VersionSource.Unknown))))
  }

  test("versionShortCircuitsOnReconnectClassFeaturesFailureWithoutFallback") {
    val failures: List[(Throwable, ErrorCode)] = List(
      new TimeoutException("timed out") -> ErrorCode.Timeout,
      new CompletionException(new BrokerNotAvailableException("down")) -> ErrorCode.UpstreamUnavailable,
      new SaslAuthenticationException("bad auth") -> ErrorCode.UpstreamAuth
    )

    failures.foldLeft(IO.unit) { case (acc, (failure, expectedCode)) =>
      acc >> {
        val admin = adminWith { case ("describeFeatures", _) =>
          KuiTestAdminResults.describeFeaturesFailed(failure)
        }
        for {
          calls <- Ref.of[IO, List[String]](Nil)
          pool = recordingPool(calls, (_, call) => call(admin))
          result <- KafkaClusterAdmin[IO](pool).version(connection(apiTimeout = 15.seconds))
          made <- calls.get
        } yield {
          assertEquals(made, List("describeFeatures"))
          assertEquals(result.left.map(_.code), Left(expectedCode))
        }
      }
    }
  }

  // ---------------------------------------------------------------- brokerConfigs

  test("brokerConfigsForwardsIncludeDocsAndConvertsEntries") {
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val broker1Config = new Config(JList.of(new JConfigEntry("delete.topic.enable", "true")))

    List(false, true).foldLeft(IO.unit) { (acc, includeDocs) =>
      acc >> {
        val admin = adminWith { case ("describeConfigs", _ :: (opts: DescribeConfigsOptions) :: Nil) =>
          assertEquals(opts.includeSynonyms(), true)
          assertEquals(opts.includeDocumentation(), includeDocs)
          KuiTestAdminResults.describeConfigs(
            JMap.of(broker1Resource, KafkaFuture.completedFuture(broker1Config))
          )
        }

        KafkaClusterAdmin[IO](StubAdmin.pool(admin))
          .brokerConfigs(connection(), broker1, includeDocs = includeDocs)
          .map {
            case Left(error) => fail(s"expected Right entries, got Left($error)")
            case Right(entries) =>
              assertEquals(entries.map(e => e.name -> e.value), List("delete.topic.enable" -> Some("true")))
          }
      }
    }
  }

  test("brokerConfigsDowngradesManagedServiceRefusalsToEmptyListAtDebugLevel") {
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val downgrades: List[Throwable] = List(
      new InvalidRequestException("MSK Serverless"),
      new UnknownTopicOrPartitionException("Azure Event Hubs"),
      new ClusterAuthorizationException("missing DESCRIBE_CONFIGS"),
      new CompletionException(new InvalidRequestException("wrapped downgrade"))
    )

    downgrades.foldLeft(IO.unit) { (acc, failure) =>
      acc >> {
        val admin = adminWith { case ("describeConfigs", _) =>
          KuiTestAdminResults.describeConfigs(
            JMap.of(broker1Resource, KuiTestAdminResults.failed[Config](failure))
          )
        }

        for {
          logger <- FakeStructuredLogger[IO]
          result <- KafkaClusterAdmin[IO](StubAdmin.pool(admin), Some(logger))
            .brokerConfigs(connection(), broker1, includeDocs = false)
          logs <- logger.entries
        } yield {
          assertEquals(result, Right(Nil))
          assert(
            logs.exists(e =>
              e.level == "debug" && e.message.contains("does not expose broker configuration")
            ),
            s"expected debug log for $failure, got $logs"
          )
          assert(!logs.exists(e => e.level == "warn" || e.level == "error"), s"unexpected warn/error: $logs")
        }
      }
    }
  }

  test("brokerConfigsMapsNonDowngradeFailuresToLeft") {
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val conn = connection(apiTimeout = 33.seconds)
    val cases: List[(Throwable, InfrastructureError)] = List(
      new TimeoutException("timed out") -> InfrastructureError.Timeout("describeConfigs", 33000L),
      new BrokerNotAvailableException("down") ->
        InfrastructureError.Unreachable("kafka", "the broker is not available for describeConfigs"),
      new SaslAuthenticationException("bad creds") -> InfrastructureError.AuthFailed("kafka")
    )

    cases.foldLeft(IO.unit) { case (acc, (failure, expected)) =>
      acc >> {
        val admin = adminWith { case ("describeConfigs", _) =>
          KuiTestAdminResults.describeConfigs(
            JMap.of(broker1Resource, KuiTestAdminResults.failed[Config](failure))
          )
        }

        KafkaClusterAdmin[IO](StubAdmin.pool(admin))
          .brokerConfigs(conn, broker1, includeDocs = false)
          .map(result => assertEquals(result, Left(expected)))
      }
    }
  }

  test("failing logger does not break capabilities, version, or downgrade paths") {
    val failingLog = new FailingStructuredLogger[IO](new IllegalStateException("disk full"))
    val node1 = new Node(1, "b1", 9092)
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val seenOpsFlags = new CopyOnWriteArrayList[Boolean]()

    val admin = adminWith {
      case ("describeCluster", (opts: DescribeClusterOptions) :: Nil) =>
        val includeOps = opts.includeAuthorizedOperations()
        val _ = seenOpsFlags.add(includeOps)
        if includeOps then
          KuiTestAdminResults.describeClusterFutures(
            KuiTestAdminResults.failed[java.util.Collection[Node]](
              new UnsupportedVersionException("pre-2.3")
            ),
            KuiTestAdminResults.failed[Node](new UnsupportedVersionException("pre-2.3")),
            KuiTestAdminResults.failed[String](new UnsupportedVersionException("pre-2.3")),
            KuiTestAdminResults.failed[JSet[AclOperation]](new UnsupportedVersionException("pre-2.3"))
          )
        else KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-1", null)
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeatures(
          JMap.of("metadata.version", new FinalizedVersionRange(21.toShort, 21.toShort))
        )
      case ("describeConfigs", _) =>
        KuiTestAdminResults.describeConfigs(
          JMap.of(broker1Resource, KuiTestAdminResults.failed[Config](new InvalidRequestException("msk")))
        )
      case ("describeAcls", _) =>
        KuiTestAdminResults.describeAcls(JList.of())
      case ("describeLogDirs", _) =>
        KuiTestAdminResults.describeLogDirs(
          JMap.of(Integer.valueOf(1), KafkaFuture.completedFuture(emptyLogDirMap))
        )
      case ("describeMetadataQuorum", _) =>
        KuiTestAdminResults.describeMetadataQuorum(new ClusterAuthorizationException("denied"))
    }

    val unreachableAdmin = adminWith { case ("describeCluster", _) =>
      KuiTestAdminResults.describeClusterFutures(
        KuiTestAdminResults.failed[java.util.Collection[Node]](new BrokerNotAvailableException("down")),
        KafkaFuture.completedFuture(null),
        KafkaFuture.completedFuture(null),
        KafkaFuture.completedFuture(null)
      )
    }

    val clusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(admin), Some(failingLog))
    val unreachableClusterAdmin = KafkaClusterAdmin[IO](StubAdmin.pool(unreachableAdmin), Some(failingLog))

    for {
      described <- clusterAdmin.describeCluster(connection())
      ver <- clusterAdmin.version(connection())
      configs <- clusterAdmin.brokerConfigs(connection(), broker1, includeDocs = false)
      quorum <- clusterAdmin.describeQuorum(connection())
      probed <- clusterAdmin.capabilities(connection())
      unprobed <- unreachableClusterAdmin.capabilities(connection())
    } yield {
      assert(described.isRight, s"describeCluster downgrade failed under failing logger: $described")
      assertEquals(
        ver,
        Right(BrokerVersion(Some(KafkaVersion(3, 9, 0)), Some("level 21"), VersionSource.Features))
      )
      assertEquals(configs, Right(Nil))
      assertEquals(quorum, Right(None))
      assert(probed.isTotal, s"capabilities failed to stay total: $probed")
      assertEquals(unprobed.unknown, ClusterFeature.all)
    }
  }

  test("version announcement sanitizes and bounds untrusted broker-supplied raw version strings") {
    val node1 = new Node(1, "b1", 9092)
    val broker1Resource = new ConfigResource(ConfigResource.Type.BROKER, "1")
    val maliciousRaw = "3.9\r\nFAKE LOG LINE\u001b[31m\u2028\u2029-" + ("v" * 200)
    val broker1Config = new Config(JList.of(new JConfigEntry("inter.broker.protocol.version", maliciousRaw)))

    val admin = adminWith {
      case ("describeFeatures", _) =>
        KuiTestAdminResults.describeFeaturesFailed(new UnsupportedVersionException("pre-3.0"))
      case ("describeCluster", _) =>
        KuiTestAdminResults.describeCluster(JList.of(node1), node1, "cluster-1", null)
      case ("describeConfigs", _) =>
        KuiTestAdminResults.describeConfigs(
          JMap.of(broker1Resource, KafkaFuture.completedFuture(broker1Config))
        )
    }

    for {
      logger <- FakeStructuredLogger[IO]
      result <- KafkaClusterAdmin[IO](StubAdmin.pool(admin), Some(logger)).version(connection())
      logs <- logger.entries
    } yield {
      assertEquals(result.map(_.raw), Right(Some(maliciousRaw)))
      val infoLogs = logs.filter(_.level == "info")
      assertEquals(infoLogs.size, 1, logs.toString)
      val msg = infoLogs.head.message
      assert(!msg.contains('\r') && !msg.contains('\n') && !msg.contains('\u001b'), msg)
      assert(!msg.contains('\u2028') && !msg.contains('\u2029'), msg)
      assert(msg.contains("\\r\\n") && msg.contains("\\u001b") && msg.contains("\\u2028"), msg)
      assert(msg.contains(s"(${maliciousRaw.length} chars)"), msg)
    }
  }
}
