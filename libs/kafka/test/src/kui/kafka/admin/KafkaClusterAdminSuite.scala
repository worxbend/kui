package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.time.Instant
import java.util.{List as JList, Map as JMap, Set as JSet}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import org.apache.kafka.clients.admin.{
  Admin,
  Config,
  ConfigEntry as JConfigEntry,
  KuiTestAdminResults,
  LogDirDescription
}
import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.*
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node}

import kui.kafka.{AdminClientPool, SkipReason}
import kui.kernel.cluster.*
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{BrokerId, ClusterId}
import kui.testkit.KuiIOSuite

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
    val admin = adminWith { case ("describeMetadataQuorum", _) =>
      KuiTestAdminResults.describeMetadataQuorum(new UnsupportedVersionException("zk cluster"))
    }

    KafkaClusterAdmin[IO](StubAdmin.pool(admin))
      .describeQuorum(connection())
      .map(result => assertEquals(result, Right(None)))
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
}
