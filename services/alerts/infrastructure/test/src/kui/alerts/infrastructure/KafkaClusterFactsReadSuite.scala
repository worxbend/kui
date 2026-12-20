package kui.alerts.infrastructure

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.LinkedHashMap

import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
import org.apache.kafka.clients.admin.{Admin, KuiAlertsAdminResults, TopicDescription, TopicListing}
import org.apache.kafka.common.errors.{
  TimeoutException,
  TopicAuthorizationException,
  UnknownTopicOrPartitionException
}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, TopicPartitionInfo, Uuid}
import org.typelevel.log4cats.StructuredLogger

import kui.alerts.domain.{FactReading, LogDirectoryFact, PartitionFacts}
import kui.kafka.admin.{ClusterAdmin, ClusterDescription, GroupAdmin, GroupListingResult, KafkaNode, LogDir}
import kui.kafka.{AdminClientPool, AdminMetrics, BatchResult, ClientId, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{BrokerId, ClusterId}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** `KafkaClusterFacts`' topic sweep, against the real `AdminClientPool` and a fake `Admin`.
  *
  * ==What the read path owes the pool==
  *
  * The pool replaces a client only when a call made through it *fails* with a reconnect-class error, and it
  * measures a call by how it ended. The sweep used to catch every per-topic failure inside `pool.run` and
  * turn it into "not described", so a client whose connection had gone answered every pass with a sweep that
  * merely looked incomplete: the pool never saw a failure, never invalidated the dead generation, and its
  * metric recorded a success. These cases run the real pool so that what it does with the outcome is the
  * thing asserted, not a recording of what the adapter asked it to do.
  *
  * ==What the domain is owed, unchanged==
  *
  * Either way the sweep is *read* and marked incomplete — `AdminBatch.chunked` turns a raised chunk into
  * skips — so `AlertRules` refuses to count it exactly as it did before. Only the pool's view changed.
  */
final class KafkaClusterFactsReadSuite extends KuiIOSuite {

  private val id: ClusterId = ClusterId.unsafe("prod")

  private val connection: ClusterConnection = ClusterConnection(
    id = id,
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def node(broker: Int): Node = new Node(broker, s"broker-$broker.example", 9092)

  /** One partition led by broker 1 and fully in sync, so a described topic counts zero of both. */
  private def description(name: String): TopicDescription =
    new TopicDescription(
      name,
      false,
      List(
        new TopicPartitionInfo(0, node(1), List(node(1), node(2)).asJava, List(node(1), node(2)).asJava)
      ).asJava
    )

  /** A Kafka `Admin` answering the two calls a sweep makes and refusing every other one loudly. */
  private def admin(
      names: List[String],
      describe: java.util.Map[String, KafkaFuture[TopicDescription]]
  ): Admin = {
    val handler: InvocationHandler = (_: Any, method: Method, _: Array[AnyRef]) =>
      method.getName match {
        case "listTopics" =>
          KuiAlertsAdminResults.listTopics(
            names.map(name => name -> new TopicListing(name, Uuid.randomUuid(), false)).toMap.asJava
          )
        // Every fixture here is one chunk, so the whole map is the answer, in the fixture's own order: the
        // cancellation case depends on which future the sweep awaits first.
        case "describeTopics" => KuiAlertsAdminResults.describeTopics(describe)
        case "toString" => "AlertsSweepAdmin"
        case "hashCode" => Integer.valueOf(System.identityHashCode(describe))
        case "equals" => java.lang.Boolean.FALSE
        case other => throw new UnsupportedOperationException(s"this Admin does not answer '$other'")
      }

    Proxy.newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler).asInstanceOf[Admin]
  }

  /** The two other ports `read` consults, refusing. Their rules are not under test here; a refusal keeps them
    * from touching the pool, so every round trip the pool sees is the sweep's.
    */
  private def refusing[P](port: Class[P]): P = {
    val refusal: Either[KuiError, Nothing] =
      Left(InfrastructureError.Unreachable("kafka-admin", "not under test"))
    val handler: InvocationHandler = (_: Any, method: Method, _: Array[AnyRef]) =>
      method.getName match {
        case "toString" => s"Refusing${port.getSimpleName}"
        case "hashCode" => Integer.valueOf(0)
        case "equals" => java.lang.Boolean.FALSE
        case _ => IO.pure(refusal)
      }

    Proxy.newProxyInstance(port.getClassLoader, Array(port), handler).asInstanceOf[P]
  }

  /** Every call the pool measured, by operation and outcome. */
  final private class RecordingMetrics(recorded: Ref[IO, List[(String, Boolean)]]) extends AdminMetrics[IO] {
    def timed[A](cluster: ClusterId, operation: String)(fa: IO[A]): IO[A] =
      fa.attempt.flatTap(outcome => recorded.update(_ :+ (operation -> outcome.isRight))).rethrow
  }

  /** What one sweep left behind: the reading, how many clients the pool had to build to make one more call
    * afterwards, how the pool measured each call, and what was logged.
    */
  final private case class Swept(
      partitions: FactReading[PartitionFacts],
      clientsBuilt: Int,
      measured: List[(String, Boolean)],
      logger: FakeStructuredLogger[IO]
  )

  private def sweep(client: Admin): IO[Swept] =
    for {
      logger <- FakeStructuredLogger[IO]
      result <- sweepWithLogger(client, logger)
    } yield Swept(result._1, result._2, result._3, logger)

  private def sweepWithLogger(
      client: Admin,
      logger: StructuredLogger[IO]
  ): IO[(FactReading[PartitionFacts], Int, List[(String, Boolean)])] =
    for {
      built <- Ref.of[IO, Int](0)
      recorded <- Ref.of[IO, List[(String, Boolean)]](Nil)
      factory: AdminClientPool.Factory[IO] = (_: ClusterConnection, _: ClientId, _: ClientProperties) =>
        Resource.make(built.update(_ + 1).as(client))(_ => IO.unit)
      partitions <- AdminClientPool.resourceWith[IO](new RecordingMetrics(recorded), factory).use { pool =>
        val facts = new KafkaClusterFacts[IO](
          id,
          connection,
          refusing(classOf[ClusterAdmin[IO]]),
          refusing(classOf[GroupAdmin[IO]]),
          pool,
          logger
        )
        // One more call after the sweep: it reuses the client unless the sweep invalidated it.
        facts.read(id).map(_.partitions) <* pool.run(connection, "probe")(_ => IO.unit)
      }
      clients <- built.get
      measured <- recorded.get
    } yield (partitions, clients, measured)

  private def outcomesOf(measured: List[(String, Boolean)], operation: String): List[Boolean] =
    measured.collect { case (`operation`, succeeded) => succeeded }

  private def futures(
      entries: (String, KafkaFuture[TopicDescription])*
  ): java.util.Map[String, KafkaFuture[TopicDescription]] = {
    val ordered = new LinkedHashMap[String, KafkaFuture[TopicDescription]]()
    entries.foreach((name, future) => ordered.put(name, future))
    ordered
  }

  test("a sweep in which every topic answered is complete, and the pool keeps its client") {
    val client = admin(
      List("orders", "payments"),
      futures(
        "orders" -> KafkaFuture.completedFuture(description("orders")),
        "payments" -> KafkaFuture.completedFuture(description("payments"))
      )
    )

    sweep(client).map { swept =>
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = true)))
      assertEquals(swept.clientsBuilt, 1)
      assertEquals(outcomesOf(swept.measured, KafkaClusterFacts.DescribeTopics), List(true))
    }
  }

  test("a timeout on one topic invalidates the client generation and leaves the sweep incomplete") {
    // The connection, not the topic: the pool has to see it, replace the client, and measure a failure.
    // The domain still sees a sweep that was read and is incomplete, so the counting rules refuse to run.
    val client = admin(
      List("orders", "payments"),
      futures(
        "orders" -> KafkaFuture.completedFuture(description("orders")),
        "payments" -> KuiAlertsAdminResults.failed[TopicDescription](new TimeoutException("timed out"))
      )
    )

    sweep(client).map { swept =>
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assertEquals(swept.clientsBuilt, 2, "the dead generation must be replaced before the next call")
      assertEquals(outcomesOf(swept.measured, KafkaClusterFacts.DescribeTopics), List(false))
    }
  }

  test("a topic that no longer exists costs that topic alone, and the pool keeps its client") {
    // Deleted between the listing and the describe: an ordinary race on a busy cluster, and a fact about
    // one topic rather than about the connection.
    val client = admin(
      List("orders", "payments"),
      futures(
        "orders" -> KafkaFuture.completedFuture(description("orders")),
        "payments" ->
          KuiAlertsAdminResults.failed[TopicDescription](new UnknownTopicOrPartitionException("gone"))
      )
    )

    sweep(client).map { swept =>
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assertEquals(swept.clientsBuilt, 1)
      assertEquals(outcomesOf(swept.measured, KafkaClusterFacts.DescribeTopics), List(true))
    }
  }

  test("a topic the cluster will not describe is logged by its exception class and never its message") {
    // A broker's refusal text can name principals and ACLs. The class says what happened; the message is
    // the broker's, and it does not belong in KUI's log at a level anybody turns on.
    val client = admin(
      List("orders", "audit.internal"),
      futures(
        "orders" -> KafkaFuture.completedFuture(description("orders")),
        "audit.internal" ->
          KuiAlertsAdminResults.failed[TopicDescription](new TopicAuthorizationException("canary-acl-detail"))
      )
    )

    for {
      swept <- sweep(client)
      entries <- swept.logger.entries
    } yield {
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assertEquals(swept.clientsBuilt, 1)
      assert(entries.exists(_.message.contains("TopicAuthorizationException")), entries.mkString("\n"))
      assert(!entries.mkString("\n").contains("canary-acl-detail"), entries.mkString("\n"))
    }
  }

  test("a timeout early in a chunk cancels every future of that chunk still pending") {
    // Nobody will read them once the chunk has failed. Left pending they hold a slot on the admin client's
    // single I/O thread until the broker's own timeout fires, for every pass that meets a dead connection.
    val pendingPayments = new KafkaFutureImpl[TopicDescription]()
    val pendingAudit = new KafkaFutureImpl[TopicDescription]()
    val client = admin(
      List("orders", "payments", "audit"),
      futures(
        "orders" -> KuiAlertsAdminResults.failed[TopicDescription](new TimeoutException("timed out")),
        "payments" -> pendingPayments,
        "audit" -> pendingAudit
      )
    )

    sweep(client).map { swept =>
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assert(pendingPayments.isCancelled, "a future still pending when the chunk failed must be cancelled")
      assert(pendingAudit.isCancelled, "a future still pending when the chunk failed must be cancelled")
    }
  }

  test("a refused listing is unreadable rather than an empty, complete sweep") {
    val client = {
      val handler: InvocationHandler = (_: Any, method: Method, _: Array[AnyRef]) =>
        method.getName match {
          case "listTopics" => throw new TimeoutException("the listing timed out")
          case "toString" => "RefusingListAdmin"
          case "hashCode" => Integer.valueOf(1)
          case "equals" => java.lang.Boolean.FALSE
          case other => throw new UnsupportedOperationException(s"this Admin does not answer '$other'")
        }
      Proxy
        .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
        .asInstanceOf[Admin]
    }

    sweep(client).map { swept =>
      assertEquals(swept.partitions.failure.map(_.code), Some(ErrorCode.Timeout))
      assertEquals(swept.clientsBuilt, 2)
    }
  }

  test(
    "an incomplete group coordinator listing surfaces as an InfrastructureError matching isInfrastructure"
  ) {
    val emptyAdmin = admin(Nil, futures())
    val partialGroups: GroupAdmin[IO] = {
      val incomplete: Either[KuiError, GroupListingResult] = Right(
        GroupListingResult(
          groups = Nil,
          coordinatorFailures = List(SkipReason.Failed(ErrorCode.UpstreamUnavailable, "coordinator 2 down")),
          nonConsumerGroups = 0
        )
      )
      val handler: InvocationHandler = (_: Any, method: Method, _: Array[AnyRef]) =>
        method.getName match {
          case "listGroups" => IO.pure(incomplete)
          case "toString" => "PartialGroupsAdmin"
          case "hashCode" => Integer.valueOf(2)
          case "equals" => java.lang.Boolean.FALSE
          case other => throw new UnsupportedOperationException(s"unexpected GroupAdmin call '$other'")
        }
      Proxy
        .newProxyInstance(classOf[GroupAdmin[IO]].getClassLoader, Array(classOf[GroupAdmin[IO]]), handler)
        .asInstanceOf[GroupAdmin[IO]]
    }

    for {
      recorded <- Ref.of[IO, List[(String, Boolean)]](Nil)
      logger <- FakeStructuredLogger[IO]
      factory: AdminClientPool.Factory[IO] = (_: ClusterConnection, _: ClientId, _: ClientProperties) =>
        Resource.pure(emptyAdmin)
      rebalancing <- AdminClientPool.resourceWith[IO](new RecordingMetrics(recorded), factory).use { pool =>
        val facts = new KafkaClusterFacts[IO](
          id,
          connection,
          refusing(classOf[ClusterAdmin[IO]]),
          partialGroups,
          pool,
          logger
        )
        facts.read(id).map(_.rebalancingGroups)
      }
    } yield rebalancing match {
      case FactReading.Unreadable(error) =>
        assertEquals(error.code, ErrorCode.UpstreamUnavailable)
        assert(error.isInstanceOf[InfrastructureError], s"expected InfrastructureError, got $error")
        assertEquals(error.isInstanceOf[InfrastructureError], KuiError.isInfrastructure(error.code))
      case other => fail(s"expected FactReading.Unreadable, got $other")
    }
  }

  private def readDirectories(
      brokers: List[BrokerId],
      logDirsResult: Either[KuiError, BatchResult[BrokerId, List[LogDir]]]
  ): IO[FactReading[List[LogDirectoryFact]]] = {
    val emptyAdmin = admin(Nil, futures())
    val description: Either[KuiError, ClusterDescription] = Right(
      ClusterDescription(
        kafkaClusterId = None,
        controller = None,
        nodes = brokers.map(broker => KafkaNode(broker, s"broker-${broker.value}.example", 9092, None)),
        authorizedOperations = None
      )
    )
    val clusterAdmin: ClusterAdmin[IO] = {
      val handler: InvocationHandler = (_: Any, method: Method, _: Array[AnyRef]) =>
        method.getName match {
          case "describeCluster" => IO.pure(description)
          case "describeLogDirs" => IO.pure(logDirsResult)
          case "toString" => "StubClusterAdmin"
          case "hashCode" => Integer.valueOf(3)
          case "equals" => java.lang.Boolean.FALSE
          case other => throw new UnsupportedOperationException(s"unexpected ClusterAdmin call '$other'")
        }
      Proxy
        .newProxyInstance(
          classOf[ClusterAdmin[IO]].getClassLoader,
          Array(classOf[ClusterAdmin[IO]]),
          handler
        )
        .asInstanceOf[ClusterAdmin[IO]]
    }

    for {
      recorded <- Ref.of[IO, List[(String, Boolean)]](Nil)
      logger <- FakeStructuredLogger[IO]
      factory: AdminClientPool.Factory[IO] = (_: ClusterConnection, _: ClientId, _: ClientProperties) =>
        Resource.pure(emptyAdmin)
      reading <- AdminClientPool.resourceWith[IO](new RecordingMetrics(recorded), factory).use { pool =>
        val facts = new KafkaClusterFacts[IO](
          id,
          connection,
          clusterAdmin,
          refusing(classOf[GroupAdmin[IO]]),
          pool,
          logger
        )
        facts.read(id).map(_.logDirectories)
      }
    } yield reading
  }

  test("all-broker ACL refusal on describeLogDirs surfaces as Unreadable Forbidden, not Read(Nil)") {
    val b1 = BrokerId.unsafe(1)
    val b2 = BrokerId.unsafe(2)
    val skipped = BatchResult.allSkipped[BrokerId, List[LogDir]](
      Set(b1, b2),
      SkipReason.NotAuthorized("no DESCRIBE on cluster")
    )

    readDirectories(List(b1, b2), Right(skipped)).map {
      case FactReading.Unreadable(error: ApplicationError.Forbidden) =>
        assertEquals(error.code, ErrorCode.Forbidden)
        assert(error.message.contains(id.value), error.message)
      case other => fail(s"expected FactReading.Unreadable(Forbidden), got $other")
    }
  }

  test("all-broker UnsupportedVersionException on describeLogDirs surfaces as Unreadable Unsupported") {
    val b1 = BrokerId.unsafe(1)
    val b2 = BrokerId.unsafe(2)
    val skipped = BatchResult.allSkipped[BrokerId, List[LogDir]](
      Set(b1, b2),
      SkipReason.Unsupported("describeLogDirs")
    )

    readDirectories(List(b1, b2), Right(skipped)).map {
      case FactReading.Unreadable(error: ApplicationError.Unsupported) =>
        assertEquals(error.code, ErrorCode.Unsupported)
        assertEquals(error.feature, "describeLogDirs")
      case other => fail(s"expected FactReading.Unreadable(Unsupported), got $other")
    }
  }

  test("total-skip describeLogDirs preserves uniform Failed code and uses deterministic broker ordering") {
    val b1 = BrokerId.unsafe(1)
    val b2 = BrokerId.unsafe(2)
    val uniformTimeout = BatchResult[BrokerId, List[LogDir]](
      values = Map.empty,
      skipped = Map(
        b2 -> SkipReason.Failed(ErrorCode.Timeout, "broker 2 timed out"),
        b1 -> SkipReason.Failed(ErrorCode.Timeout, "broker 1 timed out")
      )
    )
    val mixed = BatchResult[BrokerId, List[LogDir]](
      values = Map.empty,
      skipped = Map(
        b2 -> SkipReason.Unsupported("describeLogDirs"),
        b1 -> SkipReason.NotAuthorized("no DESCRIBE on broker 1")
      )
    )

    for {
      timeoutReading <- readDirectories(List(b1, b2), Right(uniformTimeout))
      mixedReading <- readDirectories(List(b1, b2), Right(mixed))
    } yield {
      timeoutReading match {
        case FactReading.Unreadable(error) =>
          assertEquals(error.code, ErrorCode.Timeout)
          assert(error.isInstanceOf[InfrastructureError], s"expected InfrastructureError, got $error")
          assert(error.message.contains("broker 1 timed out"), error.message)
        case other => fail(s"expected FactReading.Unreadable(Timeout), got $other")
      }
      mixedReading match {
        case FactReading.Unreadable(error) =>
          assertEquals(error.code, ErrorCode.UpstreamUnavailable)
          assert(error.isInstanceOf[InfrastructureError], s"expected InfrastructureError, got $error")
          assert(error.message.contains("no DESCRIBE on broker 1"), error.message)
        case other => fail(s"expected FactReading.Unreadable(UpstreamUnavailable), got $other")
      }
    }
  }

  test("partial describeLogDirs success keeps readable brokers even when another broker is skipped") {
    val b1 = BrokerId.unsafe(1)
    val b2 = BrokerId.unsafe(2)
    val partial = BatchResult[BrokerId, List[LogDir]](
      values = Map(b1 -> List(LogDir("/var/lib/kafka", None, Some(1000L), Some(200L), Nil))),
      skipped = Map(b2 -> SkipReason.NotAuthorized("no DESCRIBE on broker 2"))
    )

    readDirectories(List(b1, b2), Right(partial)).map {
      case FactReading.Read(dirs) =>
        assertEquals(dirs, List(LogDirectoryFact(b1, "/var/lib/kafka", Some(80))))
      case other => fail(s"expected FactReading.Read, got $other")
    }
  }

  test(
    "a throwing sibling cancel(true) in describeChunk still cancels remaining futures without masking failure"
  ) {
    val cancelAttempts = new java.util.concurrent.atomic.AtomicInteger(0)
    val throwingCancel = new KafkaFutureImpl[TopicDescription]() {
      override def cancel(mayInterruptIfRunning: Boolean): Boolean = {
        val _ = cancelAttempts.incrementAndGet()
        throw new RuntimeException("cancel threw")
      }
    }
    val pendingAudit = new KafkaFutureImpl[TopicDescription]()
    val client = admin(
      List("orders", "payments", "audit"),
      futures(
        "orders" -> KuiAlertsAdminResults.failed[TopicDescription](new TimeoutException("timed out")),
        "payments" -> throwingCancel,
        "audit" -> pendingAudit
      )
    )

    sweep(client).map { swept =>
      assertEquals(swept.partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assertEquals(cancelAttempts.get(), 1)
      assert(pendingAudit.isCancelled, "sibling pending future must still be cancelled after throwing cancel")
      assertEquals(swept.clientsBuilt, 2)
      assertEquals(outcomesOf(swept.measured, KafkaClusterFacts.DescribeTopics), List(false))
    }
  }

  test("a failing debug logger on TopicAuthorizationException does not invalidate a healthy AdminClient") {
    val client = admin(
      List("orders", "audit.internal"),
      futures(
        "orders" -> KafkaFuture.completedFuture(description("orders")),
        "audit.internal" ->
          KuiAlertsAdminResults.failed[TopicDescription](new TopicAuthorizationException("denied"))
      )
    )
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("appender down"))

    sweepWithLogger(client, failingLogger).map { case (partitions, clientsBuilt, measured) =>
      assertEquals(partitions, FactReading.Read(PartitionFacts(0, 0, complete = false)))
      assertEquals(clientsBuilt, 1, "debug logging error must not invalidate a healthy AdminClient")
      assertEquals(outcomesOf(measured, KafkaClusterFacts.DescribeTopics), List(true))
    }
  }
}
