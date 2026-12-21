package kui.kafka.admin

import scala.jdk.CollectionConverters.*

import cats.effect.{Deferred, IO, Ref, Resource}
import org.apache.kafka.clients.admin.{
  ConsumerGroupDescription,
  KuiTestAdminResults,
  MemberAssignment as KafkaMemberAssignment,
  MemberDescription
}
import org.apache.kafka.common.acl.AclOperation
import org.apache.kafka.common.errors.{
  GroupAuthorizationException,
  GroupIdNotFoundException,
  TimeoutException
}
import org.apache.kafka.common.{
  GroupState as KafkaGroupState,
  GroupType,
  KafkaFuture,
  Node,
  TopicPartition as KafkaTopicPartition
}

import kui.kafka.{AdminClientPool, FakeAdminMetrics, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.InfrastructureError
import kui.kernel.group.{GroupProtocol, GroupState}
import kui.kernel.{ClusterId, GroupId, PartitionId, TopicName, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What a describe does with the three answers a real cluster gives: a group, a group that is not there, and
  * a group the caller may not see.
  *
  * The middle one is the port invariant. A broker newer than 2.4 throws `GroupIdNotFoundException` where an
  * older one answers with a dead group, and this suite is what proves the difference never leaves the
  * adapter.
  */
final class DescribeGroupsSuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val orders: GroupId = GroupId.unsafe("orders")
  private val ghost: GroupId = GroupId.unsafe("ghost")
  private val secret: GroupId = GroupId.unsafe("secret")

  private def partition(n: Int): KafkaTopicPartition = new KafkaTopicPartition("orders", n)

  private def kuiPartition(n: Int): TopicPartition =
    TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(n))

  private def member(
      id: String,
      held: Set[KafkaTopicPartition],
      target: Option[Set[KafkaTopicPartition]]
  ): MemberDescription =
    new MemberDescription(
      id,
      java.util.Optional.empty(),
      java.util.Optional.empty(),
      "client-1",
      "10.0.0.7",
      new KafkaMemberAssignment(held.asJava),
      java.util.Optional.ofNullable(target.map(t => new KafkaMemberAssignment(t.asJava)).orNull),
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )

  private def described(
      members: List[MemberDescription],
      groupType: GroupType,
      operations: java.util.Set[AclOperation] | Null
  ): ConsumerGroupDescription =
    new ConsumerGroupDescription(
      "orders",
      false,
      members.asJava,
      "range",
      groupType,
      KafkaGroupState.STABLE,
      new Node(1, "broker", 9092),
      operations,
      java.util.Optional.empty(),
      java.util.Optional.empty()
    )

  private def port(answers: Map[String, KafkaFuture[ConsumerGroupDescription]]) = {
    val result = KuiTestAdminResults.describeConsumerGroups(answers.asJava)
    KafkaGroupAdmin[IO](StubAdmin.pool(StubAdmin { case "describeConsumerGroups" => result }))
  }

  private def failed(failure: Throwable): KafkaFuture[ConsumerGroupDescription] =
    KuiTestAdminResults.failed[ConsumerGroupDescription](failure)

  /** A `KafkaFuture` that is already broken, which is what a per-group failure arrives as. */
  final private class KafkaFutureImplLike
      extends org.apache.kafka.common.internals.KafkaFutureImpl[ConsumerGroupDescription]

  test("a group that does not exist describes as a dead group, not an error") {
    port(Map("ghost" -> failed(new GroupIdNotFoundException("ghost"))))
      .describeGroups(
        connection,
        List(ghost),
        includeAuthorizedOperations = false
      )
      .map {
        case Right(result) =>
          val fabricated = result.values(ghost)
          assertEquals(fabricated.state, GroupState.Dead)
          assertEquals(fabricated.members, Nil)
          assertEquals(result.skipped, Map.empty[GroupId, SkipReason])
        case Left(error) => fail(s"the invariant was not applied: $error")
      }
  }

  test("a group the caller may not see costs its own row, not the batch") {
    val answers = Map(
      "orders" -> KafkaFuture.completedFuture(described(Nil, GroupType.CLASSIC, null)),
      "secret" -> failed(new GroupAuthorizationException("no DESCRIBE on secret"))
    )

    port(answers).describeGroups(connection, List(orders, secret), includeAuthorizedOperations = false).map {
      case Right(result) =>
        assert(result.values.contains(orders))
        assert(result.skipped.contains(secret))
        assertEquals(result.requested, Set(orders, secret))
      case Left(error) => fail(s"one unauthorized group failed the batch: $error")
    }
  }

  test("a classic member's assignment is read, and it is never mid-rebalance") {
    val answers = Map(
      "orders" -> KafkaFuture.completedFuture(
        described(List(member("m-1", Set(partition(0), partition(1)), None)), GroupType.CLASSIC, null)
      )
    )

    port(answers).describeGroups(connection, List(orders), includeAuthorizedOperations = false).map {
      case Right(result) =>
        val group = result.values(orders)
        assertEquals(group.protocol, GroupProtocol.Classic)
        assertEquals(group.members.head.assignment.partitions, Set(kuiPartition(0), kuiPartition(1)))
        assertEquals(group.members.head.targetAssignment, None)
        assertEquals(group.coordinator.map(_.host), Some("broker"))
      case Left(error) => fail(s"expected a description, got $error")
    }
  }

  test("a KIP-848 member moving somewhere else keeps its target assignment") {
    val answers = Map(
      "orders" -> KafkaFuture.completedFuture(
        described(
          List(member("m-1", Set(partition(0)), Some(Set(partition(0), partition(1))))),
          GroupType.CONSUMER,
          null
        )
      )
    )

    port(answers).describeGroups(connection, List(orders), includeAuthorizedOperations = false).map {
      case Right(result) =>
        val member = result.values(orders).members.head
        assert(member.isRebalancing)
        assertEquals(member.targetAssignment.map(_.partitions), Some(Set(kuiPartition(0), kuiPartition(1))))
      case Left(error) => fail(s"expected a description, got $error")
    }
  }

  test("no authorizer and an empty permission set stay different answers") {
    val withAcls = Map(
      "orders" -> KafkaFuture.completedFuture(
        described(Nil, GroupType.CLASSIC, java.util.Set.of[AclOperation]())
      )
    )
    val withoutAcls = Map("orders" -> KafkaFuture.completedFuture(described(Nil, GroupType.CLASSIC, null)))

    for {
      on <- port(withAcls).describeGroups(connection, List(orders), includeAuthorizedOperations = true)
      off <- port(withoutAcls).describeGroups(connection, List(orders), includeAuthorizedOperations = true)
    } yield {
      assertEquals(on.map(_.values(orders).authorizedOperations), Right(Some(Set.empty[GroupOperation])))
      assertEquals(off.map(_.values(orders).authorizedOperations), Right(None))
    }
  }

  test("describing nothing makes no call at all") {
    val exploding = KafkaGroupAdmin[IO](StubAdmin.pool(StubAdmin(PartialFunction.empty)))
    exploding.describeGroups(connection, Nil, includeAuthorizedOperations = false).map { result =>
      assertEquals(result.map(_.values.isEmpty), Right(true))
    }
  }

  test(
    "reconnect-class timeout invalidates the pooled client, records failure metrics, and reports apiTimeout"
  ) {
    val timedOut = KuiTestAdminResults.describeConsumerGroups(
      Map("orders" -> failed(new TimeoutException("broker stalled"))).asJava
    )
    val healthy = KuiTestAdminResults.describeConsumerGroups(
      Map("orders" -> KafkaFuture.completedFuture(described(Nil, GroupType.CLASSIC, null))).asJava
    )

    for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      metrics <- FakeAdminMetrics.create[IO]
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(
          created.updateAndGet(_ + 1).map { generation =>
            val result = if generation == 1 then timedOut else healthy
            StubAdmin { case "describeConsumerGroups" => result }
          }
        )(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        val admin = KafkaGroupAdmin[IO](pool)
        for {
          first <- admin.describeGroups(connection, List(orders), includeAuthorizedOperations = false)
          second <- admin.describeGroups(connection, List(orders), includeAuthorizedOperations = false)
        } yield (first, second)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
      recorded <- metrics.entries
    } yield {
      val (first, second) = outcomes
      assertEquals(
        first,
        Left(InfrastructureError.Timeout(GroupAdmin.Operation.Describe, connection.admin.apiTimeout.toMillis))
      )
      assert(first.left.exists(!_.message.contains("within 0ms")), first.toString)
      assert(second.isRight, second.toString)
      assertEquals(totalCreated, 2, "dead Admin client generation was not replaced")
      assertEquals(totalClosed, 2, "not every Admin client generation was closed")
      assertEquals(recorded.map(_.succeeded), List(false, true))
    }
  }

  test("non-positive groupChunkSize is clamped safely by AdminBatch.chunks") {
    val answers = Map(
      "orders" -> KafkaFuture.completedFuture(described(Nil, GroupType.CLASSIC, null))
    )
    val badChunkConn = connection.copy(admin = connection.admin.copy(groupChunkSize = 0))
    port(answers)
      .describeGroups(badChunkConn, List(orders), includeAuthorizedOperations = false)
      .map(result => assertEquals(result.map(_.values.keySet), Right(Set(orders))))
  }

  test("early non-suppressible failure cancels unawaited sibling describeGroups futures") {
    val serialConn = connection.copy(admin = connection.admin.copy(parallelism = 1))

    for {
      pendingGhost <- IO(new KafkaFutureImplLike)
      pendingSecret <- IO(new KafkaFutureImplLike)
      answers = Map(
        orders.value -> failed(new TimeoutException("orders timed out")),
        ghost.value -> (pendingGhost: KafkaFuture[ConsumerGroupDescription]),
        secret.value -> (pendingSecret: KafkaFuture[ConsumerGroupDescription])
      )
      outcome <- port(answers).describeGroups(
        serialConn,
        List(orders, ghost, secret),
        includeAuthorizedOperations = false
      )
      ghostCancelled <- IO(pendingGhost.isCancelled)
      secretCancelled <- IO(pendingSecret.isCancelled)
    } yield {
      assertEquals(
        outcome,
        Left(InfrastructureError.Timeout(GroupAdmin.Operation.Describe, serialConn.admin.apiTimeout.toMillis))
      )
      assert(ghostCancelled, "unawaited ghost future remained pending after early timeout")
      assert(secretCancelled, "unawaited secret future remained pending after early timeout")
    }
  }

  test("cancelling describeGroups mid-flight cancels all pending sibling group futures") {
    val serialConn = connection.copy(admin = connection.admin.copy(parallelism = 1))

    for {
      pendingOrders <- IO(new KafkaFutureImplLike)
      pendingGhost <- IO(new KafkaFutureImplLike)
      called <- Deferred[IO, Unit]
      result = KuiTestAdminResults.describeConsumerGroups(
        Map(
          orders.value -> (pendingOrders: KafkaFuture[ConsumerGroupDescription]),
          ghost.value -> (pendingGhost: KafkaFuture[ConsumerGroupDescription])
        ).asJava
      )
      admin = StubAdmin { case "describeConsumerGroups" =>
        import cats.effect.unsafe.implicits.global
        val _ = called.complete(()).unsafeRunSync()
        result
      }
      fiber <- KafkaGroupAdmin[IO](StubAdmin.pool(admin))
        .describeGroups(serialConn, List(orders, ghost), includeAuthorizedOperations = false)
        .start
      _ <- called.get
      _ <- fiber.cancel
      ordersCancelled <- IO(pendingOrders.isCancelled)
      ghostCancelled <- IO(pendingGhost.isCancelled)
    } yield {
      assert(ordersCancelled, "awaited orders future was not cancelled")
      assert(ghostCancelled, "unawaited sibling ghost future was not cancelled")
    }
  }

  test("describeGroups sanitizes and bounds GroupId in not-found debug logs") {
    val injectedRaw = "ghost\r\nFAKE DEBUG\u001b[31m\u2028\u2029-" + ("g" * 200)
    val injectedGroup = GroupId.unsafe(injectedRaw)
    val result = KuiTestAdminResults.describeConsumerGroups(
      Map(injectedRaw -> failed(new GroupIdNotFoundException(injectedRaw))).asJava
    )

    for {
      logger <- FakeStructuredLogger[IO]
      admin = KafkaGroupAdmin[IO](
        StubAdmin.pool(StubAdmin { case "describeConsumerGroups" => result }),
        Some(logger)
      )
      outcome <- admin.describeGroups(connection, List(injectedGroup), includeAuthorizedOperations = false)
      logs <- logger.entries
    } yield {
      outcome match {
        case Right(batch) =>
          assertEquals(batch.values.get(injectedGroup).map(_.state), Some(GroupState.Dead))
        case Left(error) => fail(s"expected fabricated dead group, got $error")
      }
      val debugLogs = logs.filter(_.level == "debug")
      assertEquals(debugLogs.size, 1, logs.toString)
      val msg = debugLogs.head.message
      assert(!msg.contains('\r') && !msg.contains('\n') && !msg.contains('\u001b'), msg)
      assert(!msg.contains('\u2028') && !msg.contains('\u2029'), msg)
      assert(msg.contains("\\r\\n") && msg.contains("\\u001b") && msg.contains("\\u2028"), msg)
      assert(msg.contains(s"(${injectedRaw.length} chars)"), msg)
    }
  }
}
