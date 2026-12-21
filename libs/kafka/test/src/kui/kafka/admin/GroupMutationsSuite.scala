package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.CopyOnWriteArrayList

import scala.jdk.CollectionConverters.*

import cats.effect.unsafe.implicits.global
import cats.effect.{IO, Ref, Resource}
import munit.ScalaCheckSuite
import org.apache.kafka.clients.admin.{
  Admin,
  AlterConsumerGroupOffsetsResult,
  DeleteConsumerGroupOffsetsResult,
  DeleteConsumerGroupsResult,
  KuiTestAdminResults
}
import org.apache.kafka.common.errors.*
import org.apache.kafka.common.protocol.Errors
import org.apache.kafka.common.{KafkaFuture, TopicPartition as KafkaTopicPartition}
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kafka.{AdminClientPool, FakeAdminMetrics, KafkaErrorMapper, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, GroupId, Offset, PartitionId, TopicName, TopicPartition}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** What the three mutations do, and — mostly — what they say when the cluster refuses.
  *
  * The refusal mapping is the substance. `KUI-INVALID-STATE` is true of every one of these and useful for
  * none: the operator wants to be told that the group still has members and that stopping its consumers is
  * the fix.
  */
final class GroupMutationsSuite extends ScalaCheckSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val orders: GroupId = GroupId.unsafe("orders")

  private def partition(n: Int): TopicPartition =
    TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(n))

  private def alterResult(failure: Option[Throwable]): AlterConsumerGroupOffsetsResult = {
    val outcome: KafkaFuture[java.util.Map[KafkaTopicPartition, Errors]] = failure match {
      case None =>
        KafkaFuture.completedFuture(Map.empty[KafkaTopicPartition, Errors].asJava)
      case Some(error) =>
        KuiTestAdminResults.failed[java.util.Map[KafkaTopicPartition, Errors]](error)
    }

    KuiTestAdminResults.alterConsumerGroupOffsets(outcome)
  }

  private def alterPort(failure: Option[Throwable]) =
    KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "alterConsumerGroupOffsets" => alterResult(failure) })
    )

  private def deleteOffsetsResult(
      partitions: Set[KafkaTopicPartition],
      failure: Option[Throwable]
  ): DeleteConsumerGroupOffsetsResult = {
    val outcome: KafkaFuture[java.util.Map[KafkaTopicPartition, Errors]] = failure match {
      case None =>
        KafkaFuture.completedFuture(partitions.iterator.map(_ -> Errors.NONE).toMap.asJava)
      case Some(error) =>
        KuiTestAdminResults.failed[java.util.Map[KafkaTopicPartition, Errors]](error)
    }

    KuiTestAdminResults.deleteConsumerGroupOffsets(outcome, partitions.asJava)
  }

  private def deleteOffsetsPort(
      partitions: Set[TopicPartition],
      failure: Option[Throwable]
  ) = {
    val kafkaPartitions = partitions.map(p => new KafkaTopicPartition(p.topic.value, p.partition.value))
    KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "deleteConsumerGroupOffsets" =>
        deleteOffsetsResult(kafkaPartitions, failure)
      })
    )
  }

  test("altering no offsets makes no call and is not a failure") {
    val exploding = KafkaGroupAdmin[IO](StubAdmin.pool(StubAdmin(PartialFunction.empty)))
    assertEquals(exploding.alterOffsets(connection, orders, Map.empty).unsafeRunSync(), Right(()))
  }

  test("altering offsets on an empty group succeeds") {
    val answer =
      alterPort(None)
        .alterOffsets(connection, orders, Map(partition(0) -> Offset.unsafe(12L)))
        .unsafeRunSync()
    assertEquals(answer, Right(()))
  }

  test("a group that still has members is refused with a code that names the remedy") {
    val answer = alterPort(Some(new GroupNotEmptyException("orders has 3 members")))
      .alterOffsets(connection, orders, Map(partition(0) -> Offset.unsafe(12L)))
      .unsafeRunSync()

    assertEquals(answer.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
    assert(answer.left.exists(_.message.contains("stop its consumers")))
  }

  test("a member id the coordinator does not recognise means the same thing: the group is live") {
    val answer = alterPort(Some(new UnknownMemberIdException("m-1")))
      .alterOffsets(connection, orders, Map(partition(0) -> Offset.unsafe(12L)))
      .unsafeRunSync()

    assertEquals(answer.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
  }

  test("deleting three groups where one refuses deletes two and reports the third") {
    val futures = Map(
      "orders" -> KafkaFuture.completedFuture(null.asInstanceOf[Void]),
      "audit" -> KafkaFuture.completedFuture(null.asInstanceOf[Void]),
      "live" -> KuiTestAdminResults.failed[Void](new GroupIdNotFoundException("live"))
    ).asJava

    val result = KuiTestAdminResults.deleteConsumerGroups(futures)

    val port = KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "deleteConsumerGroups" => result })
    )

    val answer = port
      .deleteGroups(connection, List(orders, GroupId.unsafe("audit"), GroupId.unsafe("live")))
      .unsafeRunSync()

    answer match {
      case Right(batch) =>
        assertEquals(batch.values.keySet.map(_.value), Set("orders", "audit"))
        assertEquals(batch.skipped.keySet.map(_.value), Set("live"))
        assertEquals(batch.skipped.get(GroupId.unsafe("live")), Some(SkipReason.NotFound("live")))
      case Left(error) => fail(s"one refusal failed the whole batch: $error")
    }
  }

  test("deleteGroups maps per-group refusals through KafkaErrorMapper.mapGroupError") {
    val active = GroupId.unsafe("active")
    val rejoining = GroupId.unsafe("rejoining")
    val staleGen = GroupId.unsafe("stale-gen")
    val denied = GroupId.unsafe("denied")

    val futures: java.util.Map[String, KafkaFuture[Void]] = Map(
      orders.value -> KafkaFuture.completedFuture(null.asInstanceOf[Void]),
      active.value -> KuiTestAdminResults.failed[Void](new GroupNotEmptyException("active has 2 members")),
      rejoining.value -> KuiTestAdminResults.failed[Void](new UnknownMemberIdException("m-1")),
      staleGen.value -> KuiTestAdminResults.failed[Void](new IllegalGenerationException("gen mismatch")),
      denied.value -> KuiTestAdminResults.failed[Void](new GroupAuthorizationException("not allowed"))
    ).asJava

    val result = KuiTestAdminResults.deleteConsumerGroups(futures)

    val port = KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "deleteConsumerGroups" => result })
    )

    val answer = port
      .deleteGroups(connection, List(orders, active, rejoining, staleGen, denied))
      .unsafeRunSync()

    answer match {
      case Right(batch) =>
        assertEquals(batch.values.keySet, Set(orders))
        batch.skipped.get(active) match {
          case Some(SkipReason.Failed(code, detail)) =>
            assertEquals(code, ErrorCode.GroupNotEmpty)
            assert(detail.contains("stop its consumers"), detail)
          case other => fail(s"expected GroupNotEmpty Failed skip for active, got $other")
        }
        batch.skipped.get(rejoining) match {
          case Some(SkipReason.Failed(code, _)) => assertEquals(code, ErrorCode.GroupNotEmpty)
          case other => fail(s"expected GroupNotEmpty Failed skip for rejoining, got $other")
        }
        batch.skipped.get(staleGen) match {
          case Some(SkipReason.Failed(code, _)) => assertEquals(code, ErrorCode.GroupNotEmpty)
          case other => fail(s"expected GroupNotEmpty Failed skip for staleGen, got $other")
        }
        assertEquals(
          batch.skipped.get(denied),
          Some(SkipReason.NotAuthorized("KUI is not permitted to change this consumer group"))
        )
      case Left(error) => fail(s"expected per-group skips, got $error")
    }
  }

  test("deleteGroups deduplicates and chunks by groupChunkSize") {
    val seenChunks = new CopyOnWriteArrayList[List[String]]()

    val admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "deleteConsumerGroups" then {
              val groupIds = Option(args)
                .flatMap(_.headOption)
                .collect { case ids: java.util.Collection[?] => ids.asScala.map(_.toString).toList }
                .getOrElse(Nil)
              val _ = seenChunks.add(groupIds)
              val futures: java.util.Map[String, KafkaFuture[Void]] =
                groupIds.map(id => id -> KafkaFuture.completedFuture(null.asInstanceOf[Void])).toMap.asJava
              KuiTestAdminResults.deleteConsumerGroups(futures)
            } else throw new AssertionError(s"this test's Admin does not answer ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

    val chunkedConnection = connection.copy(admin = connection.admin.copy(groupChunkSize = 2))
    val groups = List("g1", "g2", "g1", "g3", "g4", "g5").map(GroupId.unsafe)

    val answer = KafkaGroupAdmin[IO](StubAdmin.pool(admin))
      .deleteGroups(chunkedConnection, groups)
      .unsafeRunSync()

    answer match {
      case Right(batch) =>
        assertEquals(batch.values.keySet.map(_.value), Set("g1", "g2", "g3", "g4", "g5"))
        assert(batch.skipped.isEmpty)
        assertEquals(seenChunks.asScala.toList.map(_.size).sorted, List(1, 2, 2))
        assertEquals(seenChunks.asScala.toList.flatten.toSet, Set("g1", "g2", "g3", "g4", "g5"))
      case Left(error) => fail(s"expected chunked delete to succeed, got $error")
    }
  }

  property("the group mapping is total over the exceptions these operations throw, and never invents a 500") {
    val refusals = Gen.oneOf[Throwable](
      new GroupNotEmptyException("x"),
      new UnknownMemberIdException("x"),
      new IllegalGenerationException("x"),
      new GroupIdNotFoundException("x"),
      new GroupSubscribedToTopicException("x"),
      new GroupAuthorizationException("x"),
      new TopicAuthorizationException("x"),
      new UnknownTopicOrPartitionException("x"),
      new OffsetOutOfRangeException("x")
    )

    forAll(refusals) { failure =>
      KafkaErrorMapper.mapGroupError(failure) match {
        case Some(error) => assert(error.code.httpStatus < 500, s"${error.code.wire} is a server error")
        case None => fail(s"${failure.getClass.getSimpleName} is not mapped")
      }
    }
  }

  test("an exception these operations do not have a rule for falls through to the general mapping") {
    assertEquals(KafkaErrorMapper.mapGroupError(new TimeoutException("slow")), None)
  }

  test("deleteGroups reconnect-class failure invalidates the pooled client and reports apiTimeout") {
    def failedResult(failure: Throwable): DeleteConsumerGroupsResult =
      KuiTestAdminResults.deleteConsumerGroups(
        Map(orders.value -> KuiTestAdminResults.failed[Void](failure)).asJava
      )

    val okResult = KuiTestAdminResults.deleteConsumerGroups(
      Map(orders.value -> KafkaFuture.completedFuture(null.asInstanceOf[Void])).asJava
    )

    val program = for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      metrics <- FakeAdminMetrics.create[IO]
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(
          created.updateAndGet(_ + 1).map { generation =>
            val result = if generation == 1 then failedResult(new TimeoutException("timed out")) else okResult
            StubAdmin { case "deleteConsumerGroups" => result }
          }
        )(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        val admin = KafkaGroupAdmin[IO](pool)
        for {
          first <- admin.deleteGroups(connection, List(orders))
          second <- admin.deleteGroups(connection, List(orders))
        } yield (first, second)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
      recorded <- metrics.entries
    } yield (outcomes, totalCreated, totalClosed, recorded)

    val ((first, second), totalCreated, totalClosed, recorded) = program.unsafeRunSync()
    assertEquals(
      first,
      Left(InfrastructureError.Timeout(GroupAdmin.Operation.Delete, connection.admin.apiTimeout.toMillis))
    )
    assert(first.left.exists(!_.message.contains("within 0ms")), first.toString)
    assertEquals(second.map(_.values.keySet), Right(Set(orders)))
    assertEquals(totalCreated, 2)
    assertEquals(totalClosed, 2)
    assertEquals(recorded.map(_.succeeded), List(false, true))
  }

  // ---------------------------------------------------------------- deleteOffsets

  test("deleting no offsets makes no call and is not a failure") {
    val exploding = KafkaGroupAdmin[IO](StubAdmin.pool(StubAdmin(PartialFunction.empty)))
    assertEquals(exploding.deleteOffsets(connection, orders, Set.empty).unsafeRunSync(), Right(()))
  }

  test("deleting offsets forwards requested group and partitions and logs before and after") {
    val requested = new CopyOnWriteArrayList[(String, Set[KafkaTopicPartition])]()
    val targets = Set(partition(0), partition(2))
    val expectedKafka = targets.map(p => new KafkaTopicPartition(p.topic.value, p.partition.value))

    val admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "deleteConsumerGroupOffsets" then {
              val argList = Option(args).map(_.toList).getOrElse(Nil)
              val group = argList.head.asInstanceOf[String]
              val parts = argList(1).asInstanceOf[java.util.Set[KafkaTopicPartition]].asScala.toSet
              val _ = requested.add((group, parts))
              deleteOffsetsResult(parts, None)
            } else throw new AssertionError(s"this test's Admin does not answer ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

    val program = for {
      logger <- FakeStructuredLogger[IO]
      result <- KafkaGroupAdmin[IO](StubAdmin.pool(admin), Some(logger))
        .deleteOffsets(connection, orders, targets)
      logs <- logger.entries
    } yield (result, logs)

    val (result, logs) = program.unsafeRunSync()
    assertEquals(result, Right(()))
    assertEquals(requested.asScala.toList, List((orders.value, expectedKafka)))
    assertEquals(logs.count(_.level == "info"), 2)
    assert(logs.exists(_.message.contains("over 2 partition(s)")), logs.toString)
    assert(logs.exists(_.message.contains("succeeded")), logs.toString)
  }

  test("deleteOffsets maps group-specific refusal exceptions through KafkaErrorMapper.mapGroupError") {
    val targets = Set(partition(0))
    val cases: List[(Throwable, ErrorCode, String)] = List(
      (
        new GroupSubscribedToTopicException("subscribed"),
        ErrorCode.InvalidState,
        "still subscribed"
      ),
      (
        new GroupNotEmptyException("active members"),
        ErrorCode.GroupNotEmpty,
        "stop its consumers"
      ),
      (
        new GroupIdNotFoundException("missing"),
        ErrorCode.GroupNotFound,
        "consumer group"
      ),
      (
        new GroupAuthorizationException("denied"),
        ErrorCode.Forbidden,
        "not permitted to change this consumer group"
      ),
      (
        new TopicAuthorizationException("topic denied"),
        ErrorCode.Forbidden,
        "not permitted to read"
      ),
      (
        new UnknownTopicOrPartitionException("no topic"),
        ErrorCode.TopicNotFound,
        "topic or partition"
      )
    )

    cases.foreach { (failure, expectedCode, expectedSnippet) =>
      val answer = deleteOffsetsPort(targets, Some(failure))
        .deleteOffsets(connection, orders, targets)
        .unsafeRunSync()

      assertEquals(answer.left.map(_.code), Left(expectedCode), s"wrong code for $failure: $answer")
      assert(
        answer.left.exists(_.message.contains(expectedSnippet)),
        s"expected '$expectedSnippet' in $answer for $failure"
      )
    }
  }

  test("deleteOffsets reconnect-class failure invalidates the pooled client and reports apiTimeout") {
    val targets = Set(partition(0))
    val kafkaTargets = targets.map(p => new KafkaTopicPartition(p.topic.value, p.partition.value))

    val program = for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      metrics <- FakeAdminMetrics.create[IO]
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(
          created.updateAndGet(_ + 1).map { generation =>
            val result =
              if generation == 1 then
                deleteOffsetsResult(kafkaTargets, Some(new TimeoutException("timed out")))
              else deleteOffsetsResult(kafkaTargets, None)
            StubAdmin { case "deleteConsumerGroupOffsets" => result }
          }
        )(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        val admin = KafkaGroupAdmin[IO](pool)
        for {
          first <- admin.deleteOffsets(connection, orders, targets)
          second <- admin.deleteOffsets(connection, orders, targets)
        } yield (first, second)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
      recorded <- metrics.entries
    } yield (outcomes, totalCreated, totalClosed, recorded)

    val ((first, second), totalCreated, totalClosed, recorded) = program.unsafeRunSync()
    assertEquals(
      first,
      Left(
        InfrastructureError.Timeout(GroupAdmin.Operation.DeleteOffsets, connection.admin.apiTimeout.toMillis)
      )
    )
    assert(first.left.exists(!_.message.contains("within 0ms")), first.toString)
    assertEquals(second, Right(()))
    assertEquals(totalCreated, 2)
    assertEquals(totalClosed, 2)
    assertEquals(recorded.map(_.succeeded), List(false, true))
  }

  test("alterOffsets and deleteOffsets survive a failing logger on both committed and refused paths") {
    val failingLog = new FailingStructuredLogger[IO](new IllegalStateException("appender down"))
    val targets = Set(partition(0))
    val kafkaTargets = targets.map(p => new KafkaTopicPartition(p.topic.value, p.partition.value))

    val okAlter = KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "alterConsumerGroupOffsets" => alterResult(None) }),
      Some(failingLog)
    )
    val refusedDelete = KafkaGroupAdmin[IO](
      StubAdmin.pool(StubAdmin { case "deleteConsumerGroupOffsets" =>
        deleteOffsetsResult(kafkaTargets, Some(new GroupNotEmptyException("still active")))
      }),
      Some(failingLog)
    )

    val committed = okAlter
      .alterOffsets(connection, orders, Map(partition(0) -> Offset.unsafe(10L)))
      .unsafeRunSync()
    val refused = refusedDelete
      .deleteOffsets(connection, orders, targets)
      .unsafeRunSync()

    assertEquals(committed, Right(()))
    assertEquals(refused.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
  }

  test(
    "mutation logs and NotFound skip reasons sanitize and bound GroupId values without altering Kafka calls"
  ) {
    val injectedRaw =
      "evil-group\r\nFAKE INFO line\u001b[31m\u2028\u2029-" + ("x" * 200)
    val injectedGroup = GroupId.unsafe(injectedRaw)
    val targets = Set(partition(0))
    val seenGroupNames = new CopyOnWriteArrayList[String]()

    val admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            method.getName match {
              case "alterConsumerGroupOffsets" =>
                val group = args.head.asInstanceOf[String]
                val _ = seenGroupNames.add(group)
                alterResult(None)
              case "deleteConsumerGroupOffsets" =>
                val group = args.head.asInstanceOf[String]
                val parts = args(1).asInstanceOf[java.util.Set[KafkaTopicPartition]].asScala.toSet
                val _ = seenGroupNames.add(group)
                deleteOffsetsResult(parts, Some(new GroupNotEmptyException("active")))
              case "deleteConsumerGroups" =>
                val ids = args.head.asInstanceOf[java.util.Collection[String]].asScala.toList
                ids.foreach { id =>
                  val _ = seenGroupNames.add(id)
                }
                val futures: java.util.Map[String, KafkaFuture[Void]] = ids
                  .map(id => id -> KuiTestAdminResults.failed[Void](new GroupIdNotFoundException(id)))
                  .toMap
                  .asJava
                KuiTestAdminResults.deleteConsumerGroups(futures)
              case other =>
                throw new AssertionError(s"unexpected Admin call: $other")
            }
        }
      )
      .asInstanceOf[Admin]

    val program = for {
      logger <- FakeStructuredLogger[IO]
      port = KafkaGroupAdmin[IO](StubAdmin.pool(admin), Some(logger))
      alterRes <- port.alterOffsets(connection, injectedGroup, Map(partition(0) -> Offset.unsafe(5L)))
      deleteOffsetsRes <- port.deleteOffsets(connection, injectedGroup, targets)
      deleteGroupsRes <- port.deleteGroups(connection, List(injectedGroup))
      logs <- logger.entries
    } yield (alterRes, deleteOffsetsRes, deleteGroupsRes, logs)

    val (alterRes, deleteOffsetsRes, deleteGroupsRes, logs) = program.unsafeRunSync()

    assertEquals(alterRes, Right(()))
    assertEquals(deleteOffsetsRes.left.map(_.code), Left(ErrorCode.GroupNotEmpty))
    assertEquals(seenGroupNames.asScala.toList, List(injectedRaw, injectedRaw, injectedRaw))

    val infoLogs = logs.filter(_.level == "info")
    assertEquals(infoLogs.size, 4, infoLogs.toString)
    infoLogs.foreach { entry =>
      assert(!entry.message.contains('\r'), s"raw CR leaked into log: ${entry.message}")
      assert(!entry.message.contains('\n'), s"raw LF leaked into log: ${entry.message}")
      assert(!entry.message.contains('\u001b'), s"raw ESC leaked into log: ${entry.message}")
      assert(!entry.message.contains('\u2028'), s"raw U+2028 leaked into log: ${entry.message}")
      assert(!entry.message.contains('\u2029'), s"raw U+2029 leaked into log: ${entry.message}")
      assert(entry.message.contains("\\r\\n"), s"expected escaped CRLF in log: ${entry.message}")
      assert(entry.message.contains("\\u001b"), s"expected escaped ESC in log: ${entry.message}")
      assert(entry.message.contains("\\u2028"), s"expected escaped U+2028 in log: ${entry.message}")
      assert(
        entry.message.contains(s"(${injectedRaw.length} chars)"),
        s"expected bounded preview: ${entry.message}"
      )
    }

    deleteGroupsRes match {
      case Right(batch) =>
        batch.skipped.get(injectedGroup) match {
          case Some(SkipReason.NotFound(detail)) =>
            assert(!detail.contains('\n') && !detail.contains('\r') && !detail.contains('\u001b'), detail)
            assert(!detail.contains('\u2028') && !detail.contains('\u2029'), detail)
            assert(detail.contains("\\r\\n"), detail)
            assert(detail.contains(s"(${injectedRaw.length} chars)"), detail)
          case other => fail(s"expected SkipReason.NotFound, got $other")
        }
      case Left(err) => fail(s"expected per-group NotFound skip, got $err")
    }
  }
}
