package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.CopyOnWriteArrayList

import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
import org.apache.kafka.clients.admin.internals.CoordinatorKey
import org.apache.kafka.clients.admin.{Admin, ListConsumerGroupOffsetsOptions, ListConsumerGroupOffsetsResult}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.errors.{InvalidRequestException, TimeoutException, UnsupportedVersionException}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, TopicPartition as KafkaTopicPartition}

import kui.kafka.{AdminClientPool, FakeAdminMetrics, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.InfrastructureError
import kui.kernel.{ClusterId, GroupId, PartitionId, TopicName, TopicPartition}
import kui.testkit.KuiIOSuite

/** The one rule this call exists to protect: a partition the group has never committed on is *absent*, and
  * never present with a zero.
  *
  * `ConsumerGroupUtil.java:28-34` in the reference product sums committed offsets with `orElse(0)`. That is
  * the line that turns "this consumer has never run" into "this consumer is perfectly caught up" on the
  * screen an operator sizes a cluster from.
  */
final class CommittedOffsetsSuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val orders: GroupId = GroupId.unsafe("orders")

  private def kafkaPartition(n: Int): KafkaTopicPartition = new KafkaTopicPartition("orders", n)

  private def partition(n: Int): TopicPartition =
    TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(n))

  test("a partition with no commit is left out entirely, not reported as zero") {
    val raw = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    raw.put(kafkaPartition(0), new OffsetAndMetadata(42L, "checkpoint"))
    // Kafka's own way of saying "this group has never committed here".
    raw.put(kafkaPartition(1), null)

    val committed = AdminConversions.committedOffsets(raw)

    assertEquals(committed.map(_.partition), List(partition(0)))
    assertEquals(committed.head.offset.value, 42L)
    assertEquals(committed.head.metadata, Some("checkpoint"))
  }

  test("empty commit metadata is None rather than an empty string on screen") {
    val raw = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    raw.put(kafkaPartition(0), new OffsetAndMetadata(7L, ""))

    assertEquals(AdminConversions.committedOffsets(raw).head.metadata, None)
  }

  test("negative sentinel committed offsets are omitted rather than wrapped into invalid Offsets") {
    val invalidMinusOne = new OffsetAndMetadata(0L, "") {
      override def offset(): Long = -1L
    }
    val invalidOtherNegative = new OffsetAndMetadata(0L, "checkpoint") {
      override def offset(): Long = -42L
    }

    val raw = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    raw.put(kafkaPartition(0), new OffsetAndMetadata(0L, ""))
    raw.put(kafkaPartition(1), invalidMinusOne)
    raw.put(kafkaPartition(2), invalidOtherNegative)
    raw.put(kafkaPartition(3), new OffsetAndMetadata(19L, "ok"))

    val committed = AdminConversions.committedOffsets(raw)

    assertEquals(committed.map(_.partition), List(partition(0), partition(3)))
    assertEquals(committed.map(_.offset.value), List(0L, 19L))
  }

  test("null map and invalid topic partitions in committedOffsets are omitted cleanly") {
    assertEquals(AdminConversions.committedOffsets(null), Nil)

    val raw = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    val _ = raw.put(kafkaPartition(0), new OffsetAndMetadata(12L, "ok"))
    val _ = raw.put(new KafkaTopicPartition("orders", -1), new OffsetAndMetadata(5L, "bad-part"))
    val _ = raw.put(new KafkaTopicPartition("", 0), new OffsetAndMetadata(6L, "bad-topic"))
    val _ = raw.put(new KafkaTopicPartition("..", 0), new OffsetAndMetadata(7L, "dotdot"))
    val _ = raw.put(null, new OffsetAndMetadata(8L, "null-key"))

    val committed = AdminConversions.committedOffsets(raw)

    assertEquals(committed.map(_.partition), List(partition(0)))
    assertEquals(committed.map(_.offset.value), List(12L))
  }

  test("asking for no groups makes no call at all") {
    val exploding = KafkaGroupAdmin[IO](StubAdmin.pool(StubAdmin(PartialFunction.empty)))
    exploding
      .committedOffsets(connection, Nil, partitions = None, requireStable = true)
      .map(result => assertEquals(result.map(_.values.isEmpty), Right(true)))
  }

  test("a broker that refuses requireStable is asked again without it, not answered with an error") {
    val offsets = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    offsets.put(kafkaPartition(0), new OffsetAndMetadata(9L))

    val admin = StubAdmin { case "listConsumerGroupOffsets" => offsetsResult(orders, offsets) }

    for {
      pool <- StubAdmin.failingOnce(new UnsupportedVersionException("requireStable is 2.6+"), admin)
      answer <- KafkaGroupAdmin[IO](pool)
        .committedOffsets(connection, List(orders), partitions = None, requireStable = true)
    } yield answer match {
      case Right(result) => assertEquals(result.values(orders).map(_.offset.value), List(9L))
      case Left(error) => fail(s"the downgrade did not happen: $error")
    }
  }

  test("per-group future failing with UnsupportedVersionException downgrades requireStable and retries") {
    assertPerGroupRequireStableDowngrade(new UnsupportedVersionException("requireStable is 2.6+"))
  }

  test("per-group future failing with InvalidRequestException downgrades requireStable and retries") {
    assertPerGroupRequireStableDowngrade(new InvalidRequestException("requireStable not supported"))
  }

  test("per-group UnsupportedVersionException when requireStable is already false does not loop") {
    val seenFlags = new CopyOnWriteArrayList[Boolean]()
    val admin = offsetsAdmin(seenFlags) { _ =>
      failedOffsetsResult(orders, new UnsupportedVersionException("listConsumerGroupOffsets unsupported"))
    }

    KafkaGroupAdmin[IO](StubAdmin.pool(admin))
      .committedOffsets(connection, List(orders), partitions = None, requireStable = false)
      .map {
        case Right(result) =>
          assertEquals(seenFlags.asScala.toList, List(false))
          assert(result.values.isEmpty)
          assertEquals(result.skipped.get(orders), Some(SkipReason.Unsupported("UnsupportedVersion")))
        case Left(error) => fail(s"expected per-group unsupported skip, got $error")
      }
  }

  test(
    "per-group reconnect timeout invalidates the pooled client, records failure metrics, and reports apiTimeout"
  ) {
    val offsets = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    offsets.put(kafkaPartition(0), new OffsetAndMetadata(21L))

    for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      metrics <- FakeAdminMetrics.create[IO]
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(
          created.updateAndGet(_ + 1).map { generation =>
            val result =
              if generation == 1 then failedOffsetsResult(orders, new TimeoutException("timed out"))
              else offsetsResult(orders, offsets)
            StubAdmin { case "listConsumerGroupOffsets" => result }
          }
        )(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        val admin = KafkaGroupAdmin[IO](pool)
        for {
          first <- admin.committedOffsets(connection, List(orders), partitions = None, requireStable = true)
          second <- admin.committedOffsets(connection, List(orders), partitions = None, requireStable = true)
        } yield (first, second)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
      recorded <- metrics.entries
    } yield {
      val (first, second) = outcomes
      assertEquals(
        first,
        Left(InfrastructureError.Timeout(GroupAdmin.Operation.Offsets, connection.admin.apiTimeout.toMillis))
      )
      assert(first.left.exists(!_.message.contains("within 0ms")), first.toString)
      assertEquals(second.map(_.values(orders).map(_.offset.value)), Right(List(21L)))
      assertEquals(totalCreated, 2)
      assertEquals(totalClosed, 2)
      assertEquals(recorded.map(_.succeeded), List(false, true))
    }
  }

  test("non-positive groupChunkSize is clamped safely by AdminBatch.chunks") {
    val offsets = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    offsets.put(kafkaPartition(0), new OffsetAndMetadata(5L))
    val admin = StubAdmin { case "listConsumerGroupOffsets" => offsetsResult(orders, offsets) }
    val badChunkConn = connection.copy(admin = connection.admin.copy(groupChunkSize = 0))

    KafkaGroupAdmin[IO](StubAdmin.pool(admin))
      .committedOffsets(badChunkConn, List(orders), partitions = None, requireStable = false)
      .map(result => assertEquals(result.map(_.values(orders).map(_.offset.value)), Right(List(5L))))
  }

  test("multi-chunk committedOffsets reuses the shared partition spec across every chunk") {
    val g1 = GroupId.unsafe("g1")
    val g2 = GroupId.unsafe("g2")
    val g3 = GroupId.unsafe("g3")
    val p0 = partition(0)
    val p1 = partition(1)
    val seenSpecs =
      new CopyOnWriteArrayList[org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec]()
    val offsets = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    offsets.put(kafkaPartition(0), new OffsetAndMetadata(11L))

    val admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "listConsumerGroupOffsets" then {
              val map = args.head.asInstanceOf[java.util.Map[
                String,
                org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec
              ]]
              val group = GroupId.unsafe(map.keySet().asScala.head)
              val _ = seenSpecs.add(map.values().asScala.head)
              offsetsResult(group, offsets)
            } else throw new AssertionError(s"unexpected Admin method ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

    val onePerChunk = connection.copy(admin = connection.admin.copy(groupChunkSize = 1, parallelism = 1))

    KafkaGroupAdmin[IO](StubAdmin.pool(admin))
      .committedOffsets(onePerChunk, List(g1, g2, g3), partitions = Some(Set(p0, p1)), requireStable = false)
      .map {
        case Right(result) =>
          assertEquals(result.values.keySet, Set(g1, g2, g3))
          val specs = seenSpecs.asScala.toList
          assertEquals(specs.size, 3)
          assert(specs.forall(_ eq specs.head), "expected the same spec instance reused across chunks")
          assertEquals(
            specs.head.topicPartitions().asScala.toSet,
            Set(kafkaPartition(0), kafkaPartition(1))
          )
        case Left(error) => fail(s"expected chunked committed offsets, got $error")
      }
  }

  private def assertPerGroupRequireStableDowngrade(failure: Throwable): IO[Unit] = {
    val offsets = new java.util.HashMap[KafkaTopicPartition, OffsetAndMetadata]()
    offsets.put(kafkaPartition(0), new OffsetAndMetadata(15L))

    val seenFlags = new CopyOnWriteArrayList[Boolean]()
    val admin = offsetsAdmin(seenFlags) { requireStable =>
      if requireStable then failedOffsetsResult(orders, failure)
      else offsetsResult(orders, offsets)
    }

    KafkaGroupAdmin[IO](StubAdmin.pool(admin))
      .committedOffsets(connection, List(orders), partitions = None, requireStable = true)
      .map {
        case Right(result) =>
          assertEquals(seenFlags.asScala.toList, List(true, false))
          assertEquals(result.values(orders).map(_.offset.value), List(15L))
          assert(result.skipped.isEmpty)
        case Left(error) => fail(s"the async per-group downgrade did not happen: $error")
      }
  }

  private def offsetsAdmin(
      seenFlags: CopyOnWriteArrayList[Boolean]
  )(respond: Boolean => ListConsumerGroupOffsetsResult): Admin =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "listConsumerGroupOffsets" then {
              val requireStable = Option(args)
                .flatMap(_.collectFirst { case opts: ListConsumerGroupOffsetsOptions =>
                  opts.requireStable()
                })
                .getOrElse(false)
              val _ = seenFlags.add(requireStable)
              respond(requireStable)
            } else throw new AssertionError(s"this test's Admin does not answer ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

  private def failedOffsetsResult(
      group: GroupId,
      failure: Throwable
  ): ListConsumerGroupOffsetsResult = {
    val future = new KafkaFutureImpl[java.util.Map[KafkaTopicPartition, OffsetAndMetadata]]
    val _ = future.completeExceptionally(failure)
    val futures = Map(
      CoordinatorKey.byGroupId(group.value) -> (future: KafkaFuture[
        java.util.Map[KafkaTopicPartition, OffsetAndMetadata]
      ])
    ).asJava

    val constructor = classOf[ListConsumerGroupOffsetsResult].getDeclaredConstructors.head
    constructor.setAccessible(true)
    constructor.newInstance(futures).asInstanceOf[ListConsumerGroupOffsetsResult]
  }

  /** `ListConsumerGroupOffsetsResult`'s constructor is package-private — the client builds these and
    * applications read them — so the one call that builds a fake is reflective and confined here.
    */
  private def offsetsResult(
      group: GroupId,
      offsets: java.util.Map[KafkaTopicPartition, OffsetAndMetadata]
  ): ListConsumerGroupOffsetsResult = {
    val futures = Map(
      CoordinatorKey.byGroupId(group.value) -> KafkaFuture.completedFuture(offsets)
    ).asJava

    val constructor = classOf[ListConsumerGroupOffsetsResult].getDeclaredConstructors.head
    constructor.setAccessible(true)
    constructor.newInstance(futures).asInstanceOf[ListConsumerGroupOffsetsResult]
  }
}
