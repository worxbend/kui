package kui.message.infrastructure

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref}
import org.apache.kafka.clients.admin.{
  Admin,
  Config,
  ConfigEntry,
  DeleteRecordsResult,
  DeletedRecords,
  DescribeTopicsResult,
  KuiMessageAdminResults,
  ListOffsetsResult,
  OffsetSpec,
  TopicDescription
}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.{PolicyViolationException, TimeoutException}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, TopicCollection, TopicPartition, TopicPartitionInfo, Uuid}

import kui.kafka.AdminClientPool
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.message.domain.{PlannedPurge, PurgeResult}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The purge adapter, driven through an `Admin` rather than around one.
  *
  * `KafkaRecordDeleter` shipped with no suite at all, and it could not have had one: this module had no Kafka
  * `Admin` stub, so every rule in it — the leaderless filter, the compaction warning that must not cost the
  * plan, the per-partition split of a `deleteRecords` answer — was reachable only through a route that
  * asserts a status code. `StubAdmin` and `DirectAdminPool` beside this file are that stub.
  *
  * All three rules are ones where the wrong behaviour looks like success. Two of them are about an operator
  * who is one click from destroying records irreversibly, which is why the class exists in its own file at
  * all.
  */
final class KafkaRecordDeleterSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val elsewhere: ClusterId = ClusterId.unsafe("staging")
  private val orders: TopicName = TopicName.unsafe("orders.v1")

  private val broker: Node = new Node(1, "broker-1.example", 9092)

  private val connection: ClusterConnection = ClusterConnection(
    id = cluster,
    bootstrapServers = BootstrapServers.unsafe("broker-1:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def deleterOver(admin: Admin): IO[KafkaRecordDeleter[IO]] =
    FakeStructuredLogger[IO].map(logger =>
      new KafkaRecordDeleter[IO](
        new DirectAdminPool(admin),
        id => Option.when(id == cluster)(connection),
        logger
      )
    )

  private def partition(id: Int, leader: Node | Null): TopicPartitionInfo =
    new TopicPartitionInfo(id, leader, List(broker).asJava, List(broker).asJava)

  private def described(
      partitions: List[TopicPartitionInfo],
      identity: Uuid = Uuid.ZERO_UUID
  ): DescribeTopicsResult =
    KuiMessageAdminResults.describeTopics(
      Map(
        orders.value -> KafkaFuture.completedFuture(
          new TopicDescription(
            orders.value,
            false,
            partitions.asJava,
            java.util.Collections.emptySet(),
            identity
          )
        )
      ).asJava
    )

  /** `listOffsets` answering each partition's configured `(earliest, latest)` offsets by inspecting the
    * `OffsetSpec` value inside the request map, and remembering which partitions were asked about.
    */
  private def offsetsFor(
      bounds: Map[Int, (Long, Long)],
      asked: AtomicReference[List[TopicPartition]]
  )(request: java.util.Map[?, ?]): ListOffsetsResult = {
    val entries = request.entrySet.asScala.toList
      .collect { case entry =>
        (entry.getKey, entry.getValue)
      }
      .collect { case (tp: TopicPartition, spec: OffsetSpec) =>
        (tp, spec)
      }
    val _ = asked.updateAndGet(_ ++ entries.map(_._1))

    new ListOffsetsResult(
      entries
        .map { case (tp, spec) =>
          val pair = bounds.getOrElse(tp.partition, (0L, 100L))
          val offset = spec match {
            case _: OffsetSpec.EarliestSpec => pair._1
            case _: OffsetSpec.LatestSpec => pair._2
            case other => throw new IllegalArgumentException(s"unexpected OffsetSpec: $other")
          }
          tp -> KafkaFuture.completedFuture(
            new ListOffsetsResult.ListOffsetsResultInfo(offset, 0L, java.util.Optional.empty[Integer])
          )
        }
        .toMap
        .asJava
    )
  }

  // -------------------------------------------------------------------------- the leaderless partition

  test("purge identity is Kafka's UUID and absent UUIDs fail closed") {
    val identity = Uuid.randomUuid()
    def admin(id: Uuid): Admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker)), id)
    }
    for {
      known <- deleterOver(admin(identity)).flatMap(_.topicId(cluster, orders))
      unknown <- deleterOver(admin(Uuid.ZERO_UUID)).flatMap(_.topicId(cluster, orders))
    } yield {
      assertEquals(known, Right(identity.toString))
      assertEquals(unknown.left.map(_.code), Left(ErrorCode.InvalidState))
    }
  }

  test("healthy multi-partition watermarks resolves earliest and latest offsets per partition") {
    val asked = new AtomicReference[List[TopicPartition]](Nil)
    val bounds = Map(0 -> (10L, 100L), 1 -> (50L, 50L), 2 -> (0L, 250L))
    val admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker), partition(1, broker), partition(2, broker)))
      case ("listOffsets", (request: java.util.Map[?, ?]) :: _) =>
        offsetsFor(bounds, asked)(request)
    }

    for {
      deleter <- deleterOver(admin)
      plan <- deleter.watermarks(cluster, orders)
    } yield {
      assertEquals(
        plan,
        Right(
          List(
            PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(100L)),
            PlannedPurge(PartitionId.unsafe(1), Offset.unsafe(50L), Offset.unsafe(50L)),
            PlannedPurge(PartitionId.unsafe(2), Offset.unsafe(0L), Offset.unsafe(250L))
          )
        )
      )
      assertEquals(asked.get.map(_.partition).distinct.sorted, List(0, 1, 2))
    }
  }

  test("inverted watermarks where latest is below earliest fail closed with InvalidState") {
    val asked = new AtomicReference[List[TopicPartition]](Nil)
    val bounds = Map(0 -> (0L, 10L), 1 -> (25L, 10L))
    val admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker), partition(1, broker)))
      case ("listOffsets", (request: java.util.Map[?, ?]) :: _) =>
        offsetsFor(bounds, asked)(request)
    }

    for {
      deleter <- deleterOver(admin)
      plan <- deleter.watermarks(cluster, orders)
    } yield assertEquals(plan.left.map(_.code), Left(ErrorCode.InvalidState))
  }

  test("a fully leaderless topic is unavailable, not an empty purge") {
    val admin = StubAdmin { case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
      described(List(partition(0, Node.noNode)))
    }
    deleterOver(admin)
      .flatMap(_.watermarks(cluster, orders))
      .map(result => assertEquals(result.left.map(_.code), Left(ErrorCode.InvalidState)))
  }

  test("missing partition offset results reject the whole plan") {
    val admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker)))
      case ("listOffsets", _) =>
        new ListOffsetsResult(java.util.Collections.emptyMap())
    }
    deleterOver(admin)
      .flatMap(_.watermarks(cluster, orders))
      .map(result => assertEquals(result.left.map(_.code), Left(ErrorCode.InvalidState)))
  }

  test("a partition with no leader refuses the whole purge plan without looking up offsets") {
    /*
     * Ungated until now: dropping `.filter(info => Option(info.leader).exists(_.id >= 0))` left
     * `./mill services.message.__.test` at 1442/1442 green, because nothing in this module could build an
     * `Admin` to drive it. The same rule is gated twice over in `libs/kafka`; this is the copy the message
     * service carries, and a copy that nothing checks is the one that drifts.
     *
     * Both halves are asserted. The plan must not name the partition — a pair of offsets nobody could have
     * measured must never reach a screen an operator is about to confirm a deletion on — and the call must
     * not name it either, which is the sixty-second timeout `OffsetLookup`'s scaladoc describes.
     *
     * Kafka has two ways of saying "no leader" and the filter has to answer both: a `null`, and
     * `Node.noNode`, whose id is -1. A filter that checked only the null would put broker -1 on a plan.
     */
    val asked = new AtomicReference[List[TopicPartition]](Nil)

    val admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker), partition(1, null), partition(2, Node.noNode)))

      case ("listOffsets", (request: java.util.Map[?, ?]) :: _) =>
        offsetsFor(Map.empty, asked)(request)
    }

    for {
      deleter <- deleterOver(admin)
      plan <- deleter.watermarks(cluster, orders)
    } yield {
      assertEquals(plan.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(
        asked.get.map(_.partition).distinct.sorted,
        Nil,
        clue = "a leaderless partition was named in a listOffsets, which is a sixty-second timeout"
      )
    }
  }

  test("a cluster this deployment does not have is a not-found rather than a call") {
    for {
      deleter <- deleterOver(StubAdmin(PartialFunction.empty))
      identity <- deleter.topicId(elsewhere, orders)
      plan <- deleter.watermarks(elsewhere, orders)
      deleted <- deleter.deleteBefore(elsewhere, orders, Map(PartitionId.unsafe(0) -> Offset.unsafe(1L)))
    } yield {
      assertEquals(identity.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(plan.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(deleted.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  // ----------------------------------------------------------------------------- the compaction warning

  test("a cluster that will not describe its configuration costs the warning, never the plan") {
    /*
     * Ungated until now: replacing `cleanupPolicy`'s `handleErrorWith` with anything that lets the failure
     * through left the suite green. The method's own comment states the rule at length — "a purge an
     * operator is entitled to make must not be refused because KUI could not read a setting it only wanted
     * in order to say something useful about it" — and nothing had ever made the call fail.
     *
     * `StubAdmin` refusing an unlisted method is what drives it: an admin client whose connection has gone
     * throws from `describeConfigs` itself rather than returning a failed future, which is the harder of
     * the two shapes and the one a `handleErrorWith` on the wrong side of a `delay` would miss.
     */
    for {
      deleter <- deleterOver(StubAdmin(PartialFunction.empty))
      policy <- deleter.cleanupPolicy(cluster, orders)
    } yield assertEquals(
      policy,
      None,
      clue = "a describeConfigs failure was allowed to decide whether a purge could be planned"
    )
  }

  test("a cleanup policy the broker does report is the one the plan warns about") {
    // The other half, so the case above cannot pass by never reading the policy at all.
    val admin = StubAdmin { case ("describeConfigs", (resources: java.util.Collection[?]) :: _) =>
      KuiMessageAdminResults.describeConfigs(
        resources.asScala.toList
          .collect { case resource: ConfigResource =>
            resource -> KafkaFuture.completedFuture(
              new Config(List(new ConfigEntry("cleanup.policy", "compact")).asJava)
            )
          }
          .toMap
          .asJava
      )
    }

    deleterOver(admin).flatMap(_.cleanupPolicy(cluster, orders)).map(assertEquals(_, Some("compact")))
  }

  // ------------------------------------------------------------------------- the per-partition answer

  test("a partition the broker refused is a skip beside the partitions that were emptied") {
    /*
     * Ungated until now: removing the per-partition `handleError` — so that one refused partition fails
     * the whole call — left the suite green.
     *
     * The class comment argues the rule at length: `deleteRecords` answers per partition and can succeed
     * on some and fail on others, so "reporting only the first failure would hide the fact that seven of
     * eight partitions *were* emptied". On an irreversible operation that is the difference between a
     * receipt and a mystery — the records are gone either way.
     */
    val refusal = new PolicyViolationException("broker policy refused kafka-1.internal:9093")

    val admin = StubAdmin { case ("deleteRecords", (request: java.util.Map[?, ?]) :: _) =>
      new DeleteRecordsResult(
        request.keySet.asScala.toList
          .collect { case p: TopicPartition => p }
          .map(p =>
            p -> (if p.partition == 1 then KuiMessageAdminResults.failed[DeletedRecords](refusal)
                  else KafkaFuture.completedFuture(new DeletedRecords(100L)))
          )
          .toMap
          .asJava
      )
    }

    for {
      deleter <- deleterOver(admin)
      result <- deleter.deleteBefore(
        cluster,
        orders,
        Map(
          PartitionId.unsafe(0) -> Offset.unsafe(100L),
          PartitionId.unsafe(1) -> Offset.unsafe(50L)
        )
      )
    } yield result match {
      case Left(error) => fail(s"one refused partition failed the whole purge: $error")
      case Right(purged) =>
        assertEquals(purged.newLowWatermarks, Map(PartitionId.unsafe(0) -> Offset.unsafe(100L)))
        assertEquals(purged.skipped.keySet, Set(PartitionId.unsafe(1)))
        // KUI's words and never the exception's: a Kafka exception's message routinely carries the
        // bootstrap string, and this one is the receipt an operator keeps.
        val reason = purged.skipped.getOrElse(PartitionId.unsafe(1), fail("no reason"))
        assertEquals(reason, "PolicyViolation")
        assert(!reason.contains("kafka-1.internal"), s"the bootstrap address reached the receipt: $reason")
    }
  }

  test("a requested partition omitted from DeleteRecordsResult is recorded in skipped rather than dropped") {
    val admin = StubAdmin { case ("deleteRecords", (request: java.util.Map[?, ?]) :: _) =>
      new DeleteRecordsResult(
        request.keySet.asScala.toList
          .collect { case p: TopicPartition if p.partition == 0 => p }
          .map(p => p -> KafkaFuture.completedFuture(new DeletedRecords(100L)))
          .toMap
          .asJava
      )
    }

    for {
      deleter <- deleterOver(admin)
      result <- deleter.deleteBefore(
        cluster,
        orders,
        Map(
          PartitionId.unsafe(0) -> Offset.unsafe(100L),
          PartitionId.unsafe(1) -> Offset.unsafe(50L)
        )
      )
    } yield result match {
      case Left(error) => fail(s"omitted partition should be skipped, not fail the call: $error")
      case Right(purged) =>
        assertEquals(purged.newLowWatermarks, Map(PartitionId.unsafe(0) -> Offset.unsafe(100L)))
        assertEquals(
          purged.skipped,
          Map(PartitionId.unsafe(1) -> "the broker did not report a result for this partition")
        )
    }
  }

  test("an impossible negative low watermark from the broker is recorded in skipped") {
    val admin = StubAdmin { case ("deleteRecords", (request: java.util.Map[?, ?]) :: _) =>
      new DeleteRecordsResult(
        request.keySet.asScala.toList
          .collect { case p: TopicPartition => p }
          .map(p => p -> KafkaFuture.completedFuture(new DeletedRecords(-1L)))
          .toMap
          .asJava
      )
    }

    for {
      deleter <- deleterOver(admin)
      result <- deleter.deleteBefore(
        cluster,
        orders,
        Map(PartitionId.unsafe(0) -> Offset.unsafe(100L))
      )
    } yield result match {
      case Left(error) => fail(s"impossible watermark should be skipped, not fail the call: $error")
      case Right(purged) =>
        assertEquals(purged.newLowWatermarks, Map.empty[PartitionId, Offset])
        assertEquals(
          purged.skipped,
          Map(PartitionId.unsafe(0) -> "the broker reported an impossible low watermark")
        )
    }
  }

  test("cancelling deleteBefore cancels remaining pending partition futures") {
    val pending0 = new KafkaFutureImpl[DeletedRecords]()
    val pending1 = new KafkaFutureImpl[DeletedRecords]()
    val entered = new CompletableFuture[Unit]()

    val admin = StubAdmin { case ("deleteRecords", _) =>
      val _ = entered.complete(())
      new DeleteRecordsResult(
        Map[TopicPartition, KafkaFuture[DeletedRecords]](
          new TopicPartition(orders.value, 0) -> pending0,
          new TopicPartition(orders.value, 1) -> pending1
        ).asJava
      )
    }

    for {
      deleter <- deleterOver(admin)
      fiber <- deleter
        .deleteBefore(
          cluster,
          orders,
          Map(
            PartitionId.unsafe(0) -> Offset.unsafe(100L),
            PartitionId.unsafe(1) -> Offset.unsafe(50L)
          )
        )
        .start
      _ <- IO.fromCompletableFuture(IO.pure(entered))
      _ <- fiber.cancel
    } yield {
      assert(pending0.isCancelled, "expected partition 0 future to be cancelled")
      assert(pending1.isCancelled, "expected partition 1 future to be cancelled")
    }
  }

  test("cancelling watermarks cancels pending underlying listOffsets partition futures") {
    val pending0 = new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]()
    val pending1 = new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]()
    val entered = new CompletableFuture[Unit]()

    val admin = StubAdmin {
      case ("describeTopics", (_: TopicCollection.TopicNameCollection) :: _) =>
        described(List(partition(0, broker), partition(1, broker)))
      case ("listOffsets", _) =>
        val _ = entered.complete(())
        new ListOffsetsResult(
          Map[TopicPartition, KafkaFuture[ListOffsetsResult.ListOffsetsResultInfo]](
            new TopicPartition(orders.value, 0) -> pending0,
            new TopicPartition(orders.value, 1) -> pending1
          ).asJava
        )
    }

    for {
      deleter <- deleterOver(admin)
      fiber <- deleter.watermarks(cluster, orders).start
      _ <- IO.fromCompletableFuture(IO.pure(entered))
      _ <- fiber.cancel
    } yield {
      assert(pending0.isCancelled, "expected partition 0 listOffsets future to be cancelled")
      assert(pending1.isCancelled, "expected partition 1 listOffsets future to be cancelled")
    }
  }

  test("cancelling cleanupPolicy cancels pending underlying describeConfigs resource future") {
    val resource = new ConfigResource(ConfigResource.Type.TOPIC, orders.value)
    val pending = new KafkaFutureImpl[Config]()
    val entered = new CompletableFuture[Unit]()

    val admin = StubAdmin { case ("describeConfigs", _) =>
      val _ = entered.complete(())
      KuiMessageAdminResults.describeConfigs(
        Map[ConfigResource, KafkaFuture[Config]](resource -> pending).asJava
      )
    }

    for {
      deleter <- deleterOver(admin)
      fiber <- deleter.cleanupPolicy(cluster, orders).start
      _ <- IO.fromCompletableFuture(IO.pure(entered))
      _ <- fiber.cancel
    } yield assert(pending.isCancelled, "expected describeConfigs resource future to be cancelled")
  }

  test("cancelling topicId or watermarks during describeTopics cancels pending describeTopics futures") {
    def assertCancels(run: KafkaRecordDeleter[IO] => IO[?]): IO[Unit] = {
      val pending = new KafkaFutureImpl[TopicDescription]()
      val sibling = new KafkaFutureImpl[TopicDescription]()
      val entered = new CompletableFuture[Unit]()

      val admin = StubAdmin { case ("describeTopics", _) =>
        val _ = entered.complete(())
        KuiMessageAdminResults.describeTopics(
          Map[String, KafkaFuture[TopicDescription]](
            orders.value -> pending,
            "sibling.topic" -> sibling
          ).asJava
        )
      }

      for {
        deleter <- deleterOver(admin)
        fiber <- run(deleter).start
        _ <- IO.fromCompletableFuture(IO.pure(entered))
        _ <- fiber.cancel
      } yield {
        assert(pending.isCancelled, "expected target describeTopics future to be cancelled")
        assert(sibling.isCancelled, "expected sibling describeTopics future to be cancelled")
      }
    }

    assertCancels(_.topicId(cluster, orders)) *> assertCancels(_.watermarks(cluster, orders))
  }

  test("describeTopics omitting the topic or returning null maps cleanly to TopicNotFound") {
    val omittedAdmin = StubAdmin { case ("describeTopics", _) =>
      KuiMessageAdminResults.describeTopics(java.util.Collections.emptyMap())
    }
    val nullDescriptionAdmin = StubAdmin { case ("describeTopics", _) =>
      KuiMessageAdminResults.describeTopics(
        Map[String, KafkaFuture[TopicDescription]](
          orders.value -> KafkaFuture.completedFuture[TopicDescription](null)
        ).asJava
      )
    }

    for {
      omittedDeleter <- deleterOver(omittedAdmin)
      omittedId <- omittedDeleter.topicId(cluster, orders)
      omittedPlan <- omittedDeleter.watermarks(cluster, orders)
      nullDeleter <- deleterOver(nullDescriptionAdmin)
      nullId <- nullDeleter.topicId(cluster, orders)
      nullPlan <- nullDeleter.watermarks(cluster, orders)
    } yield {
      assertEquals(omittedId.left.map(_.code), Left(ErrorCode.TopicNotFound))
      assertEquals(omittedPlan.left.map(_.code), Left(ErrorCode.TopicNotFound))
      assertEquals(nullId.left.map(_.code), Left(ErrorCode.TopicNotFound))
      assertEquals(nullPlan.left.map(_.code), Left(ErrorCode.TopicNotFound))
    }
  }

  // ------------------------------------------------------------------- reconnect-class partition failures

  /** A direct pool that remembers which clusters it was asked to invalidate. */
  final private class InvalidationCountingPool(client: Admin, invalidated: Ref[IO, List[ClusterId]])
      extends AdminClientPool[IO] {
    def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
      IO.defer(call(client))
    def invalidate(id: ClusterId): IO[Unit] = invalidated.update(_ :+ id)
    def evict(id: ClusterId): IO[Unit] = IO.unit
  }

  private def deleteRecordsAnswering(answer: Int => KafkaFuture[DeletedRecords]): Admin =
    StubAdmin { case ("deleteRecords", (request: java.util.Map[?, ?]) :: _) =>
      new DeleteRecordsResult(
        request.keySet.asScala.toList
          .collect { case p: TopicPartition => p }
          .map(p => p -> answer(p.partition))
          .toMap
          .asJava
      )
    }

  private def purgeThrough(admin: Admin): IO[(Either[KuiError, PurgeResult], List[ClusterId])] =
    for {
      invalidated <- Ref.of[IO, List[ClusterId]](Nil)
      logger <- FakeStructuredLogger[IO]
      deleter = new KafkaRecordDeleter[IO](
        new InvalidationCountingPool(admin, invalidated),
        id => Option.when(id == cluster)(connection),
        logger
      )
      result <- deleter.deleteBefore(
        cluster,
        orders,
        Map(PartitionId.unsafe(0) -> Offset.unsafe(100L), PartitionId.unsafe(1) -> Offset.unsafe(50L))
      )
      asked <- invalidated.get
    } yield (result, asked)

  test(
    "a purge that emptied nothing because the connection is gone is an outage and invalidates the client"
  ) {
    val outage = new TimeoutException("timed out waiting for broker-1.example:9092")
    purgeThrough(deleteRecordsAnswering(_ => KuiMessageAdminResults.failed[DeletedRecords](outage))).map {
      outcome =>
        assertEquals(
          outcome._1,
          Left(InfrastructureError.Timeout("deleteRecords", connection.admin.apiTimeout.toMillis))
        )
        assertEquals(outcome._2, List(cluster))
    }
  }

  test("a partial purge with a connection-class failure stays a receipt but still invalidates the client") {
    val outage = new TimeoutException("timed out")
    purgeThrough(
      deleteRecordsAnswering(partition =>
        if partition == 1 then KuiMessageAdminResults.failed[DeletedRecords](outage)
        else KafkaFuture.completedFuture(new DeletedRecords(100L))
      )
    ).map { outcome =>
      outcome._1 match {
        case Left(error) => fail(s"a partial purge must still be a receipt: $error")
        case Right(purged) =>
          assertEquals(purged.newLowWatermarks, Map(PartitionId.unsafe(0) -> Offset.unsafe(100L)))
          assertEquals(purged.skipped, Map(PartitionId.unsafe(1) -> "Timeout"))
      }
      assertEquals(outcome._2, List(cluster))
    }
  }

  test("request-class partition refusals never invalidate the client, even when nothing was purged") {
    val refusal = new PolicyViolationException("refused")
    purgeThrough(deleteRecordsAnswering(_ => KuiMessageAdminResults.failed[DeletedRecords](refusal))).map {
      outcome =>
        outcome._1 match {
          case Left(error) => fail(s"policy refusals are a receipt, not an outage: $error")
          case Right(purged) =>
            assertEquals(purged.newLowWatermarks, Map.empty[PartitionId, Offset])
            assertEquals(purged.skipped.keySet, Set(PartitionId.unsafe(0), PartitionId.unsafe(1)))
        }
        assertEquals(outcome._2, Nil)
    }
  }

  test("a whole-call timeout reports the configured admin api timeout rather than a constant") {
    val tuned = connection.copy(admin = AdminTuning.default.copy(apiTimeout = 7.seconds))
    val admin = StubAdmin { case ("describeTopics", _) => throw new TimeoutException("timed out") }
    for {
      logger <- FakeStructuredLogger[IO]
      deleter = new KafkaRecordDeleter[IO](new DirectAdminPool(admin), _ => Some(tuned), logger)
      identity <- deleter.topicId(cluster, orders)
      plan <- deleter.watermarks(cluster, orders)
    } yield {
      assertEquals(identity, Left(InfrastructureError.Timeout("describeTopics", 7000L)))
      assertEquals(plan, Left(InfrastructureError.Timeout("listOffsets", 7000L)))
    }
  }

  test("cleanupPolicy still degrades to None when both describeConfigs and debug logger fail") {
    import cats.syntax.all.*
    def brokenDebugLogger(syncThrow: Boolean): org.typelevel.log4cats.StructuredLogger[IO] = {
      def failLog: IO[Unit] =
        if syncThrow then throw new RuntimeException("sync debug logger failure")
        else IO.raiseError(new RuntimeException("async debug logger failure"))

      new org.typelevel.log4cats.StructuredLogger[IO] {
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = failLog
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = failLog
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = failLog
        def debug(t: Throwable)(message: => String): IO[Unit] = failLog
        def trace(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
    }

    List(false, true).traverse_ { syncThrow =>
      val deleter = new KafkaRecordDeleter[IO](
        new DirectAdminPool(StubAdmin(PartialFunction.empty)),
        id => Option.when(id == cluster)(connection),
        brokenDebugLogger(syncThrow)
      )
      deleter.cleanupPolicy(cluster, orders).map(assertEquals(_, None))
    }
  }
}
