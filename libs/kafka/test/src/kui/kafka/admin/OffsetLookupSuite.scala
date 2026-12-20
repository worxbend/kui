package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, CopyOnWriteArrayList}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref, Resource}
import org.apache.kafka.clients.admin.{
  Admin,
  DescribeTopicsResult,
  KuiTestAdminResults,
  ListOffsetsResult,
  OffsetSpec,
  TopicDescription
}
import org.apache.kafka.common.errors.{
  TimeoutException,
  TopicAuthorizationException,
  UnknownTopicOrPartitionException
}
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, TopicPartition as KafkaTopicPartition, TopicPartitionInfo}

import kui.kafka.{AdminClientPool, AdminMetrics, BatchResult, FakeAdminMetrics, SkipReason}
import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName, TopicPartition}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FailingStructuredLogger

/** The sixty-second timeout, and the code that stops it happening.
  *
  * A `listOffsets` request naming a partition with no leader does not fail: the client retries metadata
  * silently until `default.api.timeout.ms` expires. So the assertions here are as much about the call that is
  * *not* made as about the answers that come back.
  */
final class OffsetLookupSuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private val leader = new Node(1, "broker", 9092)

  private def partition(n: Int): TopicPartition =
    TopicPartition(TopicName.unsafe("orders"), PartitionId.unsafe(n))

  private def kafkaPartition(n: Int): KafkaTopicPartition = new KafkaTopicPartition("orders", n)

  /** Kafka's own "there is no leader" value on the metadata path.
    *
    * `TopicPartitionInfo.leader` is documented as null when there is no leader, and `KafkaAdminClient` builds
    * these from `MetadataResponse`, which carries a leader id of `-1` and turns it into `Node.noNode()`
    * rather than into a null. Both shapes therefore reach KUI, and the second is the one a real broker sends.
    */
  private def noNodeLeader(n: Int): TopicPartitionInfo =
    new TopicPartitionInfo(n, Node.noNode(), List(leader).asJava, List(leader).asJava)

  private def info(n: Int, hasLeader: Boolean): TopicPartitionInfo =
    new TopicPartitionInfo(
      n,
      if hasLeader then leader else null,
      List(leader).asJava,
      List(leader).asJava
    )

  private def describeTopics(partitions: List[TopicPartitionInfo]): DescribeTopicsResult = {
    val description = new TopicDescription("orders", false, partitions.asJava)
    KuiTestAdminResults.describeTopics(Map("orders" -> KafkaFuture.completedFuture(description)).asJava)
  }

  private def listOffsets(offsets: Map[KafkaTopicPartition, Long]): ListOffsetsResult = {
    val infos = offsets.map { (tp, offset) =>
      tp -> new ListOffsetsResult.ListOffsetsResultInfo(offset, -1L, java.util.Optional.empty())
    }
    KuiTestAdminResults.listOffsets(
      infos.map((tp, resultInfo) => tp -> KafkaFuture.completedFuture(resultInfo)).asJava
    )
  }

  /** Records whether `listOffsets` was called at all, which is the assertion for a fully offline topic. */
  private def lookupWith(
      partitions: List[TopicPartitionInfo],
      offsets: Map[KafkaTopicPartition, Long]
  ): IO[(OffsetLookup[IO], IO[Int])] =
    IO(new AtomicInteger(0)).map { calls =>
      val admin: Admin = StubAdmin {
        case "describeTopics" => describeTopics(partitions)
        case "listOffsets" =>
          val _ = calls.incrementAndGet()
          listOffsets(offsets)
      }

      (OffsetLookup.make[IO](StubAdmin.pool(admin)), IO(calls.get()))
    }

  test("a leaderless partition is filtered out before the request and returned as a skip") {
    for {
      pair <- lookupWith(
        List(info(0, hasLeader = true), info(1, hasLeader = false)),
        Map(kafkaPartition(0) -> 100L)
      )
      (lookup, calls) = pair
      answer <- lookup.endOffsets(connection, Set(partition(0), partition(1)))
      made <- calls
    } yield {
      assertEquals(answer.map(_.values), Right(Map(partition(0) -> Offset.unsafe(100L))))
      assertEquals(answer.map(_.skipped), Right(Map(partition(1) -> SkipReason.NoLeader)))
      assertEquals(made, 1)
    }
  }

  test("a request whose every partition is leaderless makes no Kafka call at all") {
    for {
      pair <- lookupWith(List(info(0, hasLeader = false)), Map.empty)
      (lookup, calls) = pair
      answer <- lookup.endOffsets(connection, Set(partition(0)))
      made <- calls
    } yield {
      assertEquals(answer.map(_.values), Right(Map.empty[TopicPartition, Offset]))
      assertEquals(answer.map(_.skipped), Right(Map(partition(0) -> SkipReason.NoLeader)))
      assertEquals(
        made,
        0,
        clue = "the one-minute timeout was paid for a question metadata had already answered"
      )
    }
  }

  test("no record at or after the timestamp is None, not the end offset") {
    for {
      pair <- lookupWith(List(info(0, hasLeader = true)), Map(kafkaPartition(0) -> -1L))
      (lookup, _) = pair
      answer <- lookup.offsetsForTimes(connection, Map(partition(0) -> 1700000000000L))
    } yield assertEquals(answer.map(_.values), Right(Map(partition(0) -> None)))
  }

  test("asking for nothing makes no call") {
    val exploding = OffsetLookup.make[IO](StubAdmin.pool(StubAdmin(PartialFunction.empty)))
    exploding
      .endOffsets(connection, Set.empty)
      .map(answer => assertEquals(answer.map(_.isEmpty), Right(true)))
  }

  test("a partition the broker answered without an offset is a skip, never a zero") {
    // `required`'s own docstring: "a skip with a stated reason, never a substituted zero. A zero here
    // would read on screen as 'this partition is empty', which is a different and quite specific lie."
    // Nothing asserted it: substituting `Offset.unsafe(0)` for the missing partition left all 279 cases
    // in this module, `libs/kafka-auth` and `libs/serde-confluent` green. Both partitions have leaders
    // here, so the filter is not what removes the second one — the broker simply did not answer for it.
    for {
      pair <- lookupWith(
        List(info(0, hasLeader = true), info(1, hasLeader = true)),
        Map(kafkaPartition(0) -> 100L)
      )
      (lookup, _) = pair
      answer <- lookup.endOffsets(connection, Set(partition(0), partition(1)))
    } yield {
      assertEquals(answer.map(_.values), Right(Map(partition(0) -> Offset.unsafe(100L))))
      assertEquals(
        answer.map(_.values.get(partition(1))),
        Right(None),
        clue = "a partition with no answer was given a number instead of a reason"
      )
      assertEquals(answer.map(_.skipped.keySet), Right(Set(partition(1))))
      assertEquals(
        answer.map(_.skipped.get(partition(1)).map {
          case SkipReason.Failed(code, _) => code
          case other => fail(s"expected a stated failure, got $other")
        }),
        Right(Some(ErrorCode.UpstreamUnavailable))
      )
    }
  }

  test("a leader Kafka reports as the no-node is no leader, and no request is sent for it") {
    // The branch a real broker takes. `Option(info.leader).isEmpty` alone is true only for the null
    // shape; dropping the `info.leader.id < 0` half of the test left every case in this module green
    // while restoring the sixty-second timeout this component exists to prevent.
    for {
      pair <- lookupWith(List(noNodeLeader(0)), Map.empty)
      (lookup, calls) = pair
      offline <- lookup.leaderless(connection, Set(partition(0)))
      answer <- lookup.endOffsets(connection, Set(partition(0)))
      made <- calls
    } yield {
      assertEquals(offline, Right(Set(partition(0))))
      assertEquals(answer.map(_.skipped), Right(Map(partition(0) -> SkipReason.NoLeader)))
      assertEquals(made, 0, clue = "listOffsets was sent for a partition whose leader is node -1")
    }
  }

  test("leaderless names the offline partitions, so a reset can refuse before it plans") {
    for {
      pair <- lookupWith(List(info(0, hasLeader = true), info(1, hasLeader = false)), Map.empty)
      (lookup, _) = pair
      offline <- lookup.leaderless(connection, Set(partition(0), partition(1)))
    } yield assertEquals(offline, Right(Set(partition(1))))
  }

  private def topicPartition(topic: String, n: Int): TopicPartition =
    TopicPartition(TopicName.unsafe(topic), PartitionId.unsafe(n))

  private def kafkaTp(topic: String, n: Int): KafkaTopicPartition =
    new KafkaTopicPartition(topic, n)

  private def failedFuture[A](failure: Throwable): KafkaFuture[A] =
    KuiTestAdminResults.failed[A](failure)

  private def describeTopicsMap(
      futures: Map[String, KafkaFuture[TopicDescription]]
  ): DescribeTopicsResult =
    KuiTestAdminResults.describeTopics(futures.asJava)

  private def listOffsetsMap(
      futures: Map[KafkaTopicPartition, KafkaFuture[ListOffsetsResult.ListOffsetsResultInfo]]
  ): ListOffsetsResult =
    KuiTestAdminResults.listOffsets(futures.asJava)

  test("deleted and unauthorized topics in describeTopics isolate to skipped partitions") {
    val orders0 = topicPartition("orders", 0)
    val deleted0 = topicPartition("deleted", 0)
    val secret0 = topicPartition("secret", 0)

    val described = describeTopicsMap(
      Map(
        "orders" -> KafkaFuture.completedFuture(
          new TopicDescription("orders", false, List(info(0, hasLeader = true)).asJava)
        ),
        "deleted" -> failedFuture(new UnknownTopicOrPartitionException("deleted")),
        "secret" -> failedFuture(new TopicAuthorizationException("no DESCRIBE on secret"))
      )
    )
    val admin = StubAdmin {
      case "describeTopics" => described
      case "listOffsets" => listOffsets(Map(kafkaTp("orders", 0) -> 42L))
    }
    val lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))

    for {
      offsets <- lookup.endOffsets(connection, Set(orders0, deleted0, secret0))
      offline <- lookup.leaderless(connection, Set(orders0, deleted0, secret0))
    } yield {
      assertEquals(offsets.map(_.values), Right(Map(orders0 -> Offset.unsafe(42L))))
      assertEquals(
        offsets.map(_.skipped),
        Right(
          Map(
            deleted0 -> SkipReason.NotFound("UnknownTopicOrPartition"),
            secret0 -> SkipReason.NotAuthorized("TopicAuthorization")
          )
        )
      )
      assertEquals(offline, Right(Set(deleted0, secret0)))
    }
  }

  test("describeTopics chunks topics by topicChunkSize") {
    val seenChunks = new CopyOnWriteArrayList[List[String]]()
    val admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "describeTopics" then {
              val names = Option(args)
                .flatMap(_.headOption)
                .collect { case ids: java.util.Collection[?] => ids.asScala.map(_.toString).toList }
                .getOrElse(Nil)
              val _ = seenChunks.add(names)
              describeTopicsMap(
                names.map { name =>
                  name -> KafkaFuture.completedFuture(
                    new TopicDescription(name, false, List(info(0, hasLeader = true)).asJava)
                  )
                }.toMap
              )
            } else if method.getName == "listOffsets" then {
              val requested = Option(args)
                .flatMap(_.headOption)
                .collect { case map: java.util.Map[?, ?] =>
                  map.keySet.asScala.collect { case tp: KafkaTopicPartition => tp -> 7L }.toMap
                }
                .getOrElse(Map.empty)
              listOffsets(requested)
            } else throw new AssertionError(s"unexpected Admin method ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

    val chunkedConn = connection.copy(
      admin = connection.admin.copy(topicChunkSize = 2, partitionChunkSize = 0)
    )
    val wanted = Set("t1", "t2", "t3", "t4", "t5").map(topicPartition(_, 0))

    OffsetLookup.make[IO](StubAdmin.pool(admin)).endOffsets(chunkedConn, wanted).map { answer =>
      assertEquals(answer.map(_.values.keySet), Right(wanted))
      assertEquals(answer.map(_.skipped), Right(Map.empty[TopicPartition, SkipReason]))
      assertEquals(seenChunks.asScala.toList.map(_.size).sorted, List(1, 2, 2))
    }
  }

  test("per-partition suppressible failure in listOffsets isolates without failing sibling partitions") {
    val p0 = partition(0)
    val p1 = partition(1)
    val result = listOffsetsMap(
      Map(
        kafkaPartition(0) -> KafkaFuture.completedFuture(
          new ListOffsetsResult.ListOffsetsResultInfo(88L, -1L, java.util.Optional.empty())
        ),
        kafkaPartition(1) -> failedFuture(new TopicAuthorizationException("no DESCRIBE"))
      )
    )
    val admin = StubAdmin {
      case "describeTopics" => describeTopics(List(info(0, hasLeader = true), info(1, hasLeader = true)))
      case "listOffsets" => result
    }

    OffsetLookup.make[IO](StubAdmin.pool(admin)).endOffsets(connection, Set(p0, p1)).map { answer =>
      assertEquals(answer.map(_.values), Right(Map(p0 -> Offset.unsafe(88L))))
      assertEquals(answer.map(_.skipped), Right(Map(p1 -> SkipReason.NotAuthorized("TopicAuthorization"))))
    }
  }

  test("reconnect timeout in listOffsets or describeTopics invalidates the pooled client") {
    val p0 = partition(0)
    val timedOutDescribe = describeTopicsMap(
      Map("orders" -> failedFuture(new TimeoutException("metadata timed out")))
    )
    val healthyDescribe = describeTopics(List(info(0, hasLeader = true)))
    val timedOutOffsets = listOffsetsMap(
      Map(kafkaPartition(0) -> failedFuture(new TimeoutException("listOffsets timed out")))
    )
    val healthyOffsets = listOffsets(Map(kafkaPartition(0) -> 12L))

    for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      metrics <- FakeAdminMetrics.create[IO]
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(
          created.updateAndGet(_ + 1).map { generation =>
            StubAdmin {
              case "describeTopics" => if generation == 1 then timedOutDescribe else healthyDescribe
              case "listOffsets" => if generation == 2 then timedOutOffsets else healthyOffsets
            }
          }
        )(_ => closed.update(_ + 1))
      outcomes <- AdminClientPool.resourceWith[IO](metrics, factory).use { pool =>
        val lookup = OffsetLookup.make[IO](pool)
        for {
          first <- lookup.endOffsets(connection, Set(p0))
          second <- lookup.endOffsets(connection, Set(p0))
          third <- lookup.endOffsets(connection, Set(p0))
        } yield (first, second, third)
      }
      totalCreated <- created.get
      totalClosed <- closed.get
      recorded <- metrics.entries
    } yield {
      val (first, second, third) = outcomes
      assertEquals(
        first,
        Left(InfrastructureError.Timeout(OffsetLookup.Operation, connection.admin.apiTimeout.toMillis))
      )
      assertEquals(
        second,
        Left(InfrastructureError.Timeout(OffsetLookup.Operation, connection.admin.apiTimeout.toMillis))
      )
      assertEquals(third.map(_.values), Right(Map(p0 -> Offset.unsafe(12L))))
      assertEquals(totalCreated, 3)
      assertEquals(totalClosed, 3)
      assertEquals(recorded.map(_.succeeded), List(false, false, true))
    }
  }

  test("early non-suppressible failure in describeTopics cancels pending sibling topic futures") {
    val alpha0 = topicPartition("alpha", 0)
    val beta0 = topicPartition("beta", 0)
    val gamma0 = topicPartition("gamma", 0)
    val serialConn = connection.copy(admin = connection.admin.copy(parallelism = 1))

    for {
      betaPending <- IO(new KafkaFutureImpl[TopicDescription]())
      gammaPending <- IO(new KafkaFutureImpl[TopicDescription]())
      described = describeTopicsMap(
        Map(
          "alpha" -> failedFuture(new TimeoutException("alpha timed out")),
          "beta" -> betaPending,
          "gamma" -> gammaPending
        )
      )
      admin = StubAdmin { case "describeTopics" => described }
      outcome <- OffsetLookup
        .make[IO](StubAdmin.pool(admin))
        .endOffsets(serialConn, Set(alpha0, beta0, gamma0))
      betaCancelled <- IO(betaPending.isCancelled)
      gammaCancelled <- IO(gammaPending.isCancelled)
    } yield {
      assertEquals(
        outcome,
        Left(InfrastructureError.Timeout(OffsetLookup.Operation, serialConn.admin.apiTimeout.toMillis))
      )
      assert(betaCancelled, "unawaited beta describeTopics future remained pending after early timeout")
      assert(gammaCancelled, "unawaited gamma describeTopics future remained pending after early timeout")
    }
  }

  test("early non-suppressible failure in listOffsets cancels pending sibling partition futures") {
    val p0 = partition(0)
    val p1 = partition(1)
    val p2 = partition(2)
    val serialConn = connection.copy(admin = connection.admin.copy(parallelism = 1))

    for {
      pending1 <- IO(new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]())
      pending2 <- IO(new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]())
      offsets = listOffsetsMap(
        Map(
          kafkaPartition(0) -> failedFuture(new TimeoutException("p0 timed out")),
          kafkaPartition(1) -> pending1,
          kafkaPartition(2) -> pending2
        )
      )
      admin = StubAdmin {
        case "describeTopics" =>
          describeTopics(
            List(info(0, hasLeader = true), info(1, hasLeader = true), info(2, hasLeader = true))
          )
        case "listOffsets" => offsets
      }
      outcome <- OffsetLookup.make[IO](StubAdmin.pool(admin)).endOffsets(serialConn, Set(p0, p1, p2))
      p1Cancelled <- IO(pending1.isCancelled)
      p2Cancelled <- IO(pending2.isCancelled)
    } yield {
      assertEquals(
        outcome,
        Left(InfrastructureError.Timeout(OffsetLookup.Operation, serialConn.admin.apiTimeout.toMillis))
      )
      assert(p1Cancelled, "unawaited partition 1 listOffsets future remained pending")
      assert(p2Cancelled, "unawaited partition 2 listOffsets future remained pending")
    }
  }

  test("cancelling endOffsets mid-flight cancels all pending sibling listOffsets futures") {
    val p0 = partition(0)
    val p1 = partition(1)
    val serialConn = connection.copy(admin = connection.admin.copy(parallelism = 1))

    for {
      pending0 <- IO(new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]())
      pending1 <- IO(new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]())
      called <- IO(new CompletableFuture[Unit]())
      offsets = listOffsetsMap(
        Map(
          kafkaPartition(0) -> pending0,
          kafkaPartition(1) -> pending1
        )
      )
      admin = StubAdmin {
        case "describeTopics" =>
          describeTopics(List(info(0, hasLeader = true), info(1, hasLeader = true)))
        case "listOffsets" =>
          val _ = called.complete(())
          offsets
      }
      fiber <- OffsetLookup.make[IO](StubAdmin.pool(admin)).endOffsets(serialConn, Set(p0, p1)).start
      _ <- IO.fromCompletableFuture(IO.pure(called))
      _ <- fiber.cancel
      p0Cancelled <- IO(pending0.isCancelled)
      p1Cancelled <- IO(pending1.isCancelled)
    } yield {
      assert(p0Cancelled, "awaited partition 0 listOffsets future was not cancelled")
      assert(p1Cancelled, "unawaited sibling partition 1 listOffsets future was not cancelled")
    }
  }

  test("all-leaderless short-circuit survives a failing logger") {
    val failingLog = new FailingStructuredLogger[IO](new IllegalStateException("appender failed"))
    val admin = StubAdmin { case "describeTopics" => describeTopics(List(info(0, hasLeader = false))) }
    val lookup = OffsetLookup.make[IO](StubAdmin.pool(admin), Some(failingLog))

    lookup.endOffsets(connection, Set(partition(0))).map { answer =>
      assertEquals(answer.map(_.values), Right(Map.empty[TopicPartition, Offset]))
      assertEquals(answer.map(_.skipped), Right(Map(partition(0) -> SkipReason.NoLeader)))
    }
  }

  // ---------------------------------------------------------------- shared-metadata multi-spec queries

  private def multiSpecAdmin(
      describeCalls: AtomicInteger,
      listCalls: AtomicInteger,
      partitions: List[TopicPartitionInfo],
      earliest: Map[KafkaTopicPartition, Long],
      latest: Map[KafkaTopicPartition, Long],
      timestamp: Map[KafkaTopicPartition, Long] = Map.empty
  ): Admin =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "describeTopics" then {
              val _ = describeCalls.incrementAndGet()
              describeTopics(partitions)
            } else if method.getName == "listOffsets" then {
              val _ = listCalls.incrementAndGet()
              val request = Option(args)
                .flatMap(_.headOption)
                .collect { case map: java.util.Map[?, ?] => map.asScala.toMap }
                .getOrElse(Map.empty)
              val answers = request.toList.flatMap {
                case (tp: KafkaTopicPartition, spec: OffsetSpec) =>
                  val source = spec match {
                    case _: OffsetSpec.EarliestSpec => earliest
                    case _: OffsetSpec.LatestSpec => latest
                    case _: OffsetSpec.TimestampSpec => timestamp
                    case _ => Map.empty[KafkaTopicPartition, Long]
                  }
                  source.get(tp).map(tp -> _)
                case _ => None
              }.toMap
              listOffsets(answers)
            } else throw new AssertionError(s"unexpected Admin method ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

  test("offsetBounds runs describeTopics once and shares metadata across end and beginning lookups") {
    for {
      describeCalls <- IO(new AtomicInteger(0))
      listCalls <- IO(new AtomicInteger(0))
      admin = multiSpecAdmin(
        describeCalls = describeCalls,
        listCalls = listCalls,
        partitions = List(info(0, hasLeader = true), info(1, hasLeader = false)),
        earliest = Map(kafkaPartition(0) -> 10L),
        latest = Map(kafkaPartition(0) -> 100L)
      )
      lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))
      bounds <- lookup.offsetBounds(connection, Set(partition(0), partition(1)))
      describes <- IO(describeCalls.get())
      lists <- IO(listCalls.get())
    } yield {
      assertEquals(describes, 1, "offsetBounds must issue exactly one describeTopics sweep")
      assertEquals(lists, 2, "offsetBounds must issue one latest and one earliest listOffsets sweep")
      assertEquals(bounds._1.map(_.values), Right(Map(partition(0) -> Offset.unsafe(100L))))
      assertEquals(bounds._1.map(_.skipped), Right(Map(partition(1) -> SkipReason.NoLeader)))
      assertEquals(bounds._2.map(_.values), Right(Map(partition(0) -> Offset.unsafe(10L))))
      assertEquals(bounds._2.map(_.skipped), Right(Map(partition(1) -> SkipReason.NoLeader)))
    }
  }

  test("offsetBounds makes no calls for empty partitions and no listOffsets when all are leaderless") {
    for {
      describeCalls <- IO(new AtomicInteger(0))
      listCalls <- IO(new AtomicInteger(0))
      admin = multiSpecAdmin(
        describeCalls = describeCalls,
        listCalls = listCalls,
        partitions = List(info(0, hasLeader = false)),
        earliest = Map.empty,
        latest = Map.empty
      )
      lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))
      emptyBounds <- lookup.offsetBounds(connection, Set.empty)
      describesAfterEmpty <- IO(describeCalls.get())
      offlineBounds <- lookup.offsetBounds(connection, Set(partition(0)))
      describesAfterOffline <- IO(describeCalls.get())
      listsAfterOffline <- IO(listCalls.get())
    } yield {
      assertEquals(describesAfterEmpty, 0)
      assertEquals(emptyBounds._1.map(_.isEmpty), Right(true))
      assertEquals(emptyBounds._2.map(_.isEmpty), Right(true))
      assertEquals(describesAfterOffline, 1)
      assertEquals(listsAfterOffline, 0)
      assertEquals(offlineBounds._1.map(_.skipped), Right(Map(partition(0) -> SkipReason.NoLeader)))
      assertEquals(offlineBounds._2.map(_.skipped), Right(Map(partition(0) -> SkipReason.NoLeader)))
    }
  }

  test("offsetBounds keeps ends and begins independent when one spec times out and invalidates the pool") {
    val p0 = partition(0)
    val timedOutEarliest: Admin = Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "describeTopics" then describeTopics(List(info(0, hasLeader = true)))
            else if method.getName == "listOffsets" then {
              val request = Option(args)
                .flatMap(_.headOption)
                .collect { case map: java.util.Map[?, ?] => map.asScala.toMap }
                .getOrElse(Map.empty)
              val isEarliest = request.values.exists(_.isInstanceOf[OffsetSpec.EarliestSpec])
              if isEarliest then
                listOffsetsMap(Map(kafkaPartition(0) -> failedFuture(new TimeoutException("earliest slow"))))
              else listOffsets(Map(kafkaPartition(0) -> 99L))
            } else throw new AssertionError(s"unexpected Admin method ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

    for {
      created <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      factory: AdminClientPool.Factory[IO] = (_, _, _) =>
        Resource.make(created.update(_ + 1).as(timedOutEarliest))(_ => closed.update(_ + 1))
      bounds <- AdminClientPool.resourceWith[IO](AdminMetrics.noop[IO], factory).use { pool =>
        val lookup = OffsetLookup.make[IO](pool)
        lookup.offsetBounds(connection, Set(p0)) <* lookup.leaderless(connection, Set(p0))
      }
      totalCreated <- created.get
      totalClosed <- closed.get
    } yield {
      assertEquals(bounds._1.map(_.values), Right(Map(p0 -> Offset.unsafe(99L))))
      assertEquals(
        bounds._2,
        Left(InfrastructureError.Timeout(OffsetLookup.Operation, connection.admin.apiTimeout.toMillis))
      )
      assertEquals(totalCreated, 2, "timeout in earliest listOffsets must invalidate the pooled client")
      assertEquals(totalClosed, 2)
    }
  }

  test("offsetWindow runs describeTopics once across leaderless, beginning, end, and optional timestamp") {
    for {
      describeCalls <- IO(new AtomicInteger(0))
      listCalls <- IO(new AtomicInteger(0))
      admin = multiSpecAdmin(
        describeCalls = describeCalls,
        listCalls = listCalls,
        partitions = List(info(0, hasLeader = true), info(1, hasLeader = false), info(2, hasLeader = true)),
        earliest = Map(kafkaPartition(0) -> 5L, kafkaPartition(2) -> 0L),
        latest = Map(kafkaPartition(0) -> 50L, kafkaPartition(2) -> 20L),
        timestamp = Map(kafkaPartition(0) -> 25L, kafkaPartition(2) -> -1L)
      )
      lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))
      withoutTs <- lookup.offsetWindow(connection, Set(partition(0), partition(1), partition(2)), None)
      describesAfterNoTs <- IO(describeCalls.get())
      listsAfterNoTs <- IO(listCalls.get())
      withTs <- lookup.offsetWindow(
        connection,
        Set(partition(0), partition(1), partition(2)),
        Some(1700000000000L)
      )
      describesAfterTs <- IO(describeCalls.get())
      listsAfterTs <- IO(listCalls.get())
    } yield {
      assertEquals(describesAfterNoTs, 1, "offsetWindow(None) must run describeTopics once")
      assertEquals(listsAfterNoTs, 2, "offsetWindow(None) must run earliest and latest listOffsets only")
      assertEquals(describesAfterTs, 2, "offsetWindow(Some) must run describeTopics once")
      assertEquals(listsAfterTs, 5, "offsetWindow(Some) must run earliest, latest, and timestamp listOffsets")

      withoutTs match {
        case Right(window) =>
          assertEquals(window.leaderless, Set(partition(1)))
          assertEquals(
            window.beginning.values,
            Map(partition(0) -> Offset.unsafe(5L), partition(2) -> Offset.unsafe(0L))
          )
          assertEquals(
            window.end.values,
            Map(partition(0) -> Offset.unsafe(50L), partition(2) -> Offset.unsafe(20L))
          )
          assertEquals(window.atTimestamp.isEmpty, true)
        case Left(error) => fail(s"expected Right window without timestamp, got $error")
      }

      withTs match {
        case Right(window) =>
          assertEquals(window.leaderless, Set(partition(1)))
          assertEquals(
            window.atTimestamp.values,
            Map(partition(0) -> Some(Offset.unsafe(25L)), partition(2) -> None)
          )
        case Left(error) => fail(s"expected Right window with timestamp, got $error")
      }
    }
  }

  test("offsetWindow makes no listOffsets calls when every partition is leaderless") {
    for {
      describeCalls <- IO(new AtomicInteger(0))
      listCalls <- IO(new AtomicInteger(0))
      admin = multiSpecAdmin(
        describeCalls = describeCalls,
        listCalls = listCalls,
        partitions = List(info(0, hasLeader = false)),
        earliest = Map.empty,
        latest = Map.empty,
        timestamp = Map.empty
      )
      lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))
      window <- lookup.offsetWindow(connection, Set(partition(0)), Some(1700000000000L))
      describes <- IO(describeCalls.get())
      lists <- IO(listCalls.get())
    } yield {
      assertEquals(describes, 1)
      assertEquals(lists, 0)
      assertEquals(
        window,
        Right(
          OffsetLookup.OffsetWindowResult(
            leaderless = Set(partition(0)),
            beginning = BatchResult.empty,
            end = BatchResult.empty,
            atTimestamp = BatchResult.empty
          )
        )
      )
    }
  }

  test("default OffsetLookup trait methods delegate offsetBounds and offsetWindow to core methods") {
    val p0 = partition(0)
    val p1 = partition(1)
    val minimal = new OffsetLookup[IO] {
      def endOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) =
        IO.pure(Right(BatchResult.complete(partitions.map(_ -> Offset.unsafe(100L)).toMap)))
      def beginningOffsets(conn: ClusterConnection, partitions: Set[TopicPartition]) =
        IO.pure(Right(BatchResult.complete(partitions.map(_ -> Offset.unsafe(10L)).toMap)))
      def offsetsForTimes(conn: ClusterConnection, timestamps: Map[TopicPartition, Long]) =
        IO.pure(Right(BatchResult.complete(timestamps.map((tp, _) => tp -> Some(Offset.unsafe(50L))))))
      def leaderless(conn: ClusterConnection, partitions: Set[TopicPartition]) =
        IO.pure(Right(Set(p1).intersect(partitions)))
    }

    for {
      bounds <- minimal.offsetBounds(connection, Set(p0))
      window <- minimal.offsetWindow(connection, Set(p0, p1), Some(1234L))
    } yield {
      assertEquals(bounds._1.map(_.values), Right(Map(p0 -> Offset.unsafe(100L))))
      assertEquals(bounds._2.map(_.values), Right(Map(p0 -> Offset.unsafe(10L))))
      assertEquals(
        window,
        Right(
          OffsetLookup.OffsetWindowResult(
            leaderless = Set(p1),
            beginning = BatchResult.complete(Map(p0 -> Offset.unsafe(10L))),
            end = BatchResult.complete(Map(p0 -> Offset.unsafe(100L))),
            atTimestamp = BatchResult.complete(Map(p0 -> Some(Offset.unsafe(50L))))
          )
        )
      )
    }
  }

  test("offsetBounds and offsetWindow enforce a shared parallelism bulkhead across concurrent specs") {
    val parts = (0 until 4).map(partition).toSet
    val infos = (0 until 4).map(n => info(n, hasLeader = true)).toList
    val cappedConn = connection.copy(
      admin = connection.admin.copy(partitionChunkSize = 1, parallelism = 2)
    )

    def runCapped[A](expectedRpcCount: Int)(invoke: OffsetLookup[IO] => IO[A]): IO[(A, Int)] =
      TestControl.executeEmbed {
        val inFlight = new AtomicInteger(0)
        val peak = new AtomicInteger(0)
        val pending = new ConcurrentLinkedQueue[() => Unit]()

        val admin = Proxy
          .newProxyInstance(
            getClass.getClassLoader,
            Array(classOf[Admin]),
            new InvocationHandler {
              def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
                if method.getName == "describeTopics" then describeTopics(infos)
                else if method.getName == "listOffsets" then {
                  val now = inFlight.incrementAndGet()
                  val _ = peak.accumulateAndGet(now, math.max)
                  val request = Option(args)
                    .flatMap(_.headOption)
                    .collect { case map: java.util.Map[?, ?] => map.asScala.toMap }
                    .getOrElse(Map.empty)
                  val futures = request.toList.collect { case (tp: KafkaTopicPartition, spec: OffsetSpec) =>
                    val future = new KafkaFutureImpl[ListOffsetsResult.ListOffsetsResultInfo]()
                    val offsetValue = spec match {
                      case _: OffsetSpec.EarliestSpec => tp.partition.toLong * 10L
                      case _: OffsetSpec.LatestSpec => tp.partition.toLong * 100L + 50L
                      case _: OffsetSpec.TimestampSpec => tp.partition.toLong * 50L + 5L
                      case _ => 0L
                    }
                    (tp, future, offsetValue)
                  }
                  val _ = pending.offer { () =>
                    val _ = inFlight.decrementAndGet()
                    futures.foreach { case (_, future, offsetValue) =>
                      val _ = future.complete(
                        new ListOffsetsResult.ListOffsetsResultInfo(
                          offsetValue,
                          -1L,
                          java.util.Optional.empty()
                        )
                      )
                    }
                  }
                  listOffsetsMap(futures.map { case (tp, future, _) =>
                    tp -> (future: KafkaFuture[ListOffsetsResult.ListOffsetsResultInfo])
                  }.toMap)
                } else throw new AssertionError(s"unexpected Admin method ${method.getName}")
            }
          )
          .asInstanceOf[Admin]

        val lookup = OffsetLookup.make[IO](StubAdmin.pool(admin))

        def pollAll(): List[() => Unit] =
          Iterator.continually(pending.poll()).takeWhile(_ != null).toList

        def drain(completed: Int, held: List[() => Unit]): IO[Unit] =
          if completed == expectedRpcCount then
            IO {
              assertEquals(held, Nil, "unexpected leftover held RPCs")
              assert(pending.isEmpty, "unexpected leftover queued RPCs")
            }
          else
            // Under TestControl, virtual time advances only once every runnable fiber has parked
            // (either awaiting a KafkaFuture or blocked on the shared bulkhead semaphore), proving
            // deterministically that no 3rd RPC slips past parallelism = 2 in zero wall-clock time.
            IO.sleep(1.second) >> IO(pollAll()).flatMap { arrived =>
              val active = held ++ arrived
              val remaining = expectedRpcCount - completed
              val expectedActive = math.min(2, remaining)
              IO {
                assertEquals(
                  active.size,
                  expectedActive,
                  s"expected $expectedActive active RPCs with $remaining remaining, got ${active.size}"
                )
                assertEquals(
                  inFlight.get(),
                  expectedActive,
                  s"bulkhead allowed ${inFlight.get()} concurrent RPCs (limit=2)"
                )
              } >>
                IO(active.head()) >>
                drain(completed + 1, active.tail)
            }

        for {
          fiber <- invoke(lookup).start
          _ <- drain(completed = 0, held = Nil)
          result <- fiber.joinWithNever
        } yield (result, peak.get())
      }

    for {
      boundsOutcome <- runCapped(expectedRpcCount = 8)(_.offsetBounds(cappedConn, parts))
      (bounds, boundsPeak) = boundsOutcome
      windowOutcome <- runCapped(expectedRpcCount = 12)(
        _.offsetWindow(cappedConn, parts, Some(1700000000000L))
      )
      (window, windowPeak) = windowOutcome
    } yield {
      assertEquals(boundsPeak, 2, "offsetBounds exceeded shared parallelism bulkhead")
      assertEquals(
        bounds._1.map(_.values),
        Right((0 until 4).map(n => partition(n) -> Offset.unsafe(n.toLong * 100L + 50L)).toMap)
      )
      assertEquals(
        bounds._2.map(_.values),
        Right((0 until 4).map(n => partition(n) -> Offset.unsafe(n.toLong * 10L)).toMap)
      )
      assertEquals(windowPeak, 2, "offsetWindow exceeded shared parallelism bulkhead")
      window match {
        case Right(res) =>
          assertEquals(res.leaderless, Set.empty[TopicPartition])
          assertEquals(
            res.beginning.values,
            (0 until 4).map(n => partition(n) -> Offset.unsafe(n.toLong * 10L)).toMap
          )
          assertEquals(
            res.end.values,
            (0 until 4).map(n => partition(n) -> Offset.unsafe(n.toLong * 100L + 50L)).toMap
          )
          assertEquals(
            res.atTimestamp.values,
            (0 until 4).map(n => partition(n) -> Some(Offset.unsafe(n.toLong * 50L + 5L))).toMap
          )
        case Left(err) => fail(s"expected Right offsetWindow, got $err")
      }
    }
  }
}
