package kui.message.infrastructure

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.Optional

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.Outcome
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.consumer.{
  CloseOptions,
  ConsumerRecord,
  KafkaConsumer,
  MockConsumer,
  OffsetAndTimestamp
}
import org.apache.kafka.common.errors.{TimeoutException, TopicAuthorizationException}
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.{Node, PartitionInfo, TopicPartition}
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.browse.IsolationLevel
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.testkit.KuiIOSuite

final class KafkaBrowseConsumerSuite extends KuiIOSuite {

  test("header size counts UTF-8 bytes rather than UTF-16 code units") {
    val key = "ключ"
    val value = Array[Byte](1, 2, 3)
    val headers = new RecordHeaders().add(key, value)
    val record = new ConsumerRecord[Array[Byte], Array[Byte]](
      "orders.v1",
      0,
      42L,
      0L,
      TimestampType.CREATE_TIME,
      0,
      0,
      Array.emptyByteArray,
      Array.emptyByteArray,
      headers,
      Optional.empty[Integer]()
    )

    IO {
      val raw = KafkaBrowseConsumer.rawRecordOf(record)
      val expected = key.getBytes(UTF_8).length + value.length

      assertEquals(raw.headersSize, expected)
      assertEquals(expected, 11, clue = "the Cyrillic key occupies eight bytes and the value three")
    }
  }

  test("rawRecordOf handles empty headers, mixed null/non-null headers, and negative sizes in one pass") {
    val emptyRecord = new ConsumerRecord[Array[Byte], Array[Byte]](
      "orders.v1",
      2,
      7L,
      1000L,
      TimestampType.LOG_APPEND_TIME,
      -1,
      -1,
      null,
      null,
      new RecordHeaders(),
      Optional.empty[Integer]()
    )
    val headers = new RecordHeaders()
      .add("alpha", Array[Byte](1, 2))
      .add("empty-val", null)
      .add("beta", Array.emptyByteArray)
    val multiRecord = new ConsumerRecord[Array[Byte], Array[Byte]](
      "orders.v1",
      1,
      9L,
      2000L,
      TimestampType.NO_TIMESTAMP_TYPE,
      3,
      4,
      Array[Byte](1, 2, 3),
      Array[Byte](4, 5, 6, 7),
      headers,
      Optional.empty[Integer]()
    )

    IO {
      val emptyRaw = KafkaBrowseConsumer.rawRecordOf(emptyRecord)
      assertEquals(emptyRaw.headers, Nil)
      assertEquals(emptyRaw.headersSize, 0)
      assertEquals(emptyRaw.keySize, 0)
      assertEquals(emptyRaw.valueSize, 0)
      assertEquals(emptyRaw.key, None)
      assertEquals(emptyRaw.value, None)
      assertEquals(emptyRaw.timestampType, kui.message.domain.TimestampType.LogAppendTime)

      val multiRaw = KafkaBrowseConsumer.rawRecordOf(multiRecord)
      assertEquals(multiRaw.headers.map(_.key), List("alpha", "empty-val", "beta"))
      assertEquals(multiRaw.headers(0).value.map(_.toList), Some(List[Byte](1, 2)))
      assertEquals(multiRaw.headers(1).value, None)
      assertEquals(multiRaw.headers(2).value.map(_.toList), Some(Nil))
      assertEquals(multiRaw.headersSize, "alpha".length + 2 + "empty-val".length + 0 + "beta".length + 0)
      assertEquals(multiRaw.timestampType, kui.message.domain.TimestampType.NoTimestamp)
    }
  }

  test("cancelling a blocked call wakes it and waits for it to exit before returning") {
    for {
      started <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      woken <- Ref.of[IO, Int](0)
      exited <- Ref.of[IO, Boolean](false)
      blocked = started.complete(()) >> gate.get >> exited.set(true).as(42)
      wakeup = woken.update(_ + 1) >> gate.complete(()).void
      fiber <- KafkaBrowseConsumer.wakingOnCancel[IO, Int](wakeup)(blocked).start
      _ <- started.get
      _ <- fiber.cancel
      outcome <- fiber.join
      wakeups <- woken.get
      finished <- exited.get
    } yield {
      assert(outcome.isCanceled, s"expected cancellation, got $outcome")
      assertEquals(wakeups, 1)
      assert(finished, "cancel returned while the blocked call was still running")
    }
  }

  test("an uncancelled call returns its own result and never wakes the consumer") {
    for {
      woken <- Ref.of[IO, Int](0)
      value <- KafkaBrowseConsumer.wakingOnCancel[IO, Int](woken.update(_ + 1))(IO.pure(7))
      failed <- KafkaBrowseConsumer
        .wakingOnCancel[IO, Int](woken.update(_ + 1))(IO.raiseError(new IllegalStateException("boom")))
        .attempt
      wakeups <- woken.get
    } yield {
      assertEquals(value, 7)
      assert(failed.isLeft)
      assertEquals(wakeups, 0)
    }
  }

  /** A real consumer pointed at a port nothing listens on: every metadata call blocks until its timeout. */
  private def unreachable(apiTimeoutMs: Long): Resource[IO, KafkaConsumer[Array[Byte], Array[Byte]]] =
    Resource.make(
      IO.blocking(
        new KafkaConsumer[Array[Byte], Array[Byte]](
          Map[String, AnyRef](
            "bootstrap.servers" -> "127.0.0.1:1",
            "default.api.timeout.ms" -> apiTimeoutMs.toString,
            "request.timeout.ms" -> apiTimeoutMs.toString,
            "reconnect.backoff.max.ms" -> "100"
          ).asJava,
          new ByteArrayDeserializer,
          new ByteArrayDeserializer
        )
      )
    )(consumer => IO.blocking(consumer.close(CloseOptions.timeout(java.time.Duration.ZERO))))

  test("a timed-out call reports the api timeout actually in force, not 0ms") {
    unreachable(apiTimeoutMs = 300L).use { consumer =>
      KafkaBrowseConsumer
        .over[IO](consumer, apiTimeoutMs = 300L)
        .partitions(TopicName.unsafe("orders.v1"))
        .map(result => assertEquals(result, Left(InfrastructureError.Timeout("partitionsFor", 300L))))
    }
  }

  test("cancelling a call blocked on an unreachable broker returns promptly through wakeup") {
    unreachable(apiTimeoutMs = 120000L).use { consumer =>
      for {
        fiber <- KafkaBrowseConsumer
          .over[IO](consumer, apiTimeoutMs = 120000L)
          .partitions(TopicName.unsafe("orders.v1"))
          .start
        _ <- IO.sleep(200.millis)
        cancelled <- fiber.cancel.timed
        outcome <- fiber.join
      } yield {
        assert(cancelled._1 < 10.seconds, s"cancel took ${cancelled._1}")
        assert(
          outcome match {
            case Outcome.Canceled() => true
            case _ => false
          },
          s"expected cancellation, got $outcome"
        )
      }
    }
  }

  test("closing is bounded well below the client's thirty second default") {
    IO(assert(KafkaBrowseConsumer.CloseTimeout <= 5.seconds))
  }

  test("closeSafely swallows close failures even when logger.warn fails asynchronously or throws") {
    def brokenWarnLogger(syncThrow: Boolean): StructuredLogger[IO] = {
      def failLog: IO[Unit] =
        if syncThrow then throw new RuntimeException("sync warn logger failure")
        else IO.raiseError(new RuntimeException("async warn logger failure"))

      new StructuredLogger[IO] {
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = failLog
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = failLog
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = failLog
        def warn(t: Throwable)(message: => String): IO[Unit] = failLog
        def info(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
    }

    List(false, true).traverse_ { syncThrow =>
      KafkaBrowseConsumer
        .closeSafely[IO](
          IO.raiseError(new IllegalStateException("close failed")),
          brokenWarnLogger(syncThrow)
        )
    }
  }

  test("bounded enforces per-cluster concurrency limits, isolates clusters, and releases permits cleanly") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val unknown = ClusterId.unsafe("ghost")
    val known = Set(clusterA, clusterB)

    for {
      opened <- Ref.of[IO, List[ClusterId]](Nil)
      closed <- Ref.of[IO, List[ClusterId]](Nil)
      open = (cluster: ClusterId, _: IsolationLevel) =>
        if !known.contains(cluster) then
          Resource.pure[IO, Either[KuiError, String]](
            ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound).asLeft
          )
        else
          Resource.make(opened.update(_ :+ cluster).as(Right(cluster.value): Either[KuiError, String]))(_ =>
            closed.update(_ :+ cluster)
          )
      bounded <- KafkaBrowseConsumer.bounded[IO, String](
        maxConcurrentPerCluster = 2,
        open = open,
        isKnownCluster = known.contains
      )
      held1 <- Deferred[IO, Unit]
      held2 <- Deferred[IO, Unit]
      release1 <- Deferred[IO, Unit]
      release2 <- Deferred[IO, Unit]
      fiber1 <- bounded(clusterA, IsolationLevel.ReadUncommitted)
        .use(res => held1.complete(()) >> release1.get.as(res))
        .start
      fiber2 <- bounded(clusterA, IsolationLevel.ReadCommitted)
        .use(res => held2.complete(()) >> release2.get.as(res))
        .start
      _ <- held1.get
      _ <- held2.get
      saturated <- bounded(clusterA, IsolationLevel.ReadUncommitted).use(IO.pure)
      otherCluster <- bounded(clusterB, IsolationLevel.ReadUncommitted).use(IO.pure)
      unknownResult <- bounded(unknown, IsolationLevel.ReadUncommitted).use(IO.pure)
      _ <- release1.complete(())
      firstResult <- fiber1.joinWithNever
      afterRelease <- bounded(clusterA, IsolationLevel.ReadUncommitted).use(IO.pure)
      _ <- release2.complete(())
      secondResult <- fiber2.joinWithNever
      openedList <- opened.get
      closedList <- closed.get
    } yield {
      assertEquals(firstResult, Right("cluster-a"))
      assertEquals(secondResult, Right("cluster-a"))
      assertEquals(saturated.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertEquals(otherCluster, Right("cluster-b"))
      assertEquals(unknownResult.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(afterRelease, Right("cluster-a"))
      // Saturated request never opened a consumer; unknown never touched the bulkhead.
      assertEquals(openedList.count(_ == clusterA), 3)
      assertEquals(openedList.count(_ == clusterB), 1)
      assertEquals(closedList.count(_ == clusterA), 3)
      assertEquals(closedList.count(_ == clusterB), 1)
    }
  }

  test("bounded never leaks permits when inner consumer open fails or is cancelled") {
    val clusterA = ClusterId.unsafe("cluster-a")
    for {
      attempt <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      open = (_: ClusterId, _: IsolationLevel) =>
        Resource.eval(attempt.updateAndGet(_ + 1)).flatMap {
          case 1 => Resource.eval(IO.raiseError[Either[KuiError, String]](new IllegalStateException("boom")))
          case 2 => Resource.eval(started.complete(()) >> IO.never[Either[KuiError, String]])
          case _ => Resource.pure[IO, Either[KuiError, String]](Right("ok"))
        }
      bounded <- KafkaBrowseConsumer.bounded[IO, String](
        maxConcurrentPerCluster = 1,
        open = open,
        isKnownCluster = _ == clusterA
      )
      failed <- bounded(clusterA, IsolationLevel.ReadUncommitted).use(IO.pure).attempt
      fiber <- bounded(clusterA, IsolationLevel.ReadUncommitted).use(IO.pure).start
      _ <- started.get
      _ <- fiber.cancel
      recovered <- bounded(clusterA, IsolationLevel.ReadUncommitted).use(IO.pure)
    } yield {
      assert(failed.isLeft)
      assertEquals(recovered, Right("ok"))
    }
  }

  test(
    "over with MockConsumer exercises partitions, offsets, assign, seek, positions, poll, and error mapping"
  ) {
    val topic = TopicName.unsafe("orders.v1")
    val missingTopic = TopicName.unsafe("missing.topic")
    val p0 = PartitionId.unsafe(0)
    val p1 = PartitionId.unsafe(1)
    val tp0 = new TopicPartition(topic.value, 0)
    val tp1 = new TopicPartition(topic.value, 1)
    val node = new Node(0, "localhost", 9092)

    val tsQuery = 1_700_000_005_000L
    val offsetsByTimeResult: java.util.Map[TopicPartition, OffsetAndTimestamp] = {
      val map = new java.util.HashMap[TopicPartition, OffsetAndTimestamp]()
      val _ = map.put(tp0, new OffsetAndTimestamp(12L, tsQuery + 100L))
      val _ = map.put(tp1, null)
      map
    }

    val mock = new MockConsumer[Array[Byte], Array[Byte]]("earliest") {
      override def offsetsForTimes(
          timestampsToSearch: java.util.Map[TopicPartition, java.lang.Long]
      ): java.util.Map[TopicPartition, OffsetAndTimestamp] = {
        assertEquals(timestampsToSearch.get(tp0), java.lang.Long.valueOf(tsQuery))
        assertEquals(timestampsToSearch.get(tp1), java.lang.Long.valueOf(tsQuery))
        offsetsByTimeResult
      }
    }

    mock.updatePartitions(
      topic.value,
      List(
        new PartitionInfo(topic.value, 0, node, Array(node), Array(node)),
        new PartitionInfo(topic.value, 1, node, Array(node), Array(node))
      ).asJava
    )
    mock.updateBeginningOffsets(
      Map(tp0 -> java.lang.Long.valueOf(10L), tp1 -> java.lang.Long.valueOf(0L)).asJava
    )
    mock.updateEndOffsets(Map(tp0 -> java.lang.Long.valueOf(20L), tp1 -> java.lang.Long.valueOf(5L)).asJava)

    val browse = KafkaBrowseConsumer.over[IO](mock, apiTimeoutMs = 450L)

    val rec0 = new ConsumerRecord[Array[Byte], Array[Byte]](
      topic.value,
      0,
      12L,
      1_700_000_006_000L,
      TimestampType.CREATE_TIME,
      3,
      5,
      "k-0".getBytes(UTF_8),
      "val-0".getBytes(UTF_8),
      new RecordHeaders().add("h", "v".getBytes(UTF_8)),
      Optional.empty[Integer]()
    )
    val rec1 = new ConsumerRecord[Array[Byte], Array[Byte]](
      topic.value,
      1,
      2L,
      1_700_000_007_000L,
      TimestampType.LOG_APPEND_TIME,
      -1,
      -1,
      null,
      null,
      new RecordHeaders(),
      Optional.empty[Integer]()
    )

    for {
      presentParts <- browse.partitions(topic)
      missingParts <- browse.partitions(missingTopic)
      beginOffsets <- browse.beginningOffsets(topic, List(p0, p1))
      endOffsets <- browse.endOffsets(topic, List(p0, p1))
      timeOffsets <- browse.offsetsForTimes(topic, List(p0, p1), tsQuery)
      emptyPositions <- browse.positions
      assigned <- browse.assign(topic, List(p0, p1))
      seek0 <- browse.seek(topic, p0, 12L)
      seek1 <- browse.seek(topic, p1, 2L)
      positionsBeforePoll <- browse.positions
      emptyPoll <- browse.poll(10.millis)
      _ <- IO {
        mock.addRecord(rec0)
        mock.addRecord(rec1)
      }
      polled <- browse.poll(10.millis)
      positionsAfterPoll <- browse.positions
      _ <- IO(mock.setPollException(new TimeoutException("poll timed out")))
      timedOutPoll <- browse.poll(10.millis)
      _ <- IO(mock.setOffsetsException(new TopicAuthorizationException("offsets denied")))
      deniedOffsets <- browse.endOffsets(topic, List(p0))
    } yield {
      assertEquals(presentParts, Right(List(p0, p1)))
      assertEquals(
        missingParts,
        Left(ApplicationError.NotFound("topic", missingTopic.value, ErrorCode.TopicNotFound))
      )
      assertEquals(beginOffsets, Right(Map(p0 -> 10L, p1 -> 0L)))
      assertEquals(endOffsets, Right(Map(p0 -> 20L, p1 -> 5L)))
      assertEquals(timeOffsets, Right(Map(p0 -> Some(12L), p1 -> None)))
      assertEquals(emptyPositions, Right(Map.empty[PartitionId, Long]))
      assertEquals(assigned, Right(()))
      assertEquals(seek0, Right(()))
      assertEquals(seek1, Right(()))
      assertEquals(positionsBeforePoll, Right(Map(p0 -> 12L, p1 -> 2L)))
      assertEquals(emptyPoll, Right(Nil))

      val records = polled.getOrElse(fail(s"expected polled records, got $polled")).sortBy(_.partition.value)
      assertEquals(records.size, 2)
      assertEquals(records(0).partition, p0)
      assertEquals(records(0).offset, Offset.unsafe(12L))
      assertEquals(records(0).timestamp, Instant.ofEpochMilli(1_700_000_006_000L))
      assertEquals(records(0).timestampType, kui.message.domain.TimestampType.CreateTime)
      assertEquals(records(0).key.map(new String(_, UTF_8)), Some("k-0"))
      assertEquals(records(0).value.map(new String(_, UTF_8)), Some("val-0"))
      assertEquals(records(0).headers.map(_.key), List("h"))
      assertEquals(records(1).partition, p1)
      assertEquals(records(1).offset, Offset.unsafe(2L))
      assertEquals(records(1).key, None)
      assertEquals(records(1).value, None)
      assertEquals(records(1).timestampType, kui.message.domain.TimestampType.LogAppendTime)

      assertEquals(positionsAfterPoll, Right(Map(p0 -> 13L, p1 -> 3L)))
      assertEquals(timedOutPoll, Left(InfrastructureError.Timeout("poll", 450L)))
      assertEquals(deniedOffsets.left.map(_.code), Left(ErrorCode.Forbidden))
    }
  }
}
