package kui.message.infrastructure

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.syntax.all.*
import fs2.Chunk
import fs2.kafka.producer.MkProducer
import fs2.kafka.{KafkaProducer, ProducerRecord, ProducerSettings, Serializer}
import org.apache.kafka.clients.producer.{MockProducer, ProducerConfig, RecordMetadata}
import org.apache.kafka.common.errors.{TimeoutException, TopicAuthorizationException}
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.{Cluster, Node, PartitionInfo, TopicPartition}
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.message.application.RawHeader
import kui.message.application.produce.{RawProducerRecord, RecordProducer}
import kui.message.domain.ProducedAt
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class KafkaRecordProducerSuite extends KuiIOSuite {
  test("a thrown send constructor and a failed acknowledgement keep every outcome") {
    KafkaRecordProducer
      .dispatch[IO, Int, Int](List(1, 2, 3, 4)) { number =>
        if number == 2 then throw new IllegalArgumentException("send construction failed")
        else if number == 3 then IO.pure(IO.raiseError(new IllegalStateException("acknowledgement failed")))
        else IO.pure(IO.pure(number))
      }
      .map(outcomes => assertEquals(outcomes.map(_.toOption), List(Some(1), None, None, Some(4))))
  }

  test("a dispatch failure retains earlier acknowledgements and later outcomes") {
    for {
      acknowledged <- Ref.of[IO, List[Int]](Nil)
      outcomes <- KafkaRecordProducer.dispatch[IO, Int, Int](List(1, 2, 3)) { number =>
        if number == 2 then IO.raiseError(new IllegalArgumentException("dispatch failed"))
        else IO.pure(acknowledged.update(_ :+ number).as(number))
      }
      seen <- acknowledged.get
    } yield {
      assertEquals(outcomes.map(_.toOption), List(Some(1), None, Some(3)))
      assertEquals(seen, List(1, 3))
    }
  }

  test("a connection-class dispatch failure fails the rest fast but still awaits earlier dispatches") {
    val unreachable = new TimeoutException("metadata not available within max.block.ms")
    for {
      attempted <- Ref.of[IO, List[Int]](Nil)
      acknowledged <- Ref.of[IO, List[Int]](Nil)
      outcomes <- KafkaRecordProducer.dispatch[IO, Int, Int](List(1, 2, 3, 4), _ eq unreachable) { number =>
        attempted.update(_ :+ number) >> {
          if number == 2 then IO.raiseError(unreachable)
          else IO.pure(acknowledged.update(_ :+ number).as(number))
        }
      }
      tried <- attempted.get
      seen <- acknowledged.get
    } yield {
      assertEquals(tried, List(1, 2), clue = "records after the connection failure must not be dispatched")
      assertEquals(seen, List(1), clue = "the already-dispatched record must still be awaited")
      assertEquals(outcomes.size, 4)
      assertEquals(outcomes.head.toOption, Some(1))
      assert(outcomes.drop(1).forall(_.left.exists(_ eq unreachable)), s"got $outcomes")
    }
  }

  test("a request-class dispatch failure under the stop predicate still continues with the batch") {
    for {
      outcomes <- KafkaRecordProducer.dispatch[IO, Int, Int](
        List(1, 2, 3),
        KafkaRecordProducer.stopsDispatch
      ) { number =>
        if number == 2 then IO.raiseError(new TopicAuthorizationException("denied"))
        else IO.pure(IO.pure(number))
      }
    } yield assertEquals(outcomes.map(_.toOption), List(Some(1), None, Some(3)))
  }

  test("only reconnect-class failures stop a produce batch") {
    IO {
      assert(KafkaRecordProducer.stopsDispatch(new TimeoutException("max.block.ms")))
      assert(!KafkaRecordProducer.stopsDispatch(new TopicAuthorizationException("denied")))
      assert(!KafkaRecordProducer.stopsDispatch(new IllegalArgumentException("record too large")))
    }
  }

  test("configure overrides fs2-kafka's default 60s closeTimeout to 5 seconds") {
    IO {
      val defaults = ProducerSettings[IO, Array[Byte], Array[Byte]](
        Serializer.identity[IO],
        Serializer.identity[IO]
      )
      assertEquals(KafkaRecordProducer.CloseTimeout, 5.seconds)
      assertEquals(KafkaRecordProducer.CloseTimeout, KafkaBrowseConsumer.CloseTimeout)
      assertEquals(defaults.closeTimeout, 60.seconds)
      assertEquals(KafkaRecordProducer.configure(defaults).closeTimeout, 5.seconds)
    }
  }

  test("openSafely preserves a committed result and logs a warning when producer close fails") {
    val closeError = new TimeoutException("producer close timed out")
    val acquire: Resource[IO, String] = Resource.make(IO.pure("producer"))(_ => IO.raiseError(closeError))

    for {
      logger <- FakeStructuredLogger[IO]
      result <- KafkaRecordProducer.openSafely(acquire, logger).use {
        case Right(_) => IO.pure(Right("committed-receipt"))
        case Left(err) => IO.pure(Left(err))
      }
      entries <- logger.entries
    } yield {
      assertEquals(result, Right("committed-receipt"))
      assertEquals(entries.size, 1)
      assertEquals(entries.head.level, "warn")
      assert(entries.head.throwable.exists(_ eq closeError), clue = entries.head.toString)
    }
  }

  test("openSafely still preserves a committed result when both close and warning logger fail") {
    val closeError = new IllegalStateException("close failed")
    val acquire: Resource[IO, String] = Resource.make(IO.pure("producer"))(_ => IO.raiseError(closeError))
    val failingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private val boom = IO.raiseError[Unit](new RuntimeException("logger broken"))
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def trace(message: => String): IO[Unit] = boom
    }

    KafkaRecordProducer
      .openSafely(acquire, failingLogger)
      .use(_ => IO.pure("committed-receipt"))
      .map(assertEquals(_, "committed-receipt"))
  }

  test("openSafely returns Left without releasing or warning when producer acquisition fails") {
    val openError = new IllegalStateException("bootstrap resolution failed")
    for {
      released <- Ref.of[IO, Boolean](false)
      logger <- FakeStructuredLogger[IO]
      acquire = Resource.make(IO.raiseError[String](openError))(_ => released.set(true))
      outcome <- KafkaRecordProducer.openSafely(acquire, logger).use(IO.pure)
      wasReleased <- released.get
      entries <- logger.entries
    } yield {
      assert(outcome.left.exists(_ eq openError))
      assertEquals(wasReleased, false)
      assertEquals(entries, Nil)
    }
  }

  test("openSafely forwards cancellation exit case and lets outer finalizers run if close fails") {
    val closeError = new TimeoutException("close failed during cancel")
    for {
      logger <- FakeStructuredLogger[IO]
      outerReleased <- Ref.of[IO, Boolean](false)
      seenExitCase <- Ref.of[IO, Option[Resource.ExitCase]](None)
      entered <- Deferred[IO, Unit]
      acquire = Resource.makeCase(IO.pure("producer")) { (_, exitCase) =>
        seenExitCase.set(Some(exitCase)) *> IO.raiseError(closeError)
      }
      outer = Resource.make(IO.unit)(_ => outerReleased.set(true))
      fiber <- (outer *> KafkaRecordProducer.openSafely(acquire, logger))
        .use(_ => entered.complete(()) *> IO.never[Unit])
        .start
      _ <- entered.get
      _ <- fiber.cancel
      wasOuterReleased <- outerReleased.get
      exitCase <- seenExitCase.get
      entries <- logger.entries
    } yield {
      assert(wasOuterReleased, "outer resource cleanup (e.g. TLS keystores) must still run")
      assertEquals(exitCase, Some(Resource.ExitCase.Canceled))
      assertEquals(entries.map(_.level), List("warn"))
    }
  }

  test("configure applies bounded default buffer.memory while preserving operator overrides") {
    IO {
      val defaults = ProducerSettings[IO, Array[Byte], Array[Byte]](
        Serializer.identity[IO],
        Serializer.identity[IO]
      )
      val configured = KafkaRecordProducer.configure(defaults)
      assertEquals(
        configured.properties.get(ProducerConfig.BUFFER_MEMORY_CONFIG),
        Some(KafkaRecordProducer.DefaultBufferMemoryBytes.toString)
      )
      assertEquals(KafkaRecordProducer.DefaultBufferMemoryBytes, 4L * 1024L * 1024L)

      val overridden = defaults.withProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, "16777216")
      assertEquals(
        KafkaRecordProducer.configure(overridden).properties.get(ProducerConfig.BUFFER_MEMORY_CONFIG),
        Some("16777216")
      )
    }
  }

  test("bounded enforces per-cluster producer concurrency limits, isolates clusters, and releases permits") {
    val clusterA = ClusterId.unsafe("cluster-a")
    val clusterB = ClusterId.unsafe("cluster-b")
    val unknown = ClusterId.unsafe("ghost")
    val known = Set(clusterA, clusterB)

    for {
      opened <- Ref.of[IO, List[ClusterId]](Nil)
      open = (cluster: ClusterId) =>
        if !known.contains(cluster) then
          Resource.pure[IO, Either[KuiError, String]](
            ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound).asLeft
          )
        else
          Resource.make(opened.update(_ :+ cluster).as(Right(cluster.value): Either[KuiError, String]))(_ =>
            IO.unit
          )
      bounded <- KafkaRecordProducer.bounded[IO, String](
        maxConcurrentPerCluster = 1,
        open = open,
        isKnownCluster = known.contains
      )
      entered <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      fiber <- bounded(clusterA).use(res => entered.complete(()) >> release.get.as(res)).start
      _ <- entered.get
      saturated <- bounded(clusterA).use(IO.pure)
      sibling <- bounded(clusterB).use(IO.pure)
      missing <- bounded(unknown).use(IO.pure)
      _ <- release.complete(())
      first <- fiber.joinWithNever
      afterRelease <- bounded(clusterA).use(IO.pure)
      opens <- opened.get
    } yield {
      assertEquals(first, Right("cluster-a"))
      assertEquals(saturated.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      assertEquals(sibling, Right("cluster-b"))
      assertEquals(missing.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(afterRelease, Right("cluster-a"))
      assertEquals(opens.count(_ == clusterA), 2)
      assertEquals(opens.count(_ == clusterB), 1)
    }
  }

  test("bounded never leaks producer permits on acquisition error or cancellation") {
    val clusterA = ClusterId.unsafe("cluster-a")
    for {
      attempt <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      open = (_: ClusterId) =>
        Resource.eval(attempt.updateAndGet(_ + 1)).flatMap {
          case 1 => Resource.eval(IO.raiseError[Either[KuiError, String]](new IllegalStateException("boom")))
          case 2 => Resource.eval(started.complete(()) >> IO.never[Either[KuiError, String]])
          case _ => Resource.pure[IO, Either[KuiError, String]](Right("ok"))
        }
      bounded <- KafkaRecordProducer.bounded[IO, String](
        maxConcurrentPerCluster = 1,
        open = open,
        isKnownCluster = _ == clusterA
      )
      failed <- bounded(clusterA).use(IO.pure).attempt
      fiber <- bounded(clusterA).use(IO.pure).start
      _ <- started.get
      _ <- fiber.cancel
      recovered <- bounded(clusterA).use(IO.pure)
    } yield {
      assert(failed.isLeft)
      assertEquals(recovered, Right("ok"))
    }
  }

  test(
    "producedAt validates broker metadata and rejects empty chunks, missing offsets, and negative partitions"
  ) {
    IO {
      val record =
        ProducerRecord[Array[Byte], Array[Byte]]("orders", Array.emptyByteArray, Array.emptyByteArray)
      val ts = 1_700_000_000_000L

      val validMeta = new RecordMetadata(new TopicPartition("orders", 3), 40L, 2, ts, 0, 0)
      assertEquals(
        KafkaRecordProducer.producedAt(Chunk.singleton((record, validMeta))),
        Right(ProducedAt(PartitionId.unsafe(3), Offset.unsafe(42L), Instant.ofEpochMilli(ts)))
      )

      val emptyOutcome = KafkaRecordProducer.producedAt(Chunk.empty)
      assertEquals(
        emptyOutcome,
        Left(
          ApplicationError.Unsupported(
            "the broker acknowledged a produce without saying where the record landed"
          )
        )
      )

      val noOffsetMeta = new RecordMetadata(new TopicPartition("orders", 0), -1L, 0, ts, 0, 0)
      assertEquals(noOffsetMeta.hasOffset(), false)
      assertEquals(
        KafkaRecordProducer.producedAt(Chunk.singleton((record, noOffsetMeta))),
        Left(
          ApplicationError.Unsupported(
            "the broker acknowledged a produce with an invalid partition or offset"
          )
        )
      )

      val negativePartitionMeta = new RecordMetadata(new TopicPartition("orders", -1), 5L, 0, ts, 0, 0)
      assertEquals(
        KafkaRecordProducer.producedAt(Chunk.singleton((record, negativePartitionMeta))),
        Left(
          ApplicationError.Unsupported(
            "the broker acknowledged a produce with an invalid partition or offset"
          )
        )
      )

      val negativeOffsetMeta = new RecordMetadata(new TopicPartition("orders", 0), -5L, 0, ts, 0, 0)
      assertEquals(
        KafkaRecordProducer.producedAt(Chunk.singleton((record, negativeOffsetMeta))),
        Left(
          ApplicationError.Unsupported(
            "the broker acknowledged a produce with an invalid partition or offset"
          )
        )
      )
    }
  }

  private def withMockProducer[A](
      cluster: Cluster,
      apiTimeoutMs: Long
  )(
      use: (RecordProducer[IO], MockProducer[Array[Byte], Array[Byte]]) => IO[A]
  ): IO[A] = {
    val mock = new MockProducer[Array[Byte], Array[Byte]](
      cluster,
      true,
      null,
      new ByteArraySerializer,
      new ByteArraySerializer
    )
    given MkProducer[IO] = new MkProducer[IO] {
      def apply[G[_]](settings: ProducerSettings[G, ?, ?]): IO[fs2.kafka.KafkaByteProducer] =
        IO.pure(mock)
    }
    val settings = ProducerSettings[IO, Array[Byte], Array[Byte]](
      Serializer.identity[IO],
      Serializer.identity[IO]
    )
    KafkaProducer.resource[IO, Array[Byte], Array[Byte]](settings).use { producer =>
      use(KafkaRecordProducer.over[IO](producer, apiTimeoutMs), mock)
    }
  }

  private def clusterWith(topic: String, partitionCount: Int): Cluster = {
    val node = new Node(0, "localhost", 9092)
    val partitions = (0 until partitionCount).map { p =>
      new PartitionInfo(topic, p, node, Array(node), Array(node))
    }.asJava
    new Cluster(
      "test-cluster",
      List(node).asJava,
      partitions,
      Set.empty[String].asJava,
      Set.empty[String].asJava
    )
  }

  test("over partitionCount returns partition count, TopicNotFound for missing topic, and maps errors") {
    val orders = TopicName.unsafe("orders")
    val missing = TopicName.unsafe("ghost-topic")
    val cluster = clusterWith("orders", partitionCount = 3)

    withMockProducer(cluster, apiTimeoutMs = 450L) { (producer, mock) =>
      for {
        present <- producer.partitionCount(orders)
        absent <- producer.partitionCount(missing)
        _ <- IO { mock.partitionsForException = new TimeoutException("metadata timed out") }
        timedOut <- producer.partitionCount(orders)
        _ <- IO { mock.partitionsForException = new TopicAuthorizationException("denied") }
        denied <- producer.partitionCount(orders)
      } yield {
        assertEquals(present, Right(3))
        assertEquals(
          absent,
          Left(ApplicationError.NotFound("topic", missing.value, ErrorCode.TopicNotFound))
        )
        assertEquals(timedOut, Left(InfrastructureError.Timeout("partitionsFor", 450L)))
        assertEquals(denied.left.map(_.code), Left(ErrorCode.Forbidden))
      }
    }
  }

  test(
    "over send preserves keys, tombstones, null vs empty headers, timestamps, partitions, and maps failures"
  ) {
    val orders = TopicName.unsafe("orders")
    val cluster = clusterWith("orders", partitionCount = 3)
    val ts = Instant.parse("2026-09-03T10:11:12Z")

    val fullRecord = RawProducerRecord(
      topic = orders,
      partition = Some(PartitionId.unsafe(2)),
      key = Some("order-1".getBytes(UTF_8)),
      value = Some("""{"id":1}""".getBytes(UTF_8)),
      headers = List(
        RawHeader("trace", Some("t-1".getBytes(UTF_8))),
        RawHeader("empty-val", Some(Array.emptyByteArray)),
        RawHeader("null-val", None)
      ),
      timestamp = Some(ts)
    )
    val tombstone = RawProducerRecord(
      topic = orders,
      partition = None,
      key = Some("order-1".getBytes(UTF_8)),
      value = None,
      headers = Nil,
      timestamp = None
    )
    val keyless = RawProducerRecord(
      topic = orders,
      partition = None,
      key = None,
      value = Some(Array.emptyByteArray),
      headers = Nil,
      timestamp = None
    )

    withMockProducer(cluster, apiTimeoutMs = 600L) { (producer, mock) =>
      for {
        sent <- producer.send(List(fullRecord, tombstone, keyless))
        history <- IO(mock.history().asScala.toList)
        _ <- IO { mock.sendException = new TopicAuthorizationException("write denied") }
        failed <- producer.send(List(tombstone))
      } yield {
        assertEquals(history.size, 3)

        val first = history(0)
        assertEquals(first.topic(), "orders")
        assertEquals(first.partition(), Integer.valueOf(2))
        assertEquals(new String(first.key(), UTF_8), "order-1")
        assertEquals(new String(first.value(), UTF_8), """{"id":1}""")
        assertEquals(first.timestamp(), java.lang.Long.valueOf(ts.toEpochMilli))
        val headers = first.headers().asScala.toList
        assertEquals(headers.map(_.key()), List("trace", "empty-val", "null-val"))
        assertEquals(new String(headers(0).value(), UTF_8), "t-1")
        assertEquals(headers(1).value().toList, Nil)
        assertEquals(headers(2).value(), null)

        val second = history(1)
        assertEquals(second.partition(), null)
        assertEquals(new String(second.key(), UTF_8), "order-1")
        assertEquals(second.value(), null, "tombstone value must be null, not an empty byte array")
        assertEquals(second.timestamp(), null)

        val third = history(2)
        assertEquals(third.key(), null)
        assertEquals(third.value().toList, Nil, "present empty byte array must remain non-null")

        val outcomes = sent.getOrElse(fail(s"expected Right batch outcome, got $sent"))
        assertEquals(outcomes.size, 3)
        assertEquals(outcomes(0).map(_.partition), Right(PartitionId.unsafe(2)))
        assertEquals(outcomes(0).map(_.offset), Right(Offset.unsafe(0L)))
        assert(outcomes.forall(_.isRight), s"expected all records acknowledged, got $outcomes")

        val failedBatch = failed.getOrElse(fail(s"expected per-record Left inside Right, got $failed"))
        assertEquals(failedBatch.size, 1)
        assertEquals(failedBatch.head.left.map(_.code), Left(ErrorCode.Forbidden))
      }
    }
  }
}
