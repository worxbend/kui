package kui.message.infrastructure

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Optional

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.Outcome
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.consumer.{CloseOptions, ConsumerRecord, KafkaConsumer}
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.browse.IsolationLevel
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, TopicName}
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
}
