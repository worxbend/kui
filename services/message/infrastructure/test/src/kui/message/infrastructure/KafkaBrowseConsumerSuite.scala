package kui.message.infrastructure

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Optional

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.Outcome
import cats.effect.{Deferred, IO, Ref, Resource}
import org.apache.kafka.clients.consumer.{CloseOptions, ConsumerRecord, KafkaConsumer}
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.apache.kafka.common.serialization.ByteArrayDeserializer

import kui.kernel.TopicName
import kui.kernel.error.InfrastructureError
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
}
