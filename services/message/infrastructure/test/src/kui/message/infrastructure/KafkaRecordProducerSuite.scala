package kui.message.infrastructure

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.syntax.all.*
import fs2.kafka.{ProducerSettings, Serializer}
import org.apache.kafka.common.errors.{TimeoutException, TopicAuthorizationException}
import org.typelevel.log4cats.StructuredLogger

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
}
