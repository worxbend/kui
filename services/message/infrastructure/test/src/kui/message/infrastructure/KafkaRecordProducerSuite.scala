package kui.message.infrastructure

import cats.effect.IO
import cats.effect.kernel.Ref
import org.apache.kafka.common.errors.{TimeoutException, TopicAuthorizationException}

import kui.testkit.KuiIOSuite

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
}
