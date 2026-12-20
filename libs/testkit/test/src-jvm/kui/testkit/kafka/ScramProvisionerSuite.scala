package kui.testkit.kafka

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.std.Dispatcher
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import org.apache.kafka.clients.admin.{Admin, AlterUserScramCredentialsResult}
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.internals.KafkaFutureImpl

import kui.testkit.KuiIOSuite

final class ScramProvisionerSuite extends KuiIOSuite {

  private val user = ScramCredentials("kui", "kui-scram-secret")

  final private class ObservableFuture(onRegistered: () => Unit) extends KafkaFutureImpl[Void] {
    override def whenComplete(
        action: KafkaFuture.BiConsumer[? >: Void, ? >: Throwable]
    ): KafkaFuture[Void] = {
      val result = super.whenComplete(action)
      onRegistered()
      result
    }
  }

  private def observableFuture(
      dispatcher: Dispatcher[IO],
      registered: Deferred[IO, Unit]
  ): IO[ObservableFuture] =
    IO(new ObservableFuture(() => dispatcher.unsafeRunAndForget(registered.complete(()).void)))

  private def stubAdmin(nextFuture: () => KafkaFuture[Void]): Admin = {
    val handler = new InvocationHandler {
      def invoke(proxy: Any, method: Method, args: Array[Object]): Object =
        method.getName match {
          case "alterUserScramCredentials" =>
            val future = nextFuture()
            new AlterUserScramCredentialsResult(Map(user.username -> future).asJava) {
              override def all(): KafkaFuture[Void] = future
            }
          case "close" => null
          case "toString" => "StubAdmin"
          case other => throw new UnsupportedOperationException(s"Unexpected Admin call: $other")
        }
    }
    Proxy.newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler).asInstanceOf[Admin]
  }

  test("provisionWith acquires and closes Admin once across retries until success") {
    val program = for {
      acquires <- Ref.of[IO, Int](0)
      closes <- Ref.of[IO, Int](0)
      attempts = new AtomicInteger(0)
      adminResource = Resource.make(
        acquires
          .update(_ + 1)
          .as(
            stubAdmin { () =>
              val n = attempts.incrementAndGet()
              val future = new KafkaFutureImpl[Void]()
              if n < 3 then {
                val _ = future.completeExceptionally(new RuntimeException(s"not ready #$n"))
              } else {
                val _ = future.complete(null)
              }
              future
            }
          )
      )(_ => closes.update(_ + 1))
      timed <- ScramProvisioner
        .provisionWith(adminResource, user, attempts = 5, retryDelay = 500.millis)
        .timed
      acquiredCount <- acquires.get
      closedCount <- closes.get
    } yield (timed._1, acquiredCount, closedCount, attempts.get())

    TestControl.executeEmbed(program).map { case (elapsed, acquiredCount, closedCount, totalAttempts) =>
      assertEquals(elapsed, 1.second)
      assertEquals(acquiredCount, 1)
      assertEquals(closedCount, 1)
      assertEquals(totalAttempts, 3)
    }
  }

  test("provisionWith exhausts retries, closes Admin once, and propagates the final error") {
    val program = for {
      acquires <- Ref.of[IO, Int](0)
      closes <- Ref.of[IO, Int](0)
      attempts = new AtomicInteger(0)
      adminResource = Resource.make(
        acquires
          .update(_ + 1)
          .as(
            stubAdmin { () =>
              val n = attempts.incrementAndGet()
              val future = new KafkaFutureImpl[Void]()
              val _ = future.completeExceptionally(new RuntimeException(s"not ready #$n"))
              future
            }
          )
      )(_ => closes.update(_ + 1))
      timed <- ScramProvisioner
        .provisionWith(adminResource, user, attempts = 3, retryDelay = 500.millis)
        .attempt
        .timed
      acquiredCount <- acquires.get
      closedCount <- closes.get
    } yield (timed._1, timed._2, acquiredCount, closedCount, attempts.get())

    TestControl.executeEmbed(program).map {
      case (elapsed, outcome, acquiredCount, closedCount, totalAttempts) =>
        assertEquals(elapsed, 1.second)
        assertEquals(acquiredCount, 1)
        assertEquals(closedCount, 1)
        assertEquals(totalAttempts, 3)
        assertEquals(outcome.left.toOption.map(_.getMessage), Some("not ready #3"))
    }
  }

  test("awaitVoid cancels the underlying KafkaFuture immediately when the fiber is canceled") {
    Dispatcher.sequential[IO].use { dispatcher =>
      for {
        registered <- Deferred[IO, Unit]
        future <- observableFuture(dispatcher, registered)
        fiber <- ScramProvisioner.awaitVoid[IO](IO.pure(future)).start
        _ <- registered.get.timeout(2.seconds)
        _ <- fiber.cancel.timeout(2.seconds)
      } yield assert(future.isCancelled, "canceling awaitVoid must cancel the pending KafkaFuture")
    }
  }

  test("canceling provisionWith while pending unblocks immediately and closes the Admin client") {
    Dispatcher.sequential[IO].use { dispatcher =>
      for {
        invoked <- IO(new AtomicInteger(0))
        closed <- Ref.of[IO, Int](0)
        registered <- Deferred[IO, Unit]
        pending <- observableFuture(dispatcher, registered)
        adminResource = Resource.make(
          IO.pure(
            stubAdmin { () =>
              val _ = invoked.incrementAndGet()
              pending
            }
          )
        )(_ => closed.update(_ + 1))
        fiber <- ScramProvisioner
          .provisionWith(adminResource, user, attempts = 20, retryDelay = 500.millis)
          .start
        _ <- registered.get.timeout(2.seconds)
        _ <- fiber.cancel.timeout(2.seconds)
        closedCount <- closed.get
      } yield {
        assertEquals(invoked.get(), 1)
        assert(pending.isCancelled, "canceling provisionWith must cancel the pending KafkaFuture")
        assertEquals(closedCount, 1)
      }
    }
  }
}
