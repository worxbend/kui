package kui.testkit.kafka

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref, Resource}
import org.apache.kafka.clients.admin.{Admin, AlterUserScramCredentialsResult}
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.internals.KafkaFutureImpl

import kui.testkit.KuiIOSuite

final class ScramProvisionerSuite extends KuiIOSuite {

  private val user = ScramCredentials("kui", "kui-scram-secret")

  final private class ObservableFuture extends KafkaFutureImpl[Void] {
    val callbackRegistered: AtomicBoolean = new AtomicBoolean(false)

    override def whenComplete(
        action: KafkaFuture.BiConsumer[? >: Void, ? >: Throwable]
    ): KafkaFuture[Void] = {
      val result = super.whenComplete(action)
      callbackRegistered.set(true)
      result
    }
  }

  private def awaitTrue(condition: => Boolean): IO[Unit] = {
    def loop: IO[Unit] = IO(condition).flatMap(ok => if ok then IO.unit else IO.cede *> loop)
    loop.timeout(2.seconds)
  }

  private def stubAdmin(nextFuture: () => KafkaFuture[Void]): Admin = {
    val handler = new InvocationHandler {
      def invoke(proxy: Any, method: Method, args: Array[Object]): Object =
        method.getName match {
          case "alterUserScramCredentials" =>
            new AlterUserScramCredentialsResult(Map(user.username -> nextFuture()).asJava)
          case "close" => null
          case "toString" => "StubAdmin"
          case other => throw new UnsupportedOperationException(s"Unexpected Admin call: $other")
        }
    }
    Proxy.newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler).asInstanceOf[Admin]
  }

  test("provisionWith acquires and closes Admin once across retries until success") {
    for {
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
      _ <- ScramProvisioner.provisionWith(adminResource, user, attempts = 5, retryDelay = 1.milli)
      acquiredCount <- acquires.get
      closedCount <- closes.get
    } yield {
      assertEquals(acquiredCount, 1)
      assertEquals(closedCount, 1)
      assertEquals(attempts.get(), 3)
    }
  }

  test("awaitVoid cancels the underlying KafkaFuture immediately when the fiber is canceled") {
    for {
      future <- IO(new ObservableFuture())
      fiber <- ScramProvisioner.awaitVoid[IO](IO.pure(future)).start
      _ <- awaitTrue(future.callbackRegistered.get())
      _ <- fiber.cancel.timeout(2.seconds)
    } yield assert(future.isCancelled, "canceling awaitVoid must cancel the pending KafkaFuture")
  }

  test("canceling provisionWith while pending unblocks immediately and closes the Admin client") {
    for {
      invoked <- IO(new AtomicInteger(0))
      closed <- Ref.of[IO, Int](0)
      pending = new KafkaFutureImpl[Void]()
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
      _ <- awaitTrue(invoked.get() == 1)
      _ <- IO.cede
      _ <- fiber.cancel.timeout(2.seconds)
      closedCount <- closed.get
    } yield {
      assertEquals(invoked.get(), 1)
      assert(pending.isCancelled, "canceling provisionWith must cancel the pending KafkaFuture")
      assertEquals(closedCount, 1)
    }
  }
}
