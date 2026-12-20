package kui.testkit.kafka

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.time.Duration
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{ExecutionException, TimeoutException}

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.std.Dispatcher
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{Admin, AlterUserScramCredentialsResult}
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.errors.{
  ClusterAuthorizationException,
  InvalidRequestException,
  SaslAuthenticationException,
  UnsupportedVersionException
}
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

  test("closeAdmin closes Kafka Admin with bounded CloseTimeout instead of zero-arg unbounded close") {
    val recordedTimeout = new AtomicReference[Option[Duration]](None)
    val zeroArgCalls = new AtomicInteger(0)

    val handler = new InvocationHandler {
      def invoke(proxy: Any, method: Method, args: Array[Object]): Object =
        method.getName match {
          case "close" if args == null || args.isEmpty =>
            val _ = zeroArgCalls.incrementAndGet()
            null
          case "close" if args.length == 1 =>
            recordedTimeout.set(Some(args(0).asInstanceOf[Duration]))
            null
          case "toString" => "CloseRecordingAdmin"
          case other => throw new UnsupportedOperationException(s"Unexpected Admin call: $other")
        }
    }
    val admin =
      Proxy
        .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
        .asInstanceOf[Admin]

    ScramProvisioner.closeAdmin[IO](admin).map { _ =>
      assertEquals(zeroArgCalls.get(), 0, "closeAdmin must not call unbounded zero-arg close()")
      assertEquals(recordedTimeout.get(), Some(ScramProvisioner.CloseTimeout))
    }
  }

  test("provisionWith fails fast without sleeping on permanent Kafka errors (direct or wrapped)") {
    val permanentErrors: List[(String, Throwable)] = List(
      "SaslAuthenticationException" -> new SaslAuthenticationException("bad creds"),
      "ClusterAuthorizationException" -> new ClusterAuthorizationException("forbidden"),
      "InvalidRequestException" -> new InvalidRequestException("invalid scram request"),
      "UnsupportedVersionException" -> new UnsupportedVersionException("unsupported api"),
      "ExecutionException(SaslAuthenticationException)" -> new ExecutionException(
        new SaslAuthenticationException("wrapped bad creds")
      ),
      "ExecutionException(ClusterAuthorizationException)" -> new ExecutionException(
        new ClusterAuthorizationException("wrapped forbidden")
      )
    )

    permanentErrors.traverse_ { case (label, permanentError) =>
      val program = for {
        attempts <- IO(new AtomicInteger(0))
        closes <- Ref.of[IO, Int](0)
        adminResource = Resource.make(
          IO.pure(
            stubAdmin { () =>
              val _ = attempts.incrementAndGet()
              val future = new KafkaFutureImpl[Void]()
              val _ = future.completeExceptionally(permanentError)
              future
            }
          )
        )(_ => closes.update(_ + 1))
        timed <- ScramProvisioner
          .provisionWith(adminResource, user, attempts = 20, retryDelay = 500.millis)
          .attempt
          .timed
        closedCount <- closes.get
      } yield (timed._1, timed._2, attempts.get(), closedCount)

      TestControl.executeEmbed(program).map { case (elapsed, outcome, attemptCount, closedCount) =>
        assertEquals(elapsed, 0.millis, s"$label must fail fast without retry sleep")
        assertEquals(attemptCount, 1, s"$label must not be retried")
        assertEquals(closedCount, 1, s"$label must close Admin cleanly")
        assert(outcome.isLeft, s"$label expected failure, got $outcome")
        assert(ScramProvisioner.isPermanentError(outcome.left.toOption.get), clue = label)
      }
    }
  }

  test("provisionWith enforces the overall provisioning deadline across retries and closes Admin") {
    val program = for {
      attempts <- IO(new AtomicInteger(0))
      closes <- Ref.of[IO, Int](0)
      adminResource = Resource.make(
        IO.pure(
          stubAdmin { () =>
            val n = attempts.incrementAndGet()
            val future = new KafkaFutureImpl[Void]()
            val _ = future.completeExceptionally(new RuntimeException(s"still starting #$n"))
            future
          }
        )
      )(_ => closes.update(_ + 1))
      timed <- ScramProvisioner
        .provisionWith(
          adminResource,
          user,
          attempts = 20,
          retryDelay = 500.millis,
          timeout = 1200.millis
        )
        .attempt
        .timed
      closedCount <- closes.get
    } yield (timed._1, timed._2, attempts.get(), closedCount)

    TestControl.executeEmbed(program).map { case (elapsed, outcome, attemptCount, closedCount) =>
      assertEquals(elapsed, 1200.millis)
      assert(attemptCount < 20, s"deadline should stop retries early, saw $attemptCount attempts")
      assertEquals(closedCount, 1)
      assert(
        outcome.left.exists(_.isInstanceOf[TimeoutException]),
        s"expected TimeoutException, got $outcome"
      )
    }
  }

  test("awaitVoid cancels the produced KafkaFuture when canceled before async registration completes") {
    val program = for {
      makeEntered <- Deferred[IO, Unit]
      releaseMake <- Deferred[IO, Unit]
      produced = new KafkaFutureImpl[Void]()
      fiber <- ScramProvisioner
        .awaitVoid[IO](makeEntered.complete(()) *> releaseMake.get.as(produced: KafkaFuture[Void]))
        .start
      _ <- makeEntered.get
      cancelFiber <- fiber.cancel.start
      _ <- IO.sleep(10.millis)
      _ <- releaseMake.complete(())
      _ <- cancelFiber.joinWithNever
      outcome <- fiber.join
    } yield (outcome, produced.isCancelled)

    TestControl.executeEmbed(program).map { case (outcome, isCancelled) =>
      assert(outcome.isCanceled, s"expected canceled outcome, got $outcome")
      assert(isCancelled, "KafkaFuture returned during in-flight cancellation must be canceled")
    }
  }

  test("awaitVoid absorbs NonFatal exceptions thrown by KafkaFuture.cancel during cancellation") {
    Dispatcher.sequential[IO].use { dispatcher =>
      for {
        registered <- Deferred[IO, Unit]
        throwingFuture = new KafkaFutureImpl[Void] {
          override def whenComplete(
              action: KafkaFuture.BiConsumer[? >: Void, ? >: Throwable]
          ): KafkaFuture[Void] = {
            val result = super.whenComplete(action)
            dispatcher.unsafeRunAndForget(registered.complete(()).void)
            result
          }
          override def cancel(mayInterruptIfRunning: Boolean): Boolean =
            throw new IllegalStateException("cancel boom")
        }
        fiber <- ScramProvisioner.awaitVoid[IO](IO.pure(throwingFuture)).start
        _ <- registered.get.timeout(2.seconds)
        _ <- fiber.cancel.timeout(2.seconds)
        outcome <- fiber.join
      } yield assert(outcome.isCanceled, s"expected clean cancellation, got $outcome")
    }
  }

  test(
    "provisionWith release absorbs throwing cancel calls, cancels remaining futures, and preserves primary error"
  ) {
    val throwingFirst = new KafkaFutureImpl[Void] {
      override def cancel(mayInterruptIfRunning: Boolean): Boolean =
        throw new IllegalStateException("cancel boom")
    }
    val pendingSecond = new KafkaFutureImpl[Void]()
    val failedAll = new KafkaFutureImpl[Void]()
    val _ = failedAll.completeExceptionally(new InvalidRequestException("primary-scram-failure"))

    val orderedMap = new java.util.LinkedHashMap[String, KafkaFuture[Void]]()
    val _ = orderedMap.put("first", throwingFirst)
    val _ = orderedMap.put("second", pendingSecond)

    val result = new AlterUserScramCredentialsResult(orderedMap) {
      override def all(): KafkaFuture[Void] = failedAll
    }

    val handler = new InvocationHandler {
      def invoke(proxy: Any, method: Method, args: Array[Object]): Object =
        method.getName match {
          case "alterUserScramCredentials" => result
          case "close" => null
          case "toString" => "ThrowingCancelAdmin"
          case other => throw new UnsupportedOperationException(s"Unexpected Admin call: $other")
        }
    }
    val admin =
      Proxy
        .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
        .asInstanceOf[Admin]

    val program = for {
      closes <- Ref.of[IO, Int](0)
      adminResource = Resource.make(IO.pure(admin))(_ => closes.update(_ + 1))
      outcome <- ScramProvisioner
        .provisionWith(adminResource, user, attempts = 5, retryDelay = 500.millis)
        .attempt
      closedCount <- closes.get
    } yield (outcome, closedCount)

    TestControl.executeEmbed(program).map { case (outcome, closedCount) =>
      assertEquals(outcome.left.toOption.map(_.getMessage), Some("primary-scram-failure"))
      assert(pendingSecond.isCancelled, "remaining per-user futures must still be canceled")
      assertEquals(closedCount, 1)
    }
  }

  test("provisionWith release handles null values() map and still cancels result.all()") {
    Dispatcher.sequential[IO].use { dispatcher =>
      for {
        registered <- Deferred[IO, Unit]
        closes <- Ref.of[IO, Int](0)
        pendingAll <- observableFuture(dispatcher, registered)
        result = new AlterUserScramCredentialsResult(Map.empty[String, KafkaFuture[Void]].asJava) {
          override def values(): java.util.Map[String, KafkaFuture[Void]] = null
          override def all(): KafkaFuture[Void] = pendingAll
        }
        handler = new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[Object]): Object =
            method.getName match {
              case "alterUserScramCredentials" => result
              case "close" => null
              case "toString" => "NullValuesAdmin"
              case other => throw new UnsupportedOperationException(s"Unexpected Admin call: $other")
            }
        }
        admin = Proxy
          .newProxyInstance(classOf[Admin].getClassLoader, Array(classOf[Admin]), handler)
          .asInstanceOf[Admin]
        adminResource = Resource.make(IO.pure(admin))(_ => closes.update(_ + 1))
        fiber <- ScramProvisioner
          .provisionWith(adminResource, user, attempts = 5, retryDelay = 500.millis)
          .start
        _ <- registered.get.timeout(2.seconds)
        _ <- fiber.cancel.timeout(2.seconds)
        outcome <- fiber.join
        closedCount <- closes.get
      } yield {
        assert(outcome.isCanceled, s"expected canceled outcome, got $outcome")
        assert(pendingAll.isCancelled, "result.all() must be canceled even when values() is null")
        assertEquals(closedCount, 1)
      }
    }
  }
}
