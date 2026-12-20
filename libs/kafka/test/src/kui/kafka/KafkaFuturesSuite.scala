package kui.kafka

import java.util.concurrent.{CompletableFuture, CompletionException, ExecutionException}

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.errors.TimeoutException
import org.apache.kafka.common.internals.KafkaFutureImpl

import kui.testkit.KuiIOSuite

/** The bridge, checked against the two things that actually go wrong.
  *
  * A `KafkaFuture` reports failures wrapped, so a mapper that matches on the thrown type matches the wrapper.
  * And every completion callback runs on the admin client's single network thread, so a continuation that
  * runs there stalls every other in-flight request on that connection.
  */
final class KafkaFuturesSuite extends KuiIOSuite {

  final private class ObservableKafkaFuture[A] extends KafkaFutureImpl[A] {
    val registered: CompletableFuture[Unit] = new CompletableFuture[Unit]()

    override def whenComplete(
        biConsumer: KafkaFuture.BiConsumer[? >: A, ? >: Throwable]
    ): KafkaFuture[A] = {
      val next = super.whenComplete(biConsumer)
      val _ = registered.complete(())
      next
    }
  }

  private def pending[A]: IO[KafkaFutureImpl[A]] = IO(new KafkaFutureImpl[A]())

  private def observablePending[A]: IO[ObservableKafkaFuture[A]] = IO(new ObservableKafkaFuture[A]())

  test("unwrapsCompletionException") {
    val cause = new TimeoutException("timed out")

    assertEquals(KafkaFutures.unwrap(new CompletionException(cause)), cause)
  }

  test("unwrapsExecutionException") {
    val cause = new TimeoutException("timed out")

    assertEquals(KafkaFutures.unwrap(new ExecutionException(cause)), cause)
  }

  test("unwrapsANestedPair") {
    val cause = new TimeoutException("timed out")
    val nested = new CompletionException(new ExecutionException(cause))

    assertEquals(KafkaFutures.unwrap(nested), cause)
  }

  test("unwrapLeavesAnUnwrappedThrowableAlone") {
    val plain = new IllegalStateException("plain")

    assertEquals(KafkaFutures.unwrap(plain), plain)
  }

  test("aWrapperWithNoCauseIsReturnedAsItself") {
    val empty = new CompletionException("no cause", null)

    assertEquals(KafkaFutures.unwrap(empty), empty)
  }

  test("aCompletedFutureBecomesItsValue") {
    for {
      future <- pending[String]
      _ <- IO(future.complete("value"))
      value <- KafkaFutures.fromFuture[IO, String](IO.pure(future))
    } yield assertEquals(value, "value")
  }

  test("aFailedFutureFailsWithTheUnwrappedCause") {
    val cause = new TimeoutException("timed out")

    for {
      future <- pending[String]
      _ <- IO(future.completeExceptionally(cause))
      result <- KafkaFutures.fromFuture[IO, String](IO.pure(future)).attempt
    } yield assertEquals(result.left.toOption.map(_.getClass), Some(cause.getClass))
  }

  test("nullBecomesNone") {
    for {
      future <- pending[String]
      _ <- IO(future.complete(null))
      value <- KafkaFutures.fromNullableFuture[IO, String](IO.pure(future))
    } yield assertEquals(value, None)
  }

  test("cancellationCancelsTheKafkaFuture") {
    // Without this, a caller that gave up leaves a request holding a slot on the admin client's
    // single I/O thread until `request.timeout.ms` fires.
    for {
      future <- observablePending[String]
      fiber <- KafkaFutures.fromFuture[IO, String](IO.pure(future)).start
      _ <- IO.fromCompletableFuture(IO.pure(future.registered))
      _ <- fiber.cancel
      cancelled <- IO(future.isCancelled)
    } yield assert(cancelled, "the KafkaFuture was left pending after the effect was cancelled")
  }

  test("cancellationArrivingDuringMakeStillCancelsTheAcquiredKafkaFuture") {
    // Models a cancellation that lands after the Admin RPC has been submitted (or while `make` is
    // completing) before `async` installs its callback. Without `Resource.makeCase`/`uncancelable`
    // around `make`, the fiber cancels between `make` and `async` and orphans the pending RPC.
    val program = for {
      future <- observablePending[String]
      makeEntered <- Deferred[IO, Unit]
      allowReturn <- Deferred[IO, Unit]
      fiber <- KafkaFutures
        .fromFuture[IO, String](makeEntered.complete(()) >> allowReturn.get.as(future))
        .start
      _ <- makeEntered.get
      canceller <- fiber.cancel.start
      _ <- IO.sleep(1.second)
      _ <- allowReturn.complete(())
      _ <- canceller.joinWithNever
      cancelled <- IO(future.isCancelled)
      callbackRegistered <- IO(future.registered.isDone)
    } yield (cancelled, callbackRegistered)

    TestControl.executeEmbed(program).map { case (cancelled, callbackRegistered) =>
      assert(cancelled, "the KafkaFuture acquired while cancellation was pending was left orphaned")
      assert(!callbackRegistered, "expected cancellation before async callback registration")
    }
  }

  test("theCallerDoesNotRunOnTheCompletingThread") {
    // The continuation must not run on the thread that completed the future, because in production
    // that thread is the admin client's only network thread.
    val observed = Ref.unsafe[IO, Option[String]](None)

    for {
      future <- observablePending[String]
      fiber <- KafkaFutures
        .fromFuture[IO, String](IO.pure(future))
        .flatMap(_ => IO(Thread.currentThread.getName).flatMap(name => observed.set(Some(name))))
        .start
      _ <- IO.fromCompletableFuture(IO.pure(future.registered))
      _ <- IO {
        val completer = new Thread(() => { val _ = future.complete("value") }, "kafka-admin-io")
        completer.start()
        completer.join()
      }
      _ <- fiber.join
      name <- observed.get
    } yield assertEquals(name.map(_ == "kafka-admin-io"), Some(false), s"ran on $name")
  }

  test("withPendingCancelsUnawaitedSiblingFuturesOnEarlyErrorAndLeavesDoneFuturesAlone") {
    val boom = new TimeoutException("first future timed out")

    for {
      done <- pending[String]
      _ <- IO(done.complete("already-done"))
      failing <- pending[String]
      _ <- IO(failing.completeExceptionally(boom))
      unawaited1 <- pending[String]
      unawaited2 <- pending[String]
      outcome <- KafkaFutures
        .withPending(
          acquire = IO.pure(List(done, failing, unawaited1, unawaited2)),
          pending = identity
        )(futures => KafkaFutures.fromFuture(IO.pure(futures(1))))
        .attempt
      doneCancelled <- IO(done.isCancelled)
      unawaited1Cancelled <- IO(unawaited1.isCancelled)
      unawaited2Cancelled <- IO(unawaited2.isCancelled)
    } yield {
      assert(outcome.left.exists(_ eq boom), s"expected original error, got $outcome")
      assert(!doneCancelled, "an already-completed future should not be marked cancelled")
      assert(unawaited1Cancelled, "first unawaited sibling future was left pending after error")
      assert(unawaited2Cancelled, "second unawaited sibling future was left pending after error")
    }
  }

  test("withPendingCancelsAllPendingFuturesOnFiberCancellation") {
    for {
      f1 <- pending[String]
      f2 <- pending[String]
      started <- Deferred[IO, Unit]
      fiber <- KafkaFutures
        .withPending(
          acquire = IO.pure(List(f1, f2)),
          pending = identity
        )(_ => started.complete(()) >> IO.never[Unit])
        .start
      _ <- started.get
      _ <- fiber.cancel
      f1Cancelled <- IO(f1.isCancelled)
      f2Cancelled <- IO(f2.isCancelled)
    } yield {
      assert(f1Cancelled, "first pending future was not cancelled on fiber cancellation")
      assert(f2Cancelled, "second pending future was not cancelled on fiber cancellation")
    }
  }

  test("withPendingDoesNotCancelFuturesWhenUseSucceeds") {
    for {
      awaited <- pending[String]
      _ <- IO(awaited.complete("ok"))
      other <- pending[String]
      value <- KafkaFutures.withPending(
        acquire = IO.pure((awaited, other)),
        pending = pair => List(pair._1, pair._2)
      )(pair => KafkaFutures.fromFuture(IO.pure(pair._1)))
      otherCancelled <- IO(other.isCancelled)
    } yield {
      assertEquals(value, "ok")
      assert(!otherCancelled, "withPending cancelled a future even though use succeeded")
    }
  }

  test("withPending preserves primary use error when pending extractor throws") {
    val primary = new TimeoutException("primary failure")

    for {
      outcome <- KafkaFutures
        .withPending[IO, String, String](
          acquire = IO.pure("acquired"),
          pending = _ => throw new IllegalStateException("pending extractor exploded")
        )(_ => IO.raiseError(primary))
        .attempt
    } yield assert(
      outcome.left.exists(_ eq primary),
      s"expected primary error to be preserved when pending throws, got $outcome"
    )
  }

  test("withPending isolates a throwing cancel(true) on one sibling and still cancels remaining siblings") {
    val primary = new TimeoutException("primary failure")

    final class ThrowingCancelFuture extends KafkaFutureImpl[String] {
      override def cancel(mayInterruptIfRunning: Boolean): Boolean =
        throw new IllegalStateException("cancel callback threw")
    }

    for {
      first <- pending[String]
      throwing <- IO(new ThrowingCancelFuture())
      last <- pending[String]
      outcome <- KafkaFutures
        .withPending(
          acquire = IO.pure(List[KafkaFuture[?]](first, throwing, last)),
          pending = identity
        )(_ => IO.raiseError[String](primary))
        .attempt
      firstCancelled <- IO(first.isCancelled)
      lastCancelled <- IO(last.isCancelled)
    } yield {
      assert(
        outcome.left.exists(_ eq primary),
        s"expected primary error to be preserved when cancel(true) throws, got $outcome"
      )
      assert(firstCancelled, "first sibling future was not cancelled")
      assert(lastCancelled, "remaining sibling future after throwing cancel(true) was left pending")
    }
  }
}
