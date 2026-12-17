package kui.config.store

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all.*

import kui.testkit.KuiIOSuite

/** That a writer parks until its own record comes back around the log, and is always woken — by the record
  * arriving, by the timeout, or by the follower dying.
  *
  * The one that earns this file its existence is `awaitCompletesImmediatelyWhenTheOffsetIsAlreadyPast`. The
  * follower can win the race against the writer that produced the record, and a waiter that checked "has it
  * arrived?" outside the same atomic step that registers it would park for ever against a record that has
  * already gone by. That bug does not fail a happy-path test; it fails in production, once a month, as an
  * unexplained write timeout.
  */
final class WriteWaiterSuite extends KuiIOSuite {

  test("awaitCompletesWhenTheOffsetIsAdvanced") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      fiber <- waiter.await(5L, 10.seconds).start
      _ <- IO.sleep(1.second)
      _ <- waiter.advance(5L)
      result <- fiber.joinWithNever
      pending <- waiter.pending
    } yield (result, pending)
    TestControl.executeEmbed(test).map { (result, pending) =>
      assertEquals(result, Right(()))
      assertEquals(pending, 0)
    }
  }

  test("awaitCompletesImmediatelyWhenTheOffsetIsAlreadyPast") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      _ <- waiter.advance(9L)
      result <- waiter.await(5L, 10.seconds)
      pending <- waiter.pending
    } yield (result, pending)
    TestControl.executeEmbed(test).map { (result, pending) =>
      assertEquals(result, Right(()))
      assertEquals(pending, 0)
    }
  }

  test("awaitTimesOutWithTheOffsetAndElapsedTime") {
    TestControl.executeEmbed(WriteWaiter.create[IO].flatMap(_.await(7L, 10.seconds))).map {
      case Left(error @ StoreError.WriteTimeout(offset, afterMs)) =>
        assertEquals(offset, 7L)
        assertEquals(afterMs, 10000L)
        // Retryable, and honest about not knowing: the record may well have landed.
        assertEquals(error.code.wire, "KUI-TIMEOUT")
        assert(error.message.contains("may still have"), error.message)
      case other => fail(s"expected a WriteTimeout, got $other")
    }
  }

  test("advanceIsMonotonicAndIdempotent") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      _ <- waiter.advance(10L)
      _ <- waiter.advance(3L)
      _ <- waiter.advance(10L)
      // The mark never moved backwards, so an offset below it is still satisfied at once.
      past <- waiter.await(10L, 1.second)
      fiber <- waiter.await(11L, 10.seconds).start
      _ <- IO.sleep(1.second)
      stillPending <- waiter.pending
      _ <- waiter.advance(11L)
      later <- fiber.joinWithNever
    } yield (past, stillPending, later)
    TestControl.executeEmbed(test).map { (past, stillPending, later) =>
      assertEquals(past, Right(()))
      assertEquals(stillPending, 1)
      assertEquals(later, Right(()))
    }
  }

  test("failWakesEveryWaiter") {
    // The follower dying must free every parked writer at once. Leaving each to wait out its own timeout
    // against a log nobody is reading turns one failure into a minute of stuck requests.
    val reason = StoreError.Unreachable("kafka-1:9092", "the tail follower stopped")
    val test = for {
      waiter <- WriteWaiter.create[IO]
      fibers <- (1 to 20).toList.traverse(offset => waiter.await(offset.toLong, 10.seconds).start)
      _ <- IO.sleep(1.second)
      _ <- waiter.fail(reason)
      results <- fibers.traverse(_.joinWithNever)
      // Sticky: a writer arriving afterwards is told at once rather than parked.
      afterwards <- waiter.await(99L, 10.seconds)
      pending <- waiter.pending
    } yield (results, afterwards, pending)
    TestControl.executeEmbed(test).map { (results, afterwards, pending) =>
      assertEquals(results.distinct, List(Left(reason)))
      assertEquals(afterwards, Left(reason))
      assertEquals(pending, 0)
    }
  }

  test("aCancelledWaiterDoesNotStayInTheMap") {
    // A waiter left behind after its fiber is gone is a slow leak that only appears under load, which is
    // the worst time to find one.
    val test = for {
      waiter <- WriteWaiter.create[IO]
      fiber <- waiter.await(5L, 1.hour).start
      _ <- IO.sleep(1.second)
      before <- waiter.pending
      _ <- fiber.cancel
      after <- waiter.pending
      // And the waiter still works for the next write on the same key.
      next <- waiter.advance(5L) *> waiter.await(5L, 1.second)
    } yield (before, after, next)
    TestControl.executeEmbed(test).map { (before, after, next) =>
      assertEquals(before, 1)
      assertEquals(after, 0)
      assertEquals(next, Right(()))
    }
  }

  test("aTimedOutWaiterDoesNotStayInTheMap") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      _ <- waiter.await(5L, 10.seconds)
      pending <- waiter.pending
    } yield pending
    TestControl.executeEmbed(test).map(pending => assertEquals(pending, 0))
  }

  test("manyConcurrentWaitersEachSeeTheirOwnOffset") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      fibers <- (1 to 100).toList.traverse(offset => waiter.await(offset.toLong, 1.hour).start)
      _ <- IO.sleep(1.second)
      // Advancing one offset at a time must wake exactly the waiters at or below it, and no others.
      _ <- (1 to 100).toList.traverse_(offset => waiter.advance(offset.toLong))
      results <- fibers.traverse(_.joinWithNever)
      pending <- waiter.pending
    } yield (results, pending)
    TestControl.executeEmbed(test).map { (results, pending) =>
      assertEquals(results.distinct, List(Right(())))
      assertEquals(pending, 0)
    }
  }

  test("recoverClearsStickyFailureAndPreservesAppliedOffset") {
    val reason = StoreError.Unreachable("kafka-1:9092", "connection refused")
    val test = for {
      waiter <- WriteWaiter.create[IO]
      _ <- waiter.advance(5L)
      _ <- waiter.fail(reason)
      whileFailed <- waiter.await(5L, 10.seconds)
      _ <- waiter.recover
      // Already-applied offset is still satisfied immediately after recovery.
      alreadyPast <- waiter.await(5L, 10.seconds)
      fiber <- waiter.await(6L, 10.seconds).start
      _ <- IO.sleep(1.second)
      _ <- waiter.advance(6L)
      futureOffset <- fiber.joinWithNever
      pending <- waiter.pending
    } yield (whileFailed, alreadyPast, futureOffset, pending)

    TestControl.executeEmbed(test).map { (whileFailed, alreadyPast, futureOffset, pending) =>
      assertEquals(whileFailed, Left(reason))
      assertEquals(alreadyPast, Right(()))
      assertEquals(futureOffset, Right(()))
      assertEquals(pending, 0)
    }
  }

  test("cancellingAdvanceMidWakeStillCompletesEveryPoppedWaiter") {
    // 1000 waiters cross Cats Effect's auto-cede boundary inside `traverse_`. Without `uncancelable`,
    // cancelling `advance` once `state.modify` pops the waiters strands the remaining ones until timeout.
    val test = for {
      waiter <- WriteWaiter.create[IO]
      waiters <- (1 to 1000).toList.traverse(o => waiter.await(o.toLong, 1.hour).start)
      _ <- IO.sleep(1.second)
      advFiber <- waiter.advance(1000L).start
      _ <- IO.cede.whileM_(waiter.pending.map(_ > 0))
      _ <- advFiber.cancel
      pending <- waiter.pending
      results <- waiters.traverse(_.joinWithNever.timeout(1.second))
    } yield (pending, results)

    TestControl.executeEmbed(test).map { (pending, results) =>
      assertEquals(pending, 0)
      assertEquals(results.distinct, List(Right(())))
    }
  }

  test("cancellingFailMidWakeStillCompletesEveryPoppedWaiter") {
    val reason = StoreError.Unreachable("kafka-1:9092", "disconnect")
    val test = for {
      waiter <- WriteWaiter.create[IO]
      waiters <- (1 to 1000).toList.traverse(o => waiter.await(o.toLong, 1.hour).start)
      _ <- IO.sleep(1.second)
      failFiber <- waiter.fail(reason).start
      _ <- IO.cede.whileM_(waiter.pending.map(_ > 0))
      _ <- failFiber.cancel
      pending <- waiter.pending
      results <- waiters.traverse(_.joinWithNever.timeout(1.second))
    } yield (pending, results)

    TestControl.executeEmbed(test).map { (pending, results) =>
      assertEquals(pending, 0)
      assertEquals(results.distinct, List(Left(reason)))
    }
  }

  test("immediatelyCancelledAwaitNeverLeaksWaiter") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      _ <- (1 to 50).toList.traverse_ { offset =>
        for {
          fiber <- waiter.await(offset.toLong, 1.hour).start
          _ <- if offset % 2 == 0 then IO.cede else IO.unit
          _ <- fiber.cancel
        } yield ()
      }
      pending <- waiter.pending
    } yield pending

    TestControl.executeEmbed(test).map(pending => assertEquals(pending, 0))
  }

  test("duplicateOffsetsAndMaxValueAdvanceWakeEveryDueWaiter") {
    val test = for {
      waiter <- WriteWaiter.create[IO]
      sameOffset <- List.fill(5)(waiter.await(10L, 1.hour).start).sequence
      maxOffset <- waiter.await(Long.MaxValue, 1.hour).start
      _ <- IO.sleep(1.second)
      // Advancing below the earliest parked offset wakes nobody.
      _ <- waiter.advance(9L)
      stillSix <- waiter.pending
      // Advancing to 10L wakes all 5 waiters parked on 10L while leaving Long.MaxValue parked.
      _ <- waiter.advance(10L)
      afterTen <- waiter.pending
      tenResults <- sameOffset.traverse(_.joinWithNever)
      // Advancing to Long.MaxValue wakes the max-offset waiter without overflow.
      _ <- waiter.advance(Long.MaxValue)
      maxResult <- maxOffset.joinWithNever
      finalPending <- waiter.pending
    } yield (stillSix, afterTen, tenResults, maxResult, finalPending)

    TestControl.executeEmbed(test).map { (stillSix, afterTen, tenResults, maxResult, finalPending) =>
      assertEquals(stillSix, 6)
      assertEquals(afterTen, 1)
      assertEquals(tenResults.distinct, List(Right(())))
      assertEquals(maxResult, Right(()))
      assertEquals(finalPending, 0)
    }
  }
}
