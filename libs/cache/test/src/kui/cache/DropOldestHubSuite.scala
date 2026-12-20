package kui.cache

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*

import kui.testkit.KuiIOSuite

final class DropOldestHubSuite extends KuiIOSuite {

  test("broadcasts published values in order to multiple concurrent subscribers and drains to EOF on close") {
    val program = for {
      hub <- DropOldestHub.create[IO, Int](maxQueued = 16)
      readyA <- Deferred[IO, Unit]
      readyB <- Deferred[IO, Unit]
      seenA <- Ref.of[IO, List[Int]](Nil)
      seenB <- Ref.of[IO, List[Int]](Nil)
      subA <- hub.subscribe
        .evalTap(v => IO.whenA(v == 0)(readyA.complete(()).void) >> seenA.update(_ :+ v))
        .compile
        .drain
        .start
      subB <- hub.subscribe
        .evalTap(v => IO.whenA(v == 0)(readyB.complete(()).void) >> seenB.update(_ :+ v))
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      _ <- hub.publish(0)
      _ <- readyA.get >> readyB.get
      _ <- (1 to 10).toList.traverse_(hub.publish)
      _ <- hub.close
      _ <- hub.close // idempotent
      _ <- hub.publish(999) // no-op after close
      _ <- subA.joinWithNever.timeout(2.seconds)
      _ <- subB.joinWithNever.timeout(2.seconds)
      late <- hub.subscribe.compile.toList.timeout(2.seconds)
      a <- seenA.get
      b <- seenB.get
    } yield (a, b, late)

    TestControl.executeEmbed(program).map { (a, b, late) =>
      assertEquals(a, (0 to 10).toList)
      assertEquals(b, (0 to 10).toList)
      assertEquals(late, Nil)
    }
  }

  test("stalled subscriber never blocks publish and drops oldest values beyond maxQueued") {
    val maxQueued = 4
    val totalPublishes = 10

    val program = for {
      hub <- DropOldestHub.create[IO, Int](maxQueued)
      firstSeen <- Deferred[IO, Unit]
      unblock <- Deferred[IO, Unit]
      seen <- Ref.of[IO, List[Int]](Nil)
      sub <- hub.subscribe
        .evalTap { v =>
          seen.update(_ :+ v) >>
            firstSeen.complete(()).void >>
            unblock.get
        }
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      _ <- hub.publish(0)
      _ <- firstSeen.get
      _ <- (1 to totalPublishes).toList.traverse_(n => hub.publish(n).timeout(1.second))
      _ <- hub.close
      _ <- unblock.complete(())
      _ <- sub.joinWithNever.timeout(2.seconds)
      observed <- seen.get
    } yield observed

    TestControl.executeEmbed(program).map { observed =>
      // 0 observed before stall, then newest 4 of 1..10 retained (7, 8, 9, 10)
      assertEquals(observed, List(0, 7, 8, 9, 10))
    }
  }

  test("onOverflow prepends exact dropped count before retained tail and resets on subsequent pulls") {
    enum Event {
      case Item(n: Int)
      case Missed(count: Long)
    }

    val program = for {
      hub <- DropOldestHub.create[IO, Event](maxQueued = 3, onOverflow = Some(Event.Missed(_)))
      firstSeen <- Deferred[IO, Unit]
      unblock <- Deferred[IO, Unit]
      drainedFirst <- Deferred[IO, Unit]
      seen <- Ref.of[IO, List[Event]](Nil)
      sub <- hub.subscribe
        .evalTap { ev =>
          seen.update(_ :+ ev) >> (ev match {
            case Event.Item(0) => firstSeen.complete(()).void >> unblock.get
            case Event.Item(5) => drainedFirst.complete(()).void
            case _ => IO.unit
          })
        }
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      _ <- hub.publish(Event.Item(0))
      _ <- firstSeen.get
      // Publish 5 items into a 3-slot queue -> items 1 and 2 dropped (missed = 2), items 3, 4, 5 kept.
      _ <- (1 to 5).toList.traverse_(n => hub.publish(Event.Item(n)))
      _ <- unblock.complete(())
      _ <- drainedFirst.get
      // Next publish without overflow must NOT emit another Missed marker.
      _ <- hub.publish(Event.Item(6))
      _ <- hub.close
      _ <- sub.joinWithNever.timeout(2.seconds)
      observed <- seen.get
    } yield observed

    TestControl.executeEmbed(program).map { observed =>
      assertEquals(
        observed,
        List(
          Event.Item(0),
          Event.Missed(2L),
          Event.Item(3),
          Event.Item(4),
          Event.Item(5),
          Event.Item(6)
        )
      )
    }
  }

  test("cancelling a parked subscriber clears its waiter and leaves sibling subscribers unaffected") {
    val program = for {
      hub <- DropOldestHub.create[IO, String](maxQueued = 8)
      seenB <- Ref.of[IO, List[String]](Nil)
      subA <- hub.subscribe.compile.drain.start
      subB <- hub.subscribe.evalTap(s => seenB.update(_ :+ s)).compile.drain.start
      _ <- IO.sleep(1.millisecond)
      // Cancel subA while it is parked waiting on an empty buffer.
      _ <- subA.cancel
      _ <- hub.publish("after-cancel-1")
      _ <- hub.publish("after-cancel-2")
      _ <- hub.close
      _ <- subB.joinWithNever.timeout(2.seconds)
      observedB <- seenB.get
    } yield observedB

    TestControl.executeEmbed(program).map { observedB =>
      assertEquals(observedB, List("after-cancel-1", "after-cancel-2"))
    }
  }

  test("resource closes the hub on release and clamps non-positive maxQueued to 1") {
    val program = for {
      allocated <- DropOldestHub.resource[IO, Int](maxQueued = 0).allocated
      hub = allocated._1
      release = allocated._2
      firstSeen <- Deferred[IO, Unit]
      unblock <- Deferred[IO, Unit]
      seen <- Ref.of[IO, List[Int]](Nil)
      sub <- hub.subscribe
        .evalTap { v =>
          seen.update(_ :+ v) >>
            firstSeen.complete(()).void >>
            unblock.get
        }
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      _ <- hub.publish(1)
      _ <- firstSeen.get
      _ <- hub.publish(2)
      _ <- hub.publish(3)
      _ <- release
      _ <- unblock.complete(())
      _ <- sub.joinWithNever.timeout(2.seconds)
      observed <- seen.get
    } yield observed

    TestControl.executeEmbed(program).map { observed =>
      // Clamped maxQueued = 1 retains only the newest unread item (3) after 1.
      assertEquals(observed, List(1, 3))
    }
  }

  test("handles repeated overflow and clean drain cycles without losing bufferedCount invariants") {
    enum Event {
      case Item(n: Int)
      case Missed(count: Long)
    }

    val program = for {
      hub <- DropOldestHub.create[IO, Event](maxQueued = 4, onOverflow = Some(Event.Missed(_)))
      gate1 <- Deferred[IO, Unit]
      gate2 <- Deferred[IO, Unit]
      reached0 <- Deferred[IO, Unit]
      reached103 <- Deferred[IO, Unit]
      seen <- Ref.of[IO, List[Event]](Nil)
      sub <- hub.subscribe
        .evalTap { ev =>
          seen.update(_ :+ ev) >> (ev match {
            case Event.Item(0) => reached0.complete(()).void >> gate1.get
            case Event.Item(103) => reached103.complete(()).void >> gate2.get
            case _ => IO.unit
          })
        }
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      _ <- hub.publish(Event.Item(0))
      _ <- reached0.get
      // Burst 1: 100 items into maxQueued=4 -> 96 missed, 96..99 retained.
      _ <- (1 to 100).toList.traverse_(n => hub.publish(Event.Item(n)))
      _ <- gate1.complete(())
      // Wait for burst 1 to drain, then publish 3 clean items (101..103) without overflow.
      _ <- IO.sleep(1.millisecond)
      _ <- (101 to 103).toList.traverse_(n => hub.publish(Event.Item(n)))
      _ <- reached103.get
      // Burst 2 while stalled at 103: 10 items into maxQueued=4 -> 6 missed, 110..113 retained.
      _ <- (104 to 113).toList.traverse_(n => hub.publish(Event.Item(n)))
      _ <- hub.close
      _ <- gate2.complete(())
      _ <- sub.joinWithNever.timeout(2.seconds)
      observed <- seen.get
    } yield observed

    TestControl.executeEmbed(program).map { observed =>
      assertEquals(
        observed,
        List(
          Event.Item(0),
          Event.Missed(96L),
          Event.Item(97),
          Event.Item(98),
          Event.Item(99),
          Event.Item(100),
          Event.Item(101),
          Event.Item(102),
          Event.Item(103),
          Event.Missed(6L),
          Event.Item(110),
          Event.Item(111),
          Event.Item(112),
          Event.Item(113)
        )
      )
    }
  }
}
