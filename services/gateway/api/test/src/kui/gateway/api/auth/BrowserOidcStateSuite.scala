package kui.gateway.api.auth

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all.*

import kui.gateway.application.session.SessionId
import kui.testkit.KuiIOSuite

final class BrowserOidcStateSuite extends KuiIOSuite {
  test("browser state expires and concurrent callbacks can consume it only once") {
    TestControl.executeEmbed {
      val states = new BrowserOidcState[IO]
      val session = SessionId.unsafe("session")
      for {
        bound <- states.bind(session, "state")
        results <- List.fill(20)(states.consume(session, "state")).parSequence
        rebound <- states.bind(session, "expired")
        _ <- IO.sleep(10.minutes)
        expired <- states.consume(session, "expired")
      } yield {
        assert(bound && rebound)
        assertEquals(results.count(identity), 1)
        assertEquals(expired, false)
      }
    }
  }

  test("make allocates bounded F-suspended state that fails closed at capacity") {
    TestControl.executeEmbed {
      for {
        states <- BrowserOidcState.make[IO](maxEntries = 2)
        s1 <- states.bind(SessionId.unsafe("s1"), "st1")
        s2 <- states.bind(SessionId.unsafe("s2"), "st2")
        s3 <- states.bind(SessionId.unsafe("s3"), "st3")
        _ <- IO.sleep(10.minutes)
        afterExpiry <- states.bind(SessionId.unsafe("s3"), "st3")
      } yield {
        assert(s1 && s2)
        assertEquals(s3, false)
        assertEquals(afterExpiry, true)
      }
    }
  }

  test("rebinding an existing session at capacity replaces its expiry index without premature eviction") {
    TestControl.executeEmbed {
      val s1 = SessionId.unsafe("s1")
      val s2 = SessionId.unsafe("s2")
      val s3 = SessionId.unsafe("s3")
      for {
        states <- BrowserOidcState.make[IO](maxEntries = 2)
        b1 <- states.bind(s1, "st1-old")
        b2 <- states.bind(s2, "st2")
        // Advance 5 minutes and re-bind s1 while at capacity.
        _ <- IO.sleep(5.minutes)
        rebindS1 <- states.bind(s1, "st1-new")
        // Advance another 5 minutes (10m total): s2 expires, s1's OLD expiry passes,
        // but s1's NEW binding still has 5 minutes left!
        _ <- IO.sleep(5.minutes)
        s2Expired <- states.consume(s2, "st2")
        b3 <- states.bind(s3, "st3")
        wrongState <- states.consume(s1, "st1-old")
        rightState <- states.consume(s1, "st1-new")
        s3Consumed <- states.consume(s3, "st3")
      } yield {
        assert(b1 && b2 && rebindS1 && b3)
        assertEquals(s2Expired, false)
        assertEquals(wrongState, false)
        assertEquals(rightState, true)
        assertEquals(s3Consumed, true)
      }
    }
  }

  test("a state matches only itself, byte for byte") {
    assert(BrowserOidcState.sameState("the-state", "the-state"))
    assert(BrowserOidcState.sameState("état-\uD83D\uDE00", "état-\uD83D\uDE00"))
    assert(!BrowserOidcState.sameState("the-state", "the-statf"))
    assert(!BrowserOidcState.sameState("the-state", "the-stat"))
    assert(!BrowserOidcState.sameState("the-state", "the-state "))
    assert(!BrowserOidcState.sameState("the-state", ""))
    assert(!BrowserOidcState.sameState("", "the-state"))
  }

  test("a callback carrying a state that differs only in its last character consumes nothing") {
    TestControl.executeEmbed {
      val states = new BrowserOidcState[IO]
      val session = SessionId.unsafe("session")
      for {
        _ <- states.bind(session, "abcdef")
        near <- states.consume(session, "abcdeg")
        exact <- states.consume(session, "abcdef")
      } yield {
        assertEquals(near, false)
        assertEquals(exact, true)
      }
    }
  }

  test("OIDC state TTL uses monotonic time and is immune to wall-clock NTP jumps") {
    import scala.concurrent.duration.FiniteDuration
    import cats.effect.kernel.{Ref, Sync}

    def wallClockShiftedSync(wallShift: Ref[IO, FiniteDuration]): Sync[IO] =
      new Sync[IO] {
        private val base = IO.asyncForIO
        export base.{
          canceled,
          flatMap,
          forceR,
          handleErrorWith,
          monotonic,
          onCancel,
          pure,
          raiseError,
          rootCancelScope,
          suspend,
          tailRecM,
          uncancelable
        }
        override def realTime: IO[FiniteDuration] =
          (base.realTime, wallShift.get).mapN(_ + _)
      }

    TestControl.executeEmbed {
      val s1 = SessionId.unsafe("s1")
      val s2 = SessionId.unsafe("s2")
      for {
        wallShift <- Ref.of[IO, FiniteDuration](0.seconds)
        given Sync[IO] = wallClockShiftedSync(wallShift)
        states <- BrowserOidcState.make[IO](maxEntries = 4)
        bound1 <- states.bind(s1, "st1")
        // Wall clock jumps forward 1 hour -> s1 must still be valid for its 10m monotonic TTL.
        _ <- wallShift.set(1.hour)
        _ <- IO.sleep(5.minutes)
        consumed1 <- states.consume(s1, "st1")
        // Bind s2, jump wall clock backward 1 hour, and advance monotonic clock 10 minutes -> must expire.
        bound2 <- states.bind(s2, "st2")
        _ <- wallShift.set((-1).hour)
        _ <- IO.sleep(10.minutes)
        expired2 <- states.consume(s2, "st2")
      } yield {
        assert(bound1 && bound2)
        assertEquals(consumed1, true)
        assertEquals(expired2, false)
      }
    }
  }
}
