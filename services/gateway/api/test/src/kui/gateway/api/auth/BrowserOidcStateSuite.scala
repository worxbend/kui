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
}
