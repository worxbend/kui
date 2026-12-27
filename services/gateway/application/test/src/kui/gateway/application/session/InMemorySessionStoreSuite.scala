package kui.gateway.application.session

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import munit.CatsEffectSuite

import kui.security.Principal

/** [[InMemorySessionStore]] against the four rules ADR-019 states: two timeouts, a fixation defence, and a
  * bound that cannot be exceeded.
  *
  * Every timing case runs under `TestControl`, so "thirty minutes have passed" is asserted rather than waited
  * for — nothing in this suite sleeps, and nothing in it can be flaky on a loaded CI machine.
  */
final class InMemorySessionStoreSuite extends CatsEffectSuite {

  test("anonymous churn cannot evict an authenticated session") {
    val now = java.time.Instant.EPOCH
    val principal =
      kui.security.Principal(kui.kernel.UserName.unsafe("ada"), Set.empty, kui.security.PrincipalKind.Session)
    InMemorySessionStore.resource[IO](SessionConfig.Default.copy(maxSessions = 2)).use { sessions =>
      for {
        authenticated <- sessions.create(principal, now)
        _ <- List.fill(10)(()).traverse_(_ => sessions.create(Principal.Anonymous, now))
        retained <- sessions.get(authenticated.id, now)
      } yield assert(retained.isDefined)
    }
  }

  private val shortConfig: SessionConfig =
    SessionConfig(
      idleTimeout = 30.minutes,
      absoluteTimeout = 12.hours,
      maxSessions = 10_000,
      sweepInterval = 1.minute
    )

  test("getReturnsNoneAfterIdleTimeout") {
    // Two independent sessions rather than one touched twice: `get` itself moves `lastSeenAt` forward
    // (that is the point of touching), so asking the same session twice would reset the very clock the
    // second assertion means to test. Two sessions, each asked exactly once, isolate the two questions:
    // "does it survive under the timeout" and "does it not survive over it".
    val program = InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        underTimeout <- sessions.create(Principal.Anonymous, java.time.Instant.EPOCH)
        overTimeout <- sessions.create(Principal.Anonymous, java.time.Instant.EPOCH)
        _ <- IO.sleep(29.minutes)
        stillThere <- sessions.get(underTimeout.id, java.time.Instant.EPOCH.plusSeconds(29 * 60))
        _ <- IO.sleep(2.minutes)
        gone <- sessions.get(overTimeout.id, java.time.Instant.EPOCH.plusSeconds(31 * 60))
      } yield (stillThere.isDefined, gone)
    }

    TestControl.executeEmbed(program).map { (stillThereAfter29Minutes, goneAfter31) =>
      assert(stillThereAfter29Minutes, "a session under thirty minutes idle must still answer")
      assertEquals(goneAfter31, None)
    }
  }

  test("getReturnsNoneAfterAbsoluteTimeout") {
    val start = java.time.Instant.parse("2026-09-03T00:00:00Z")

    val program = InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        session <- sessions.create(Principal.Anonymous, start)
        // Touched every ten minutes, well inside the idle timeout, for thirteen hours — proving the
        // absolute cutoff fires even though the session was never idle for a moment.
        _ <- (1 to 78).toList.traverse_ { tick =>
          IO.sleep(10.minutes) *> sessions.get(session.id, start.plusSeconds(tick * 600L)).void
        }
        afterThirteenHours <- sessions.get(session.id, start.plusSeconds(78 * 600L))
      } yield afterThirteenHours
    }

    TestControl.executeEmbed(program).map(result => assertEquals(result, None))
  }

  test("rotateChangesTheIdAndInvalidatesTheOld") {
    val now = java.time.Instant.EPOCH

    val program = InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        original <- sessions.create(Principal.Anonymous, now)
        rotated <- sessions.rotate(original.id, now)
        oldStillWorks <- sessions.get(original.id, now)
        newWorks <- sessions.get(rotated.get.id, now)
      } yield (original, rotated, oldStillWorks, newWorks)
    }

    program.map { (original, rotated, oldStillWorks, newWorks) =>
      assertNotEquals(rotated.map(_.id), None)
      assertNotEquals(rotated.map(_.id), Some(original.id), "rotation must issue a fresh session id")
      assertNotEquals(
        rotated.map(_.csrfSecret.value),
        Some(original.csrfSecret.value),
        "rotation must issue a fresh CSRF secret alongside the new session id"
      )
      assertEquals(oldStillWorks, None, "a stolen pre-rotation id must be worthless")
      assertEquals(newWorks.map(_.csrfSecret.value), rotated.map(_.csrfSecret.value))
    }
  }

  test("rotation retires the old id without making it an authenticated alias") {
    val now = java.time.Instant.EPOCH
    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        original <- sessions.create(Principal.Anonymous, now)
        rotated <- sessions.rotate(original.id, now)
        retired <- sessions.isRetired(original.id, now)
        old <- sessions.get(original.id, now)
        active <- sessions.get(rotated.get.id, now)
      } yield {
        assert(retired)
        assertEquals(old, None)
        assert(active.isDefined)
      }
    }
  }

  test("retirement tombstones have a separate capacity bound and expire without reads extending their TTL") {
    val now = java.time.Instant.EPOCH
    InMemorySessionStore.resource[IO](shortConfig.copy(maxSessions = 2)).use { sessions =>
      for {
        ids <- List.fill(3)(()).traverse { _ =>
          sessions.create(Principal.Anonymous, now).flatTap(session => sessions.retire(session.id, now))
        }
        bounded <- ids.traverse(session => sessions.isRetired(session.id, now))
        beforeExpiry <- sessions.isRetired(ids.last.id, now.plusSeconds(299))
        expired <- sessions.isRetired(ids.last.id, now.plusSeconds(300))
        removed <- sessions.sweep(now.plusSeconds(300))
        swept <- sessions.isRetired(ids.last.id, now.plusSeconds(300))
      } yield {
        assertEquals(bounded, List(false, true, true))
        assert(beforeExpiry)
        assert(!expired)
        assert(!swept)
        assertEquals(removed, 0)
      }
    }
  }

  test("genuinely expired sessions are not retired and live operations preserve retirement markers") {
    val now = java.time.Instant.EPOCH
    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        expired <- sessions.create(Principal.Anonymous, now.minusSeconds(3600))
        original <- sessions.create(Principal.Anonymous, now)
        _ <- sessions.retire(original.id, now)
        active <- sessions.create(Principal.Anonymous, now)
        _ <- sessions.get(active.id, now)
        _ <- sessions.delete(active.id)
        _ <- sessions.sweep(now)
        retired <- sessions.isRetired(original.id, now)
        notRetired <- sessions.isRetired(expired.id, now)
        old <- sessions.get(original.id, now)
      } yield {
        assert(retired)
        assert(!notRetired)
        assertEquals(old, None)
      }
    }
  }

  test("sweepRemovesOnlyExpiredSessions") {
    // A table over a range of counts rather than a generator: the property is the same for any pair of
    // counts, and what matters is exercising the boundary (zero of one kind) alongside the ordinary case.
    val cases = List((0, 0), (5, 0), (0, 5), (3, 7), (20, 1))

    cases.traverse { (alive, expired) =>
      val now = java.time.Instant.EPOCH

      InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
        for {
          _ <- List.fill(alive)(()).traverse_(_ => sessions.create(Principal.Anonymous, now))
          _ <- List
            .fill(expired)(())
            .traverse_(_ => sessions.create(Principal.Anonymous, now.minusSeconds(3 * 3600)))
          removed <- sessions.sweep(now)
        } yield assertEquals(removed, expired, s"alive=$alive expired=$expired")
      }
    }
  }

  test("boundedStoreEvictsLeastRecentlyUsed") {
    val tinyConfig = shortConfig.copy(maxSessions = 10_000)
    val now = java.time.Instant.EPOCH

    InMemorySessionStore.resource[IO](tinyConfig).use { sessions =>
      for {
        created <- (1 to 10_001).toList.traverse(_ => sessions.create(Principal.Anonymous, now))
        first <- sessions.get(created.head.id, now)
        last <- sessions.get(created.last.id, now)
      } yield {
        assertEquals(first, None, "the least recently touched session is the one that must be evicted")
        assert(last.isDefined, "the most recently created session must survive")
      }
    }
  }

  test("concurrentCreatesDoNotCollide") {
    val now = java.time.Instant.EPOCH

    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      List
        .fill(1000)(sessions.create(Principal.Anonymous, now))
        .parSequence
        .map { created =>
          val ids = created.map(_.id.value)
          assertEquals(ids.distinct.size, 1000)
        }
    }
  }

  test("sessionIdIsNeverContainedInAnyToStringOrLogEntry") {
    val now = java.time.Instant.EPOCH

    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      sessions.create(Principal.Anonymous, now).map { session =>
        val rendered = session.toString
        val reference = SessionRef.of(session.id)
        assert(!rendered.contains(session.id.value), s"Session.toString leaked the raw session id: $rendered")
        assert(
          !rendered.contains(session.csrfSecret.value),
          s"Session.toString leaked the raw csrfSecret: $rendered"
        )
        assert(!reference.value.contains(session.id.value), "a one-way hash must not contain its input")
      }
    }
  }

  test(
    "re-retiring refreshes expiry without consuming extra tombstone capacity and expired entries are pruned"
  ) {
    val t0 = java.time.Instant.EPOCH
    val t1 = t0.plusSeconds(120)
    val t2 = t0.plusSeconds(300)
    val t3 = t0.plusSeconds(419)
    val t4 = t0.plusSeconds(420)

    InMemorySessionStore.resource[IO](shortConfig.copy(maxSessions = 2)).use { sessions =>
      for {
        s1 <- sessions.create(Principal.Anonymous, t0)
        s2 <- sessions.create(Principal.Anonymous, t0)
        s3 <- sessions.create(Principal.Anonymous, t0)
        _ <- sessions.retire(s1.id, t0)
        _ <- sessions.retire(s2.id, t0)
        // Refresh s1 at t1 (now expires at t1 + 5m = t0 + 7m = t4), keeping s2 alive at t0 + 5m = t2.
        _ <- sessions.retire(s1.id, t1)
        bothAliveAtT1 <- (sessions.isRetired(s1.id, t1), sessions.isRetired(s2.id, t1)).tupled
        // At t2, s2 has expired; retiring s3 must prune s2 rather than evicting still-live s1.
        _ <- sessions.retire(s3.id, t2)
        s1AliveAtT3 <- sessions.isRetired(s1.id, t3)
        s1ExpiredAtT4 <- sessions.isRetired(s1.id, t4)
        s2ExpiredAtT2 <- sessions.isRetired(s2.id, t2)
        s3AliveAtT4 <- sessions.isRetired(s3.id, t4)
        forged <- sessions.isRetired(SessionId.unsafe("forged-unknown-session-id"), t2)
      } yield {
        assertEquals(bothAliveAtT1, (true, true))
        assert(s1AliveAtT3)
        assert(!s1ExpiredAtT4)
        assert(!s2ExpiredAtT2)
        assert(s3AliveAtT4)
        assert(!forged)
      }
    }
  }

  test(
    "sweep handles idle, incremental, and bulk expiration across both pools and prunes retired tombstones"
  ) {
    val t0 = java.time.Instant.EPOCH
    val expiredAt = t0.minusSeconds(3 * 3600)
    val authPrincipal =
      kui.security.Principal(kui.kernel.UserName.unsafe("ada"), Set.empty, kui.security.PrincipalKind.Session)

    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        // 1. Idle sweep on live sessions returns 0 and leaves all live sessions intact.
        liveAnon <- List.fill(10)(()).traverse(_ => sessions.create(Principal.Anonymous, t0))
        liveAuth <- List.fill(10)(()).traverse(_ => sessions.create(authPrincipal, t0))
        idleRemoved <- sessions.sweep(t0)
        // 2. Small-fraction incremental sweep (< 50% expired in each pool).
        _ <- List.fill(2)(()).traverse_(_ => sessions.create(Principal.Anonymous, expiredAt))
        _ <- sessions.create(authPrincipal, expiredAt)
        incrementalRemoved <- sessions.sweep(t0)
        // 3. Large-fraction bulk sweep (>= 50% expired in anonymous pool) plus retired tombstone pruning.
        _ <- List.fill(15)(()).traverse_(_ => sessions.create(Principal.Anonymous, expiredAt))
        retiredTarget <- sessions.create(Principal.Anonymous, t0)
        _ <- sessions.retire(retiredTarget.id, t0)
        bulkRemoved <- sessions.sweep(t0)
        // 4. Tombstone-only sweep after retirement grace expires returns 0 while pruning the tombstone.
        retiredStillValid <- sessions.isRetired(retiredTarget.id, t0.plusSeconds(299))
        tombstoneOnlyRemoved <- sessions.sweep(t0.plusSeconds(300))
        retiredAfterGrace <- sessions.isRetired(retiredTarget.id, t0.plusSeconds(300))
        survivingAnon <- liveAnon.traverse(s => sessions.get(s.id, t0))
        survivingAuth <- liveAuth.traverse(s => sessions.get(s.id, t0))
      } yield {
        assertEquals(idleRemoved, 0)
        assertEquals(incrementalRemoved, 3)
        assertEquals(bulkRemoved, 15)
        assert(retiredStillValid)
        assertEquals(tombstoneOnlyRemoved, 0)
        assert(!retiredAfterGrace)
        assert(survivingAnon.forall(_.isDefined))
        assert(survivingAuth.forall(_.isDefined))
      }
    }
  }

  test("SEC-14: deleteByUser revokes all authenticated sessions for the user without affecting others") {
    val t0 = java.time.Instant.parse("2026-09-04T09:00:00Z")
    val alice = Principal(kui.kernel.UserName.unsafe("Alice"), Set.empty, kui.security.PrincipalKind.Session)
    val bob = Principal(kui.kernel.UserName.unsafe("bob"), Set.empty, kui.security.PrincipalKind.Session)
    InMemorySessionStore.resource[IO](shortConfig).use { sessions =>
      for {
        a1 <- sessions.create(alice, t0)
        a2 <- sessions.create(alice, t0)
        b1 <- sessions.create(bob, t0)
        anon <- sessions.create(Principal.Anonymous, t0)
        _ <- sessions.deleteByUser(kui.kernel.UserName.unsafe("alice"))
        gotA1 <- sessions.get(a1.id, t0)
        gotA2 <- sessions.get(a2.id, t0)
        gotB1 <- sessions.get(b1.id, t0)
        gotAnon <- sessions.get(anon.id, t0)
      } yield {
        assertEquals(gotA1, None)
        assertEquals(gotA2, None)
        assert(gotB1.isDefined)
        assert(gotAnon.isDefined)
      }
    }
  }
}
