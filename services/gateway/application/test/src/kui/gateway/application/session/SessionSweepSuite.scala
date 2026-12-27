package kui.gateway.application.session

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Clock, Ref}
import cats.effect.testkit.TestControl
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.UserName
import kui.security.Principal
import kui.testkit.fakes.FakeStructuredLogger

/** Deterministic virtual-time proof that [[SessionSweep]] reclaims expired sessions and retired ids on
  * schedule, recovers from unexpected store errors, and cancels cleanly on release.
  */
final class SessionSweepSuite extends CatsEffectSuite {

  test("scheduled sweep reclaims expired sessions and retired ids while keeping active sessions") {
    val config = SessionConfig(
      idleTimeout = 2.minutes,
      absoluteTimeout = 10.minutes,
      maxSessions = 100,
      sweepInterval = 1.minute
    )

    val cleanProgram =
      for {
        logger <- FakeStructuredLogger[IO]
        outcome <- InMemorySessionStore.resource[IO](config).use { store =>
          SessionSweep.resource[IO](store, config.sweepInterval, logger).use { _ =>
            for {
              t0 <- Clock[IO].realTimeInstant
              expiring <- store.create(Principal.Anonymous, t0)
              retired <- store.create(Principal.Anonymous, t0)
              _ <- store.retire(retired.id, t0)
              // Advance past idleTimeout (2m) + sweepInterval (1m): sweeps run at 1m, 2m, 3m.
              _ <- IO.sleep(3.minutes + 10.seconds)
              t1 <- Clock[IO].realTimeInstant
              active <- store.create(Principal.Anonymous, t1)
              // If SessionSweep already evicted `expiring`, a manual sweep now finds 0 expired sessions.
              remainingExpiredAfterScheduledSweep <- store.sweep(t1)
              // Advance past the 5-minute retirement grace while keeping `active` touched within its idle window.
              _ <- IO.sleep(1.minute)
              t2 <- Clock[IO].realTimeInstant
              _ <- store.get(active.id, t2)
              _ <- IO.sleep(1.minute + 10.seconds)
              t3 <- Clock[IO].realTimeInstant
              activeStillAlive <- store.get(active.id, t3)
              retiredExpired <- store.isRetired(retired.id, t3)
            } yield (
              remainingExpiredAfterScheduledSweep,
              activeStillAlive.isDefined,
              retiredExpired,
              expiring.id
            )
          }
        }
      } yield outcome

    TestControl.executeEmbed(cleanProgram).map {
      case (remainingExpired, activeStillAlive, retiredExpired, _) =>
        assertEquals(
          remainingExpired,
          0,
          "scheduled sweep should already have evicted the expired session from memory"
        )
        assert(activeStillAlive, "an active session must survive scheduled sweeps")
        assert(!retiredExpired, "a retired session past its grace period must no longer be retired")
    }
  }

  test("sweep recovers from unexpected errors, logs a warning, and stops cleanly on release") {
    val program =
      for {
        logger <- FakeStructuredLogger[IO]
        sweeps <- Ref.of[IO, Int](0)
        flakyStore = new SessionStore[IO] {
          def create(principal: Principal, now: Instant): IO[Session] =
            IO.raiseError(new UnsupportedOperationException)
          def get(id: SessionId, now: Instant): IO[Option[Session]] = IO.pure(None)
          def rotate(id: SessionId, now: Instant): IO[Option[Session]] = IO.pure(None)
          def delete(id: SessionId): IO[Unit] = IO.unit
          def deleteByUser(user: UserName): IO[Unit] = IO.unit
          def retire(id: SessionId, now: Instant): IO[Unit] = IO.unit
          def isRetired(id: SessionId, now: Instant): IO[Boolean] = IO.pure(false)
          def sweep(now: Instant): IO[Int] =
            sweeps.modify(n => (n + 1, n + 1)).flatMap {
              case 1 => IO.raiseError(new RuntimeException("transient sweep failure"))
              case _ => IO.pure(0)
            }
        }
        duringUse <- SessionSweep.resource[IO](flakyStore, 1.minute, logger).use { _ =>
          IO.sleep(3.minutes + 10.seconds) *> sweeps.get
        }
        _ <- IO.sleep(3.minutes)
        afterRelease <- sweeps.get
        warnings <- logger.entries
      } yield (duringUse, afterRelease, warnings)

    TestControl.executeEmbed(program).map { case (duringUse, afterRelease, warnings) =>
      assertEquals(duringUse, 3, "the sweep loop must recover from tick 1's failure and keep running")
      assertEquals(afterRelease, duringUse, "releasing SessionSweep must cancel the background fiber")
      assert(
        warnings.exists(e => e.level == "warn" && e.message.contains("transient sweep failure")),
        s"expected a warning log for the transient failure, got: $warnings"
      )
    }
  }

  test("sweep fiber survives both F-failing and synchronously throwing StructuredLogger on sweep failure") {
    def failingWarnLogger(onWarn: => IO[Unit]): StructuredLogger[IO] =
      new StructuredLogger[IO] {
        def trace(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = onWarn
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = IO.unit
      }

    def runWith(logger: StructuredLogger[IO]): IO[Int] =
      for {
        sweeps <- Ref.of[IO, Int](0)
        flakyStore = new SessionStore[IO] {
          def create(principal: Principal, now: Instant): IO[Session] =
            IO.raiseError(new UnsupportedOperationException)
          def get(id: SessionId, now: Instant): IO[Option[Session]] = IO.pure(None)
          def rotate(id: SessionId, now: Instant): IO[Option[Session]] = IO.pure(None)
          def delete(id: SessionId): IO[Unit] = IO.unit
          def deleteByUser(user: UserName): IO[Unit] = IO.unit
          def retire(id: SessionId, now: Instant): IO[Unit] = IO.unit
          def isRetired(id: SessionId, now: Instant): IO[Boolean] = IO.pure(false)
          def sweep(now: Instant): IO[Int] =
            sweeps.modify(n => (n + 1, n + 1)).flatMap {
              case 1 => IO.raiseError(new RuntimeException("transient sweep failure"))
              case _ => IO.pure(0)
            }
        }
        count <- SessionSweep.resource[IO](flakyStore, 1.minute, logger).use { _ =>
          IO.sleep(3.minutes + 10.seconds) *> sweeps.get
        }
      } yield count

    val program = for {
      afterFailedF <- runWith(failingWarnLogger(IO.raiseError(new RuntimeException("logger IO failed"))))
      afterSyncThrow <- runWith(failingWarnLogger(throw new IllegalStateException("logger sync throw")))
    } yield (afterFailedF, afterSyncThrow)

    TestControl.executeEmbed(program).map { case (afterFailedF, afterSyncThrow) =>
      assertEquals(afterFailedF, 3, "F-failing logger must not kill the SessionSweep background fiber")
      assertEquals(
        afterSyncThrow,
        3,
        "synchronously throwing logger must not kill the SessionSweep background fiber"
      )
    }
  }
}
