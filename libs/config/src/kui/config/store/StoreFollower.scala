package kui.config.store

import scala.concurrent.duration.FiniteDuration

import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.effect.{Async, Clock, Ref, Resource}
import cats.syntax.all.*

import kui.config.store.KafkaConfigStore.{FoldMode, FollowSettings, StoreLog, StoreRuntime}

/** Supervised tail follower and bounded-backoff recovery loop for [[KafkaConfigStore]].
  *
  * Never gives up on transient broker failures: marks the store `Degraded` so reads continue from the last
  * replayed state while writes fail fast, then resumes from `lastAppliedOffset + 1L` and restores `Healthy`
  * once at least one record applies or the stream stays alive past `retryPolicy.initialDelay`.
  */
private[store] object StoreFollower {

  private enum RecoveryGate {
    case Pending, Recovered, Closed
  }

  private object RecoveryGate {
    given CanEqual[RecoveryGate, RecoveryGate] = CanEqual.derived
  }

  def followOnce[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      waiter: Option[WriteWaiter[F]],
      onRecord: F[Unit]
  ): F[Unit] =
    log.records
      .through(KafkaConfigStore.applyEach(runtime, FoldMode.Live, waiter, onRecord))
      .compile
      .drain

  def followLoop[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      settings: FollowSettings[F],
      nextJitter: () => Double = () => scala.util.Random.nextDouble()
  ): F[Unit] =
    new Runner[F](log, runtime, settings, nextJitter).run

  def supervise[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      settings: FollowSettings[F],
      nextJitter: () => Double = () => scala.util.Random.nextDouble()
  ): Resource[F, Unit] =
    for {
      // Registered before `supervisor` so LIFO release cancels/joins `followLoop` first and then
      // guarantees `health` and `waiter` transition to closing even if the supervised fiber was
      // canceled before executing its first step.
      _ <- Resource.onFinalize(markClosing(settings.health, settings.waiter, settings.bootstrapServers))
      supervisor <- Supervisor[F]
      _ <- Resource.eval(supervisor.supervise(followLoop(log, runtime, settings, nextJitter)))
    } yield ()

  private def markClosing[F[_]: Async](
      health: StoreHealthRef[F],
      waiter: WriteWaiter[F],
      bootstrapServers: String
  ): F[Unit] =
    Async[F].uncancelable { _ =>
      health.markDegraded("the store is closing") *>
        waiter.fail(StoreError.Unreachable(bootstrapServers, "the store is closing"))
    }

  final private class Runner[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      settings: FollowSettings[F],
      nextJitter: () => Double
  ) {
    private val stabilityWindow: FiniteDuration = settings.retryPolicy.initialDelay

    def run: F[Unit] =
      followHealthy(0).guarantee(
        markClosing(settings.health, settings.waiter, settings.bootstrapServers)
      )

    // The log ended, which for a live topic means the client was closed under us.
    private def logCompleted: F[Unit] =
      StoreLogging.safe(runtime.logger.info("store tail follower completed; the store is closing"))

    private def handleFailure(error: Throwable, attemptNumber: Int): F[Unit] = {
      val reason = StoreHealthRef.classify(error)
      val pause = settings.retryPolicy.delay(attemptNumber, nextJitter())
      Async[F].uncancelable { _ =>
        settings.health.markDegraded(reason) *>
          settings.waiter.fail(StoreError.Unreachable(settings.bootstrapServers, reason))
      } *>
        StoreLogging.safe(
          runtime.logger.warn(
            s"store tail follower failed: reason=$reason attempt=${attemptNumber + 1} delayMs=${pause.toMillis}; " +
              "reads continue from the last replayed state and writes are rejected until it recovers"
          )
        ) *>
        Async[F].sleep(pause) *>
        followDegraded(attemptNumber + 1)
    }

    private def followHealthy(attemptNumber: Int): F[Unit] =
      for {
        started <- Clock[F].monotonic
        beforeOffset <- runtime.state.get.map(_.lastAppliedOffset)
        outcome <- followOnce(log, runtime, Some(settings.waiter), Async[F].unit).attempt
        _ <- outcome match {
          case Right(_) => logCompleted
          case Left(error) =>
            for {
              elapsed <- Clock[F].monotonic.map(_ - started)
              afterOffset <- runtime.state.get.map(_.lastAppliedOffset)
              nextAttempt =
                if afterOffset > beforeOffset || elapsed >= stabilityWindow then 0 else attemptNumber
              _ <- handleFailure(error, nextAttempt)
            } yield ()
        }
      } yield ()

    private def followDegraded(attemptNumber: Int): F[Unit] =
      runtime.state.get
        .map(_.lastAppliedOffset + 1L)
        .flatTap(nextOffset => log.resumeFrom(nextOffset).timeout(settings.resumeTimeout))
        .attempt
        .flatMap {
          case Left(error) => handleFailure(error, attemptNumber)
          case Right(nextOffset) => runRecoveredAttempt(nextOffset, attemptNumber)
        }

    private def markRecovered(gate: Ref[F, RecoveryGate], nextOffset: Long): F[Unit] =
      Async[F].uncancelable { _ =>
        gate
          .modify {
            case RecoveryGate.Pending => (RecoveryGate.Recovered, true)
            case other => (other, false)
          }
          .flatMap {
            case false => Async[F].unit
            case true =>
              settings.waiter.recover *>
                runtime.state.get
                  .flatMap(current => settings.health.markHealthy(current.lastAppliedOffset)) *>
                StoreLogging.safe(
                  runtime.logger.info(s"store tail follower recovered; resuming from offset $nextOffset")
                )
          }
      }

    private def runRecoveredAttempt(nextOffset: Long, attemptNumber: Int): F[Unit] =
      Ref.of[F, RecoveryGate](RecoveryGate.Pending).flatMap { gate =>
        val recover = markRecovered(gate, nextOffset)
        val closeGate = gate.update {
          case RecoveryGate.Pending => RecoveryGate.Closed
          case other => other
        }

        Async[F]
          .background(Async[F].sleep(stabilityWindow) *> recover)
          .use(_ => followOnce(log, runtime, Some(settings.waiter), recover).attempt.guarantee(closeGate))
          .flatMap {
            case Right(_) => logCompleted
            case Left(error) =>
              gate.get.flatMap { status =>
                val nextAttempt = if status == RecoveryGate.Recovered then 0 else attemptNumber
                handleFailure(error, nextAttempt)
              }
          }
      }
  }
}
