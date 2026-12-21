package kui.config.store

import scala.concurrent.duration.{Duration, FiniteDuration}

import cats.effect.syntax.all.*
import cats.effect.{Async, Clock, Ref}
import cats.syntax.all.*
import org.typelevel.log4cats.Logger

import kui.config.store.KafkaConfigStore.{FoldMode, StoreLog, StoreRuntime}

/** Startup replay phases (`prepare`, `replay`, `seekAfterReplay`) bounded by a single monotonic timeout
  * budget so a degraded broker cannot multiply startup wait time across phases.
  */
private[store] object StoreReplay {

  /** Runs `prepare`, `replay`, and `seekAfterReplay` under one monotonic `timeout` budget. */
  def bootstrap[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      topic: String,
      timeout: FiniteDuration
  ): F[Long] =
    for {
      started <- Clock[F].monotonic
      prepareBudget <- remainingBudget(topic, -1L, timeout, started, runtime)
      endOffset <- prepare(log, topic, prepareBudget, runtime.logger, Some(started))
      replayBudget <- remainingBudget(topic, endOffset, timeout, started, runtime)
      _ <- replay(log, runtime, topic, endOffset, replayBudget, Some(started))
      seekBudget <- remainingBudget(topic, endOffset, timeout, started, runtime)
      _ <- seekAfterReplay(log, runtime.state, topic, endOffset, seekBudget, runtime.logger, Some(started))
    } yield endOffset

  def prepare[F[_]: Async](
      log: StoreLog[F],
      topic: String,
      timeout: FiniteDuration,
      logger: Logger[F],
      startedAt: Option[FiniteDuration] = None
  ): F[Long] =
    // Taken once, before a single record is consumed. Replay that chased a moving end offset would
    // never terminate on a busy topic, which is the other way a startup hangs. Bounded by the same
    // replay timeout so an unreachable broker cannot hang startup either.
    withTimeout(topic, endOffset = -1L, timeout, Async[F].pure(-1L), logger, startedAt)(log.endOffset)
      .flatMap { case (offset, _) =>
        StoreLogging
          .safe(
            logger.info(s"store replay started: topic=$topic endOffset=$offset timeoutMs=${timeout.toMillis}")
          )
          .as(offset)
      }

  /** Fold the log into the state until the end offset is reached, or fail by name.
    *
    * An empty log — including a compacted topic whose tombstones were purged so
    * `beginningOffset >= endOffset` with `endOffset > 0L` — completes immediately. Waiting for a record that
    * will never come is precisely the hang this whole design is arranged to avoid.
    */
  def replay[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      startedAt: Option[FiniteDuration] = None
  ): F[Unit] =
    if endOffset <= 0L then
      StoreLogging.safe(
        runtime.logger.info(
          s"store replay complete: topic=$topic records=0 beginningOffset=0 endOffset=0 (empty log)"
        )
      )
    else {
      val runReplay: F[Option[Long]] =
        log.beginningOffset.flatMap { begin =>
          if begin >= endOffset then Async[F].pure(Some(begin))
          else
            log.records
              .through(KafkaConfigStore.applyEach(runtime, FoldMode.Replay, None, Async[F].unit))
              .takeThrough(offset => offset < endOffset - 1L)
              .compile
              .drain
              .as(None)
        }

      for {
        timed <- withTimeout(
          topic,
          endOffset,
          timeout,
          runtime.state.get.map(_.lastAppliedOffset),
          runtime.logger,
          startedAt
        )(runReplay)
        current <- runtime.state.get
        _ <- timed match {
          case (Some(begin), elapsed) =>
            StoreLogging.safe(
              runtime.logger.info(
                s"store replay complete: topic=$topic records=0 beginningOffset=$begin " +
                  s"endOffset=$endOffset (empty compacted log) elapsedMs=${elapsed.toMillis}"
              )
            )
          case (None, elapsed) =>
            StoreLogging.safe(
              runtime.logger.info(
                s"store replay complete: topic=$topic reached=${current.lastAppliedOffset} " +
                  s"endOffset=$endOffset unreadable=${current.unreadable.size} elapsedMs=${elapsed.toMillis}"
              )
            )
        }
      } yield ()
    }

  /** Positions the consumer explicitly at `math.max(lastAppliedOffset + 1L, endOffset)` before the tail
    * follower starts, guaranteeing zero skipped records across the replay-to-follow handoff while advancing
    * past an empty compacted prefix (`beginningOffset >= endOffset > 0L`).
    */
  def seekAfterReplay[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      logger: Logger[F],
      startedAt: Option[FiniteDuration] = None
  ): F[Unit] =
    for {
      current <- state.get
      nextOffset = math.max(current.lastAppliedOffset + 1L, endOffset)
      _ <- withTimeout(
        topic,
        endOffset,
        timeout,
        Async[F].pure(current.lastAppliedOffset),
        logger,
        startedAt
      )(log.resumeFrom(nextOffset))
    } yield ()

  private def remainingBudget[F[_]: Async](
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      started: FiniteDuration,
      runtime: StoreRuntime[F]
  ): F[FiniteDuration] =
    Clock[F].monotonic.flatMap { now =>
      val elapsed = now - started
      val remaining = timeout - elapsed
      if remaining <= Duration.Zero then
        for {
          reached <- runtime.state.get.map(_.lastAppliedOffset)
          error = StoreError.ReplayTimeout(topic, reached, endOffset, elapsed.toMillis)
          _ <- StoreLogging.safe(runtime.logger.error(s"${error.code.wire}: ${error.message}"))
          failed <- Async[F].raiseError[FiniteDuration](new StoreFailure(error))
        } yield failed
      else Async[F].pure(remaining)
    }

  private def withTimeout[F[_]: Async, A](
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      reachedOffset: F[Long],
      logger: Logger[F],
      startedAt: Option[FiniteDuration]
  )(effect: F[A]): F[(A, FiniteDuration)] =
    for {
      phaseStarted <- Clock[F].monotonic
      outcome <- effect.timeout(timeout).attempt
      now <- Clock[F].monotonic
      elapsed = now - phaseStarted
      totalElapsed = startedAt.fold(elapsed)(now - _)
      value <- outcome match {
        case Right(result) => Async[F].pure(result)
        case Left(_: java.util.concurrent.TimeoutException) =>
          for {
            reached <- reachedOffset
            error = StoreError.ReplayTimeout(topic, reached, endOffset, totalElapsed.toMillis)
            _ <- StoreLogging.safe(logger.error(s"${error.code.wire}: ${error.message}"))
            failed <- Async[F].raiseError[A](new StoreFailure(error))
          } yield failed
        case Left(other) => Async[F].raiseError[A](other)
      }
    } yield (value, elapsed)
}
