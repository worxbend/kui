package kui.config.store

import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.util.control.NonFatal

import cats.Parallel
import cats.data.NonEmptySet
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.effect.{Async, Clock, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import fs2.io.file.Files
import fs2.kafka.{KafkaConsumer, KafkaProducer}
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import org.apache.kafka.common.TopicPartition
import org.typelevel.log4cats.{Logger, LoggerFactory}

import kui.config.{StoreConfig, StoreKafkaConfig}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}

/** The Kafka-backed `ConfigStore`: replay the whole log, then follow its tail forever.
  *
  * Acquiring this `Resource` **is** the bootstrap step of ADR-042 §1. A caller holding the value knows which
  * clusters exist, because nothing is handed out until replay has reached the end of the log. That ordering
  * is what lets a service gate its readiness on this resource and never report itself Ready with an empty
  * registry — "you have no clusters" and "your clusters were deleted" look identical to a user.
  *
  * The other thing this file is shaped by is the worst startup failure a service can have, which is a hang.
  * Replay takes the end offset once, before it consumes anything, so it is never chasing a moving target; and
  * the whole of it runs under a timeout that fails with `KUI-STORE-REPLAY-TIMEOUT` naming how far it got,
  * where it was going, and how long it took.
  */
object KafkaConfigStore {

  /** One record as it comes off the log: the key, the value (absent for a physical tombstone) and the offset
    * it sat at.
    */
  final case class LogRecord(key: String, value: Option[String], offset: Long)

  /** The log, as the replay and the follower see it.
    *
    * It exists so that the two things this file has to get right — that replay terminates, and that
    * cancelling it releases everything — can be tested without a broker. Driving them through a real consumer
    * would mean the only tests of the milestone's highest-risk loop needed a container, ran for seconds, and
    * could not express "the log never produces the record replay is waiting for".
    */
  private[store] trait StoreLog[F[_]] {

    /** Where the log begins (earliest retained offset). Compaction or record deletion can advance this past
      * `0L`; when `beginningOffset >= endOffset` the log holds no readable records.
      */
    def beginningOffset: F[Long]

    /** Where the log ends, read once before anything is consumed. */
    def endOffset: F[Long]

    /** Verifies broker reachability and positions the consumer at `nextOffset` (or the beginning when
      * `nextOffset <= 0L`), returning the current end offset.
      */
    def resumeFrom(nextOffset: Long): F[Long]

    /** Every record from the current position onward. Does not complete while the log is open. */
    def records: Stream[F, LogRecord]
  }

  /** The subset of Kafka producer operations the write path uses.
    *
    * Mirrors `StoreLog[F]` so producer enqueue/ack timeouts, total `writeTimeout` budgeting across produce
    * and readback, and cancellation can be tested deterministically with `TestControl` without Docker.
    */
  private[store] trait StoreWriter[F[_]] {

    /** Enqueues a record for production and returns an inner effect that completes with the broker-assigned
      * offset once acknowledged.
      */
    def produceOne(topic: String, key: String, value: Option[String]): F[F[Long]]
  }

  private[store] type ChangeHub[F[_]] = StoreChangeHub[F]
  private[store] val ChangeHub: StoreChangeHub.type = StoreChangeHub

  /** How many changes a subscriber may fall behind before it starts losing the oldest ones.
    *
    * A slow subscriber must never back-pressure the fold, because the fold is what every read depends on. 256
    * is more than any burst of metadata edits a person can produce and small enough to be free. A subscriber
    * that overflows it has lost changes and has to re-read from the store, so every consumer of `changes` is
    * written to be re-readable.
    */
  val ChangeBufferSize: Int = 256

  final private case class StoreRuntime[F[_]](
      state: Ref[F, StoreState],
      changes: StoreChangeHub[F],
      crypto: FieldCrypto[F],
      logger: Logger[F]
  )

  final private case class WriteSettings[F[_]](
      waiter: WriteWaiter[F],
      health: StoreHealthRef[F],
      writer: StoreWriter[F],
      topic: String,
      writeTimeout: FiniteDuration
  )

  final private case class FollowSettings[F[_]](
      waiter: WriteWaiter[F],
      health: StoreHealthRef[F],
      bootstrapServers: String,
      retryPolicy: StoreRetryPolicy,
      resumeTimeout: FiniteDuration
  )

  private enum FoldMode {
    case Replay
    case Live
  }

  private enum RecoveryGate {
    case Pending, Recovered, Closed
  }

  private object RecoveryGate {
    given CanEqual[RecoveryGate, RecoveryGate] = CanEqual.derived
  }

  private enum DecodedRecord {
    case Envelope(record: StoreRecord)
    case PhysicalTombstone(key: StoreKey)
  }

  private def kafkaWriter[F[_]: Async](
      producer: KafkaProducer[F, String, Option[String]]
  ): StoreWriter[F] =
    new StoreWriter[F] {
      def produceOne(topic: String, key: String, value: Option[String]): F[F[Long]] =
        producer.produceOne_(topic, key, value).map(_.map(_.offset))
    }

  def resource[F[_]: {Async, Parallel, Files, LoggerFactory}](
      config: StoreConfig,
      kafka: StoreKafkaConfig,
      crypto: FieldCrypto[F],
      clientId: String
  ): Resource[F, ConfigStore[F]] = {
    val logger = LoggerFactory[F].getLogger
    val topic = config.configTopic
    val partition = new TopicPartition(topic, 0)

    for {
      state <- Resource.eval(Ref.of[F, StoreState](StoreState.empty))
      // Acquire `changes` before `supervisor` so LIFO release cancels the follower first and then
      // closes the hub, delivering clean EOF to every active subscriber.
      changes <- Resource.make(StoreChangeHub.create[F](ChangeBufferSize))(_.close)
      waiter <- Resource.eval(WriteWaiter.create[F])
      health <- Resource.eval(
        StoreHealthRef.of[F](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      )
      producer <- StoreClients.producer[F](kafka, clientId, config.writeTimeout)
      consumer <- StoreClients.consumer[F](kafka, clientId, config.replayTimeout)
      log = kafkaLog(consumer, topic, partition)
      runtime = StoreRuntime(state, changes, crypto, logger)
      endOffset <- Resource.eval(bootstrapReplayWith(log, runtime, topic, config.replayTimeout))
      applied <- Resource.eval(state.get.map(current => math.max(current.lastAppliedOffset, endOffset - 1L)))
      _ <- Resource.eval(waiter.advance(applied))
      // The follower is started under a supervisor owned by this resource, so releasing the resource
      // cancels the fiber *before* the consumer resource above it is finalized. A consumer closed
      // underneath a running poll is how an orderly shutdown turns into a stack trace.
      _ <- Resource.eval(health.markHealthy(applied))
      followSettings = FollowSettings(
        waiter = waiter,
        health = health,
        bootstrapServers = kafka.bootstrapServers.value,
        retryPolicy = StoreRetryPolicy.Default,
        resumeTimeout = config.replayTimeout
      )
      _ <- superviseFollower(log, runtime, followSettings)
      writeSettings = WriteSettings(waiter, health, kafkaWriter(producer), topic, config.writeTimeout)
    } yield new WritableConfigStore(runtime, writeSettings)
  }

  private def markClosing[F[_]: Async](
      health: StoreHealthRef[F],
      waiter: WriteWaiter[F],
      bootstrapServers: String
  ): F[Unit] =
    Async[F].uncancelable { _ =>
      health.markDegraded("the store is closing") *>
        waiter.fail(StoreError.Unreachable(bootstrapServers, "the store is closing"))
    }

  private def superviseFollower[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      settings: FollowSettings[F]
  ): Resource[F, Unit] =
    for {
      // Registered before `supervisor` so LIFO release cancels/joins `followLoop` first and then
      // guarantees `health` and `waiter` transition to closing even if the supervised fiber was
      // canceled before executing its first step.
      _ <- Resource.onFinalize(markClosing(settings.health, settings.waiter, settings.bootstrapServers))
      supervisor <- Supervisor[F]
      _ <- Resource.eval(supervisor.supervise(followLoop(log, runtime, settings)))
    } yield ()

  /** Assign the single partition, rewind, and find out where the log ends.
    *
    * **Assign, never subscribe**, and this is not a style choice. A consumer group would make replay wait for
    * a rebalance, would let a second replica take the partition away from the first, and would mean each
    * replica saw only part of the log — the exact opposite of "every replica replays the whole thing".
    */
  private[store] def kafkaLog[F[_]: Async](
      consumer: KafkaConsumer[F, String, Option[String]],
      topic: String,
      partition: TopicPartition
  ): StoreLog[F] =
    new StoreLog[F] {
      def beginningOffset: F[Long] =
        consumer.beginningOffsets(Set(partition)).map(_.getOrElse(partition, 0L))

      def endOffset: F[Long] =
        for {
          _ <- consumer.assign(topic, NonEmptySet.one(partition.partition))
          _ <- consumer.seekToBeginning
          offsets <- consumer.endOffsets(Set(partition))
        } yield offsets.getOrElse(partition, 0L)

      def resumeFrom(nextOffset: Long): F[Long] =
        for {
          offsets <- consumer.endOffsets(Set(partition))
          _ <-
            if nextOffset <= 0L then consumer.seekToBeginning
            else consumer.seek(partition, nextOffset)
        } yield offsets.getOrElse(partition, 0L)

      def records: Stream[F, LogRecord] =
        consumer.records.map(committable =>
          LogRecord(committable.record.key, committable.record.value, committable.record.offset)
        )
    }

  private def logSafe[F[_]: Async](effect: => F[Unit]): F[Unit] =
    Async[F].defer(effect).recover { case NonFatal(_) => () }

  /** Runs the three startup replay phases (`prepare`, `replayLog`, `seekAfterReplay`) under a single
    * monotonic `timeout` budget so a degraded broker cannot multiply startup wait time across phases.
    */
  private[store] def bootstrapReplay[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      topic: String,
      timeout: FiniteDuration,
      logger: Logger[F]
  ): F[Long] =
    bootstrapReplayWith(log, StoreRuntime(state, changes, crypto, logger), topic, timeout)

  private def bootstrapReplayWith[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      topic: String,
      timeout: FiniteDuration
  ): F[Long] =
    for {
      started <- Clock[F].monotonic
      prepareBudget <- remainingReplayBudget(topic, -1L, timeout, started, runtime)
      endOffset <- prepareWith(log, topic, prepareBudget, runtime.logger, Some(started))
      replayBudget <- remainingReplayBudget(topic, endOffset, timeout, started, runtime)
      _ <- replayLog(log, runtime, topic, endOffset, replayBudget, Some(started))
      seekBudget <- remainingReplayBudget(topic, endOffset, timeout, started, runtime)
      _ <- seekAfterReplayWith(
        log,
        runtime.state,
        topic,
        endOffset,
        seekBudget,
        runtime.logger,
        Some(started)
      )
    } yield endOffset

  private def remainingReplayBudget[F[_]: Async](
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
          _ <- logSafe(runtime.logger.error(s"${error.code.wire}: ${error.message}"))
          failed <- Async[F].raiseError[FiniteDuration](new StoreFailure(error))
        } yield failed
      else Async[F].pure(remaining)
    }

  private def withReplayTimeout[F[_]: Async, A](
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
            _ <- logSafe(logger.error(s"${error.code.wire}: ${error.message}"))
            failed <- Async[F].raiseError[A](new StoreFailure(error))
          } yield failed
        case Left(other) => Async[F].raiseError[A](other)
      }
    } yield (value, elapsed)

  private[store] def prepare[F[_]: Async](
      log: StoreLog[F],
      topic: String,
      timeout: FiniteDuration,
      logger: Logger[F]
  ): F[Long] =
    prepareWith(log, topic, timeout, logger, startedAt = None)

  private def prepareWith[F[_]: Async](
      log: StoreLog[F],
      topic: String,
      timeout: FiniteDuration,
      logger: Logger[F],
      startedAt: Option[FiniteDuration]
  ): F[Long] =
    // Taken once, before a single record is consumed. Replay that chased a moving end offset would
    // never terminate on a busy topic, which is the other way a startup hangs. Bounded by the same
    // replay timeout so an unreachable broker cannot hang startup either.
    withReplayTimeout(topic, endOffset = -1L, timeout, Async[F].pure(-1L), logger, startedAt)(log.endOffset)
      .flatMap { case (offset, _) =>
        logSafe(
          logger.info(s"store replay started: topic=$topic endOffset=$offset timeoutMs=${timeout.toMillis}")
        ).as(offset)
      }

  /** Positions the consumer explicitly at `math.max(lastAppliedOffset + 1L, endOffset)` before
    * `followForever` starts.
    *
    * `replay` stops with `takeThrough`, which discards any records fetched beyond `endOffset - 1L` in the
    * final poll chunk while the underlying Kafka consumer has already advanced past them. Seeking back to
    * `lastAppliedOffset + 1L` guarantees zero skipped records across the replay-to-follow handoff, while
    * clamping up to `endOffset` advances past an empty compacted prefix (`beginningOffset >= endOffset >
    * 0L`).
    */
  private[store] def seekAfterReplay[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      logger: Logger[F]
  ): F[Unit] =
    seekAfterReplayWith(log, state, topic, endOffset, timeout, logger, startedAt = None)

  private def seekAfterReplayWith[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      logger: Logger[F],
      startedAt: Option[FiniteDuration]
  ): F[Unit] =
    for {
      current <- state.get
      nextOffset = math.max(current.lastAppliedOffset + 1L, endOffset)
      _ <- withReplayTimeout(
        topic,
        endOffset,
        timeout,
        Async[F].pure(current.lastAppliedOffset),
        logger,
        startedAt
      )(log.resumeFrom(nextOffset))
    } yield ()

  /** Fold the log into the state until the end offset is reached, or fail by name.
    *
    * An empty log — including a compacted topic whose tombstones were purged so
    * `beginningOffset >= endOffset` with `endOffset > 0L` — completes immediately. Waiting for a record that
    * will never come is precisely the hang this whole design is arranged to avoid.
    */
  private[store] def replay[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      logger: Logger[F]
  ): F[Unit] =
    replayLog(log, StoreRuntime(state, changes, crypto, logger), topic, endOffset, timeout, startedAt = None)

  private def replayLog[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      topic: String,
      endOffset: Long,
      timeout: FiniteDuration,
      startedAt: Option[FiniteDuration]
  ): F[Unit] =
    if endOffset <= 0L then
      logSafe(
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
              .through(applyEach(runtime, FoldMode.Replay, None, Async[F].unit))
              .takeThrough(offset => offset < endOffset - 1L)
              .compile
              .drain
              .as(None)
        }

      for {
        timed <- withReplayTimeout(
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
            logSafe(
              runtime.logger.info(
                s"store replay complete: topic=$topic records=0 beginningOffset=$begin " +
                  s"endOffset=$endOffset (empty compacted log) elapsedMs=${elapsed.toMillis}"
              )
            )
          case (None, elapsed) =>
            logSafe(
              runtime.logger.info(
                s"store replay complete: topic=$topic reached=${current.lastAppliedOffset} " +
                  s"endOffset=$endOffset unreadable=${current.unreadable.size} elapsedMs=${elapsed.toMillis}"
              )
            )
        }
      } yield ()
    }

  /** The tail follower: the same fold, forever, from where replay stopped.
    *
    * It is the only writer of the state `Ref`. A write (STORE-007) produces to the topic and then waits for
    * its own record to come back around through this loop, which is what makes read-your-writes a real read
    * of the log rather than a hopeful local mutation.
    */
  private[store] def follow[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: Option[WriteWaiter[F]],
      logger: Logger[F]
  ): F[Unit] =
    followWith(log, StoreRuntime(state, changes, crypto, logger), waiter, Async[F].unit)

  private def followWith[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      waiter: Option[WriteWaiter[F]],
      onRecord: F[Unit]
  ): F[Unit] =
    log.records
      .through(applyEach(runtime, FoldMode.Live, waiter, onRecord))
      .compile
      .drain

  /** The follower, restarted for ever with bounded backoff.
    *
    * It never gives up. An operator restarting a broker for twenty minutes must not have to restart KUI as
    * well, and a store that gave up would leave reads working and writes failing with no way back except a
    * deployment. Between attempts the store is `Degraded`: reads keep serving the last state, writes are
    * rejected rather than queued — a queued write applied minutes later lands on top of somebody else's edit
    * — and every parked writer is freed at once instead of each waiting out its own timeout.
    *
    * Every step is cancellable, including the sleep: a shutdown must not have to wait out a thirty-second
    * backoff. On recovery, `resumeFrom` (bounded by `resumeTimeout`) verifies broker liveness and seeks to
    * `lastAppliedOffset + 1L`, and `Healthy` status / `WriteWaiter` recovery / backoff reset only occur once
    * `follow` either applies at least one record or stays alive past `retryPolicy.initialDelay` — preventing
    * immediate fetch failures after a successful `endOffsets` from resetting backoff to 1s forever or
    * flapping `Degraded.since`.
    */
  private[store] def followForever[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: WriteWaiter[F],
      health: StoreHealthRef[F],
      bootstrapServers: String,
      logger: Logger[F],
      retryPolicy: StoreRetryPolicy = StoreRetryPolicy.Default,
      resumeTimeout: FiniteDuration = StoreConfig.DefaultReplayTimeout
  ): F[Unit] =
    followLoop(
      log,
      StoreRuntime(state, changes, crypto, logger),
      FollowSettings(waiter, health, bootstrapServers, retryPolicy, resumeTimeout)
    )

  private[store] def followResource[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: WriteWaiter[F],
      health: StoreHealthRef[F],
      bootstrapServers: String,
      logger: Logger[F],
      retryPolicy: StoreRetryPolicy = StoreRetryPolicy.Default,
      resumeTimeout: FiniteDuration = StoreConfig.DefaultReplayTimeout
  ): Resource[F, Unit] =
    superviseFollower(
      log,
      StoreRuntime(state, changes, crypto, logger),
      FollowSettings(waiter, health, bootstrapServers, retryPolicy, resumeTimeout)
    )

  private def followLoop[F[_]: Async](
      log: StoreLog[F],
      runtime: StoreRuntime[F],
      settings: FollowSettings[F]
  ): F[Unit] = {
    val stabilityWindow = settings.retryPolicy.initialDelay

    // The log ended, which for a live topic means the client was closed under us.
    def logCompleted: F[Unit] =
      logSafe(runtime.logger.info("store tail follower completed; the store is closing"))

    def handleFailure(error: Throwable, attemptNumber: Int): F[Unit] = {
      val reason = StoreHealthRef.classify(error)
      val pause = settings.retryPolicy.delay(attemptNumber, scala.util.Random.nextDouble())
      Async[F].uncancelable { _ =>
        settings.health.markDegraded(reason) *>
          settings.waiter.fail(StoreError.Unreachable(settings.bootstrapServers, reason))
      } *>
        logSafe(
          runtime.logger.warn(
            s"store tail follower failed: reason=$reason attempt=${attemptNumber + 1} delayMs=${pause.toMillis}; " +
              "reads continue from the last replayed state and writes are rejected until it recovers"
          )
        ) *>
        Async[F].sleep(pause) *>
        followDegraded(attemptNumber + 1)
    }

    def followHealthy(attemptNumber: Int): F[Unit] =
      for {
        started <- Clock[F].monotonic
        beforeOffset <- runtime.state.get.map(_.lastAppliedOffset)
        outcome <- followWith(log, runtime, Some(settings.waiter), Async[F].unit).attempt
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

    def followDegraded(attemptNumber: Int): F[Unit] =
      runtime.state.get
        .map(_.lastAppliedOffset + 1L)
        .flatTap(nextOffset => log.resumeFrom(nextOffset).timeout(settings.resumeTimeout))
        .attempt
        .flatMap {
          case Left(error) => handleFailure(error, attemptNumber)
          case Right(nextOffset) => runRecoveredAttempt(nextOffset, attemptNumber)
        }

    def runRecoveredAttempt(nextOffset: Long, attemptNumber: Int): F[Unit] =
      Ref.of[F, RecoveryGate](RecoveryGate.Pending).flatMap { gate =>
        val markRecovered: F[Unit] =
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
                    logSafe(
                      runtime.logger.info(s"store tail follower recovered; resuming from offset $nextOffset")
                    )
              }
          }

        val closeGate: F[Unit] =
          gate.update {
            case RecoveryGate.Pending => RecoveryGate.Closed
            case other => other
          }

        Async[F]
          .background(Async[F].sleep(stabilityWindow) *> markRecovered)
          .use(_ =>
            followWith(log, runtime, Some(settings.waiter), markRecovered).attempt.guarantee(closeGate)
          )
          .flatMap {
            case Right(_) => logCompleted
            case Left(error) =>
              gate.get.flatMap { status =>
                val nextAttempt = if status == RecoveryGate.Recovered then 0 else attemptNumber
                handleFailure(error, nextAttempt)
              }
          }
      }

    followHealthy(0).guarantee(
      markClosing(settings.health, settings.waiter, settings.bootstrapServers)
    )
  }

  /** Decodes, decrypts and folds one record, publishing what changed. Yields each record's offset.
    *
    * Every failure here costs one key and no more. One record that will not decode, or that was encrypted
    * under a key that has since been rotated away, must not stop KUI from serving the other ninety-nine
    * clusters — that is exactly the "keep serving from last known state" behaviour ADR-042 §8 is about.
    */
  private def applyEach[F[_]: Async](
      runtime: StoreRuntime[F],
      mode: FoldMode,
      waiter: Option[WriteWaiter[F]],
      onRecord: F[Unit]
  ): fs2.Pipe[F, LogRecord, Long] =
    _.evalMap { record =>
      val offset = record.offset
      decode(record.key, record.value, runtime.crypto).flatMap { decoded =>
        Async[F]
          .uncancelable { _ =>
            // Uncancelable: the state update, change publication and waiter advance are one
            // observable step. A cancellation between them would leave a subscriber never told
            // about a record that reads can already see, or leave a writer waiting after its
            // record has already landed.
            val folded = applyDecoded(runtime, mode, offset, decoded)
            // The waiter is advanced *after* the state has been updated, so a writer that is woken and
            // then reads the state cannot see a moment in which its own record has not landed yet.
            folded *> waiter.traverse_(_.advance(offset)) *> onRecord
          }
          .as(offset)
      }
    }

  private def applyDecoded[F[_]: Async](
      runtime: StoreRuntime[F],
      mode: FoldMode,
      offset: Long,
      decoded: Either[(StoreKey, String), DecodedRecord]
  ): F[Unit] =
    decoded match {
      case Right(DecodedRecord.Envelope(store)) =>
        runtime.state
          .modify { current =>
            mode match {
              case FoldMode.Replay => current.applyReplayed(store, offset)
              case FoldMode.Live => current.apply(store, offset)
            }
          }
          .flatMap {
            case StoreApplied.Accepted(change) =>
              runtime.changes.publish(change) *>
                logSafe(
                  runtime.logger.info(
                    s"store change applied: key=${store.key.render} version=${store.version} offset=$offset"
                  )
                )
            case StoreApplied.Ignored(key, recordVersion, expectedVersion) =>
              logSafe(
                runtime.logger.warn(
                  s"store record ignored: key=${key.render} recordVersion=$recordVersion " +
                    s"expectedVersion=$expectedVersion offset=$offset"
                )
              )
            case StoreApplied.Unreadable(_, _) => Async[F].unit
          }

      case Right(DecodedRecord.PhysicalTombstone(key)) =>
        runtime.state.modify(_.applyPhysicalTombstone(key, offset)).flatMap {
          case StoreApplied.Accepted(change) =>
            runtime.changes.publish(change) *>
              logSafe(
                runtime.logger.info(s"store physical tombstone applied: key=${key.render} offset=$offset")
              )
          case StoreApplied.Ignored(_, _, _) =>
            logSafe(
              runtime.logger.debug(
                s"store physical tombstone ignored for absent or deleted key: key=${key.render} offset=$offset"
              )
            )
          case StoreApplied.Unreadable(_, _) => Async[F].unit
        }

      case Left((key, reason)) =>
        runtime.state.modify(_.markUnreadable(key, offset, reason)) *>
          logSafe(
            runtime.logger.warn(s"store record unreadable: key=${key.render} offset=$offset reason=$reason")
          )
    }

  /** Turns one Kafka record into a decrypted envelope or physical tombstone, or names the key and why it
    * could not.
    *
    * A `null` value is a physical tombstone. KUI writes logical ones — a `null` carries no timestamp and no
    * author, so it cannot answer "who deleted this cluster" — but a compacted log or a hand-edited topic will
    * contain them, so they are honoured: the key is deleted at whatever version it is now at.
    */
  private def decode[F[_]: Async](
      rawKey: String,
      rawValue: Option[String],
      crypto: FieldCrypto[F]
  ): F[Either[(StoreKey, String), DecodedRecord]] =
    StoreKey.parse(rawKey) match {
      case Left(error) =>
        // A key that will not parse cannot be named, so it is reported under a placeholder rather than
        // dropped in silence.
        Async[F].pure(Left((StoreKey(StoreSection.Other("unparseable"), "key"), error.message)))
      case Right(key) =>
        rawValue match {
          case None => Async[F].pure(Right(DecodedRecord.PhysicalTombstone(key)))
          case Some(text) =>
            parse(text) match {
              case Left(_) => Async[F].pure(Left((key, "it is not valid JSON")))
              case Right(json) =>
                StoreRecord.fromJsonWithKey(rawKey, json) match {
                  case Left(error) => Async[F].pure(Left((key, error.message)))
                  case Right(record) =>
                    crypto.decryptPayload(key, record.payload).map {
                      case Right(payload) => Right(DecodedRecord.Envelope(record.copy(payload = payload)))
                      case Left(error) => Left((key, error.message))
                    }
                }
            }
        }
    }

  private[store] def writableWith[F[_]: Async](
      state: Ref[F, StoreState],
      changeHub: ChangeHub[F],
      waiter: WriteWaiter[F],
      healthRef: StoreHealthRef[F],
      writer: StoreWriter[F],
      crypto: FieldCrypto[F],
      topic: String,
      writeTimeout: FiniteDuration,
      logger: Logger[F]
  ): ConfigStore[F] =
    new WritableConfigStore(
      StoreRuntime(state, changeHub, crypto, logger),
      WriteSettings(waiter, healthRef, writer, topic, writeTimeout)
    )

  /** The `ConfigStore` over the replayed state, with its write path.
    *
    * Reads are a lookup in the map the follower maintains. Writes produce to the log and then wait for their
    * own record to come back around through that same follower, which is what makes "the write succeeded"
    * mean "I have read my record from the log" rather than "I hopefully changed a local map".
    */
  final private class WritableConfigStore[F[_]: Async](
      runtime: StoreRuntime[F],
      write: WriteSettings[F]
  ) extends ConfigStore[F] {

    def get(key: StoreKey): F[Option[StoreRecord]] = runtime.state.get.map(_.get(key))

    def list(section: StoreSection): F[List[StoreRecord]] = runtime.state.get.map(_.list(section))

    def changes: Stream[F, StoreChange] = runtime.changes.subscribe

    /** The health value, assembled from the two things that know a piece of it: the follower's own lifecycle
      * (is the store reachable, and since when) and the replayed state (how far the log has been applied, and
      * which keys were unusable).
      */
    def health: F[StoreHealth] =
      (write.health.get, runtime.state.get).mapN((reported, current) =>
        reported match {
          case StoreHealth.Healthy(_, since, _) =>
            StoreHealth.Healthy(current.lastAppliedOffset, since, current.unreadableKeys)
          case StoreHealth.Degraded(reason, since, _, _) =>
            StoreHealth.Degraded(reason, since, current.lastAppliedOffset, current.unreadableKeys)
          case StoreHealth.ReadOnly(reason, _) => StoreHealth.ReadOnly(reason, current.unreadableKeys)
        }
      )

    def put(
        key: StoreKey,
        payload: Json,
        baseVersion: Option[Long],
        updatedBy: String
    ): F[Either[KuiError, StoreRecord]] =
      rejectIfNotWritable.flatMap {
        case Some(rejection) => Async[F].pure(Left(rejection))
        case None => putWhenWritable(key, payload, baseVersion, updatedBy)
      }

    def delete(key: StoreKey, baseVersion: Long, updatedBy: String): F[Either[KuiError, Unit]] =
      rejectIfNotWritable.flatMap {
        case Some(rejection) => Async[F].pure(Left(rejection))
        case None => deleteWhenWritable(key, baseVersion, updatedBy)
      }

    private def putWhenWritable(
        key: StoreKey,
        payload: Json,
        baseVersion: Option[Long],
        updatedBy: String
    ): F[Either[KuiError, StoreRecord]] =
      runtime.state.get.flatMap { current =>
        val actual = current.get(key).map(_.version)
        if actual != baseVersion then
          logSafe(
            runtime.logger.warn(
              s"store write conflict: key=${key.render} baseVersion=${baseVersion.fold("none")(_.toString)} " +
                s"currentVersion=${actual.fold("none")(_.toString)} stage=precheck"
            )
          ) *> Async[F].pure(Left(conflict(key, baseVersion, actual)))
        else
          runtime.crypto
            .encryptPayload(key, payload)
            .attempt
            .flatMap {
              case Left(failure: StoreFailure) => Async[F].pure(Left(toKuiError(failure.error)))
              case Left(other) => Async[F].raiseError[Either[KuiError, StoreRecord]](other)
              case Right(encrypted) =>
                now[F].flatMap { at =>
                  val record = StoreRecord(
                    StoreRecord.CurrentEnvelopeVersion,
                    key,
                    current.nextVersion(key),
                    at,
                    updatedBy,
                    deleted = false,
                    encrypted
                  )
                  send(record).map(_.map(_ => record.copy(payload = payload)))
                }
            }
      }

    /** A store that has lost its cluster rejects writes rather than queueing them. Queueing would mean a
      * write applied minutes later on top of somebody else's edit, with nobody able to see it coming.
      */
    private def rejectIfNotWritable: F[Option[KuiError]] =
      write.health.get.flatMap {
        case StoreHealth.Healthy(_, _, _) => Async[F].pure(None)
        case StoreHealth.Degraded(reason, _, _, _) =>
          logSafe(runtime.logger.warn(s"store write rejected: reason=degraded ($reason)")) *>
            Async[F].pure(Some(toKuiError(StoreError.Unreachable(write.topic, reason))))
        case StoreHealth.ReadOnly(_, _) =>
          logSafe(runtime.logger.warn("store write rejected: reason=not-configured")) *>
            Async[F].pure(Some(ConfigStore.notConfigured))
      }

    private def deleteWhenWritable(
        key: StoreKey,
        baseVersion: Long,
        updatedBy: String
    ): F[Either[KuiError, Unit]] =
      runtime.state.get.flatMap { current =>
        current.get(key) match {
          // Deleting a key that is already gone is a success: the caller's intent — "this key must not
          // be there" — already holds, and no caller can act on the difference.
          case None => Async[F].pure(Right(()))
          case Some(existing) if existing.version != baseVersion =>
            logSafe(
              runtime.logger.warn(
                s"store write conflict: key=${key.render} baseVersion=$baseVersion " +
                  s"currentVersion=${existing.version} stage=precheck"
              )
            ) *> Async[F].pure(Left(conflict(key, Some(baseVersion), Some(existing.version))))
          case Some(_) =>
            now[F].flatMap(at =>
              send(StoreRecord.tombstone(key, current.nextVersion(key), updatedBy, at)).map(_.void)
            )
        }
      }

    /** Produce, then wait to read the record back, then ask the log what happened to *this* offset.
      *
      * Asking about the offset rather than comparing the map to what was written is the whole point. Two
      * replicas both produce version 3 of one key; the partition orders them; the follower on every replica
      * accepts the first and ignores the second. By the time the loser looks at the map, a third writer may
      * have moved the key on again — so the only reliable question is "what did the log do with the record I
      * produced", and the answer is a fact rather than an inference.
      */
    private def send(record: StoreRecord): F[Either[KuiError, Unit]] =
      for {
        started <- Clock[F].monotonic
        produced <- produce(record)
        elapsed <- Clock[F].monotonic.map(_ - started)
        result <- produced match {
          case Left(error) => Async[F].pure(Left(toKuiError(error)))
          case Right(offset) => awaitReadback(record, offset, (write.writeTimeout - elapsed).max(1.millis))
        }
      } yield result

    private def awaitReadback(
        record: StoreRecord,
        offset: Long,
        remaining: FiniteDuration
    ): F[Either[KuiError, Unit]] =
      write.waiter.await(offset, remaining).flatMap {
        case Left(error) =>
          logSafe(runtime.logger.error(s"store write timed out: key=${record.key.render} offset=$offset")) *>
            Async[F].pure(Left(toKuiError(error)))
        case Right(_) =>
          runtime.state.get.map(_.outcomeAt(offset)).flatMap {
            case Some(StoreApplied.Accepted(_)) =>
              logSafe(
                runtime.logger.info(
                  s"store write accepted: key=${record.key.render} version=${record.version} offset=$offset " +
                    s"updatedBy=${record.updatedBy}"
                )
              ) *> Async[F].pure(Right(()))
            case Some(StoreApplied.Ignored(_, recordVersion, expectedVersion)) =>
              logSafe(
                runtime.logger.warn(
                  s"store write conflict: key=${record.key.render} baseVersion=${recordVersion - 1L} " +
                    s"currentVersion=${expectedVersion - 1L} stage=readback"
                )
              ) *> Async[F].pure(
                Left(conflict(record.key, Some(recordVersion - 1L), Some(expectedVersion - 1L)))
              )
            case Some(StoreApplied.Unreadable(_, reason)) =>
              Async[F].pure(Left(toKuiError(StoreError.MalformedRecord(record.key.render, reason))))
            // The outcome window rolled past this offset while the writer was waiting. Only
            // possible under a write rate this store will never see, and reported honestly as
            // "may have been applied, go and re-read" rather than guessed at.
            case None =>
              Async[F].pure(Left(toKuiError(StoreError.WriteTimeout(offset, write.writeTimeout.toMillis))))
          }
      }

    /** Enqueues the record and awaits broker acknowledgement within `writeTimeout`, keeping the ack wait
      * pollable so a partitioned broker or lost ISR under `acks=all` never wedges the caller past
      * `kui.store.writeTimeout`.
      */
    private def produce(record: StoreRecord): F[Either[StoreError, Long]] =
      Async[F]
        .uncancelable { poll =>
          for {
            started <- Clock[F].monotonic
            ack <- poll(
              write.writer
                .produceOne(write.topic, record.key.render, Some(record.asJson.noSpaces))
                .timeout(write.writeTimeout)
            )
            elapsed <- Clock[F].monotonic.map(_ - started)
            ackBudget = (write.writeTimeout - elapsed).max(1.millis)
            offset <- poll(ack.timeout(ackBudget))
          } yield offset
        }
        .attempt
        .map {
          case Right(offset) => Right(offset)
          case Left(error) =>
            val reason = StoreHealthRef.classify(error)
            val detail =
              if reason != "unknown" then reason
              else s"the producer failed with ${error.getClass.getSimpleName}"
            Left(StoreError.Unreachable(write.topic, detail))
        }
  }

  /** The envelope's timestamp: whole seconds, because a millisecond difference between two replicas writing
    * "the same" record is noise to the person reading a diff.
    */
  private def now[F[_]: Async]: F[Instant] =
    Clock[F].realTime.map(since => Instant.ofEpochMilli(since.toMillis).truncatedTo(ChronoUnit.SECONDS))

  private def conflict(key: StoreKey, baseVersion: Option[Long], current: Option[Long]): KuiError =
    ApplicationError.Remote(
      ErrorCode.ConfigVersionConflict,
      s"${key.render} changed since it was read: this write was based on version " +
        s"${baseVersion.fold("none")(_.toString)} and the store is at ${current.fold("none")(_.toString)}; " +
        "re-read it and apply the change again",
      Nil
    )

  private def toKuiError(error: StoreError): KuiError = StoreError.toKuiError(error)
}
