package kui.config.store

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.Parallel
import cats.data.NonEmptySet
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.effect.{Async, Clock, Deferred, Ref, Resource}
import cats.syntax.all.*
import fs2.io.file.Files
import fs2.kafka.{KafkaConsumer, KafkaProducer}
import fs2.{Chunk, Stream}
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

  private def kafkaWriter[F[_]: Async](
      producer: KafkaProducer[F, String, Option[String]]
  ): StoreWriter[F] =
    new StoreWriter[F] {
      def produceOne(topic: String, key: String, value: Option[String]): F[F[Long]] =
        producer.produceOne_(topic, key, value).map(_.map(_.offset))
    }

  /** Non-blocking bounded broadcast hub for `StoreChange` subscribers.
    *
    * A slow subscriber must never back-pressure the tail follower (which applies state and advances
    * `WriteWaiter`). Each subscriber holds a bounded `Vector` of at most `maxQueued` changes; when full,
    * `publish` drops the oldest entry and increments `missed`. On its next pull the subscriber receives
    * `StoreChange.Desynchronized(missed)` followed by the retained tail, and on `close` every subscriber
    * drains cleanly to EOF.
    */
  final private[store] class ChangeHub[F[_]: Async] private (
      maxQueued: Int,
      state: Ref[F, ChangeHub.HubState[F]]
  ) {

    def publish(change: StoreChange): F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed || current.subscribers.isEmpty then (current, Nil)
            else {
              val toWake = List.newBuilder[Deferred[F, Unit]]
              val updatedSubs = current.subscribers.view.mapValues { sub =>
                sub.waiter.foreach(toWake += _)
                if sub.buffer.size >= maxQueued then
                  ChangeHub.Subscriber[F](sub.buffer.drop(1) :+ change, sub.missed + 1L, None)
                else ChangeHub.Subscriber[F](sub.buffer :+ change, sub.missed, None)
              }.toMap
              (current.copy(subscribers = updatedSubs), toWake.result())
            }
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def close: F[Unit] =
      Async[F].uncancelable { _ =>
        state
          .modify { current =>
            if current.closed then (current, Nil)
            else {
              val waiters = current.subscribers.values.flatMap(_.waiter).toList
              val remaining = current.subscribers.collect {
                case (id, sub) if sub.buffer.nonEmpty || sub.missed > 0L =>
                  id -> sub.copy(waiter = none[Deferred[F, Unit]])
              }
              (current.copy(closed = true, subscribers = remaining), waiters)
            }
          }
          .flatMap(_.traverse_(_.complete(()).void))
      }

    def subscribe: Stream[F, StoreChange] =
      Stream
        .bracket(register)(unregister)
        .flatMap {
          case None => Stream.empty
          case Some(id) => Stream.repeatEval(nextChunk(id)).unNoneTerminate.flatMap(Stream.chunk)
        }

    private def register: F[Option[Long]] =
      state.modify { current =>
        if current.closed then (current, None)
        else {
          val id = current.nextId
          val next = current.copy(
            nextId = id + 1L,
            subscribers = current.subscribers.updated(id, ChangeHub.Subscriber(Vector.empty, 0L, None))
          )
          (next, Some(id))
        }
      }

    private def unregister(id: Option[Long]): F[Unit] =
      id.traverse_(subId => state.update(current => current.copy(subscribers = current.subscribers - subId)))

    private def clearWaiter(id: Long, gate: Deferred[F, Unit]): F[Unit] =
      state.update { current =>
        current.subscribers.get(id) match {
          case Some(sub) if sub.waiter.exists(_ eq gate) =>
            current.copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = None)))
          case _ => current
        }
      }

    private def nextChunk(id: Long): F[Option[Chunk[StoreChange]]] =
      Async[F].uncancelable { poll =>
        Deferred[F, Unit].flatMap { gate =>
          state
            .modify { current =>
              current.subscribers.get(id) match {
                case None => (current, Right(none[Chunk[StoreChange]]))
                case Some(sub) if sub.missed > 0L || sub.buffer.nonEmpty =>
                  val chunk =
                    if sub.missed > 0L then Chunk.from(StoreChange.Desynchronized(sub.missed) +: sub.buffer)
                    else Chunk.from(sub.buffer)
                  val nextSubs =
                    if current.closed then current.subscribers - id
                    else current.subscribers.updated(id, ChangeHub.Subscriber(Vector.empty, 0L, None))
                  (current.copy(subscribers = nextSubs), Right(Some(chunk)))
                case Some(_) if current.closed =>
                  (current.copy(subscribers = current.subscribers - id), Right(none[Chunk[StoreChange]]))
                case Some(sub) =>
                  (
                    current
                      .copy(subscribers = current.subscribers.updated(id, sub.copy(waiter = Some(gate)))),
                    Left(gate)
                  )
              }
            }
            .flatMap {
              case Right(result) => Async[F].pure(result)
              case Left(waiting) =>
                poll(waiting.get).onCancel(clearWaiter(id, waiting)) *> poll(nextChunk(id))
            }
        }
      }
  }

  private[store] object ChangeHub {

    final private[ChangeHub] case class Subscriber[F[_]](
        buffer: Vector[StoreChange],
        missed: Long,
        waiter: Option[Deferred[F, Unit]]
    )

    final private[ChangeHub] case class HubState[F[_]](
        nextId: Long,
        closed: Boolean,
        subscribers: Map[Long, Subscriber[F]]
    )

    def create[F[_]: Async](maxQueued: Int): F[ChangeHub[F]] = {
      val bounded = math.max(1, maxQueued)
      Ref.of[F, HubState[F]](HubState(0L, closed = false, Map.empty)).map(new ChangeHub(bounded, _))
    }
  }

  /** How many changes a subscriber may fall behind before it starts losing the oldest ones.
    *
    * A slow subscriber must never back-pressure the fold, because the fold is what every read depends on. 256
    * is more than any burst of metadata edits a person can produce and small enough to be free. A subscriber
    * that overflows it has lost changes and has to re-read from the store, so every consumer of `changes` is
    * written to be re-readable.
    */
  val ChangeBufferSize: Int = 256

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
      changes <- Resource.make(ChangeHub.create[F](ChangeBufferSize))(_.close)
      waiter <- Resource.eval(WriteWaiter.create[F])
      health <- Resource.eval(
        StoreHealthRef.of[F](StoreHealth.Healthy(-1L, java.time.Instant.EPOCH, Nil))
      )
      producer <- StoreClients.producer[F](kafka, clientId, config.writeTimeout)
      consumer <- StoreClients.consumer[F](kafka, clientId)
      log = kafkaLog(consumer, topic, partition)
      endOffset <- Resource.eval(prepare(log, topic, config.replayTimeout, logger))
      _ <- Resource.eval(replay(log, state, changes, crypto, topic, endOffset, config.replayTimeout, logger))
      _ <- Resource.eval(seekAfterReplay(log, state, topic, endOffset, config.replayTimeout, logger))
      applied <- Resource.eval(state.get.map(current => math.max(current.lastAppliedOffset, endOffset - 1L)))
      _ <- Resource.eval(waiter.advance(applied))
      // The follower is started under a supervisor owned by this resource, so releasing the resource
      // cancels the fiber *before* the consumer resource above it is finalized. A consumer closed
      // underneath a running poll is how an orderly shutdown turns into a stack trace.
      _ <- Resource.eval(health.markHealthy(applied))
      supervisor <- Supervisor[F]
      _ <- Resource.eval(
        supervisor.supervise(
          followForever(
            log,
            state,
            changes,
            crypto,
            waiter,
            health,
            kafka.bootstrapServers.value,
            logger,
            resumeTimeout = config.replayTimeout
          )
        )
      )
    } yield writable(state, changes, waiter, health, producer, crypto, topic, config.writeTimeout, logger)
  }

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

  private[store] def prepare[F[_]: Async](
      log: StoreLog[F],
      topic: String,
      timeout: FiniteDuration,
      logger: Logger[F]
  ): F[Long] =
    for {
      started <- Clock[F].monotonic
      // Taken once, before a single record is consumed. Replay that chased a moving end offset would
      // never terminate on a busy topic, which is the other way a startup hangs. Bounded by the same
      // replay timeout so an unreachable broker cannot hang startup either.
      outcome <- log.endOffset.timeout(timeout).attempt
      elapsed <- Clock[F].monotonic.map(_ - started)
      end <- outcome match {
        case Right(offset) =>
          logger
            .info(s"store replay started: topic=$topic endOffset=$offset timeoutMs=${timeout.toMillis}")
            .as(offset)
        case Left(_: java.util.concurrent.TimeoutException) =>
          val error = StoreError.ReplayTimeout(topic, -1L, -1L, elapsed.toMillis)
          logger.error(s"${error.code.wire}: ${error.message}") *>
            Async[F].raiseError[Long](new StoreFailure(error))
        case Left(other) => Async[F].raiseError[Long](other)
      }
    } yield end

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
    for {
      started <- Clock[F].monotonic
      current <- state.get
      nextOffset = math.max(current.lastAppliedOffset + 1L, endOffset)
      outcome <- log.resumeFrom(nextOffset).timeout(timeout).attempt
      elapsed <- Clock[F].monotonic.map(_ - started)
      _ <- outcome match {
        case Right(_) => Async[F].unit
        case Left(_: java.util.concurrent.TimeoutException) =>
          val error = StoreError.ReplayTimeout(topic, current.lastAppliedOffset, endOffset, elapsed.toMillis)
          logger.error(s"${error.code.wire}: ${error.message}") *>
            Async[F].raiseError[Unit](new StoreFailure(error))
        case Left(other) => Async[F].raiseError[Unit](other)
      }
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
    if endOffset <= 0L then
      logger.info(s"store replay complete: topic=$topic records=0 beginningOffset=0 endOffset=0 (empty log)")
    else
      for {
        started <- Clock[F].monotonic
        outcome <- log.beginningOffset
          .flatMap { begin =>
            if begin >= endOffset then Async[F].pure(Some(begin))
            else
              log.records
                .through(applyEach(state, changes, crypto, None, logger, replaying = true, Async[F].unit))
                .takeThrough(offset => offset < endOffset - 1L)
                .compile
                .drain
                .as(None)
          }
          .timeout(timeout)
          .attempt
        elapsed <- Clock[F].monotonic.map(_ - started)
        current <- state.get
        _ <- outcome match {
          case Right(Some(begin)) =>
            logger.info(
              s"store replay complete: topic=$topic records=0 beginningOffset=$begin " +
                s"endOffset=$endOffset (empty compacted log) elapsedMs=${elapsed.toMillis}"
            )
          case Right(None) =>
            logger.info(
              s"store replay complete: topic=$topic reached=${current.lastAppliedOffset} " +
                s"endOffset=$endOffset unreadable=${current.unreadable.size} elapsedMs=${elapsed.toMillis}"
            )
          case Left(_: java.util.concurrent.TimeoutException) =>
            val error =
              StoreError.ReplayTimeout(topic, current.lastAppliedOffset, endOffset, elapsed.toMillis)
            logger.error(s"${error.code.wire}: ${error.message}") *>
              Async[F].raiseError[Unit](new StoreFailure(error))
          case Left(other) => Async[F].raiseError[Unit](other)
        }
      } yield ()

  /** The tail follower: the same fold, forever, from where replay stopped.
    *
    * It is the only writer of the state `Ref`. A write (STORE-007) produces to the topic and then waits for
    * its own record to come back around through this loop, which is what makes read-your-writes a real read
    * of the log rather than a hopeful local mutation.
    */
  private enum RecoveryGate {
    case Pending, Recovered, Closed
  }

  private object RecoveryGate {
    given CanEqual[RecoveryGate, RecoveryGate] = CanEqual.derived
  }

  private[store] def follow[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: Option[WriteWaiter[F]],
      logger: Logger[F]
  ): F[Unit] =
    followWith(log, state, changes, crypto, waiter, logger, Async[F].unit)

  private def followWith[F[_]: Async](
      log: StoreLog[F],
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: Option[WriteWaiter[F]],
      logger: Logger[F],
      onRecord: F[Unit]
  ): F[Unit] =
    log.records
      .through(applyEach(state, changes, crypto, waiter, logger, replaying = false, onRecord = onRecord))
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
  ): F[Unit] = {
    val stabilityWindow = retryPolicy.initialDelay

    def handleFailure(error: Throwable, attemptNumber: Int): F[Unit] = {
      val reason = StoreHealthRef.classify(error)
      val pause = retryPolicy.delay(attemptNumber, scala.util.Random.nextDouble())
      Async[F].uncancelable { _ =>
        health.markDegraded(reason) *>
          waiter.fail(StoreError.Unreachable(bootstrapServers, reason))
      } *>
        logger
          .warn(
            s"store tail follower failed: reason=$reason attempt=${attemptNumber + 1} delayMs=${pause.toMillis}; " +
              "reads continue from the last replayed state and writes are rejected until it recovers"
          )
          .attempt
          .void *>
        Async[F].sleep(pause) *>
        attempt(attemptNumber + 1, degraded = true)
    }

    def attempt(number: Int, degraded: Boolean): F[Unit] =
      if !degraded then
        for {
          started <- Clock[F].monotonic
          beforeOffset <- state.get.map(_.lastAppliedOffset)
          outcome <- follow(log, state, changes, crypto, Some(waiter), logger).attempt
          _ <- outcome match {
            case Right(_) =>
              // The log ended, which for a live topic means the client was closed under us.
              logger.info("store tail follower completed; the store is closing").attempt.void
            case Left(error) =>
              for {
                elapsed <- Clock[F].monotonic.map(_ - started)
                afterOffset <- state.get.map(_.lastAppliedOffset)
                nextAttempt = if afterOffset > beforeOffset || elapsed >= stabilityWindow then 0 else number
                _ <- handleFailure(error, nextAttempt)
              } yield ()
          }
        } yield ()
      else
        (for {
          nextOffset <- state.get.map(_.lastAppliedOffset + 1L)
          _ <- log.resumeFrom(nextOffset).timeout(resumeTimeout)
        } yield nextOffset).attempt.flatMap {
          case Left(error) => handleFailure(error, number)
          case Right(nextOffset) =>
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
                        waiter.recover *>
                          state.get.flatMap(current => health.markHealthy(current.lastAppliedOffset)) *>
                          logger
                            .info(s"store tail follower recovered; resuming from offset $nextOffset")
                            .attempt
                            .void
                    }
                }

              val stabilityTimer: F[Unit] =
                Async[F].sleep(stabilityWindow) *> markRecovered

              Async[F]
                .background(stabilityTimer)
                .use(_ =>
                  followWith(log, state, changes, crypto, Some(waiter), logger, markRecovered).attempt
                    .flatTap(_ =>
                      gate.update {
                        case RecoveryGate.Pending => RecoveryGate.Closed
                        case other => other
                      }
                    )
                )
                .flatMap {
                  case Right(_) =>
                    // The log ended, which for a live topic means the client was closed under us.
                    logger.info("store tail follower completed; the store is closing").attempt.void
                  case Left(error) =>
                    gate.get.flatMap { status =>
                      val nextAttempt = if status == RecoveryGate.Recovered then 0 else number
                      handleFailure(error, nextAttempt)
                    }
                }
            }
        }

    attempt(0, degraded = false).guarantee(
      waiter.fail(StoreError.Unreachable(bootstrapServers, "the store is closing"))
    )
  }

  private enum DecodedRecord {
    case Envelope(record: StoreRecord)
    case PhysicalTombstone(key: StoreKey)
  }

  /** Decodes, decrypts and folds one record, publishing what changed. Yields each record's offset.
    *
    * Every failure here costs one key and no more. One record that will not decode, or that was encrypted
    * under a key that has since been rotated away, must not stop KUI from serving the other ninety-nine
    * clusters — that is exactly the "keep serving from last known state" behaviour ADR-042 §8 is about.
    */
  private def applyEach[F[_]: Async](
      state: Ref[F, StoreState],
      changes: ChangeHub[F],
      crypto: FieldCrypto[F],
      waiter: Option[WriteWaiter[F]],
      logger: Logger[F],
      replaying: Boolean,
      onRecord: F[Unit]
  ): fs2.Pipe[F, LogRecord, Long] =
    _.evalMap { record =>
      val offset = record.offset
      decode(record.key, record.value, crypto).flatMap { decoded =>
        Async[F]
          .uncancelable { _ =>
            val folded = decoded match {
              case Right(DecodedRecord.Envelope(store)) =>
                // Uncancelable: the state update, change publication and waiter advance are one
                // observable step. A cancellation between them would leave a subscriber never told
                // about a record that reads can already see, or leave a writer waiting after its
                // record has already landed.
                state
                  .modify(current =>
                    if replaying then current.applyReplayed(store, offset) else current.apply(store, offset)
                  )
                  .flatMap {
                    case StoreApplied.Accepted(change) =>
                      changes.publish(change) *>
                        logger
                          .info(
                            s"store change applied: key=${store.key.render} version=${store.version} offset=$offset"
                          )
                          .attempt
                          .void
                    case StoreApplied.Ignored(key, recordVersion, expectedVersion) =>
                      logger
                        .warn(
                          s"store record ignored: key=${key.render} recordVersion=$recordVersion " +
                            s"expectedVersion=$expectedVersion offset=$offset"
                        )
                        .attempt
                        .void
                    case StoreApplied.Unreadable(_, _) => Async[F].unit
                  }
              case Right(DecodedRecord.PhysicalTombstone(key)) =>
                state.modify(_.applyPhysicalTombstone(key, offset)).flatMap {
                  case StoreApplied.Accepted(change) =>
                    changes.publish(change) *>
                      logger
                        .info(s"store physical tombstone applied: key=${key.render} offset=$offset")
                        .attempt
                        .void
                  case StoreApplied.Ignored(_, _, _) =>
                    logger
                      .debug(
                        s"store physical tombstone ignored for absent or deleted key: key=${key.render} offset=$offset"
                      )
                      .attempt
                      .void
                  case StoreApplied.Unreadable(_, _) => Async[F].unit
                }
              case Left((key, reason)) =>
                state.modify(_.markUnreadable(key, offset, reason)) *>
                  logger
                    .warn(s"store record unreadable: key=${key.render} offset=$offset reason=$reason")
                    .attempt
                    .void
            }
            // The waiter is advanced *after* the state has been updated, so a writer that is woken and
            // then reads the state cannot see a moment in which its own record has not landed yet.
            folded *> waiter.traverse_(_.advance(offset)) *> onRecord
          }
          .as(offset)
      }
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
              case Left(failure) => Async[F].pure(Left((key, s"it is not valid JSON (${failure.message})")))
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

  /** The `ConfigStore` over the replayed state, with its write path.
    *
    * Reads are a lookup in the map the follower maintains. Writes produce to the log and then wait for their
    * own record to come back around through that same follower, which is what makes "the write succeeded"
    * mean "I have read my record from the log" rather than "I hopefully changed a local map".
    */
  private def writable[F[_]: Async](
      state: Ref[F, StoreState],
      changeHub: ChangeHub[F],
      waiter: WriteWaiter[F],
      healthRef: StoreHealthRef[F],
      producer: KafkaProducer[F, String, Option[String]],
      crypto: FieldCrypto[F],
      topic: String,
      writeTimeout: FiniteDuration,
      logger: Logger[F]
  ): ConfigStore[F] =
    writableWith(
      state,
      changeHub,
      waiter,
      healthRef,
      kafkaWriter(producer),
      crypto,
      topic,
      writeTimeout,
      logger
    )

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
    new ConfigStore[F] {

      def get(key: StoreKey): F[Option[StoreRecord]] = state.get.map(_.get(key))

      def list(section: StoreSection): F[List[StoreRecord]] = state.get.map(_.list(section))

      def changes: Stream[F, StoreChange] = changeHub.subscribe

      /** The health value, assembled from the two things that know a piece of it: the follower's own
        * lifecycle (is the store reachable, and since when) and the replayed state (how far the log has been
        * applied, and which keys were unusable).
        */
      def health: F[StoreHealth] =
        (healthRef.get, state.get).mapN((reported, current) =>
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

      private def putWhenWritable(
          key: StoreKey,
          payload: Json,
          baseVersion: Option[Long],
          updatedBy: String
      ): F[Either[KuiError, StoreRecord]] =
        state.get.flatMap { current =>
          val actual = current.get(key).map(_.version)
          if actual != baseVersion then
            logger.warn(
              s"store write conflict: key=${key.render} baseVersion=${baseVersion.fold("none")(_.toString)} " +
                s"currentVersion=${actual.fold("none")(_.toString)} stage=precheck"
            ) *> Async[F].pure(Left(conflict(key, baseVersion, actual)))
          else
            crypto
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

      def delete(key: StoreKey, baseVersion: Long, updatedBy: String): F[Either[KuiError, Unit]] =
        rejectIfNotWritable.flatMap {
          case Some(rejection) => Async[F].pure(Left(rejection))
          case None => deleteWhenWritable(key, baseVersion, updatedBy)
        }

      /** A store that has lost its cluster rejects writes rather than queueing them. Queueing would mean a
        * write applied minutes later on top of somebody else's edit, with nobody able to see it coming.
        */
      private def rejectIfNotWritable: F[Option[KuiError]] =
        healthRef.get.flatMap {
          case StoreHealth.Healthy(_, _, _) => Async[F].pure(None)
          case StoreHealth.Degraded(reason, _, _, _) =>
            logger.warn(s"store write rejected: reason=degraded ($reason)") *>
              Async[F].pure(Some(toKuiError(StoreError.Unreachable(topic, reason))))
          case StoreHealth.ReadOnly(_, _) =>
            logger.warn("store write rejected: reason=not-configured") *>
              Async[F].pure(Some(ConfigStore.notConfigured))
        }

      private def deleteWhenWritable(
          key: StoreKey,
          baseVersion: Long,
          updatedBy: String
      ): F[Either[KuiError, Unit]] =
        state.get.flatMap { current =>
          current.get(key) match {
            // Deleting a key that is already gone is a success: the caller's intent — "this key must not
            // be there" — already holds, and no caller can act on the difference.
            case None => Async[F].pure(Right(()))
            case Some(existing) if existing.version != baseVersion =>
              logger.warn(
                s"store write conflict: key=${key.render} baseVersion=$baseVersion " +
                  s"currentVersion=${existing.version} stage=precheck"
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
        * have moved the key on again — so the only reliable question is "what did the log do with the record
        * I produced", and the answer is a fact rather than an inference.
        */
      private def send(record: StoreRecord): F[Either[KuiError, Unit]] =
        for {
          started <- Clock[F].monotonic
          produced <- produce(record)
          elapsed <- Clock[F].monotonic.map(_ - started)
          result <- produced match {
            case Left(error) => Async[F].pure(Left(toKuiError(error)))
            case Right(offset) =>
              val remaining = (writeTimeout - elapsed).max(1.millis)
              waiter.await(offset, remaining).flatMap {
                case Left(error) =>
                  logger.error(s"store write timed out: key=${record.key.render} offset=$offset") *>
                    Async[F].pure(Left(toKuiError(error)))
                case Right(_) =>
                  state.get.map(_.outcomeAt(offset)).flatMap {
                    case Some(StoreApplied.Accepted(_)) =>
                      logger.info(
                        s"store write accepted: key=${record.key.render} version=${record.version} offset=$offset " +
                          s"updatedBy=${record.updatedBy}"
                      ) *> Async[F].pure(Right(()))
                    case Some(StoreApplied.Ignored(_, recordVersion, expectedVersion)) =>
                      logger.warn(
                        s"store write conflict: key=${record.key.render} baseVersion=${recordVersion - 1L} " +
                          s"currentVersion=${expectedVersion - 1L} stage=readback"
                      ) *> Async[F].pure(
                        Left(conflict(record.key, Some(recordVersion - 1L), Some(expectedVersion - 1L)))
                      )
                    case Some(StoreApplied.Unreadable(_, reason)) =>
                      Async[F].pure(Left(toKuiError(StoreError.MalformedRecord(record.key.render, reason))))
                    // The outcome window rolled past this offset while the writer was waiting. Only
                    // possible under a write rate this store will never see, and reported honestly as
                    // "may have been applied, go and re-read" rather than guessed at.
                    case None =>
                      Async[F].pure(Left(toKuiError(StoreError.WriteTimeout(offset, writeTimeout.toMillis))))
                  }
              }
          }
        } yield result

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
                writer
                  .produceOne(topic, record.key.render, Some(record.asJson.noSpaces))
                  .timeout(writeTimeout)
              )
              elapsed <- Clock[F].monotonic.map(_ - started)
              ackBudget = (writeTimeout - elapsed).max(1.millis)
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
              Left(StoreError.Unreachable(topic, detail))
          }
    }

  /** The envelope's timestamp: whole seconds, because a millisecond difference between two replicas writing
    * "the same" record is noise to the person reading a diff.
    */
  private def now[F[_]: Async]: F[java.time.Instant] =
    Clock[F].realTime.map(since =>
      java.time.Instant.ofEpochMilli(since.toMillis).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
    )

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
