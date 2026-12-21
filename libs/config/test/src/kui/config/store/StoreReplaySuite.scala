package kui.config.store

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import fs2.kafka.Headers
import fs2.{Chunk, Stream}
import io.circe.Json
import io.circe.syntax.*
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.noop.NoOpFactory

import kui.kernel.error.ErrorCode
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** That replay terminates, that it fails by name when it cannot, and that cancelling it leaves nothing
  * running.
  *
  * This is the milestone's highest-risk loop. The roadmap's own risk register says a bug in the store's
  * bootstrap makes the service **hang** rather than fail, which is the worst failure shape a startup path can
  * have: no error, no readiness, and nothing to search a log for. The mitigation is entirely in this file's
  * subject — the end offset is taken once, the loop stops at it, and the whole thing is under a timeout that
  * names how far it got.
  *
  * It runs against a fake log rather than a broker on purpose. A container could not express "the log never
  * produces the record replay is waiting for", which is exactly the case that has to fail fast.
  */
final class StoreReplaySuite extends KuiIOSuite {

  private val logger: Logger[IO] = NoOpFactory[IO].getLogger

  private val at = Instant.parse("2026-09-03T10:00:00Z")
  private val crypto: FieldCrypto[IO] = FieldCrypto[IO](
    EncryptionKeyring
      .of(
        List(
          EncryptionKey
            .fromBase64("k1", "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=")
            .fold(e => sys.error(e.message), identity)
        ),
        "k1"
      )
      .fold(e => sys.error(e.message), identity)
  )

  private def entry(id: String, version: Long, offset: Long): KafkaConfigStore.LogRecord = {
    val key = StoreKey(StoreSection.Cluster, id)
    val record = StoreRecord(1, key, version, at, "test", deleted = false, Json.obj())
    KafkaConfigStore.LogRecord(key.render, Some(record.asJson.noSpaces), offset)
  }

  private def fakeLog(
      end: Long,
      entries: Stream[IO, KafkaConfigStore.LogRecord],
      beginning: Long = 0L
  ): KafkaConfigStore.StoreLog[IO] =
    new KafkaConfigStore.StoreLog[IO] {
      def beginningOffset: IO[Long] = IO.pure(beginning)
      def endOffset: IO[Long] = IO.pure(end)
      def resumeFrom(nextOffset: Long): IO[Long] = IO.pure(end)
      def records: Stream[IO, KafkaConfigStore.LogRecord] = entries
    }

  private def run(
      end: Long,
      records: Stream[IO, KafkaConfigStore.LogRecord],
      timeout: FiniteDuration = 30.seconds,
      beginning: Long = 0L
  ): IO[(Either[Throwable, Unit], StoreState)] =
    for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      outcome <- KafkaConfigStore
        .replay[IO](
          fakeLog(end, records, beginning),
          state,
          changes,
          crypto,
          "__kui_config",
          end,
          timeout,
          logger
        )
        .attempt
      finalState <- state.get
    } yield (outcome, finalState)

  test("anEmptyLogCompletesImmediatelyAndNeverWaitsForARecord") {
    // Waiting for a record that will never come is precisely the hang this whole design avoids. The
    // stream here never emits: if replay consulted it at all, this test would time out.
    TestControl.executeEmbed(run(0L, Stream.never[IO])).map { (outcome, state) =>
      assert(outcome.isRight, outcome.toString)
      assertEquals(state.lastAppliedOffset, -1L)
    }
  }

  test("aCompactedToEmptyTopicCompletesReplayImmediatelyAndSeeksToEndOffset") {
    // When Kafka log compaction purges tombstones (or records are deleted), beginningOffset == endOffset > 0.
    // Replay must treat the range as empty instead of hanging until replayTimeout, and seekAfterReplay must
    // position the follower at endOffset (5) rather than 0.
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      seeks <- Ref.of[IO, List[Long]](Nil)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(5L)
        def endOffset: IO[Long] = IO.pure(5L)
        def resumeFrom(nextOffset: Long): IO[Long] = seeks.update(_ :+ nextOffset).as(5L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] = Stream.never[IO]
      }
      started <- IO.monotonic
      _ <- KafkaConfigStore.replay[IO](log, state, changes, crypto, "__kui_config", 5L, 30.seconds, logger)
      elapsed <- IO.monotonic.map(_ - started)
      _ <- KafkaConfigStore.seekAfterReplay[IO](log, state, "__kui_config", 5L, 30.seconds, logger)
      afterReplay <- state.get
      recordedSeeks <- seeks.get
      // Follower starts cleanly at offset 5 when a new record arrives.
      tailLog = fakeLog(6L, Stream.emit(entry("fresh", 1L, 5L)), beginning = 5L)
      _ <- KafkaConfigStore.follow[IO](tailLog, state, changes, crypto, None, logger)
      afterFollow <- state.get
    } yield (elapsed, afterReplay, recordedSeeks, afterFollow)

    TestControl.executeEmbed(test).map { (elapsed, afterReplay, recordedSeeks, afterFollow) =>
      assertEquals(elapsed, Duration.Zero)
      assertEquals(afterReplay.lastAppliedOffset, -1L)
      assertEquals(afterReplay.records, Map.empty)
      assertEquals(recordedSeeks, List(5L))
      assertEquals(afterFollow.lastAppliedOffset, 5L)
      assertEquals(afterFollow.get(StoreKey(StoreSection.Cluster, "fresh")).map(_.version), Some(1L))
    }
  }

  test("beginningOffsetGreaterThanEndOffsetAlsoCompletesImmediately") {
    TestControl.executeEmbed(run(5L, Stream.never[IO], beginning = 7L)).map { (outcome, state) =>
      assert(outcome.isRight, outcome.toString)
      assertEquals(state.lastAppliedOffset, -1L)
    }
  }

  test("replayFailsWithReplayTimeoutWhenBeginningOffsetHangs") {
    val hangingLog = new KafkaConfigStore.StoreLog[IO] {
      def beginningOffset: IO[Long] = IO.never
      def endOffset: IO[Long] = IO.pure(5L)
      def resumeFrom(nextOffset: Long): IO[Long] = IO.pure(5L)
      def records: Stream[IO, KafkaConfigStore.LogRecord] = Stream.never[IO]
    }
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      outcome <- KafkaConfigStore
        .replay[IO](hangingLog, state, changes, crypto, "__kui_config", 5L, 12.seconds, logger)
        .attempt
    } yield outcome

    TestControl.executeEmbed(test).map {
      case Left(failure: StoreFailure) =>
        failure.error match {
          case StoreError.ReplayTimeout(topic, reached, endOffset, afterMs) =>
            assertEquals(topic, "__kui_config")
            assertEquals(reached, -1L)
            assertEquals(endOffset, 5L)
            assertEquals(afterMs, 12000L)
          case other => fail(s"expected ReplayTimeout, got $other")
        }
      case other => fail(s"expected StoreFailure(ReplayTimeout), got $other")
    }
  }

  test("replayStopsAtTheEndOffsetItTookBeforeConsuming") {
    // The log keeps producing after the end offset. Replay must not chase it: a replay that followed a
    // moving target would never terminate on a busy topic.
    val infinite =
      Stream.emits((0 until 100).toList.map(i => entry(s"c$i", 1L, i.toLong))) ++ Stream.never[IO]
    TestControl.executeEmbed(run(3L, infinite)).map { (outcome, state) =>
      assert(outcome.isRight, outcome.toString)
      assertEquals(state.lastAppliedOffset, 2L)
      assertEquals(state.records.size, 3)
    }
  }

  test("aReplayThatCannotReachTheEndFailsByNameInsideItsTimeout") {
    // The named exit criterion: a bounded failure instead of a hang. The log delivers one record and
    // then stalls for ever, so replay can never reach offset 9.
    val stalls = Stream.emit(entry("c0", 1L, 0L)) ++ Stream.never[IO]
    TestControl.executeEmbed(run(10L, stalls, timeout = 30.seconds)).map { (outcome, _) =>
      outcome match {
        case Left(failure: StoreFailure) =>
          failure.error match {
            case StoreError.ReplayTimeout(topic, reached, endOffset, afterMs) =>
              assertEquals(topic, "__kui_config")
              assertEquals(reached, 0L)
              assertEquals(endOffset, 10L)
              assertEquals(afterMs, 30000L)
              // All three numbers in the message: "reached 0 of 10" tells an operator to raise the
              // timeout or look at the store cluster; "replay timed out" tells them nothing.
              assert(failure.error.message.contains("offset 0 of 10"), failure.error.message)
              assertEquals(failure.error.code.wire, "KUI-STORE-REPLAY-TIMEOUT")
            case other => fail(s"expected ReplayTimeout, got $other")
          }
        case other => fail(s"expected a ReplayTimeout failure, got $other")
      }
    }
  }

  test("cancellingReplayReleasesTheLogPromptlyRatherThanWaitingOutTheTimeout") {
    // Cancelling the bootstrap while replay is in flight must complete promptly and must run the log's
    // release. Waiting out a 30-second replay timeout on a Ctrl-C is a shutdown nobody accepts.
    val test = for {
      released <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      stalling = Stream.eval(started.complete(()).void).drain ++ Stream.never[IO]
      log = stalling.onFinalize(released.update(_ + 1))
      fiber <- run(10L, log, timeout = 30.seconds).start
      _ <- started.get
      _ <- fiber.cancel
      count <- released.get
    } yield count
    TestControl
      .executeEmbed(test)
      .map(count => assertEquals(count, 1, "the log's release must run exactly once"))
  }

  test("cancellingTheFollowerReleasesTheLogExactlyOnce") {
    val test = for {
      released <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      log = (Stream.eval(started.complete(()).void).drain ++ Stream.never[IO])
        .onFinalize(released.update(_ + 1))
      fiber <- KafkaConfigStore.follow[IO](fakeLog(0L, log), state, changes, crypto, None, logger).start
      _ <- started.get
      _ <- fiber.cancel
      outcome <- fiber.join
      count <- released.get
    } yield (outcome.isCanceled, count)
    TestControl.executeEmbed(test).map { (canceled, count) =>
      assert(canceled, "the follower should observe the cancellation rather than complete")
      assertEquals(count, 1)
    }
  }

  test("oneUnreadableRecordCostsOneKeyAndNoMore") {
    // ADR-042 §8's "keep serving from last known state", at the level of a single record: a hand-edited
    // or undecryptable entry must not stop KUI from serving the other clusters.
    val garbage = KafkaConfigStore.LogRecord("cluster/broken", Some("{not json"), 1L)
    val log = Stream.emits(List(entry("good", 1L, 0L), garbage, entry("later", 1L, 2L)))
    TestControl.executeEmbed(run(3L, log)).map { (outcome, state) =>
      assert(outcome.isRight, outcome.toString)
      assertEquals(state.get(StoreKey(StoreSection.Cluster, "good")).map(_.version), Some(1L))
      assertEquals(state.get(StoreKey(StoreSection.Cluster, "later")).map(_.version), Some(1L))
      assertEquals(state.unreadableKeys.map(_.render), List("cluster/broken"))
    }
  }

  test("aRecordEncryptedUnderAKeyThatIsGoneIsUnreadableRatherThanFatal") {
    val key = StoreKey(StoreSection.Cluster, "rotated")
    val payload = Json.obj(
      "password" -> Json.obj(
        SecretJson.CipherField -> Json.obj(
          "alg" -> Json.fromString("AES-256-GCM"),
          "keyId" -> Json.fromString("gone"),
          "iv" -> Json.fromString("AAAAAAAAAAAAAAAA"),
          "ct" -> Json.fromString("AAAAAAAAAAAAAAAAAAAAAA==")
        )
      )
    )
    val record = StoreRecord(1, key, 1L, at, "test", deleted = false, payload)
    val log = Stream.emits(
      List(KafkaConfigStore.LogRecord(key.render, Some(record.asJson.noSpaces), 0L), entry("fine", 1L, 1L))
    )
    TestControl.executeEmbed(run(2L, log)).map { (outcome, state) =>
      assert(outcome.isRight, outcome.toString)
      assertEquals(state.get(key), None)
      assertEquals(state.unreadableKeys.map(_.render), List("cluster/rotated"))
      assertEquals(state.get(StoreKey(StoreSection.Cluster, "fine")).map(_.version), Some(1L))
    }
  }

  test("aPhysicalTombstoneDeletesTheKey") {
    // KUI writes logical tombstones, but a compacted or hand-edited log contains null values, so they
    // are honoured rather than skipped: deleting a live key emits StoreChange.Deleted and advances
    // nextVersion so re-creation succeeds, while a physical tombstone for an already-deleted or unseen key
    // advances the offset without a spurious delete.
    val key = StoreKey(StoreSection.Cluster, "gone")
    val unseen = StoreKey(StoreSection.Cluster, "never-existed")
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      subscribed <- Deferred[IO, Unit]
      subscriber <- (Stream
        .eval(subscribed.complete(()).void)
        .drain ++ changes.subscribe).compile.toList.start
      _ <- subscribed.get
      _ <- IO.sleep(10.millis)
      log = Stream.emits(
        List(
          entry("gone", 1L, 0L),
          KafkaConfigStore.LogRecord(key.render, None, 1L),
          KafkaConfigStore.LogRecord(key.render, None, 2L),
          KafkaConfigStore.LogRecord(unseen.render, None, 3L)
        )
      )
      _ <- KafkaConfigStore
        .replay[IO](fakeLog(4L, log), state, changes, crypto, "__kui_config", 4L, 30.seconds, logger)
      afterDelete <- state.get
      recreateLog = Stream.emit(entry("gone", afterDelete.nextVersion(key), 4L))
      _ <- KafkaConfigStore.follow[IO](fakeLog(5L, recreateLog), state, changes, crypto, None, logger)
      afterRecreate <- state.get
      _ <- changes.close
      observed <- subscriber.joinWithNever
    } yield (afterDelete, afterRecreate, observed)

    TestControl.executeEmbed(test).map { (afterDelete, afterRecreate, observed) =>
      assertEquals(afterDelete.get(key), None)
      assertEquals(afterDelete.nextVersion(key), 3L)
      assertEquals(afterDelete.lastAppliedOffset, 3L)
      assertEquals(afterDelete.get(unseen), None)
      assertEquals(afterRecreate.get(key).map(_.version), Some(3L))
      assertEquals(
        observed,
        List(
          StoreChange.Upserted(StoreRecord(1, key, 1L, at, "test", deleted = false, Json.obj())),
          StoreChange.Deleted(key, 2L, Instant.EPOCH),
          StoreChange.Upserted(StoreRecord(1, key, 3L, at, "test", deleted = false, Json.obj()))
        )
      )
    }
  }

  test("compactedReplayAcceptsBaselineVersionAboveOneAndEnforcesStrictLiveTail") {
    val compactedKey = StoreKey(StoreSection.Cluster, "compacted")
    val liveGapKey = StoreKey(StoreSection.Cluster, "live-gap")
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      replayLog = Stream.emits(
        List(
          entry("compacted", 5L, 10L),
          entry("compacted", 5L, 11L),
          entry("compacted", 6L, 12L)
        )
      )
      _ <- KafkaConfigStore
        .replay[IO](fakeLog(13L, replayLog), state, changes, crypto, "__kui_config", 13L, 30.seconds, logger)
      afterReplay <- state.get
      tailLog = Stream.emits(
        List(
          entry("compacted", 7L, 13L),
          entry("live-gap", 3L, 14L)
        )
      )
      _ <- KafkaConfigStore.follow[IO](fakeLog(15L, tailLog), state, changes, crypto, None, logger)
      afterFollow <- state.get
    } yield (afterReplay, afterFollow)

    TestControl.executeEmbed(test).map { (afterReplay, afterFollow) =>
      assertEquals(afterReplay.get(compactedKey).map(_.version), Some(6L))
      assertEquals(afterReplay.nextVersion(compactedKey), 7L)
      assertEquals(afterReplay.outcomeAt(11L), Some(StoreApplied.Ignored(compactedKey, 5L, 6L)))
      assertEquals(afterFollow.get(compactedKey).map(_.version), Some(7L))
      assertEquals(afterFollow.get(liveGapKey), None)
      assertEquals(afterFollow.outcomeAt(14L), Some(StoreApplied.Ignored(liveGapKey, 3L, 1L)))
    }
  }

  test("aStalledSubscriberReceivesDesynchronizedWithoutBlockingFollowerOrShutdown") {
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](maxQueued = 4)
      waiter <- WriteWaiter.create[IO]
      subscribed <- Deferred[IO, Unit]
      unblockSubscriber <- Deferred[IO, Unit]
      // Subscribe and immediately stall before consuming any published changes.
      subscriber <- (Stream.eval(subscribed.complete(()).void).drain ++
        changes.subscribe.evalTap(_ => unblockSubscriber.get)).compile.toList.start
      _ <- subscribed.get
      // Give the subscriber fiber a turn to register on `changes.subscribe`.
      _ <- IO.sleep(10.millis)
      records = Stream.emits((0 until 10).toList.map(i => entry(s"c$i", 1L, i.toLong)))
      // Follower must complete all 10 records and wake `waiter` without stalling on the slow subscriber.
      _ <- KafkaConfigStore
        .follow[IO](fakeLog(10L, records), state, changes, crypto, Some(waiter), logger)
        .timeout(2.seconds)
      waiterResult <- waiter.await(9L, 1.second)
      // Closing the hub must also complete immediately without waiting for the stalled subscriber.
      _ <- changes.close.timeout(1.second)
      _ <- unblockSubscriber.complete(())
      observed <- subscriber.joinWithNever.timeout(2.seconds)
      finalState <- state.get
    } yield (waiterResult, observed, finalState)

    TestControl.executeEmbed(test).map { (waiterResult, observed, finalState) =>
      assertEquals(waiterResult, Right(()))
      assertEquals(finalState.lastAppliedOffset, 9L)
      assertEquals(finalState.records.size, 10)
      observed.headOption match {
        case Some(StoreChange.Desynchronized(missed)) => assertEquals(missed, 6L)
        case other => fail(s"expected leading Desynchronized(6), got $other (all: $observed)")
      }
      val tailKeys = observed.drop(1).flatMap(_.keyOption.map(_.id))
      assertEquals(tailKeys, List("c6", "c7", "c8", "c9"))
    }
  }

  test("followerRecoversFromTransientFailureRestoringHealthAndWriteWaiter") {
    val test = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(0L, Instant.EPOCH, Nil))
      resumeCalls <- Ref.of[IO, Int](0)
      resumeOffsets <- Ref.of[IO, List[Long]](Nil)
      allowRecovery <- Deferred[IO, Unit]
      recoveredGate <- Deferred[IO, Unit]
      emitNext <- Deferred[IO, Unit]
      firstAttempt <- Ref.of[IO, Boolean](true)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(1L)
        def resumeFrom(nextOffset: Long): IO[Long] =
          for {
            _ <- resumeOffsets.update(_ :+ nextOffset)
            n <- resumeCalls.updateAndGet(_ + 1)
            _ <- if n == 1 then allowRecovery.get else IO.unit
            end <-
              if n == 1 then
                IO.raiseError[Long](new org.apache.kafka.common.errors.DisconnectException("still down"))
              else IO.pure(2L)
          } yield end
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(firstAttempt.getAndSet(false)).flatMap { isFirst =>
            if isFirst then
              Stream.emit(entry("c0", 1L, 0L)) ++
                Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("broker blip"))
            else
              Stream.eval(recoveredGate.complete(()).void).drain ++
                Stream.eval(emitNext.get).as(entry("c1", 1L, 1L)) ++
                Stream.never[IO]
          }
      }
      policy = StoreRetryPolicy(1.second, 4.seconds, 0.0)
      fiber <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger, policy)
        .start
      // Wait for initial failure to mark Degraded and fail WriteWaiter.
      _ <- IO.sleep(100.millis)
      degradedHealth <- health.get
      // A writer arriving while the follower is down must be refused *immediately*, by the follower's
      // sticky `waiter.fail`, not by waiting out its own timeout. The timeout is an hour of virtual time and
      // the elapsed time is measured, so a `WriteTimeout` cannot pass for the fail-fast path.
      rejectStartedAt <- IO.monotonic
      rejectedWhileDegraded <- waiter.await(1L, 1.hour)
      rejectElapsed <- IO.monotonic.map(_ - rejectStartedAt)
      // Allow retries to proceed through one failed resumeFrom and then a healthy resumeFrom.
      _ <- allowRecovery.complete(())
      _ <- recoveredGate.get
      // An idle resume stays degraded until it either applies a record or survives the stability window.
      _ <- IO.sleep(policy.initialDelay + 1.milli)
      recoveredHealth <- health.get
      // Now a writer can park on offset 1 and be woken once the recovered follower applies it.
      waitingWriter <- waiter.await(1L, 10.seconds).start
      _ <- IO.sleep(100.millis)
      _ <- emitNext.complete(())
      writerAfterRecovery <- waitingWriter.joinWithNever.timeout(2.seconds)
      // Cancelling the follower on shutdown must fail any newly parked writer promptly.
      shutdownWriter <- waiter.await(99L, 1.hour).start
      _ <- IO.sleep(100.millis)
      _ <- fiber.cancel
      writerOnShutdown <- shutdownWriter.joinWithNever.timeout(1.second)
      seeks <- resumeOffsets.get
    } yield (
      degradedHealth,
      rejectedWhileDegraded,
      rejectElapsed,
      recoveredHealth,
      writerAfterRecovery,
      writerOnShutdown,
      seeks
    )

    TestControl.executeEmbed(test).map {
      (
          degradedHealth,
          rejectedWhileDegraded,
          rejectElapsed,
          recoveredHealth,
          writerAfterRecovery,
          writerOnShutdown,
          seeks
      ) =>
        assert(!degradedHealth.writable, s"expected Degraded, got $degradedHealth")
        // `DisconnectException` is classified as "connection refused"; the bootstrap servers are the ones
        // passed to `followForever` above.
        assertEquals(
          rejectedWhileDegraded,
          Left(StoreError.Unreachable("kafka:9092", "connection refused")),
          "a writer arriving while the follower is down must be refused by the follower's own failure"
        )
        assertEquals(rejectElapsed, Duration.Zero, "the refusal waited instead of failing fast")
        assert(recoveredHealth.writable, s"expected Healthy after recovery, got $recoveredHealth")
        assertEquals(writerAfterRecovery, Right(()))
        assertEquals(
          writerOnShutdown,
          Left(StoreError.Unreachable("kafka:9092", "the store is closing")),
          "cancelling the follower must fail a parked writer with the closing reason"
        )
        assertEquals(seeks, List(1L, 1L))
    }
  }

  test("replayToFollowHandoffSeeksBackSoOverFetchedRecordsAreNotDropped") {
    // Mimics fs2-kafka's consumer cursor advancing to the end of a poll chunk (0..4) even though
    // `replay`'s `takeThrough` stopped after offset 2. Without `seekAfterReplay`, offsets 3 and 4
    // would be permanently skipped when `follow` starts.
    val allRecords = (0 until 5).toList.map(i => entry(s"c$i", 1L, i.toLong))
    val test = for {
      cursor <- Ref.of[IO, Int](0)
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(3L)
        def resumeFrom(nextOffset: Long): IO[Long] =
          cursor.set(nextOffset.toInt).as(allRecords.size.toLong)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(cursor.getAndSet(allRecords.size)).flatMap { start =>
            Stream.chunk(Chunk.from(allRecords.drop(start)))
          }
      }
      _ <- KafkaConfigStore.replay[IO](log, state, changes, crypto, "__kui_config", 3L, 30.seconds, logger)
      afterReplay <- state.get
      _ <- KafkaConfigStore.seekAfterReplay[IO](log, state, "__kui_config", 3L, 30.seconds, logger)
      _ <- KafkaConfigStore.follow[IO](log, state, changes, crypto, None, logger)
      afterFollow <- state.get
    } yield (afterReplay, afterFollow)

    TestControl.executeEmbed(test).map { (afterReplay, afterFollow) =>
      assertEquals(afterReplay.lastAppliedOffset, 2L)
      assertEquals(afterReplay.records.size, 3)
      assertEquals(afterFollow.lastAppliedOffset, 4L)
      assertEquals(afterFollow.records.size, 5)
      assertEquals(
        (0 until 5).toList.forall(i => afterFollow.get(StoreKey(StoreSection.Cluster, s"c$i")).isDefined),
        true
      )
    }
  }

  test("midChunkFollowerFailureSeeksToLastAppliedPlusOneOnRetry") {
    val allRecords = (0 until 4).toList.map(i => entry(s"k$i", 1L, i.toLong))
    val test = for {
      cursor <- Ref.of[IO, Int](0)
      failedOnce <- Ref.of[IO, Boolean](false)
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(allRecords.size.toLong)
        def resumeFrom(nextOffset: Long): IO[Long] =
          cursor.set(nextOffset.toInt).as(allRecords.size.toLong)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval((cursor.getAndSet(allRecords.size), failedOnce.getAndSet(true)).tupled).flatMap {
            (start, alreadyFailed) =>
              val remaining = allRecords.drop(start)
              if !alreadyFailed then
                // Emit offset 0 then fail while cursor has already jumped to 4.
                Stream.emits(remaining.take(1)) ++
                  Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("mid-chunk"))
              else Stream.emits(remaining)
          }
      }
      policy = StoreRetryPolicy(1.second, 2.seconds, 0.0)
      _ <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger, policy)
      finalState <- state.get
    } yield finalState

    TestControl.executeEmbed(test).map { finalState =>
      assertEquals(finalState.lastAppliedOffset, 3L)
      assertEquals(finalState.records.size, 4)
      assertEquals(
        (0 until 4).toList.forall(i => finalState.get(StoreKey(StoreSection.Cluster, s"k$i")).isDefined),
        true
      )
    }
  }

  test("prepareFailsWithReplayTimeoutWhenEndOffsetHangs") {
    val hangingLog = new KafkaConfigStore.StoreLog[IO] {
      def beginningOffset: IO[Long] = IO.pure(0L)
      def endOffset: IO[Long] = IO.never
      def resumeFrom(nextOffset: Long): IO[Long] = IO.never
      def records: Stream[IO, KafkaConfigStore.LogRecord] = Stream.never[IO]
    }
    val test = KafkaConfigStore.prepare[IO](hangingLog, "__kui_config", 15.seconds, logger).attempt
    TestControl.executeEmbed(test).map {
      case Left(failure: StoreFailure) =>
        failure.error match {
          case StoreError.ReplayTimeout(topic, reached, endOffset, afterMs) =>
            assertEquals(topic, "__kui_config")
            assertEquals(reached, -1L)
            assertEquals(endOffset, -1L)
            assertEquals(afterMs, 15000L)
          case other => fail(s"expected ReplayTimeout, got $other")
        }
      case other => fail(s"expected StoreFailure(ReplayTimeout), got $other")
    }
  }

  test("nullKeyDeserializesToEmptyStringAndIsIsolatedDuringReplay") {
    val deserializer = StoreClients.keyDeserializer[IO]
    val validBytes = "cluster/prod".getBytes(StandardCharsets.UTF_8)
    for {
      fromNull <- deserializer.deserialize("__kui_config", Headers.empty, null)
      fromValid <- deserializer.deserialize("__kui_config", Headers.empty, validBytes)
      replayed <- TestControl.executeEmbed(
        run(
          3L,
          Stream.emits(
            List(
              entry("first", 1L, 0L),
              KafkaConfigStore.LogRecord(fromNull, Some("""{"envelopeVersion":1}"""), 1L),
              entry("second", 1L, 2L)
            )
          )
        )
      )
    } yield {
      assertEquals(fromNull, "")
      assertEquals(fromValid, "cluster/prod")
      assert(replayed._1.isRight, replayed._1.toString)
      val state = replayed._2
      assertEquals(state.lastAppliedOffset, 2L)
      assertEquals(state.get(StoreKey(StoreSection.Cluster, "first")).map(_.version), Some(1L))
      assertEquals(state.get(StoreKey(StoreSection.Cluster, "second")).map(_.version), Some(1L))
      assertEquals(state.unreadableKeys, List(StoreKey(StoreSection.Other("unparseable"), "key")))
    }
  }

  test("storeClientTimeoutDefaultsPreserveUserOverridesAndKafkaProducerInvariant") {
    val defaultProducer = StoreClients.producerTimeoutDefaults(Map.empty, 10.seconds)
    assertEquals(defaultProducer("max.block.ms"), "10000")
    assertEquals(defaultProducer("request.timeout.ms"), "9995")
    assertEquals(defaultProducer("delivery.timeout.ms"), "10000")

    val customLinger = StoreClients.producerTimeoutDefaults(Map("linger.ms" -> "100"), 10.seconds)
    assertEquals(customLinger("request.timeout.ms"), "9900")
    assertEquals(customLinger("delivery.timeout.ms"), "10000")

    val customRequest = StoreClients.producerTimeoutDefaults(Map("request.timeout.ms" -> "30000"), 10.seconds)
    assertEquals(customRequest("request.timeout.ms"), "30000")
    assert(customRequest("delivery.timeout.ms").toLong >= 30005L, customRequest.toString)

    val customDelivery =
      StoreClients.producerTimeoutDefaults(Map("delivery.timeout.ms" -> "5000"), 10.seconds)
    assertEquals(customDelivery("delivery.timeout.ms"), "5000")
    assert(customDelivery("request.timeout.ms").toLong + 5L <= 5000L, customDelivery.toString)

    val explicitAll = StoreClients.producerTimeoutDefaults(
      Map("max.block.ms" -> "2000", "request.timeout.ms" -> "3000", "delivery.timeout.ms" -> "4000"),
      10.seconds
    )
    assertEquals(explicitAll("max.block.ms"), "2000")
    assertEquals(explicitAll("request.timeout.ms"), "3000")
    assertEquals(explicitAll("delivery.timeout.ms"), "4000")

    val defaultAdmin = StoreClients.adminTimeoutDefaults(Map.empty, 15.seconds)
    assertEquals(defaultAdmin("request.timeout.ms"), "15000")
    assertEquals(defaultAdmin("default.api.timeout.ms"), "15000")

    val customAdmin = StoreClients.adminTimeoutDefaults(Map("request.timeout.ms" -> "45000"), 15.seconds)
    assertEquals(customAdmin("request.timeout.ms"), "45000")
    assertEquals(customAdmin("default.api.timeout.ms"), "45000")

    val defaultConsumer = StoreClients.consumerTimeoutDefaults(Map.empty, 15.seconds)
    assertEquals(defaultConsumer("request.timeout.ms"), "15000")
    assertEquals(defaultConsumer("default.api.timeout.ms"), "15000")

    val customConsumerRequest =
      StoreClients.consumerTimeoutDefaults(Map("request.timeout.ms" -> "45000"), 15.seconds)
    assertEquals(customConsumerRequest("request.timeout.ms"), "45000")
    assertEquals(customConsumerRequest("default.api.timeout.ms"), "45000")

    val customConsumerApi =
      StoreClients.consumerTimeoutDefaults(Map("default.api.timeout.ms" -> "5000"), 15.seconds)
    assertEquals(customConsumerApi("request.timeout.ms"), "5000")
    assertEquals(customConsumerApi("default.api.timeout.ms"), "5000")

    val explicitConsumer = StoreClients.consumerTimeoutDefaults(
      Map("request.timeout.ms" -> "3000", "default.api.timeout.ms" -> "8000"),
      15.seconds
    )
    assertEquals(explicitConsumer("request.timeout.ms"), "3000")
    assertEquals(explicitConsumer("default.api.timeout.ms"), "8000")
  }

  test("writableWriteTimesOutAndIsCancelableWhenProducerAckHangs") {
    val hangingWriter = new KafkaConfigStore.StoreWriter[IO] {
      def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
        IO.pure(IO.never)
    }

    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        hangingWriter,
        crypto,
        "__kui_config",
        7.seconds,
        logger
      )
      timed <- store.put(StoreKey(StoreSection.Cluster, "c1"), Json.obj(), None, "tester").timed
      started <- Deferred[IO, Unit]
      cancelableWriter = new KafkaConfigStore.StoreWriter[IO] {
        def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
          IO.pure(started.complete(()) *> IO.never)
      }
      cancelStore = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        cancelableWriter,
        crypto,
        "__kui_config",
        30.seconds,
        logger
      )
      fiber <- cancelStore.put(StoreKey(StoreSection.Cluster, "c2"), Json.obj(), None, "tester").start
      _ <- started.get
      cancelTimed <- fiber.cancel.timed
    } yield (timed, cancelTimed._1)

    TestControl.executeEmbed(program).map { case ((elapsed, result), cancelElapsed) =>
      assertEquals(elapsed, 7.seconds)
      assertEquals(cancelElapsed, Duration.Zero)
      result match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.StoreUnavailable)
          assert(error.message.contains("connection timed out"), error.message)
        case Right(record) => fail(s"expected producer timeout error, got $record")
      }
    }
  }

  test("writableWriteBudgetsProduceAndReadbackWithinTotalWriteTimeout") {
    val slowAckWriter = new KafkaConfigStore.StoreWriter[IO] {
      def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
        IO.pure(IO.sleep(6.seconds).as(5L))
    }

    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        slowAckWriter,
        crypto,
        "__kui_config",
        10.seconds,
        logger
      )
      timed <- store.put(StoreKey(StoreSection.Cluster, "slow"), Json.obj(), None, "tester").timed
    } yield timed

    TestControl.executeEmbed(program).map { case (elapsed, result) =>
      // 6s in produce ack + 4s remaining in waiter.await = 10s total, not 16s.
      assertEquals(elapsed, 10.seconds)
      result match {
        case Left(error) => assertEquals(error.code, ErrorCode.Timeout)
        case Right(record) => fail(s"expected readback timeout, got $record")
      }
    }
  }

  test("followForeverTimesOutHungResumeFromAndClassifiesAsConnectionTimedOut") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      resumeAttempts <- Ref.of[IO, Int](0)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(0L)
        def resumeFrom(nextOffset: Long): IO[Long] =
          resumeAttempts.update(_ + 1) *> IO.never
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("lost"))
      }
      policy = StoreRetryPolicy(1.second, 8.seconds, 0.0)
      fiber <- KafkaConfigStore
        .followForever[IO](
          log,
          state,
          changes,
          crypto,
          waiter,
          health,
          "kafka:9092",
          logger,
          policy,
          resumeTimeout = 5.seconds
        )
        .start
      // Initial fail at 0s -> 1s sleep -> resumeFrom hangs 5s -> fails at 6s -> 2s sleep -> second resumeFrom at 8s.
      _ <- IO.sleep(6500.millis)
      rejectedAfterResumeTimeout <- waiter.await(0L, 1.minute)
      _ <- IO.sleep(2.seconds)
      attempts <- resumeAttempts.get
      _ <- fiber.cancel
    } yield (rejectedAfterResumeTimeout, attempts)

    TestControl.executeEmbed(program).map { case (rejectedAfterResumeTimeout, attempts) =>
      assertEquals(
        rejectedAfterResumeTimeout,
        Left(StoreError.Unreachable("kafka:9092", "connection timed out"))
      )
      assertEquals(attempts, 2)
    }
  }

  test("followForeverDoesNotResetBackoffOrFlapDegradedSinceOnImmediateFetchFailures") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      resumeTimestamps <- Ref.of[IO, List[FiniteDuration]](Nil)
      observedHealth <- Ref.of[IO, List[StoreHealth]](Nil)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(0L)
        def resumeFrom(nextOffset: Long): IO[Long] =
          for {
            now <- IO.monotonic
            _ <- resumeTimestamps.update(_ :+ now)
            h <- health.get
            _ <- observedHealth.update(_ :+ h)
          } yield 0L
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("fetch denied"))
      }
      policy = StoreRetryPolicy(1.second, 8.seconds, 0.0)
      fiber <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger, policy)
        .start
      // Attempts at t=0s (initial), t=1s (+1s), t=3s (+2s), t=7s (+4s), t=15s (+8s).
      _ <- IO.sleep(100.millis)
      initialHealth <- health.get
      _ <- IO.sleep(15.seconds)
      finalHealth <- health.get
      _ <- fiber.cancel
      timestamps <- resumeTimestamps.get
      healthDuringResumes <- observedHealth.get
    } yield (initialHealth, finalHealth, timestamps, healthDuringResumes)

    TestControl.executeEmbed(program).map {
      case (initialHealth, finalHealth, timestamps, healthDuringResumes) =>
        val initialSince = initialHealth match {
          case StoreHealth.Degraded(_, since, _, _) => since
          case other => fail(s"expected initial Degraded, got $other")
        }
        val finalSince = finalHealth match {
          case StoreHealth.Degraded(_, since, _, _) => since
          case other => fail(s"expected final Degraded, got $other")
        }
        assertEquals(
          finalSince,
          initialSince,
          "Degraded.since must stay sticky across immediate fetch failures"
        )
        assert(
          healthDuringResumes.forall(!_.writable),
          s"health must never flap to Healthy before follow succeeds: $healthDuringResumes"
        )
        // Backoff must grow exponentially: 1s, +2s (=3s), +4s (=7s), +8s (=15s).
        assertEquals(timestamps, List(1.second, 3.seconds, 7.seconds, 15.seconds))
    }
  }

  test("followForeverRecoversImmediatelyWhenRecordAppliesBeforeStabilityWindow") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      firstAttempt <- Ref.of[IO, Boolean](true)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(1L)
        def resumeFrom(nextOffset: Long): IO[Long] = IO.pure(1L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(firstAttempt.getAndSet(false)).flatMap { isFirst =>
            if isFirst then
              Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("blip"))
            else Stream.eval(IO.sleep(50.millis).as(entry("recovered", 1L, 0L))) ++ Stream.never[IO]
          }
      }
      // Large initialDelay (5s) proves recovery happened via applied record at 5.05s, not the 5s window (10s).
      policy = StoreRetryPolicy(5.seconds, 30.seconds, 0.0)
      fiber <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger, policy)
        .start
      _ <- IO.sleep(5200.millis)
      recoveredHealth <- health.get
      _ <- fiber.cancel
    } yield recoveredHealth

    TestControl.executeEmbed(program).map { recoveredHealth =>
      assert(
        recoveredHealth.writable,
        s"expected immediate Healthy recovery after applying a record, got $recoveredHealth"
      )
    }
  }

  test("followForeverMarksHealthNonWritableAndRejectsPutBeforeProduceOnEof") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      produceCalls <- Ref.of[IO, Int](0)
      writer = new KafkaConfigStore.StoreWriter[IO] {
        def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
          produceCalls.update(_ + 1).as(IO.pure(0L))
      }
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        writer,
        crypto,
        "__kui_config",
        10.seconds,
        logger
      )
      // Stream terminates cleanly (EOF) as when the consumer is closed under the follower.
      _ <- KafkaConfigStore.followForever[IO](
        fakeLog(0L, Stream.empty),
        state,
        changes,
        crypto,
        waiter,
        health,
        "kafka:9092",
        logger
      )
      afterHealth <- store.health
      putResult <- store.put(StoreKey(StoreSection.Cluster, "c1"), Json.obj(), None, "tester")
      calls <- produceCalls.get
    } yield (afterHealth, putResult, calls)

    TestControl.executeEmbed(program).map { (afterHealth, putResult, calls) =>
      assert(!afterHealth.writable, s"expected non-writable health after follower EOF, got $afterHealth")
      assertEquals(calls, 0, "put must reject before calling writer.produceOne when store is closing")
      putResult match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.StoreUnavailable)
          assert(error.message.contains("the store is closing"), error.message)
        case Right(record) => fail(s"expected StoreUnavailable rejection, got $record")
      }
    }
  }

  test("followForeverMarksHealthNonWritableAndRejectsPutBeforeProduceOnCancel") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      started <- Deferred[IO, Unit]
      produceCalls <- Ref.of[IO, Int](0)
      writer = new KafkaConfigStore.StoreWriter[IO] {
        def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
          produceCalls.update(_ + 1).as(IO.pure(0L))
      }
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        writer,
        crypto,
        "__kui_config",
        10.seconds,
        logger
      )
      log = fakeLog(0L, Stream.eval(started.complete(()).void).drain ++ Stream.never[IO])
      fiber <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger)
        .start
      _ <- started.get
      _ <- fiber.cancel
      afterHealth <- store.health
      putResult <- store.put(StoreKey(StoreSection.Cluster, "c1"), Json.obj(), None, "tester")
      calls <- produceCalls.get
    } yield (afterHealth, putResult, calls)

    TestControl.executeEmbed(program).map { (afterHealth, putResult, calls) =>
      assert(!afterHealth.writable, s"expected non-writable health after follower cancel, got $afterHealth")
      assertEquals(calls, 0, "put must reject before calling writer.produceOne after follower cancel")
      putResult match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.StoreUnavailable)
          assert(error.message.contains("the store is closing"), error.message)
        case Right(record) => fail(s"expected StoreUnavailable rejection, got $record")
      }
    }
  }

  test("followResourceFinalizesHealthAndWaiterEvenWhenCanceledBeforeFollowerStarts") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      followerStarted <- Ref.of[IO, Boolean](false)
      produceCalls <- Ref.of[IO, Int](0)
      writer = new KafkaConfigStore.StoreWriter[IO] {
        def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
          produceCalls.update(_ + 1).as(IO.pure(0L))
      }
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        writer,
        crypto,
        "__kui_config",
        10.seconds,
        logger
      )
      log = fakeLog(0L, Stream.eval(followerStarted.set(true)).drain ++ Stream.never[IO])
      // Acquire and immediately release without yielding so the supervised follower is canceled
      // before entering `followLoop`'s `.guarantee`.
      _ <- KafkaConfigStore
        .followResource[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger)
        .use(_ => IO.unit)
      started <- followerStarted.get
      afterHealth <- store.health
      waiterOutcome <- waiter.await(0L, 1.hour).timed
      putResult <- store.put(StoreKey(StoreSection.Cluster, "c1"), Json.obj(), None, "tester")
      calls <- produceCalls.get
    } yield (started, afterHealth, waiterOutcome, putResult, calls)

    TestControl.executeEmbed(program).map { (started, afterHealth, waiterOutcome, putResult, calls) =>
      assertEquals(started, false, "expected resource release before supervised follower started")
      assert(!afterHealth.writable, s"expected non-writable health on cancel-before-start, got $afterHealth")
      assertEquals(waiterOutcome._1, Duration.Zero)
      assertEquals(waiterOutcome._2, Left(StoreError.Unreachable("kafka:9092", "the store is closing")))
      assertEquals(calls, 0, "put must reject before calling writer.produceOne")
      assertEquals(putResult.left.map(_.code), Left(ErrorCode.StoreUnavailable))
    }
  }

  test("followForeverRemainsDegradedWhenCanceledDuringRecoveredAttemptStabilityWindow") {
    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      firstAttempt <- Ref.of[IO, Boolean](true)
      secondEntered <- Deferred[IO, Unit]
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.pure(0L)
        def resumeFrom(nextOffset: Long): IO[Long] = IO.pure(0L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(firstAttempt.getAndSet(false)).flatMap { isFirst =>
            if isFirst then
              Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("lost"))
            else Stream.eval(secondEntered.complete(()).void).drain ++ Stream.never[IO]
          }
      }
      policy = StoreRetryPolicy(1.second, 4.seconds, 0.0)
      fiber <- KafkaConfigStore
        .followForever[IO](log, state, changes, crypto, waiter, health, "kafka:9092", logger, policy)
        .start
      _ <- secondEntered.get
      // Advance to the exact boundary of `stabilityWindow` and cancel while `runRecoveredAttempt` is active.
      _ <- IO.sleep(policy.initialDelay - 1.milli)
      _ <- fiber.cancel
      _ <- IO.sleep(5.seconds)
      finalHealth <- health.get
      waiterOutcome <- waiter.await(0L, 1.hour).timed
    } yield (finalHealth, waiterOutcome)

    TestControl.executeEmbed(program).map { (finalHealth, waiterOutcome) =>
      assert(!finalHealth.writable, s"expected Degraded after canceling recovery attempt, got $finalHealth")
      assertEquals(waiterOutcome._1, Duration.Zero)
      assertEquals(waiterOutcome._2, Left(StoreError.Unreachable("kafka:9092", "the store is closing")))
    }
  }

  test("storeChangeHubHandlesRepeatedOverflowsAndCanceledParkedSubscribers") {
    def upsert(i: Int): StoreChange = {
      val key = StoreKey(StoreSection.Cluster, s"c$i")
      StoreChange.Upserted(StoreRecord(1, key, 1L, at, "test", deleted = false, Json.obj()))
    }

    val program = for {
      hub <- StoreChangeHub.create[IO](maxQueued = 3)
      parkedSub <- hub.subscribe.compile.drain.start
      firstSeen <- Deferred[IO, Unit]
      unblock <- Deferred[IO, Unit]
      drainedFirst <- Deferred[IO, Unit]
      seen <- Ref.of[IO, List[StoreChange]](Nil)
      activeSub <- hub.subscribe
        .evalTap { change =>
          seen.update(_ :+ change) >> (change match {
            case StoreChange.Upserted(rec) if rec.key.id == "c0" =>
              firstSeen.complete(()).void >> unblock.get
            case StoreChange.Upserted(rec) if rec.key.id == "c5" =>
              drainedFirst.complete(()).void
            case _ => IO.unit
          })
        }
        .compile
        .drain
        .start
      _ <- IO.sleep(1.millisecond)
      // Cancel the parked subscriber while idle; activeSub must remain unaffected.
      _ <- parkedSub.cancel
      _ <- hub.publish(upsert(0))
      _ <- firstSeen.get
      // Overflow maxQueued=3 with 5 changes -> 2 missed, c3..c5 retained.
      _ <- (1 to 5).toList.traverse_(i => hub.publish(upsert(i)))
      _ <- unblock.complete(())
      _ <- drainedFirst.get
      // Next single publish without overflow must NOT emit another Desynchronized marker.
      _ <- hub.publish(upsert(6))
      _ <- hub.close
      _ <- activeSub.joinWithNever.timeout(2.seconds)
      observed <- seen.get
    } yield observed

    TestControl.executeEmbed(program).map { observed =>
      assertEquals(
        observed,
        List(
          upsert(0),
          StoreChange.Desynchronized(2L),
          upsert(3),
          upsert(4),
          upsert(5),
          upsert(6)
        )
      )
    }
  }

  test("malformedJsonRecordNeverLeaksPlaintextSecretIntoWarnLogsOrStoreState") {
    val canary = "kafka-store-jawn-secret-canary-54321"
    val malformed = KafkaConfigStore.LogRecord(
      "cluster/leaky",
      Some(
        s"""{"envelopeVersion":1,"key":"cluster/leaky","payload":{"password":{"$$secret":"$canary"}}, broken"""
      ),
      0L
    )

    val program = for {
      fakeLogger <- FakeStructuredLogger[IO]
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      _ <- KafkaConfigStore.replay[IO](
        fakeLog(1L, Stream.emit(malformed)),
        state,
        changes,
        crypto,
        "__kui_config",
        1L,
        10.seconds,
        fakeLogger
      )
      finalState <- state.get
      entries <- fakeLogger.entries
    } yield (finalState, entries)

    TestControl.executeEmbed(program).map { (finalState, entries) =>
      val key = StoreKey(StoreSection.Cluster, "leaky")
      assertEquals(finalState.unreadable.get(key), Some("it is not valid JSON"))
      val errorMessage = StoreError.MalformedRecord(key.render, finalState.unreadable(key)).message
      assert(!errorMessage.contains(canary), s"StoreError leaked canary: $errorMessage")
      val warns = entries.filter(_.level == "warn")
      assert(warns.exists(_.message.contains("it is not valid JSON")), warns.toString)
      assert(warns.forall(!_.message.contains(canary)), s"WARN log leaked canary: $warns")
    }
  }

  test("putRejectsPayloadContainingPreExistingCipherMarkerBeforeProducing") {
    val key = StoreKey(StoreSection.Cluster, "poison")
    val payload = Json.obj(
      "password" -> Json.obj(
        SecretJson.CipherField -> Json.obj(
          "alg" -> Json.fromString("AES-256-GCM"),
          "keyId" -> Json.fromString("k1"),
          "iv" -> Json.fromString("AAAAAAAAAAAAAAAA"),
          "ct" -> Json.fromString("AAAAAAAAAAAAAAAAAAAAAA==")
        )
      )
    )

    val program = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      waiter <- WriteWaiter.create[IO]
      health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
      produceCalls <- Ref.of[IO, Int](0)
      writer = new KafkaConfigStore.StoreWriter[IO] {
        def produceOne(topic: String, k: String, v: Option[String]): IO[IO[Long]] =
          produceCalls.update(_ + 1).as(IO.pure(0L))
      }
      store = KafkaConfigStore.writableWith[IO](
        state,
        changes,
        waiter,
        health,
        writer,
        crypto,
        "__kui_config",
        10.seconds,
        logger
      )
      result <- store.put(key, payload, None, "tester")
      calls <- produceCalls.get
    } yield (result, calls)

    TestControl.executeEmbed(program).map { (result, calls) =>
      assertEquals(calls, 0, "put must reject pre-existing $enc marker before calling writer.produceOne")
      result match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.StoreEnvelope)
          assert(error.message.contains("password"), error.message)
        case Right(record) => fail(s"expected Left(StoreEnvelope), got $record")
      }
    }
  }

  test("bootstrapReplayEnforcesOneTotalTimeoutBudgetAcrossPrepareReplayAndSeek") {
    // 1. Slow prepare (4s) + slow replay (4s) + hanging seek -> fails at 10s total, not 30s.
    val seekExceedsBudget = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.sleep(4.seconds).as(2L)
        def resumeFrom(nextOffset: Long): IO[Long] = IO.never
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(IO.sleep(2.seconds).as(entry("c0", 1L, 0L))) ++
            Stream.eval(IO.sleep(2.seconds).as(entry("c1", 1L, 1L))) ++
            Stream.never[IO]
      }
      timed <- KafkaConfigStore
        .bootstrapReplay[IO](log, state, changes, crypto, "__kui_config", 10.seconds, logger)
        .attempt
        .timed
    } yield timed

    // 2. Prepare consumes the entire 10s budget (9s endOffset + 1s post-prepare log) -> fails fast in
    // `remainingBudget` before replay or seek ever start, without racing `prepare`'s 10s timeout.
    val prepareConsumesAll = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      beginningCalls <- Ref.of[IO, Int](0)
      resumeCalls <- Ref.of[IO, Int](0)
      slowInfoLogger = new Logger[IO] {
        def error(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = IO.sleep(1.second)
        def debug(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.sleep(1.second)
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = beginningCalls.update(_ + 1).as(0L)
        def endOffset: IO[Long] = IO.sleep(9.seconds).as(2L)
        def resumeFrom(nextOffset: Long): IO[Long] = resumeCalls.update(_ + 1).as(2L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] = Stream.never[IO]
      }
      timed <- KafkaConfigStore
        .bootstrapReplay[IO](log, state, changes, crypto, "__kui_config", 10.seconds, slowInfoLogger)
        .attempt
        .timed
      begins <- beginningCalls.get
      resumes <- resumeCalls.get
    } yield (timed, begins, resumes)

    // 3. Prepare takes 6s, replay stalls after 1 record -> fails at 10s total without invoking seek.
    val replayExceedsRemaining = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      resumeCalls <- Ref.of[IO, Int](0)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.sleep(6.seconds).as(3L)
        def resumeFrom(nextOffset: Long): IO[Long] = resumeCalls.update(_ + 1).as(3L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.emit(entry("c0", 1L, 0L)) ++ Stream.never[IO]
      }
      timed <- KafkaConfigStore
        .bootstrapReplay[IO](log, state, changes, crypto, "__kui_config", 10.seconds, logger)
        .attempt
        .timed
      resumes <- resumeCalls.get
    } yield (timed, resumes)

    // 4. All three phases complete within budget (2s + 3s + 1s = 6s <= 10s).
    val withinBudget = for {
      state <- Ref.of[IO, StoreState](StoreState.empty)
      changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
      seeks <- Ref.of[IO, List[Long]](Nil)
      log = new KafkaConfigStore.StoreLog[IO] {
        def beginningOffset: IO[Long] = IO.pure(0L)
        def endOffset: IO[Long] = IO.sleep(2.seconds).as(2L)
        def resumeFrom(nextOffset: Long): IO[Long] =
          IO.sleep(1.second) *> seeks.update(_ :+ nextOffset).as(2L)
        def records: Stream[IO, KafkaConfigStore.LogRecord] =
          Stream.eval(IO.sleep(3.seconds).as(entry("c0", 1L, 0L))) ++
            Stream.emit(entry("c1", 1L, 1L)) ++
            Stream.never[IO]
      }
      timed <- KafkaConfigStore
        .bootstrapReplay[IO](log, state, changes, crypto, "__kui_config", 10.seconds, logger)
        .timed
      finalState <- state.get
      recordedSeeks <- seeks.get
    } yield (timed, finalState, recordedSeeks)

    for {
      res1 <- TestControl.executeEmbed(seekExceedsBudget)
      res2 <- TestControl.executeEmbed(prepareConsumesAll)
      res3 <- TestControl.executeEmbed(replayExceedsRemaining)
      res4 <- TestControl.executeEmbed(withinBudget)
    } yield {
      assertEquals(res1._1, 10.seconds)
      res1._2 match {
        case Left(failure: StoreFailure) =>
          assertEquals(failure.error, StoreError.ReplayTimeout("__kui_config", 1L, 2L, 10000L))
        case other => fail(s"expected ReplayTimeout during seek, got $other")
      }

      assertEquals(res2._1._1, 10.seconds)
      assertEquals(res2._2, 0, "replay must not start once prepare consumed the entire budget")
      assertEquals(res2._3, 0, "seek must not start once prepare consumed the entire budget")
      res2._1._2 match {
        case Left(failure: StoreFailure) =>
          assertEquals(failure.error, StoreError.ReplayTimeout("__kui_config", -1L, 2L, 10000L))
        case other => fail(s"expected fast ReplayTimeout after prepare, got $other")
      }

      assertEquals(res3._1._1, 10.seconds)
      assertEquals(res3._2, 0, "seek must not start after replay timed out")
      res3._1._2 match {
        case Left(failure: StoreFailure) =>
          assertEquals(failure.error, StoreError.ReplayTimeout("__kui_config", 0L, 3L, 10000L))
        case other => fail(s"expected ReplayTimeout during replay, got $other")
      }

      assertEquals(res4._1._1, 6.seconds)
      assertEquals(res4._1._2, 2L)
      assertEquals(res4._2.lastAppliedOffset, 1L)
      assertEquals(res4._2.records.size, 2)
      assertEquals(res4._3, List(2L))
    }
  }

  test("failingLoggerNeverFailsCommittedWritesMasksTypedErrorsOrStrandsWriteWaiter") {
    def brokenLogger(action: => IO[Unit]): Logger[IO] =
      new Logger[IO] {
        def error(message: => String): IO[Unit] = action
        def warn(message: => String): IO[Unit] = action
        def info(message: => String): IO[Unit] = action
        def debug(message: => String): IO[Unit] = action
        def trace(message: => String): IO[Unit] = action
        def error(t: Throwable)(message: => String): IO[Unit] = action
        def warn(t: Throwable)(message: => String): IO[Unit] = action
        def info(t: Throwable)(message: => String): IO[Unit] = action
        def debug(t: Throwable)(message: => String): IO[Unit] = action
        def trace(t: Throwable)(message: => String): IO[Unit] = action
      }

    val loggers = List(
      "raised" -> brokenLogger(IO.raiseError(new RuntimeException("logger raised"))),
      "sync-throw" -> brokenLogger(throw new IllegalStateException("logger threw synchronously"))
    )

    loggers.traverse_ { case (label, badLogger) =>
      val program = for {
        state <- Ref.of[IO, StoreState](StoreState.empty)
        changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
        waiter <- WriteWaiter.create[IO]
        health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
        nextOffset <- Ref.of[IO, Long](0L)
        producedQueue <- cats.effect.std.Queue.unbounded[IO, KafkaConfigStore.LogRecord]
        writer = new KafkaConfigStore.StoreWriter[IO] {
          def produceOne(topic: String, key: String, value: Option[String]): IO[IO[Long]] =
            nextOffset.getAndUpdate(_ + 1L).flatMap { off =>
              producedQueue.offer(KafkaConfigStore.LogRecord(key, value, off)).as(IO.pure(off))
            }
        }
        store = KafkaConfigStore.writableWith[IO](
          state,
          changes,
          waiter,
          health,
          writer,
          crypto,
          "__kui_config",
          2.seconds,
          badLogger
        )

        // 1. Replay (empty, compacted, non-empty) + replay timeout with broken logger.
        _ <- KafkaConfigStore.bootstrapReplay[IO](
          fakeLog(0L, Stream.empty),
          state,
          changes,
          crypto,
          "__kui_config",
          5.seconds,
          badLogger
        )
        _ <- KafkaConfigStore.bootstrapReplay[IO](
          fakeLog(5L, Stream.never[IO], beginning = 5L),
          state,
          changes,
          crypto,
          "__kui_config",
          5.seconds,
          badLogger
        )
        replayTimedOut <- KafkaConfigStore
          .bootstrapReplay[IO](
            fakeLog(5L, Stream.never[IO], beginning = 0L),
            state,
            changes,
            crypto,
            "__kui_config",
            1.second,
            badLogger
          )
          .attempt

        // 2. Live follower processing accepted, ignored, tombstone (accepted & ignored), unreadable, and transient failure/recovery.
        failedOnce <- Ref.of[IO, Boolean](false)
        liveLog = new KafkaConfigStore.StoreLog[IO] {
          def beginningOffset: IO[Long] = IO.pure(0L)
          def endOffset: IO[Long] = IO.pure(0L)
          def resumeFrom(next: Long): IO[Long] = IO.pure(next)
          def records: Stream[IO, KafkaConfigStore.LogRecord] =
            Stream.eval(failedOnce.getAndSet(true)).flatMap { alreadyFailed =>
              if !alreadyFailed then
                Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("transient"))
              else Stream.fromQueueUnterminated(producedQueue)
            }
        }
        follower <- KafkaConfigStore
          .followForever[IO](
            liveLog,
            state,
            changes,
            crypto,
            waiter,
            health,
            "kafka:9092",
            badLogger,
            StoreRetryPolicy(50.millis, 100.millis, 0.0)
          )
          .start
        // Immediately after failure, store is degraded -> rejection must return typed Left(StoreUnavailable).
        _ <- IO.sleep(10.millis)
        degradedPut <- store.put(StoreKey(StoreSection.Cluster, "deg"), Json.obj(), None, "tester")
        // Wait for recovery stability window -> store returns to Healthy.
        _ <- IO.sleep(200.millis)

        // 3. Committed `put` succeeds (both `applyDecoded` and `StoreApplied.Accepted` log calls fail safely).
        key = StoreKey(StoreSection.Cluster, "c1")
        committedPut <- store.put(key, Json.obj("ok" -> Json.fromBoolean(true)), None, "tester")

        // 4. Precheck conflict on `put` and `delete` returns typed Left(ConfigVersionConflict).
        precheckPutConflict <- store.put(key, Json.obj(), Some(99L), "tester")
        precheckDeleteConflict <- store.delete(key, 99L, "tester")

        // 5. Readback conflict (`StoreApplied.Ignored`) via colliding offset returns typed Left(ConfigVersionConflict).
        conflictWriter = new KafkaConfigStore.StoreWriter[IO] {
          def produceOne(topic: String, k: String, v: Option[String]): IO[IO[Long]] =
            nextOffset.getAndUpdate(_ + 1L).flatMap { off =>
              // Enqueue an earlier record at `off` and our colliding version 2 at `off + 1`? Simpler:
              // enqueue a record with version 1 (already applied) at `off` so `applyDecoded` marks it Ignored.
              val stale = StoreRecord(1, key, 1L, at, "rival", deleted = false, Json.obj())
              producedQueue
                .offer(KafkaConfigStore.LogRecord(key.render, Some(stale.asJson.noSpaces), off))
                .as(IO.pure(off))
            }
        }
        conflictStore = KafkaConfigStore.writableWith[IO](
          state,
          changes,
          waiter,
          health,
          conflictWriter,
          crypto,
          "__kui_config",
          2.seconds,
          badLogger
        )
        readbackConflict <- conflictStore.put(key, Json.obj(), Some(1L), "tester")

        // 6. Exercise physical tombstones (accepted & ignored) and unreadable record through `applyDecoded`
        // and ensure `WriteWaiter` still advances past them.
        tombOffset1 <- nextOffset.getAndUpdate(_ + 1L)
        tombOffset2 <- nextOffset.getAndUpdate(_ + 1L)
        badOffset <- nextOffset.getAndUpdate(_ + 1L)
        _ <- producedQueue.offer(KafkaConfigStore.LogRecord(key.render, None, tombOffset1))
        _ <- producedQueue.offer(KafkaConfigStore.LogRecord(key.render, None, tombOffset2))
        _ <- producedQueue.offer(KafkaConfigStore.LogRecord("cluster/bad", Some("{not json"), badOffset))
        waiterAdvanced <- waiter.await(badOffset, 2.seconds)

        // 7. Readback timeout returns typed Left(Timeout).
        stalledWriter = new KafkaConfigStore.StoreWriter[IO] {
          def produceOne(topic: String, k: String, v: Option[String]): IO[IO[Long]] =
            IO.pure(IO.pure(999L))
        }
        timeoutStore = KafkaConfigStore.writableWith[IO](
          state,
          changes,
          waiter,
          health,
          stalledWriter,
          crypto,
          "__kui_config",
          500.millis,
          badLogger
        )
        writeTimedOut <- timeoutStore.put(StoreKey(StoreSection.Cluster, "t"), Json.obj(), None, "tester")

        // 8. ReadOnly health rejection returns typed Left(ConfigStore.notConfigured).
        roHealth <- StoreHealthRef.of[IO](StoreHealth.ReadOnly("ro", Nil))
        roStore = KafkaConfigStore.writableWith[IO](
          state,
          changes,
          waiter,
          roHealth,
          writer,
          crypto,
          "__kui_config",
          2.seconds,
          badLogger
        )
        roPut <- roStore.put(StoreKey(StoreSection.Cluster, "ro"), Json.obj(), None, "tester")

        _ <- follower.cancel
      } yield (
        replayTimedOut,
        degradedPut,
        committedPut,
        precheckPutConflict,
        precheckDeleteConflict,
        readbackConflict,
        waiterAdvanced,
        writeTimedOut,
        roPut
      )

      TestControl.executeEmbed(program).map {
        case (
              replayTimedOut,
              degradedPut,
              committedPut,
              precheckPutConflict,
              precheckDeleteConflict,
              readbackConflict,
              waiterAdvanced,
              writeTimedOut,
              roPut
            ) =>
          assert(
            replayTimedOut.left.exists {
              case f: StoreFailure => f.error.code == ErrorCode.StoreReplayTimeout
              case _ => false
            },
            s"[$label] expected StoreReplayTimeout, got $replayTimedOut"
          )
          assertEquals(degradedPut.left.map(_.code), Left(ErrorCode.StoreUnavailable), clue = label)
          assert(committedPut.isRight, s"[$label] committed put failed: $committedPut")
          assertEquals(
            precheckPutConflict.left.map(_.code),
            Left(ErrorCode.ConfigVersionConflict),
            clue = label
          )
          assertEquals(
            precheckDeleteConflict.left.map(_.code),
            Left(ErrorCode.ConfigVersionConflict),
            clue = label
          )
          assertEquals(
            readbackConflict.left.map(_.code),
            Left(ErrorCode.ConfigVersionConflict),
            clue = label
          )
          assertEquals(waiterAdvanced, Right(()), clue = label)
          assertEquals(writeTimedOut.left.map(_.code), Left(ErrorCode.Timeout), clue = label)
          assertEquals(roPut, Left(ConfigStore.notConfigured), clue = label)
      }
    }
  }

  test("storeFollowerUsesInjectedJitterGeneratorDeterministically") {
    val policy = StoreRetryPolicy(initialDelay = 1.second, maxDelay = 8.seconds, jitter = 0.2)

    def measureFirstRetryDelay(jitterSample: Double): IO[FiniteDuration] =
      for {
        state <- Ref.of[IO, StoreState](StoreState.empty)
        changes <- KafkaConfigStore.ChangeHub.create[IO](KafkaConfigStore.ChangeBufferSize)
        waiter <- WriteWaiter.create[IO]
        health <- StoreHealthRef.of[IO](StoreHealth.Healthy(-1L, Instant.EPOCH, Nil))
        resumedAt <- Deferred[IO, FiniteDuration]
        log = new KafkaConfigStore.StoreLog[IO] {
          def beginningOffset: IO[Long] = IO.pure(0L)
          def endOffset: IO[Long] = IO.pure(0L)
          def resumeFrom(nextOffset: Long): IO[Long] =
            IO.monotonic.flatTap(now => resumedAt.complete(now).void).as(0L)
          def records: Stream[IO, KafkaConfigStore.LogRecord] =
            Stream.raiseError[IO](new org.apache.kafka.common.errors.DisconnectException("lost"))
        }
        started <- IO.monotonic
        runtime = KafkaConfigStore.StoreRuntime(state, changes, crypto, logger)
        settings = KafkaConfigStore.FollowSettings(waiter, health, "kafka:9092", policy, 5.seconds)
        fiber <- StoreFollower.followLoop[IO](log, runtime, settings, () => jitterSample).start
        resumed <- resumedAt.get
        _ <- fiber.cancel
      } yield resumed - started

    for {
      minDelay <- TestControl.executeEmbed(measureFirstRetryDelay(0.0))
      maxDelay <- TestControl.executeEmbed(measureFirstRetryDelay(1.0))
    } yield {
      assertEquals(minDelay, 800.millis)
      assertEquals(maxDelay, 1200.millis)
    }
  }
}
