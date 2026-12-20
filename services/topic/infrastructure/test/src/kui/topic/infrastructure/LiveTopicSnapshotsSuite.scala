package kui.topic.infrastructure

import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration, MILLISECONDS}

import cats.Applicative
import cats.effect.kernel.{Clock, Fiber, Temporal}
import cats.effect.std.Supervisor
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import fs2.Stream

import kui.cache.{CacheMetrics, Snapshot, SnapshotCell, SnapshotLoadFailure, SnapshotStatus}
import kui.kernel.error.{ApplicationError, InfrastructureError}
import kui.kernel.{ClusterId, TopicName}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.domain.{
  ScrapeResult,
  TopicAdmin,
  TopicConfigView,
  TopicDetail,
  TopicError,
  TopicSnapshot,
  TopicSummary
}

/** The threading of one scrape into the next.
  *
  * `TopicSnapshot.of` is tested on its own and takes the predecessor as an argument, so its suite can only
  * assert the arithmetic once somebody has chosen what to hand it. Choosing is this file's job, and the rule
  * `scrape`'s own comment states — "only a scrape that produced a snapshot becomes the next one's
  * predecessor" — is what makes the produce-rate column correct after an outage rather than only after a
  * restart. Before this suite, `grep -rn LiveTopicSnapshots --include=*.scala` found the object and
  * `TopicWiring` and nothing else.
  */
final class LiveTopicSnapshotsSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("local")
  private val orders = TopicName.unsafe("orders")
  private val start = Instant.parse("2026-09-06T09:00:00Z")

  /** A `TopicAdmin` that answers `scrape` from a script, one entry per call. */
  final private class ScriptedAdmin(remaining: Ref[IO, List[Either[TopicError, ScrapeResult]]])
      extends TopicAdmin[IO] {

    def scrape(cluster: ClusterId): IO[Either[TopicError, ScrapeResult]] =
      remaining.modify {
        case head :: tail => (tail, head)
        case Nil => (Nil, Left(TopicError.Unreachable("the script ran out", retryable = false)))
      }

    def detail(cluster: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
      IO.raiseError(new UnsupportedOperationException("detail"))

    def config(cluster: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
      IO.raiseError(new UnsupportedOperationException("config"))
  }

  /** A clock the test moves by hand.
    *
    * Handed to `scrape` explicitly rather than through `TestControl`, which would be a new dependency on a
    * module this packet does not own. The instants are what the produce rate is divided by, so a rate is
    * asserted as a number here instead of merely as "present".
    */
  final private class StoppedClock(at: Ref[IO, Instant]) extends Clock[IO] {
    def applicative: Applicative[IO] = Applicative[IO]
    def monotonic: IO[FiniteDuration] = realTime
    def realTime: IO[FiniteDuration] = at.get.map(now => FiniteDuration(now.toEpochMilli, MILLISECONDS))
  }

  /** One row whose logs have been written as far as `endOffset`. The produce rate differences these. */
  private def scraped(endOffset: Long): Either[TopicError, ScrapeResult] =
    Right(
      ScrapeResult(
        List(
          TopicSummary(
            name = orders,
            isInternal = false,
            partitionCount = 1,
            replicationFactor = Some(1),
            outOfSyncReplicas = 0,
            offlinePartitions = 0,
            messageCount = Some(endOffset),
            sizeBytes = Some(endOffset * 100L),
            endOffsetTotal = Some(endOffset)
          )
        ),
        Map.empty
      )
    )

  private def rateOf(snapshot: TopicSnapshot): Option[Double] = snapshot.get(orders).flatMap(_.produceRate)

  /** Runs the script through `scrape`, ten seconds apart, keeping whatever each pass produced.
    *
    * A scrape that failed raises a `SnapshotLoadFailure`, which is what the cell would catch, so it is caught
    * here the same way and appears as a `None` in the result.
    */
  private def scrapes(script: List[Either[TopicError, ScrapeResult]]): IO[List[Option[TopicSnapshot]]] =
    for {
      remaining <- Ref.of[IO, List[Either[TopicError, ScrapeResult]]](script)
      previous <- Ref.of[IO, Option[TopicSnapshot]](None)
      now <- Ref.of[IO, Instant](start)
      admin = new ScriptedAdmin(remaining)
      clock = new StoppedClock(now)
      taken <- script.traverse(_ =>
        LiveTopicSnapshots
          .scrape[IO](cluster, admin, previous)(using Temporal[IO], clock)
          .attempt
          .map(_.toOption) <* now.update(_.plusSeconds(10L))
      )
    } yield taken

  test("theFirstScrapeHasNoPredecessorAndClaimsNoRate") {
    scrapes(List(scraped(100L))).map(taken => assertEquals(taken.flatten.map(rateOf), List(None)))
  }

  test("theSecondScrapeIsDifferencedAgainstTheFirst") {
    scrapes(List(scraped(100L), scraped(200L))).map { taken =>
      // A hundred records over the ten seconds between the two scrapes.
      assertEquals(taken.flatten.map(rateOf), List(None, Some(10.0d)))
    }
  }

  test("aFailedScrapeDoesNotBecomeTheNextOnesPredecessor") {
    // The rule the `Ref` exists for. Had the failed pass cleared the predecessor, the third scrape would
    // have had nothing to subtract from and the column would go blank after every outage rather than after
    // every restart. The surviving predecessor is the first scrape, twenty seconds back, so two hundred
    // records over twenty seconds is ten a second — measured across the gap, which is how long it was.
    val script = List(scraped(100L), Left(TopicError.Unreachable("kafka", retryable = true)), scraped(300L))

    scrapes(script).map { taken =>
      assertEquals(taken.map(_.isDefined), List(true, false, true))
      assertEquals(taken.flatten.map(rateOf), List(None, Some(10.0d)))
    }
  }

  test("aClusterNothingWasBuiltForIsUnknownRatherThanEmpty") {
    // `None` and not an empty snapshot: an empty topic list reads as "this cluster has no topics", which is
    // a different and much more alarming statement than "KUI has never heard of this cluster".
    Supervisor[IO].use { supervisor =>
      val registry = LiveTopicSnapshots.make[IO](Map.empty, supervisor)

      for {
        cell <- registry.of(cluster)
        refreshed <- registry.requestRefresh(cluster)
      } yield {
        assert(cell.isEmpty, "a cluster with no cell has no snapshot")
        assert(!refreshed, "a cluster with no cell cannot be refreshed")
      }
    }
  }

  test(
    "asKuiError preserves retryable timeouts as InfrastructureError.Timeout and non-retryable as Unreachable"
  ) {
    assertEquals(
      LiveTopicSnapshots.asKuiError(TopicError.Unreachable("Timeout", retryable = true)),
      InfrastructureError.Timeout("kafka: Timeout", 0L)
    )
    assertEquals(
      LiveTopicSnapshots.asKuiError(TopicError.Unreachable("SaslAuthentication", retryable = false)),
      InfrastructureError.Unreachable("kafka", "SaslAuthentication")
    )
    assertEquals(
      LiveTopicSnapshots.asKuiError(TopicError.Forbidden("TopicAuthorization")),
      ApplicationError.Forbidden("KUI is not authorized: TopicAuthorization")
    )
    val notFound = TopicError.NotFound(orders)
    val clusterNotFound = TopicError.ClusterNotFound(cluster)
    val alreadyExists = TopicError.AlreadyExists(orders)
    val rejected = TopicError.Rejected("refused")

    assertEquals(
      LiveTopicSnapshots.asKuiError(notFound),
      InfrastructureError.Unreachable("kafka", notFound.message)
    )
    assertEquals(
      LiveTopicSnapshots.asKuiError(clusterNotFound),
      InfrastructureError.Unreachable("kafka", clusterNotFound.message)
    )
    assertEquals(
      LiveTopicSnapshots.asKuiError(alreadyExists),
      InfrastructureError.Unreachable("kafka", alreadyExists.message)
    )
    assertEquals(
      LiveTopicSnapshots.asKuiError(rejected),
      InfrastructureError.Unreachable("kafka", rejected.message)
    )
  }

  test("scrapeTimeout cancels a hung scrape, fails with SnapshotLoadFailure(Timeout), and keeps previous") {
    TestControl.executeEmbed {
      for {
        cancelled <- Deferred[IO, Unit]
        previousSnapshot = TopicSnapshot.empty(start)
        previous <- Ref.of[IO, Option[TopicSnapshot]](Some(previousSnapshot))
        admin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
            IO.never.onCancel(cancelled.complete(()).void)
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        outcome <- LiveTopicSnapshots
          .scrape[IO](cluster, admin, previous, scrapeTimeout = Some(5.seconds))
          .attempt
        _ <- cancelled.get
        kept <- previous.get
      } yield {
        assertEquals(
          outcome,
          Left(SnapshotLoadFailure(InfrastructureError.Timeout("kafka.scrape", 5000L)))
        )
        assertEquals(kept, Some(previousSnapshot))
      }
    }
  }

  test(
    "resource enforces scrapeTimeout so a hung scrape transitions the cell Offline and does not block recovery"
  ) {
    TestControl.executeEmbed {
      for {
        attemptRef <- Ref.of[IO, Int](0)
        logger <- FakeStructuredLogger[IO]
        admin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
            attemptRef.getAndUpdate(_ + 1).flatMap {
              case 0 => IO.never
              case _ => IO.pure(scraped(42L))
            }
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        result <- LiveTopicSnapshots
          .resource[IO](
            clusters = List(cluster),
            admin = admin,
            interval = 30.seconds,
            metrics = CacheMetrics.noop[IO],
            logger = logger,
            scrapeTimeout = Some(5.seconds)
          )
          .use { snapshots =>
            for {
              cellOpt <- snapshots.of(cluster)
              cell = cellOpt.getOrElse(fail("cluster cell must exist"))
              _ <- IO.sleep(6.seconds)
              offline <- cell.get
              recovered <- cell.refresh
            } yield (offline, recovered)
          }
      } yield {
        result._1.status match {
          case SnapshotStatus.Offline(InfrastructureError.Timeout(op, afterMs), _) =>
            assertEquals(op, "kafka.scrape")
            assertEquals(afterMs, 5000L)
          case other =>
            fail(s"expected Offline(Timeout) after scrapeTimeout elapsed, got $other")
        }
        assertEquals(result._2.status, SnapshotStatus.Online)
        assertEquals(result._2.value.flatMap(_.get(orders)).flatMap(_.messageCount), Some(42L))
      }
    }
  }

  test("requestRefresh bounds supervised fibers to one per cluster and runs one coalesced follow-up pass") {
    TestControl.executeEmbed {
      Supervisor[IO].use { underlying =>
        for {
          supervisedCount <- Ref.of[IO, Int](0)
          refreshCount <- Ref.of[IO, Int](0)
          firstStarted <- Deferred[IO, Unit]
          releaseFirst <- Deferred[IO, Unit]
          secondDone <- Deferred[IO, Unit]
          thirdDone <- Deferred[IO, Unit]
          countingSupervisor = new Supervisor[IO] {
            def supervise[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
              supervisedCount.update(_ + 1) >> underlying.supervise(fa)
          }
          snapshot = Snapshot.online(TopicSnapshot.empty(start), start)
          cell = new SnapshotCell[IO, TopicSnapshot] {
            def get: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
            def refresh: IO[Snapshot[TopicSnapshot]] =
              refreshCount.updateAndGet(_ + 1).flatMap {
                case 1 => firstStarted.complete(()) >> releaseFirst.get.as(snapshot)
                case 2 => secondDone.complete(()).as(snapshot)
                case _ => thirdDone.complete(()).as(snapshot)
              }
            def invalidate: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
            def updates: Stream[IO, Snapshot[TopicSnapshot]] = Stream.emit(snapshot)
          }
          states <- Ref.of[IO, Map[ClusterId, LiveTopicSnapshots.RefreshState]](Map.empty)
          registry = LiveTopicSnapshots.makeWith[IO](Map(cluster -> cell), countingSupervisor, states)
          first <- registry.requestRefresh(cluster)
          _ <- firstStarted.get
          burst <- (1 to 10).toList.traverse(_ => registry.requestRefresh(cluster))
          fibersDuringBurst <- supervisedCount.get
          _ <- releaseFirst.complete(())
          _ <- secondDone.get
          // Allow the drain loop to transition back to Idle.
          _ <- IO.sleep(1.milli)
          refreshesAfterBurst <- refreshCount.get
          fibersAfterBurst <- supervisedCount.get
          afterIdle <- registry.requestRefresh(cluster)
          _ <- thirdDone.get
          finalFibers <- supervisedCount.get
          finalRefreshes <- refreshCount.get
        } yield {
          assert(first)
          assert(burst.forall(identity))
          assertEquals(fibersDuringBurst, 1)
          assertEquals(fibersAfterBurst, 1)
          assertEquals(refreshesAfterBurst, 2)
          assert(afterIdle)
          assertEquals(finalFibers, 2)
          assertEquals(finalRefreshes, 3)
        }
      }
    }
  }

  test("scrape does not overwrite previous with an older timestamp when scrapes finish out of order") {
    for {
      now <- Ref.of[IO, Instant](start.plusSeconds(20L))
      clock = new StoppedClock(now)
      newerTopics = scraped(400L).fold(err => fail(err.toString), _.topics.toVector)
      newer = TopicSnapshot.of(newerTopics, start.plusSeconds(20L))
      previous <- Ref.of[IO, Option[TopicSnapshot]](Some(newer))
      remaining <- Ref.of[IO, List[Either[TopicError, ScrapeResult]]](List(scraped(200L), scraped(500L)))
      admin = new ScriptedAdmin(remaining)
      // Stale/older scrape finishes with an earlier timestamp than `previous`.
      _ <- now.set(start.plusSeconds(10L))
      _ <- LiveTopicSnapshots.scrape[IO](cluster, admin, previous)(using Temporal[IO], clock)
      afterStale <- previous.get
      // Next scrape at +30s must difference against +20s (400 -> 500 = 10/s), not the stale +10s scrape.
      _ <- now.set(start.plusSeconds(30L))
      next <- LiveTopicSnapshots.scrape[IO](cluster, admin, previous)(using Temporal[IO], clock)
    } yield {
      assertEquals(afterStale.map(_.scrapedAt), Some(start.plusSeconds(20L)))
      assertEquals(rateOf(next), Some(10.0d))
    }
  }

  test("a failed scrape raises immediately without consulting Clock or modifying previous") {
    val failingClock = new Clock[IO] {
      def applicative: Applicative[IO] = Applicative[IO]
      def monotonic: IO[FiniteDuration] = IO.raiseError(new AssertionError("clock should not be read"))
      def realTime: IO[FiniteDuration] = IO.raiseError(new AssertionError("clock should not be read"))
    }
    val initial = TopicSnapshot.empty(start)

    for {
      previous <- Ref.of[IO, Option[TopicSnapshot]](Some(initial))
      remaining <- Ref.of[IO, List[Either[TopicError, ScrapeResult]]](
        List(Left(TopicError.Unreachable("down", retryable = true)))
      )
      admin = new ScriptedAdmin(remaining)
      outcome <- LiveTopicSnapshots
        .scrape[IO](cluster, admin, previous)(using Temporal[IO], failingClock)
        .attempt
      kept <- previous.get
    } yield {
      assertEquals(outcome, Left(SnapshotLoadFailure(InfrastructureError.Timeout("kafka: down", 0L))))
      assertEquals(kept, Some(initial))
    }
  }

  test("scrapeWithTimeoutHook runs onTimeout before raising Timeout and ignores hook failures") {
    TestControl.executeEmbed {
      for {
        events <- Ref.of[IO, List[String]](Nil)
        previous <- Ref.of[IO, Option[TopicSnapshot]](None)
        hangingAdmin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
            IO.never.onCancel(events.update(_ :+ "cancelled"))
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        outcome <- LiveTopicSnapshots
          .scrapeWithTimeoutHook[IO](
            cluster = cluster,
            admin = hangingAdmin,
            previous = previous,
            scrapeTimeout = Some(5.seconds),
            onTimeout = events.update(_ :+ "hook") >> IO.raiseError(new RuntimeException("hook boom"))
          )
          .attempt
          .flatTap(_ => events.update(_ :+ "raised"))
        observed <- events.get
      } yield {
        assertEquals(
          outcome,
          Left(SnapshotLoadFailure(InfrastructureError.Timeout("kafka.scrape", 5000L)))
        )
        assertEquals(observed, List("cancelled", "hook", "raised"))
      }
    }
  }

  test("resourceWithTimeoutHook invalidates wedged clients on scrapeTimeout so subsequent scrapes recover") {
    TestControl.executeEmbed {
      for {
        invalidated <- Ref.of[IO, List[ClusterId]](Nil)
        wedged <- Ref.of[IO, Boolean](true)
        logger <- FakeStructuredLogger[IO]
        admin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
            wedged.get.flatMap { isWedged =>
              if isWedged then IO.never
              else IO.pure(scraped(99L))
            }
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        result <- LiveTopicSnapshots
          .resourceWithTimeoutHook[IO](
            clusters = List(cluster),
            admin = admin,
            interval = 30.seconds,
            metrics = CacheMetrics.noop[IO],
            logger = logger,
            scrapeTimeout = Some(5.seconds),
            onScrapeTimeout = id => invalidated.update(_ :+ id) >> wedged.set(false)
          )
          .use { snapshots =>
            for {
              cellOpt <- snapshots.of(cluster)
              cell = cellOpt.getOrElse(fail("cluster cell must exist"))
              _ <- IO.sleep(6.seconds)
              offline <- cell.get
              recovered <- cell.refresh
            } yield (offline, recovered)
          }
        invalidatedClusters <- invalidated.get
        entries <- logger.entries
      } yield {
        assertEquals(invalidatedClusters, List(cluster))
        result._1.status match {
          case SnapshotStatus.Offline(InfrastructureError.Timeout(op, afterMs), _) =>
            assertEquals(op, "kafka.scrape")
            assertEquals(afterMs, 5000L)
          case other =>
            fail(s"expected Offline(Timeout) after scrapeTimeout elapsed, got $other")
        }
        assertEquals(result._2.status, SnapshotStatus.Online)
        assertEquals(result._2.value.flatMap(_.get(orders)).flatMap(_.messageCount), Some(99L))
        val timeoutWarns =
          entries.filter(e => e.level == "warn" && e.context.get("timeout.ms").contains("5000"))
        assertEquals(timeoutWarns.size, 1)
        assertEquals(timeoutWarns.head.context.get("cluster.id"), Some(cluster.value))
      }
    }
  }

  test(
    "resourceWithTimeoutHook logs a sanitized warning when onScrapeTimeout fails and still surfaces Timeout"
  ) {
    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        hangingAdmin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.never
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        offline <- LiveTopicSnapshots
          .resourceWithTimeoutHook[IO](
            clusters = List(cluster),
            admin = hangingAdmin,
            interval = 30.seconds,
            metrics = CacheMetrics.noop[IO],
            logger = logger,
            scrapeTimeout = Some(5.seconds),
            onScrapeTimeout =
              _ => IO.raiseError(new IllegalStateException("secret-broker-bootstrap:9093 sasl-secret"))
          )
          .use { snapshots =>
            for {
              cellOpt <- snapshots.of(cluster)
              cell = cellOpt.getOrElse(fail("cluster cell must exist"))
              _ <- IO.sleep(6.seconds)
              snapshot <- cell.get
            } yield snapshot
          }
        entries <- logger.entries
      } yield {
        offline.status match {
          case SnapshotStatus.Offline(InfrastructureError.Timeout(op, afterMs), _) =>
            assertEquals(op, "kafka.scrape")
            assertEquals(afterMs, 5000L)
          case other =>
            fail(s"expected Offline(Timeout) even when onScrapeTimeout fails, got $other")
        }

        val hookWarns =
          entries.filter(e => e.level == "warn" && e.message.contains("timeout recovery hook failed"))
        assertEquals(hookWarns.size, 1)
        val warn = hookWarns.head
        assertEquals(warn.context.get("cache"), Some(LiveTopicSnapshots.Name))
        assertEquals(warn.context.get("cluster.id"), Some(cluster.value))
        assertEquals(warn.context.get("error.type"), Some("IllegalStateException"))
        assertEquals(warn.throwable, None)
        assert(!warn.message.contains("secret-broker-bootstrap"), warn.message)
        assert(!warn.message.contains("sasl-secret"), warn.message)
      }
    }
  }

  test("scrapeWithTimeoutHook bounds a hanging onTimeout by budget.min(MaxTimeoutHookBudget)") {
    val hangingAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.never
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.raiseError(new UnsupportedOperationException("detail"))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.raiseError(new UnsupportedOperationException("config"))
    }

    def checkBudget(budget: FiniteDuration, expectedHookWait: FiniteDuration): IO[Unit] =
      TestControl.executeEmbed {
        for {
          previous <- Ref.of[IO, Option[TopicSnapshot]](None)
          hookCancelled <- Deferred[IO, Unit]
          timed <- LiveTopicSnapshots
            .scrapeWithTimeoutHook[IO](
              cluster = cluster,
              admin = hangingAdmin,
              previous = previous,
              scrapeTimeout = Some(budget),
              onTimeout = IO.never.onCancel(hookCancelled.complete(()).void)
            )
            .attempt
            .timed
          _ <- hookCancelled.get
        } yield {
          assertEquals(
            timed._2,
            Left(SnapshotLoadFailure(InfrastructureError.Timeout("kafka.scrape", budget.toMillis)))
          )
          assertEquals(timed._1, budget + expectedHookWait)
        }
      }

    checkBudget(30.seconds, LiveTopicSnapshots.MaxTimeoutHookBudget) >>
      checkBudget(2.seconds, 2.seconds)
  }

  test("resourceWithTimeoutHook tears down per-cluster SnapshotCells concurrently on shutdown") {
    val clusters = (1 to 5).toList.map(i => ClusterId.unsafe(s"cluster-$i"))
    val scrapeBudget = 5.seconds
    val hookDuration = 4.seconds

    TestControl.executeEmbed {
      for {
        logger <- FakeStructuredLogger[IO]
        hooksEntered <- Ref.of[IO, Set[ClusterId]](Set.empty)
        allEntered <- Deferred[IO, Unit]
        hangingAdmin = new TopicAdmin[IO] {
          def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.never
          def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
            IO.raiseError(new UnsupportedOperationException("detail"))
          def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
            IO.raiseError(new UnsupportedOperationException("config"))
        }
        allocated <- LiveTopicSnapshots
          .resourceWithTimeoutHook[IO](
            clusters = clusters,
            admin = hangingAdmin,
            interval = 30.seconds,
            metrics = CacheMetrics.noop[IO],
            logger = logger,
            scrapeTimeout = Some(scrapeBudget),
            onScrapeTimeout = id =>
              hooksEntered.updateAndGet(_ + id).flatMap { seen =>
                if seen.size == clusters.size then allEntered.complete(()).void else IO.unit
              } >> IO.sleep(hookDuration)
          )
          .allocated
        release = allocated._2
        // Wait until every cluster's scrape has timed out and entered its onTimeout hook.
        _ <- allEntered.get
        // Shutting down while all 5 clusters are inside their 4s uncancelable onTimeout hooks must
        // tear down in parallel (~4s), not sequentially (5 * 4s = 20s > 15s DrainTimeout).
        releaseElapsed <- release.timed.map(_._1)
      } yield assertEquals(releaseElapsed, hookDuration)
    }
  }
}
