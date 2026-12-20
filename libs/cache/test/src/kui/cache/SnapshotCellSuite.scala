package kui.cache

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The staleness contract, asserted against virtual time.
  *
  * Nothing here sleeps for real. The whole subject of this type is what happens after thirty seconds of a
  * failing upstream, and a suite that slept through that would be slow and flaky at once.
  */
final class SnapshotCellSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod")
  private val interval: FiniteDuration = 30.seconds
  private val name = "cluster.topology"

  /** A cell whose load reads a `Ref`, so a test can make the upstream fail and recover. */
  private def cellOf(
      load: IO[String],
      metrics: CacheMetrics[IO] = CacheMetrics.noop[IO],
      log: Option[org.typelevel.log4cats.Logger[IO]] = None
  ): Resource[IO, SnapshotCell[IO, String]] =
    SnapshotCell.resource[IO, String](name, cluster, interval, metrics, log)(load)

  test("initializingHasNoValueAndGetDoesNotBlockOnTheFirstLoad") {
    val program = cellOf(IO.sleep(10.seconds).as("v1")).use { cell =>
      // The background loop has started a load that will not finish for ten seconds. `get` must
      // answer immediately, with nothing.
      cell.get
    }

    TestControl.executeEmbed(program.timed).map { (elapsed, snapshot) =>
      assertEquals(snapshot.value, None)
      assertEquals(snapshot.status, SnapshotStatus.Initializing)
      assertEquals(snapshot.scrapedAt, None)
      assertEquals(elapsed, Duration.Zero)
    }
  }

  test("staleReadsSurviveAFailingUpstream") {
    // The milestone's headline promise, in one test: the value survives, the timestamp does not
    // move, and the status says so.
    val program = for {
      failing <- Ref.of[IO, Boolean](false)
      result <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("the broker stopped answering"))
          else IO.pure("v1")
        )
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          first <- cell.get
          _ <- failing.set(true)
          _ <- IO.sleep(35.seconds)
          stale <- cell.get
        } yield (first, stale)
      }
    } yield result

    TestControl.executeEmbed(program).map { (first, stale) =>
      assertEquals(first.value, Some("v1"))
      assertEquals(first.status, SnapshotStatus.Online)

      assertEquals(stale.value, Some("v1"), "the value did not survive the failure")
      assert(stale.status.isOffline, s"expected Offline, got ${stale.status}")
      assertEquals(stale.scrapedAt, first.scrapedAt, "the timestamp moved on a failed refresh")
      assert(stale.isStale)
    }
  }

  test("scrapedAtOnlyAdvancesOnSuccess") {
    val program = for {
      failing <- Ref.of[IO, Boolean](false)
      result <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("down")) else IO.pure("v")
        )
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          afterFirst <- cell.get
          _ <- failing.set(true)
          _ <- IO.sleep(31.seconds)
          afterFailure <- cell.get
          _ <- failing.set(false)
          _ <- IO.sleep(31.seconds)
          afterRecovery <- cell.get
        } yield (afterFirst, afterFailure, afterRecovery)
      }
    } yield result

    TestControl.executeEmbed(program).map { (first, failed, recovered) =>
      assertEquals(failed.scrapedAt, first.scrapedAt)
      assert(
        recovered.scrapedAt.exists(after => first.scrapedAt.exists(before => after.isAfter(before))),
        s"${recovered.scrapedAt} should be after ${first.scrapedAt}"
      )
      assertEquals(recovered.status, SnapshotStatus.Online)
    }
  }

  test("offlineSinceIsStickyAcrossConsecutiveFailuresAndResetsOnSuccess") {
    // "How long has this been down" is the question a greyed-out row provokes, and a `since` that
    // resets on every retry answers "thirty seconds" for ever.
    val program = for {
      failing <- Ref.of[IO, Boolean](true)
      result <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("down")) else IO.pure("v")
        )
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          firstFailure <- cell.get
          _ <- IO.sleep(61.seconds)
          laterFailure <- cell.get
          _ <- failing.set(false)
          _ <- IO.sleep(31.seconds)
          recovered <- cell.get
          _ <- failing.set(true)
          _ <- IO.sleep(31.seconds)
          failedAgain <- cell.get
        } yield (firstFailure, laterFailure, recovered, failedAgain)
      }
    } yield result

    TestControl.executeEmbed(program).map { (first, later, recovered, again) =>
      def since(snapshot: Snapshot[String]): Option[Instant] = snapshot.status match {
        case SnapshotStatus.Offline(_, at) => Some(at)
        case SnapshotStatus.Online | SnapshotStatus.Initializing => None
      }

      assertEquals(since(later), since(first), "`since` moved while the upstream stayed down")
      assertEquals(recovered.status, SnapshotStatus.Online)
      assert(
        since(again).exists(after => since(first).exists(before => after.isAfter(before))),
        "`since` was not reset by the recovery"
      )
    }
  }

  test("concurrentForcedRefreshesCollapseIntoOne") {
    // Five presses of the refresh button are one request to the broker, which is what stops that
    // button from being an outage tool. And every caller gets the *new* value: a forced refresh
    // that returned the value from before the press would be a button that appears to do nothing.
    val program = for {
      loads <- Ref.of[IO, Int](0)
      observed <- cellOf(
        loads.updateAndGet(_ + 1).flatTap(_ => IO.sleep(1.second)).map(n => s"v$n")
      ).use { cell =>
        for {
          _ <- IO.sleep(2.seconds)
          before <- loads.get
          results <- List.fill(10)(cell.refresh).parSequence
          after <- loads.get
        } yield (after - before, results.map(_.value).distinct)
      }
    } yield observed

    TestControl.executeEmbed(program).map { (loadsDuringRefresh, values) =>
      assertEquals(loadsDuringRefresh, 1, "ten concurrent refreshes caused more than one load")
      assertEquals(values.size, 1, "the ten callers did not all see the same snapshot")
      assertEquals(values.head, Some("v2"), "a caller got the value from before its own refresh")
    }
  }

  test("invalidation starts a new generation before an older refresh finishes") {
    TestControl.executeEmbed {
      for {
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        loads <- Ref.of[IO, Int](0)
        result <- cellOf(loads.getAndUpdate(_ + 1).flatMap {
          case 0 => started.complete(()).void >> release.get.as("old")
          case _ => IO.pure("new")
        }).use { cell =>
          for {
            _ <- started.get
            waiting <- cell.refresh.start
            _ <- IO.sleep(1.millisecond)
            invalidated <- cell.invalidate.timeout(1.second)
            _ <- release.complete(())
            joined <- waiting.joinWithNever
            _ <- IO.sleep(1.millisecond)
            stored <- cell.get
          } yield (invalidated.value, joined.value, stored.value)
        }
      } yield assertEquals(result, (Some("new"), Some("new"), Some("new")))
    }
  }

  test("replacementIsAtomicUnderConcurrentReaders") {
    val program = for {
      generation <- Ref.of[IO, Int](0)
      seen <- cellOf(generation.updateAndGet(_ + 1).map(n => s"v$n")).use { cell =>
        IO.sleep(1.second) >>
          (cell.refresh, List.fill(100)(cell.get).parSequence).parMapN((_, snapshots) => snapshots)
      }
    } yield seen

    TestControl.executeEmbed(program).map { snapshots =>
      // A reader sees the old value or the new one. Never `None`, and never a value whose
      // `scrapedAt` belongs to a different generation.
      assert(snapshots.forall(_.value.isDefined), "a reader saw an empty gap during a refresh")
      assert(snapshots.forall(_.scrapedAt.isDefined))
    }
  }

  test("backgroundRefreshRunsOnTheInterval") {
    val program = for {
      loads <- Ref.of[IO, Int](0)
      _ <- cellOf(loads.updateAndGet(_ + 1).map(n => s"v$n")).use(_ => IO.sleep(95.seconds))
      total <- loads.get
    } yield total

    // One immediately, then one every thirty seconds: four in ninety-five seconds. The refresh
    // comes before the sleep so a cell has data as soon as it can rather than one interval later.
    TestControl.executeEmbed(program).map(loads => assertEquals(loads, 4))
  }

  test("releasingTheResourceCancelsAnInFlightRefresh") {
    // A leaked refresh fiber holding a Kafka admin client is the failure this test exists to
    // prevent.
    val program = for {
      started <- Ref.of[IO, Int](0)
      cancelled <- Ref.of[IO, Int](0)
      allocated <- cellOf(
        started.update(_ + 1) >> IO.sleep(1.hour).as("v").onCancel(cancelled.update(_ + 1))
      ).allocated
      (_, release) = allocated
      _ <- IO.sleep(1.second)
      _ <- release
      counts <- (started.get, cancelled.get).tupled
    } yield counts

    TestControl.executeEmbed(program).map { (started, cancelled) =>
      assertEquals(started, 1)
      assertEquals(cancelled, 1, "the in-flight refresh was not cancelled by the resource release")
    }
  }

  test("aCancelledRefreshLeavesTheValueAndDoesNotStickInARefreshingState") {
    // A cell that cancels into a permanent "refreshing" is a screen that never loads again.
    val program = for {
      slow <- Ref.of[IO, Boolean](false)
      observed <- cellOf(
        slow.get.flatMap(isSlow => if isSlow then IO.sleep(1.hour).as("v2") else IO.pure("v1"))
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          before <- cell.get
          _ <- slow.set(true)
          fiber <- cell.refresh.start
          _ <- IO.sleep(1.second)
          _ <- fiber.cancel
          afterCancel <- cell.get
          _ <- slow.set(false)
          // The cell must still accept a refresh: the slot the cancelled one held has to be free.
          afterRetry <- cell.refresh
        } yield (before, afterCancel, afterRetry)
      }
    } yield observed

    TestControl.executeEmbed(program).map { (before, afterCancel, afterRetry) =>
      assertEquals(afterCancel.value, before.value)
      assertEquals(afterCancel.scrapedAt, before.scrapedAt)
      assertEquals(afterRetry.value, Some("v1"))
      assertEquals(afterRetry.status, SnapshotStatus.Online)
    }
  }

  test("invalidateReturnsToInitializingAndReloads") {
    // A profile change: the previous value describes a cluster that is no longer the configured
    // one, and showing it greyed out would be showing another cluster's data.
    val program = for {
      generation <- Ref.of[IO, Int](0)
      observed <- cellOf(
        generation.updateAndGet(_ + 1).flatTap(_ => IO.sleep(1.second)).map(n => s"cluster-$n")
      ).use { cell =>
        for {
          _ <- IO.sleep(2.seconds)
          before <- cell.get
          fiber <- cell.invalidate.start
          // Between the invalidation and the reload there must be nothing to show.
          during <- IO.sleep(100.millis) >> cell.get
          after <- fiber.joinWithNever
        } yield (before, during, after)
      }
    } yield observed

    TestControl.executeEmbed(program).map { (before, during, after) =>
      assertEquals(before.value, Some("cluster-1"))
      assertEquals(during.value, None, "the previous cluster's data was still visible")
      assertEquals(during.status, SnapshotStatus.Initializing)
      assertEquals(after.value, Some("cluster-2"))
    }
  }

  test("aRaisedNonKuiErrorBecomesAnInfrastructureError") {
    val program = cellOf(IO.raiseError[String](new RuntimeException("something odd"))).use { cell =>
      IO.sleep(1.second) >> cell.get
    }

    TestControl.executeEmbed(program).map { snapshot =>
      snapshot.status match {
        case SnapshotStatus.Offline(error, _) =>
          assertEquals(error.code, ErrorCode.UpstreamUnusable)
          assert(error.isInstanceOf[InfrastructureError])
          assert(!error.message.contains("something odd"), "the raw failure text leaked")
        case other => fail(s"expected Offline, got $other")
      }
    }
  }

  test("aWrappedKuiErrorIsCarriedThroughUnchanged") {
    val original = ApplicationError.Forbidden("KUI is not authorized to describeCluster")

    val program = cellOf(IO.raiseError[String](SnapshotLoadFailure(original))).use { cell =>
      IO.sleep(1.second) >> cell.get
    }

    TestControl.executeEmbed(program).map { snapshot =>
      snapshot.status match {
        case SnapshotStatus.Offline(error, _) => assertEquals(error, original)
        case other => fail(s"expected Offline, got $other")
      }
    }
  }

  test("loadIsNeverCalledConcurrentlyWithItself") {
    val program = for {
      running <- Ref.of[IO, Int](0)
      peak <- Ref.of[IO, Int](0)
      _ <- cellOf(
        running.updateAndGet(_ + 1).flatMap(now => peak.update(_.max(now))) >>
          IO.sleep(100.millis) >>
          running.update(_ - 1).as("v")
      ).use(cell => List.fill(20)(cell.refresh).parSequence >> IO.sleep(90.seconds))
      observed <- peak.get
    } yield observed

    TestControl.executeEmbed(program).map(peak => assertEquals(peak, 1))
  }

  test("updatesEmitsOnlySuccessfulSnapshots") {
    val program = for {
      failing <- Ref.of[IO, Boolean](false)
      collected <- Ref.of[IO, List[Snapshot[String]]](Nil)
      _ <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("down")) else IO.pure("v")
        )
      ).use { cell =>
        for {
          subscriber <- cell.updates.evalMap(s => collected.update(_ :+ s)).compile.drain.start
          _ <- IO.sleep(1.second)
          _ <- cell.refresh
          _ <- failing.set(true)
          _ <- cell.refresh
          _ <- IO.sleep(1.second)
          _ <- subscriber.cancel
        } yield ()
      }
      seen <- collected.get
    } yield seen

    TestControl.executeEmbed(program).map { seen =>
      assert(seen.nonEmpty, "the subscriber saw nothing")
      assert(seen.forall(_.status == SnapshotStatus.Online), "a failure was published on `updates`")
    }
  }

  test("metricsAreRecorded") {
    val program = for {
      metrics <- FakeCacheMetrics.create[IO]
      failing <- Ref.of[IO, Boolean](false)
      _ <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("down")) else IO.pure("v")
        ),
        metrics
      ).use { cell =>
        for {
          missed <- cell.get // Initializing: a miss.
          _ <- IO.sleep(1.second)
          _ <- cell.get // Online with a value: a hit.
          _ <- failing.set(true)
          _ <- IO.sleep(31.seconds)
          _ <- cell.get // Offline with a value: a hit and a stale read.
        } yield missed
      }
      counts <- (
        metrics.countOf("miss"),
        metrics.countOf("hit"),
        metrics.countOf("stale"),
        metrics.countOf("refreshFailed")
      ).tupled
    } yield counts

    TestControl.executeEmbed(program).map { (misses, hits, stale, failures) =>
      assertEquals(misses, 1)
      assertEquals(hits, 2)
      assertEquals(stale, 1)
      assertEquals(failures, 1)
    }
  }

  test("constantNeverCallsAnything") {
    val at = Instant.parse("2026-01-01T00:00:00Z")
    val cell = SnapshotCell.constant[IO, String]("fixed", at)

    for {
      first <- cell.get
      refreshed <- cell.refresh
      invalidated <- cell.invalidate
    } yield {
      assertEquals(first, Snapshot.online("fixed", at))
      assertEquals(refreshed, first)
      assertEquals(invalidated, first)
    }
  }

  test("toEitherRefusesStaleDataForACallerThatCannotUseIt") {
    val online = Snapshot.online("v", Instant.EPOCH)
    val offlineError = InfrastructureError.Unreachable("kafka", "gone")
    val offline = online.copy(status = SnapshotStatus.Offline(offlineError, Instant.EPOCH))
    val emptyOffline = Snapshot[String](None, SnapshotStatus.Offline(offlineError, Instant.EPOCH), None)
    val initializingWithValue = Snapshot(Some("v"), SnapshotStatus.Initializing, None)

    assertEquals(online.toEither, Right("v"))
    assertEquals(offline.toEither, Left(offlineError))
    assertEquals(emptyOffline.toEither, Left(offlineError))
    assertEquals(initializingWithValue.toEither, Right("v"))
    assertEquals(
      Snapshot.initializing[String].toEither,
      Left(InfrastructureError.Unreachable("snapshot", "no value has been loaded yet"))
    )
  }

  test("snapshotMapTransformsPresentValueAndPreservesStatusAndTimestamp") {
    val at = Instant.parse("2026-01-02T03:04:05Z")
    val offlineError = InfrastructureError.Unreachable("kafka", "down")
    val online = Snapshot.online("hello", at)
    val offline = online.copy(status = SnapshotStatus.Offline(offlineError, at.plusSeconds(10)))
    val init = Snapshot.initializing[String]

    assertEquals(online.map(_.length), Snapshot.online(5, at))
    assertEquals(
      offline.map(_.toUpperCase(java.util.Locale.ROOT)),
      Snapshot(Some("HELLO"), SnapshotStatus.Offline(offlineError, at.plusSeconds(10)), Some(at))
    )
    assert(offline.map(_.length).isStale)
    assertEquals(init.map(_.length), Snapshot.initializing[Int])
  }

  test("a refresh cancelled mid-flight still wakes the callers waiting on it") {
    // The `Outcome.Canceled()` arm of `refresh`'s `guaranteeCase`, whose comment states the failure
    // exactly — "a cancelled refresh leaves every later caller blocked on a `Deferred` nobody will ever
    // complete — a screen that never loads again, which is the exact failure this type exists to
    // prevent" — and which was held by nothing: splitting the arm so that a cancellation completes
    // nobody left 800 cases over eight `libs` modules green, and 214 more in the three service
    // application suites that build on this type.
    //
    // Cancellation is not exotic here. Every reader of a cell reaches it through an HTTP request, and a
    // browser that navigates away cancels the fiber that was loading.
    val program = for {
      gate <- Deferred[IO, Unit]
      attempts <- Ref.of[IO, Int](0)
      load = attempts.getAndUpdate(_ + 1).flatMap { attempt =>
        // The first load is the background loop's and answers at once, so the cell has a value to
        // hand back; every later one blocks until the test opens the gate.
        if attempt == 0 then IO.pure("v0") else gate.get.as("v1")
      }
      outcome <- cellOf(load).use { cell =>
        for {
          // The supervised background loop refreshes once at acquire, and this is what makes the
          // ordering deterministic rather than a race for the first load: under `TestControl` every
          // runnable fibre runs before virtual time moves, so after this sleep the loop has taken its
          // turn, answered `v0` and gone to sleep for the interval — and the next load is this test's.
          _ <- IO.sleep(1.second)
          loader <- cell.refresh.start
          _ <- IO.sleep(1.second)
          waiter <- cell.refresh.start
          _ <- IO.sleep(1.second)
          _ <- loader.cancel
          // Ten seconds of virtual time. If the waiter is never completed this raises rather than
          // hanging the suite, which is what makes the failure a red and not a timeout in CI.
          woken <- waiter.joinWithNever.timeout(10.seconds)
          // And the slot is free again: the next caller loads rather than queueing behind a fiber
          // that no longer exists.
          _ <- gate.complete(())
          renewed <- cell.refresh.timeout(10.seconds)
        } yield (woken, renewed)
      }
    } yield outcome

    TestControl.executeEmbed(program).map { (woken, renewed) =>
      // The waiter is handed the state as it stands — the value the first load produced — and not an
      // error and not a hang.
      assertEquals(woken.value, Some("v0"))
      assertEquals(renewed.value, Some("v1"))
    }
  }

  test("releasingTheResourceClosesUpdatesSubscribersWithEof") {
    val program = for {
      allocated <- cellOf(IO.pure("v1")).allocated
      (cell, release) = allocated
      seen <- Ref.of[IO, List[Snapshot[String]]](Nil)
      subscriber <- cell.updates.evalTap(s => seen.update(_ :+ s)).compile.drain.start
      _ <- IO.sleep(1.second)
      _ <- cell.refresh
      _ <- IO.sleep(1.second)
      _ <- release
      // Must terminate cleanly on EOF rather than parking indefinitely.
      _ <- subscriber.joinWithNever.timeout(5.seconds)
      snapshots <- seen.get
    } yield snapshots

    TestControl.executeEmbed(program).map { snapshots =>
      assert(snapshots.nonEmpty, "subscriber should have received published snapshots before EOF")
      assert(snapshots.forall(_.value == Some("v1")))
    }
  }

  test("failingMetricsDoNotBreakGetOrTerminatePeriodicRefresh") {
    val brokenMetrics: CacheMetrics[IO] = new CacheMetrics[IO] {
      def hit(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("metrics down"))
      def miss(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("metrics down"))
      def staleRead(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("metrics down"))
      def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] =
        IO.raiseError(new RuntimeException("metrics down"))
    }

    val program = for {
      failing <- Ref.of[IO, Boolean](true)
      result <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("upstream down")) else IO.pure("recovered")
        ),
        metrics = brokenMetrics
      ).use { cell =>
        for {
          initial <- cell.get
          _ <- IO.sleep(1.second)
          offline <- cell.get
          _ <- failing.set(false)
          // Next periodic refresh must still fire despite `refreshFailed` having thrown.
          _ <- IO.sleep(31.seconds)
          online <- cell.get
        } yield (initial, offline, online)
      }
    } yield result

    TestControl.executeEmbed(program).map { (initial, offline, online) =>
      assertEquals(initial.status, SnapshotStatus.Initializing)
      assert(offline.status.isOffline, s"expected Offline, got ${offline.status}")
      assertEquals(online.status, SnapshotStatus.Online)
      assertEquals(online.value, Some("recovered"))
    }
  }

  test("slowMetricsHookDoesNotHoldMutexAcrossInvalidate") {
    val program = for {
      metricsEntered <- Deferred[IO, Unit]
      releaseMetrics <- Deferred[IO, Unit]
      failing <- Ref.of[IO, Boolean](true)
      blockingMetrics = new CacheMetrics[IO] {
        def hit(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def miss(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def staleRead(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] =
          metricsEntered.complete(()).void >> releaseMetrics.get
      }
      result <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("down")) else IO.pure("fresh")
        ),
        metrics = blockingMetrics
      ).use { cell =>
        for {
          // Wait until the initial background refresh has failed and entered `metrics.refreshFailed`.
          _ <- metricsEntered.get
          _ <- failing.set(false)
          // `invalidate` must acquire the mutex and complete without waiting for `releaseMetrics`.
          invalidated <- cell.invalidate.timeout(2.seconds)
          _ <- releaseMetrics.complete(())
        } yield invalidated
      }
    } yield result

    TestControl.executeEmbed(program).map { invalidated =>
      assertEquals(invalidated.status, SnapshotStatus.Online)
      assertEquals(invalidated.value, Some("fresh"))
    }
  }

  test("aSlowUpdatesSubscriberNeverStallsRefreshAndDropsOldestBeyondBound") {
    val totalPublishes = SnapshotCell.DefaultMaxQueued + 30
    val program = for {
      counter <- Ref.of[IO, Int](0)
      firstSeen <- Deferred[IO, Unit]
      unblockSlow <- Deferred[IO, Unit]
      collected <- Ref.of[IO, List[String]](Nil)
      allocated <- cellOf(counter.updateAndGet(_ + 1).map(n => s"v$n")).allocated
      (cell, release) = allocated
      // Let the initial background refresh complete so all numbered refreshes below are driven explicitly.
      _ <- IO.sleep(1.second)
      subscriber <- cell.updates
        .evalTap { snapshot =>
          val value = snapshot.value.getOrElse("")
          collected.update(_ :+ value) >>
            firstSeen.complete(()).void >>
            unblockSlow.get
        }
        .compile
        .drain
        .start
      // Give the subscriber a turn to register in the hub, then publish the first update so it enters
      // `evalTap` and parks on `unblockSlow` without pulling further chunks.
      _ <- IO.sleep(1.millisecond)
      _ <- cell.refresh.timeout(2.seconds)
      _ <- firstSeen.get
      // Publish more than `DefaultMaxQueued` updates while the subscriber is stalled. Every refresh must
      // complete without blocking on the subscriber.
      _ <- (1 to totalPublishes).toList.traverse_(_ => cell.refresh.timeout(2.seconds))
      // Release the subscriber and close the cell so the hub drains its bounded buffer and signals EOF.
      _ <- unblockSlow.complete(())
      _ <- release
      _ <- subscriber.joinWithNever.timeout(5.seconds)
      seen <- collected.get
    } yield seen

    TestControl.executeEmbed(program).map { seen =>
      // 1 initial snapshot observed before stalling + at most `DefaultMaxQueued` buffered while stalled.
      assertEquals(seen.size, 1 + SnapshotCell.DefaultMaxQueued)
      // The retained tail holds the newest `DefaultMaxQueued` values (oldest dropped).
      val lastExpected = 2 + totalPublishes // v1 = initial bg load, v2 = trigger, v3..v(2+totalPublishes)
      val expectedTail =
        ((lastExpected - SnapshotCell.DefaultMaxQueued + 1) to lastExpected).map(n => s"v$n").toList
      assertEquals(seen.tail, expectedTail)
    }
  }

  test("unexpectedPeriodicRefreshErrorsAreLoggedWithoutKillingTheBackgroundLoop") {
    val metricsBoom = new RuntimeException("metrics backend crashed")
    val brokenMetrics: CacheMetrics[IO] = new CacheMetrics[IO] {
      def hit(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
      def miss(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
      def staleRead(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
      def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] = throw metricsBoom
    }

    val program = for {
      logger <- FakeStructuredLogger[IO]
      failing <- Ref.of[IO, Boolean](true)
      recovered <- cellOf(
        failing.get.flatMap(broken =>
          if broken then IO.raiseError(new RuntimeException("upstream down")) else IO.pure("recovered")
        ),
        metrics = brokenMetrics,
        log = Some(logger)
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          _ <- failing.set(false)
          _ <- IO.sleep(31.seconds)
          after <- cell.get
        } yield after
      }
      entries <- logger.entries
    } yield (recovered, entries)

    TestControl.executeEmbed(program).map { (recovered, entries) =>
      assertEquals(recovered.status, SnapshotStatus.Online)
      assertEquals(recovered.value, Some("recovered"))
      val logged = entries.find(entry =>
        entry.level == "warn" &&
          entry.message.contains(s"$name periodic refresh failed unexpectedly for cluster ${cluster.value}")
      )
      assert(logged.isDefined, s"expected unexpected periodic refresh warning, got: $entries")
      assertEquals(logged.flatMap(_.throwable), Some(metricsBoom))
    }
  }

  test("clearDropsValueImmediatelyWithoutAwaitingLoadAndDiscardsInFlightRefresh") {
    val program = for {
      secondStarted <- Deferred[IO, Unit]
      releaseSecond <- Deferred[IO, Unit]
      loads <- Ref.of[IO, Int](0)
      result <- cellOf(
        loads.getAndUpdate(_ + 1).flatMap {
          case 0 => IO.pure("v1")
          case 1 => secondStarted.complete(()).void >> releaseSecond.get.as("stale-v2")
          case _ => IO.pure("fresh-v3")
        }
      ).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          initial <- cell.get
          // Start a blocked refresh without waiters and call `clear` directly.
          inFlight <- cell.refresh.start
          _ <- secondStarted.get
          clearedTimed <- cell.clear.timed
          afterClear <- cell.get
          // Completing the orphaned in-flight load must not overwrite the cleared cell with stale data.
          _ <- releaseSecond.complete(())
          joined <- inFlight.joinWithNever
          finalSnap <- cell.get
        } yield (initial, clearedTimed._1, afterClear, joined, finalSnap)
      }
    } yield result

    TestControl.executeEmbed(program).map { (initial, clearElapsed, afterClear, joined, finalSnap) =>
      assertEquals(initial.value, Some("v1"))
      assertEquals(clearElapsed, Duration.Zero)
      assertEquals(afterClear.value, None)
      assertEquals(afterClear.status, SnapshotStatus.Initializing)
      // The original `refresh` caller retried once its generation was cleared and got the fresh load.
      assertEquals(joined.value, Some("fresh-v3"))
      assertEquals(finalSnap.value, Some("fresh-v3"))
    }
  }

  test("clearWithNoInFlightLoadDoesNotTriggerRefresh") {
    val program = for {
      loads <- Ref.of[IO, Int](0)
      result <- cellOf(loads.updateAndGet(_ + 1).map(n => s"v$n")).use { cell =>
        for {
          _ <- IO.sleep(1.second)
          loadsBefore <- loads.get
          clearedTimed <- cell.clear.timed
          afterClear <- cell.get
          loadsAfter <- loads.get
        } yield (loadsBefore, clearedTimed._1, afterClear, loadsAfter)
      }
    } yield result

    TestControl.executeEmbed(program).map { (loadsBefore, elapsed, afterClear, loadsAfter) =>
      assertEquals(loadsBefore, 1)
      assertEquals(elapsed, Duration.Zero)
      assertEquals(afterClear.value, None)
      assertEquals(afterClear.status, SnapshotStatus.Initializing)
      assertEquals(loadsAfter, 1, "clear should not synchronously invoke load")
    }
  }

  test("slowRecoveryLoggerDoesNotReorderUpdatesAcrossConcurrentInvalidate") {
    val program = for {
      infoEntered <- Deferred[IO, Unit]
      releaseInfo <- Deferred[IO, Unit]
      failing <- Ref.of[IO, Boolean](true)
      nextValues <- Ref.of[IO, List[String]](List("old-recovered", "new-after-invalidate", "after-retry"))
      collected <- Ref.of[IO, List[Option[String]]](Nil)
      slowRecoveryLogger = new org.typelevel.log4cats.Logger[IO] {
        def error(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] =
          if message.contains("recovered") then infoEntered.complete(()).void >> releaseInfo.get
          else IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
      allocated <- cellOf(
        failing.get.flatMap { broken =>
          if broken then IO.raiseError[String](new RuntimeException("down"))
          else
            nextValues.modify {
              case head :: tail => (tail, head)
              case Nil => (Nil, "unexpected")
            }
        },
        log = Some(slowRecoveryLogger)
      ).allocated
      (cell, release) = allocated
      // Let initial background load fail so the cell is Offline and the next success logs recovery.
      _ <- IO.sleep(1.second)
      subscriber <- cell.updates.evalTap(s => collected.update(_ :+ s.value)).compile.drain.start
      _ <- IO.sleep(1.millisecond)
      // Trigger G1 recovery refresh; it commits and publishes "old-recovered" under lock, then blocks in `info`.
      _ <- failing.set(false)
      g1 <- cell.refresh.start
      _ <- infoEntered.get
      // While G1 is paused inside `logger.info`, invalidate and load G2 ("new-after-invalidate").
      // `invalidate` must not block on the slow logger.
      g2 <- cell.invalidate.timeout(2.seconds)
      // Unblock G1's logger; because `invalidate` displaced G1's in-flight gate, G1 retries and loads "after-retry".
      _ <- releaseInfo.complete(())
      g1Result <- g1.joinWithNever.timeout(2.seconds)
      _ <- release
      _ <- subscriber.joinWithNever.timeout(2.seconds)
      seen <- collected.get
      finalSnap <- cell.get
    } yield (g2, g1Result, seen, finalSnap)

    TestControl.executeEmbed(program).map { (g2, g1Result, seen, finalSnap) =>
      assertEquals(g2.value, Some("new-after-invalidate"))
      assertEquals(g1Result.value, Some("after-retry"))
      assertEquals(finalSnap.value, Some("after-retry"))
      // G1's pre-invalidation snapshot must publish strictly before G2's post-invalidation snapshot.
      assertEquals(seen, List(Some("old-recovered"), Some("new-after-invalidate"), Some("after-retry")))
    }
  }

  test("failingLoggerDoesNotFailRefreshOrKillPeriodicRefreshLoop") {
    def brokenLogger(action: => IO[Unit]): org.typelevel.log4cats.Logger[IO] =
      new org.typelevel.log4cats.Logger[IO] {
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
      "raised" -> brokenLogger(IO.raiseError(new RuntimeException("logger failed"))),
      "sync-throw" -> brokenLogger(throw new IllegalStateException("logger threw synchronously"))
    )

    loggers.traverse_ { case (label, badLogger) =>
      // 1. Offline transition (`warn`) and recovery transition (`info`) inside `runLoad`.
      val runLoadProgram = for {
        failing <- Ref.of[IO, Boolean](true)
        result <- cellOf(
          failing.get.flatMap(broken =>
            if broken then IO.raiseError(new RuntimeException("upstream down")) else IO.pure("v-ok")
          ),
          log = Some(badLogger)
        ).use { cell =>
          for {
            _ <- IO.sleep(1.second)
            offline <- cell.get
            _ <- failing.set(false)
            recovered <- cell.refresh
            // Background periodic loop must keep running after both logger failures.
            _ <- IO.sleep(interval + 1.second)
            afterPeriodic <- cell.get
          } yield (offline, recovered, afterPeriodic)
        }
      } yield result

      // 2. Unexpected periodic refresh failure handler (`handleErrorWith` -> `logger.warn(error)`).
      val syncThrowingMetrics: CacheMetrics[IO] = new CacheMetrics[IO] {
        def hit(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def miss(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def staleRead(cache: String, cluster: ClusterId): IO[Unit] = IO.unit
        def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] =
          throw new RuntimeException("metrics backend crashed")
      }

      val periodicHandlerProgram = for {
        failing <- Ref.of[IO, Boolean](true)
        result <- cellOf(
          failing.get.flatMap(broken =>
            if broken then IO.raiseError(new RuntimeException("upstream down")) else IO.pure("recovered-loop")
          ),
          metrics = syncThrowingMetrics,
          log = Some(badLogger)
        ).use { cell =>
          for {
            _ <- IO.sleep(1.second)
            _ <- failing.set(false)
            _ <- IO.sleep(interval + 1.second)
            after <- cell.get
          } yield after
        }
      } yield result

      TestControl.executeEmbed(runLoadProgram).map { (offline, recovered, afterPeriodic) =>
        assert(offline.status.isOffline, s"[$label] expected Offline, got ${offline.status}")
        assertEquals(recovered.status, SnapshotStatus.Online, clue = label)
        assertEquals(recovered.value, Some("v-ok"), clue = label)
        assertEquals(afterPeriodic.status, SnapshotStatus.Online, clue = label)
        assertEquals(afterPeriodic.value, Some("v-ok"), clue = label)
      } >> TestControl.executeEmbed(periodicHandlerProgram).map { after =>
        assertEquals(after.status, SnapshotStatus.Online, clue = label)
        assertEquals(after.value, Some("recovered-loop"), clue = label)
      }
    }
  }
}
