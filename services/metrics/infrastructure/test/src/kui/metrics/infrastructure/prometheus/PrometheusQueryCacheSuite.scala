package kui.metrics.infrastructure.prometheus

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import munit.CatsEffectSuite

import kui.kernel.error.{InfrastructureError, KuiError}

final class PrometheusQueryCacheSuite extends CatsEffectSuite {

  private val transient: KuiError = InfrastructureError.Upstream("prometheus", 503)
  private val permanent: KuiError = InfrastructureError.AuthFailed("prometheus")
  private val transientOnly: KuiError => Boolean = _ == transient

  private def cache(maxBytes: Long = 1024L) =
    PrometheusQueryCache.resource[IO, String, String](
      freshTtl = 10.seconds,
      staleTtl = 30.seconds,
      maxBytes = maxBytes,
      weigh = _.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong
    )

  test("fresh hits avoid a second load and expiry refreshes under effect time") {
    val program = cache().use { stored =>
      for {
        loads <- Ref.of[IO, Int](0)
        load = loads.updateAndGet(_ + 1).map(value => Right(s"value-$value"))
        first <- stored.getOrLoad("key")(load)(transientOnly)
        hit <- stored.getOrLoad("key")(load)(transientOnly)
        _ <- IO.sleep(11.seconds)
        refreshed <- stored.getOrLoad("key")(load)(transientOnly)
        count <- loads.get
      } yield (first, hit, refreshed, count)
    }

    TestControl.executeEmbed(program).map { case (first, hit, refreshed, count) =>
      assertEquals(first.map(_.value), Right("value-1"))
      assertEquals(first.map(_.access), Right(QueryCacheAccess.Loaded))
      assertEquals(hit.map(_.access), Right(QueryCacheAccess.Hit))
      assertEquals(refreshed.map(_.value), Right("value-2"))
      assertEquals(count, 2)
    }
  }

  test("identical loads coalesce while different keys execute concurrently") {
    val program = cache().use { stored =>
      for {
        gate <- Deferred[IO, Unit]
        started <- Ref.of[IO, Set[String]](Set.empty)
        loads <- Ref.of[IO, Int](0)
        load = (key: String) => started.update(_ + key) *> loads.update(_ + 1) *> gate.get.as(Right(key))
        first <- stored.getOrLoad("same")(load("same"))(transientOnly).start
        _ <- waitUntil(started.get.map(_.contains("same")))
        second <- stored.getOrLoad("same")(load("duplicate"))(transientOnly).start
        _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
        other <- stored.getOrLoad("other")(load("other"))(transientOnly).start
        _ <- waitUntil(started.get.map(_.size == 2))
        beforeRelease <- loads.get
        _ <- gate.complete(())
        results <- (first.joinWithNever, second.joinWithNever, other.joinWithNever).tupled
      } yield (beforeRelease, results)
    }

    TestControl.executeEmbed(program).map { case (loads, (first, second, other)) =>
      assertEquals(loads, 2)
      assertEquals(first.map(_.value), Right("same"))
      assertEquals(second.map(_.value), Right("same"))
      assertEquals(second.map(_.access), Right(QueryCacheAccess.Coalesced))
      assertEquals(other.map(_.value), Right("other"))
    }
  }

  test("cancelling one waiter does not cancel the shared load needed by another") {
    val program = cache().use { stored =>
      for {
        started <- Deferred[IO, Unit]
        gate <- Deferred[IO, Unit]
        loads <- Ref.of[IO, Int](0)
        load = loads.update(_ + 1) *> started.complete(()).void *> gate.get.as(Right("answer"))
        cancelled <- stored.getOrLoad("key")(load)(transientOnly).start
        _ <- started.get
        waiting <- stored.getOrLoad("key")(load)(transientOnly).start
        _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
        _ <- cancelled.cancel
        _ <- gate.complete(())
        answer <- waiting.joinWithNever
        count <- loads.get
        stats <- stored.stats
      } yield (answer, count, stats)
    }

    TestControl.executeEmbed(program).map { case (answer, count, stats) =>
      assertEquals(answer.map(_.value), Right("answer"))
      assertEquals(answer.map(_.access), Right(QueryCacheAccess.Coalesced))
      assertEquals(count, 1)
      assertEquals(stats.inFlight, 0)
    }
  }

  test("fresh and stale TTL boundaries are inclusive and expire immediately after") {
    val program = cache().use { stored =>
      for {
        loads <- Ref.of[IO, Int](0)
        load = loads.updateAndGet(_ + 1).map(value => Right(s"value-$value"))
        _ <- stored.getOrLoad("fresh")(load)(transientOnly)
        _ <- IO.sleep(10.seconds)
        atFreshBoundary <- stored.getOrLoad("fresh")(load)(transientOnly)
        _ <- IO.sleep(1.nanosecond)
        afterFreshBoundary <- stored.getOrLoad("fresh")(load)(transientOnly)
        _ <- IO.sleep(30.seconds)
        atStaleBoundary <- stored.getOrLoad("fresh")(IO.pure(Left(transient)))(transientOnly)
        _ <- IO.sleep(1.nanosecond)
        afterStaleBoundary <- stored.getOrLoad("fresh")(IO.pure(Left(transient)))(transientOnly)
        count <- loads.get
      } yield (atFreshBoundary, afterFreshBoundary, atStaleBoundary, afterStaleBoundary, count)
    }

    TestControl.executeEmbed(program).map {
      case (atFreshBoundary, afterFreshBoundary, atStaleBoundary, afterStaleBoundary, count) =>
        assertEquals(atFreshBoundary.map(_.access), Right(QueryCacheAccess.Hit))
        assertEquals(afterFreshBoundary.map(_.value), Right("value-2"))
        assertEquals(atStaleBoundary.map(_.freshness), Right(QueryCacheFreshness.Stale))
        assertEquals(afterStaleBoundary, Left(transient))
        assertEquals(count, 2)
    }
  }

  test("stale fallback is transient-only and a load crossing stale expiry is refused") {
    val program = cache().use { stored =>
      for {
        _ <- stored.getOrLoad("permanent")(IO.pure(Right("protected")))(transientOnly)
        _ <- stored.getOrLoad("crossing")(IO.pure(Right("old")))(transientOnly)
        _ <- IO.sleep(11.seconds)
        refused <- stored.getOrLoad("permanent")(IO.pure(Left(permanent)))(transientOnly)
        _ <- IO.sleep(18.seconds)
        crossed <- stored
          .getOrLoad("crossing")(IO.sleep(2.seconds).as(Left(transient)))(transientOnly)
      } yield (refused, crossed)
    }

    TestControl.executeEmbed(program).map { case (refused, crossed) =>
      assertEquals(refused, Left(permanent))
      assertEquals(crossed, Left(transient))
    }
  }

  test("failed loads are not cached and always clear their in-flight entry") {
    val program = cache().use { stored =>
      for {
        first <- stored.getOrLoad("key")(IO.pure(Left(permanent)))(transientOnly)
        afterFailure <- stored.stats
        second <- stored.getOrLoad("key")(IO.pure(Right("recovered")))(transientOnly)
        afterRecovery <- stored.stats
      } yield (first, afterFailure, second, afterRecovery)
    }

    TestControl.executeEmbed(program).map { case (first, failed, second, recovered) =>
      assertEquals(first, Left(permanent))
      assertEquals(failed.entries, 0)
      assertEquals(failed.inFlight, 0)
      assertEquals(second.map(_.value), Right("recovered"))
      assertEquals(recovered.entries, 1)
      assertEquals(recovered.inFlight, 0)
    }
  }

  test("detailed lookups retain loaded versus coalesced access even when a shared load fails") {
    val program = cache().use { stored =>
      for {
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        load = started.complete(()).void *> release.get.as(Left(permanent))
        owner <- stored.lookup("key")(load)(transientOnly).start
        _ <- started.get
        joined <- stored.lookup("key")(load)(transientOnly).start
        _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
        _ <- release.complete(())
        ownerResult <- owner.joinWithNever
        joinedResult <- joined.joinWithNever
      } yield (ownerResult, joinedResult)
    }

    TestControl.executeEmbed(program).map { case (owner, joined) =>
      assertEquals(owner.result, Left(permanent))
      assertEquals(owner.access, QueryCacheAccess.Loaded)
      assertEquals(owner.freshness, QueryCacheFreshness.Fresh)
      assertEquals(joined.result, Left(permanent))
      assertEquals(joined.access, QueryCacheAccess.Coalesced)
      assertEquals(joined.freshness, QueryCacheFreshness.Fresh)
    }
  }

  test("decoded response weight is a hard bound") {
    val program = cache(maxBytes = 5L).use { weighted =>
      for {
        _ <- weighted.getOrLoad("a")(IO.pure(Right("aaa")))(transientOnly)
        _ <- weighted.getOrLoad("b")(IO.pure(Right("bbb")))(transientOnly)
        weightedStats <- weighted.stats
      } yield weightedStats
    }

    TestControl.executeEmbed(program).map { stats =>
      assertEquals(stats.entries, 1)
      assertEquals(stats.weightBytes, 3L)
    }
  }

  test("the decoded-result weigher accounts for UTF-8 labels, samples, timestamps and diagnostics") {
    val at = PrometheusTimestamp.fromInstant(Instant.EPOCH)
    val labels = MetricLabels(Map("é" -> "値"))
    val diagnostics = QueryDiagnostics(warningCount = 2, infoCount = 1)
    val instant = QueryAnswer(
      InstantQueryResult(Vector(InstantSeries(labels, QuerySample(at, finite(1.0))))),
      QueryFreshness.Fresh(Instant.EPOCH),
      diagnostics
    )
    val range = QueryAnswer(
      RangeQueryResult(
        Vector(
          RangeSeries(
            labels,
            Vector(
              QuerySample(at, finite(1.0)),
              QuerySample(at, SampleValue.NonFinite(NonFiniteKind.NaN))
            )
          )
        )
      ),
      QueryFreshness.Stale(Instant.EPOCH, Instant.EPOCH.plusSeconds(1)),
      diagnostics
    )

    assertEquals(PrometheusQueryWeight.instant(instant), 205L)
    assertEquals(PrometheusQueryWeight.range(range), 245L)
  }

  test("an individually overweight decoded result is returned but not retained") {
    val at = PrometheusTimestamp.fromInstant(Instant.EPOCH)
    val answer = QueryAnswer(
      InstantQueryResult(
        Vector(
          InstantSeries(MetricLabels(Map("large" -> "value")), QuerySample(at, finite(1.0)))
        )
      ),
      QueryFreshness.Fresh(Instant.EPOCH),
      QueryDiagnostics.Empty
    )
    val program = PrometheusQueryCache
      .resource[IO, String, QueryAnswer[InstantQueryResult]](
        1.hour,
        2.hours,
        maxBytes = PrometheusQueryWeight.instant(answer) - 1L,
        PrometheusQueryWeight.instant
      )
      .use { stored =>
        for {
          result <- stored.getOrLoad("large")(IO.pure(Right(answer)))(transientOnly)
          stats <- stored.stats
        } yield (result, stats)
      }

    TestControl.executeEmbed(program).map { case (result, stats) =>
      assertEquals(result.map(_.value), Right(answer))
      assertEquals(stats.entries, 0)
      assertEquals(stats.weightBytes, 0L)
    }
  }

  test("an overweight result cannot overflow accounting or evict an existing value") {
    val program = PrometheusQueryCache
      .resource[IO, String, String](
        1.hour,
        2.hours,
        maxBytes = 10L,
        value => if value == "huge" then Long.MaxValue else value.length.toLong
      )
      .use { stored =>
        for {
          _ <- stored.getOrLoad("small")(IO.pure(Right("small")))(transientOnly)
          huge <- stored.getOrLoad("huge")(IO.pure(Right("huge")))(transientOnly)
          retained <- stored.getOrLoad("small")(IO.pure(Right("reloaded")))(transientOnly)
          stats <- stored.stats
        } yield (huge, retained, stats)
      }

    TestControl.executeEmbed(program).map { case (huge, retained, stats) =>
      assertEquals(huge.map(_.value), Right("huge"))
      assertEquals(retained.map(_.access), Right(QueryCacheAccess.Hit))
      assertEquals(stats.entries, 1)
      assertEquals(stats.weightBytes, 5L)
    }
  }

  test("replacement updates rather than accumulates decoded weight") {
    val program = cache(maxBytes = 10L).use { stored =>
      for {
        _ <- stored.getOrLoad("same")(IO.pure(Right("12345")))(transientOnly)
        _ <- IO.sleep(11.seconds)
        _ <- stored.getOrLoad("same")(IO.pure(Right("x")))(transientOnly)
        stats <- stored.stats
      } yield stats
    }

    TestControl.executeEmbed(program).map { stats =>
      assertEquals(stats.entries, 1)
      assertEquals(stats.weightBytes, 1L)
    }
  }

  test("fresh hit refreshes LRU order and evicts the least recently used entry") {
    val program = PrometheusQueryCache
      .resource[IO, String, String](
        freshTtl = 1.minute,
        staleTtl = 2.minutes,
        maxBytes = 1024L,
        weigh = _.length.toLong,
        maxEntries = 2
      )
      .use { stored =>
        for {
          _ <- stored.getOrLoad("a")(IO.pure(Right("aaa")))(transientOnly)
          _ <- stored.getOrLoad("b")(IO.pure(Right("bbb")))(transientOnly)
          // Touch "a" so "b" becomes LRU, then touch "a" again (already MRU fast path).
          hitA1 <- stored.getOrLoad("a")(IO.pure(Right("reloaded-a")))(transientOnly)
          hitA2 <- stored.getOrLoad("a")(IO.pure(Right("reloaded-a")))(transientOnly)
          _ <- stored.getOrLoad("c")(IO.pure(Right("ccc")))(transientOnly)
          checkA <- stored.getOrLoad("a")(IO.pure(Right("reloaded-a")))(transientOnly)
          checkB <- stored.getOrLoad("b")(IO.pure(Right("reloaded-b")))(transientOnly)
          stats <- stored.stats
        } yield (hitA1, hitA2, checkA, checkB, stats)
      }

    TestControl.executeEmbed(program).map { case (hitA1, hitA2, checkA, checkB, stats) =>
      assertEquals(hitA1.map(_.access), Right(QueryCacheAccess.Hit))
      assertEquals(hitA2.map(_.access), Right(QueryCacheAccess.Hit))
      assertEquals(checkA.map(_.access), Right(QueryCacheAccess.Hit))
      assertEquals(checkB.map(_.access), Right(QueryCacheAccess.Loaded))
      assertEquals(checkB.map(_.value), Right("reloaded-b"))
      assertEquals(stats.entries, 2)
      assertEquals(stats.weightBytes, 13L)
    }
  }

  test("expiry index prunes only stale entries while keeping newer entries and same-timestamp writes") {
    val program = cache(maxBytes = 1024L).use { stored =>
      for {
        // Two distinct keys written at the exact same monotonic instant.
        _ <- stored.getOrLoad("old-1")(IO.pure(Right("1111")))(transientOnly)
        _ <- stored.getOrLoad("old-2")(IO.pure(Right("2222")))(transientOnly)
        _ <- IO.sleep(20.seconds)
        _ <- stored.getOrLoad("newer")(IO.pure(Right("33333")))(transientOnly)
        _ <- IO.sleep(11.seconds)
        // t = 31s: old-1 and old-2 exceeded staleTtl (30s); newer is 11s old (stale-eligible, not expired).
        newerStale <- stored.getOrLoad("newer")(IO.pure(Left(transient)))(transientOnly)
        statsAfterPartial <- stored.stats
        _ <- IO.sleep(20.seconds)
        // t = 51s: newer also exceeded staleTtl.
        newerExpired <- stored.getOrLoad("newer")(IO.pure(Left(transient)))(transientOnly)
        statsAfterAll <- stored.stats
      } yield (newerStale, statsAfterPartial, newerExpired, statsAfterAll)
    }

    TestControl.executeEmbed(program).map {
      case (newerStale, statsAfterPartial, newerExpired, statsAfterAll) =>
        assertEquals(newerStale.map(_.freshness), Right(QueryCacheFreshness.Stale))
        assertEquals(newerStale.map(_.value), Right("33333"))
        assertEquals(statsAfterPartial.entries, 1)
        assertEquals(statsAfterPartial.weightBytes, 5L)
        assertEquals(newerExpired, Left(transient))
        assertEquals(statsAfterAll.entries, 0)
        assertEquals(statsAfterAll.weightBytes, 0L)
    }
  }

  test("entry count is a hard bound") {
    val program = PrometheusQueryCache
      .resource[IO, Int, String](1.hour, 2.hours, maxBytes = 4096L, _ => 1L)
      .use { bounded =>
        (0 to PrometheusQueryCache.MaxEntries).toList.traverse_ { key =>
          bounded.getOrLoad(key)(IO.pure(Right(key.toString)))(transientOnly).void
        } *> bounded.stats
      }

    TestControl.executeEmbed(program).map { stats =>
      assertEquals(stats.entries, PrometheusQueryCache.MaxEntries)
      assertEquals(stats.weightBytes, PrometheusQueryCache.MaxEntries.toLong)
    }
  }

  test("source composition partitions the aggregate entry bound across instant and range caches") {
    val perKind = PrometheusQueryClient.CacheEntriesPerKind
    assertEquals(perKind * 2, PrometheusQueryCache.MaxEntries)

    val program = PrometheusQueryCache
      .resource[IO, Int, String](
        1.hour,
        2.hours,
        maxBytes = 4096L,
        _ => 1L,
        maxEntries = perKind
      )
      .use { bounded =>
        (0 to perKind).toList.traverse_ { key =>
          bounded.getOrLoad(key)(IO.pure(Right(key.toString)))(transientOnly).void
        } *> bounded.stats
      }

    TestControl.executeEmbed(program).map { stats =>
      assertEquals(stats.entries, perKind)
      assertEquals(stats.weightBytes, perKind.toLong)
    }
  }

  test("resource release cancels shared loads and clears cache state") {
    val program = for {
      allocated <- cache().allocated
      (stored, release) = allocated
      started <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      waiter <- stored
        .getOrLoad("key")(
          started.complete(()).void *>
            IO.never[Either[KuiError, String]].onCancel(cancelled.complete(()).void)
        )(transientOnly)
        .start
      _ <- started.get
      _ <- release
      _ <- cancelled.get
      result <- waiter.joinWithNever
      stats <- stored.stats
    } yield (result, stats)

    TestControl.executeEmbed(program).map { case (result, stats) =>
      assert(result.isLeft)
      assert(!result.toString.contains("key"), result.toString)
      assertEquals(stats.entries, 0)
      assertEquals(stats.weightBytes, 0L)
      assertEquals(stats.inFlight, 0)
      assertEquals(stats.coalescedWaiters, 0)
      assert(stats.closed)
    }
  }

  test("cancelling a coalesced waiter decrements coalescedWaiters while the shared load continues") {
    val program = cache().use { stored =>
      for {
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        load = started.complete(()).void *> release.get.as(Right("answer"))
        owner <- stored.getOrLoad("key")(load)(transientOnly).start
        _ <- started.get
        waiter <- stored.getOrLoad("key")(load)(transientOnly).start
        _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
        _ <- waiter.cancel
        afterCancel <- stored.stats
        _ <- release.complete(())
        ownerResult <- owner.joinWithNever
        finalStats <- stored.stats
      } yield (afterCancel, ownerResult, finalStats)
    }

    TestControl.executeEmbed(program).map { case (afterCancel, ownerResult, finalStats) =>
      assertEquals(afterCancel.inFlight, 1)
      assertEquals(afterCancel.coalescedWaiters, 0)
      assertEquals(ownerResult.map(_.value), Right("answer"))
      assertEquals(finalStats.inFlight, 0)
      assertEquals(finalStats.coalescedWaiters, 0)
    }
  }

  test("closing the cache immediately unblocks coalesced waiters even when the load is uncancelable") {
    val program = for {
      allocated <- cache().allocated
      (stored, release) = allocated
      started <- Deferred[IO, Unit]
      unblockLoad <- Deferred[IO, Unit]
      load = IO.uncancelable(_ => started.complete(()).void *> unblockLoad.get.as(Right("late")))
      owner <- stored.getOrLoad("key")(load)(transientOnly).start
      _ <- started.get
      waiter <- stored.getOrLoad("key")(load)(transientOnly).start
      _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
      // Release completes all pending flight gates directly without waiting for the uncancelable load.
      releasing <- release.start
      ownerResult <- owner.joinWithNever
      waiterResult <- waiter.joinWithNever
      stats <- stored.stats
      _ <- unblockLoad.complete(())
      _ <- releasing.joinWithNever
    } yield (ownerResult, waiterResult, stats)

    TestControl.executeEmbed(program).map { case (ownerResult, waiterResult, stats) =>
      assert(ownerResult.isLeft, clue = ownerResult)
      assert(waiterResult.isLeft, clue = waiterResult)
      assertEquals(stats.inFlight, 0)
      assertEquals(stats.coalescedWaiters, 0)
      assert(stats.closed)
    }
  }

  test("a weigher failure during finish clears inFlight and completes coalesced waiters") {
    val program = PrometheusQueryCache
      .resource[IO, String, String](
        freshTtl = 10.seconds,
        staleTtl = 30.seconds,
        maxBytes = 1024L,
        weigh = _ => scala.util.Try(Integer.parseInt("not-a-number")).get
      )
      .use { stored =>
        for {
          started <- Deferred[IO, Unit]
          release <- Deferred[IO, Unit]
          load = started.complete(()).void *> release.get.as(Right("answer"))
          owner <- stored.getOrLoad("key")(load)(transientOnly).start
          _ <- started.get
          waiter <- stored.getOrLoad("key")(load)(transientOnly).start
          _ <- waitUntil(stored.stats.map(_.coalescedWaiters == 1))
          _ <- release.complete(())
          ownerResult <- owner.joinWithNever
          waiterResult <- waiter.joinWithNever
          stats <- stored.stats
        } yield (ownerResult, waiterResult, stats)
      }

    TestControl.executeEmbed(program).map { case (ownerResult, waiterResult, stats) =>
      assert(ownerResult.isLeft, clue = ownerResult)
      assert(waiterResult.isLeft, clue = waiterResult)
      assertEquals(stats.inFlight, 0)
      assertEquals(stats.coalescedWaiters, 0)
    }
  }

  test("closing the cache in the acquire-to-dispatch window never invokes load and leaves inFlight at zero") {
    val program = for {
      enteredDispatch <- Deferred[IO, Unit]
      resumeDispatch <- Deferred[IO, Unit]
      loads <- Ref.of[IO, Int](0)
      outcome <- PrometheusQueryCache
        .resourceWithHooks[IO, String, String](
          freshTtl = 10.seconds,
          staleTtl = 30.seconds,
          maxBytes = 1024L,
          weigh = _.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong,
          beforeDispatch = Some(enteredDispatch.complete(()).void *> resumeDispatch.get)
        )
        .use { case (stored, closeCache) =>
          for {
            caller <- stored
              .getOrLoad("key")(loads.update(_ + 1).as(Right("loaded")))(transientOnly)
              .start
            _ <- enteredDispatch.get
            // Close the cache while Supervisor is still open, matching LIFO resource teardown order.
            _ <- closeCache
            _ <- resumeDispatch.complete(())
            result <- caller.joinWithNever
            stats <- stored.stats
            count <- loads.get
          } yield (result, stats, count)
        }
    } yield outcome

    TestControl.executeEmbed(program).map { case (result, stats, count) =>
      assert(result.isLeft, clue = result)
      assertEquals(count, 0, "load must never be invoked after cache.close")
      assertEquals(stats.inFlight, 0)
      assertEquals(stats.coalescedWaiters, 0)
      assert(stats.closed)
    }
  }

  test("closing the cache before runLoad executes never invokes load and leaves inFlight at zero") {
    val program = for {
      enteredLoad <- Deferred[IO, Unit]
      resumeLoad <- Deferred[IO, Unit]
      loads <- Ref.of[IO, Int](0)
      outcome <- PrometheusQueryCache
        .resourceWithHooks[IO, String, String](
          freshTtl = 10.seconds,
          staleTtl = 30.seconds,
          maxBytes = 1024L,
          weigh = _.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong,
          beforeLoad = Some(enteredLoad.complete(()).void *> resumeLoad.get)
        )
        .use { case (stored, closeCache) =>
          for {
            caller <- stored
              .getOrLoad("key")(loads.update(_ + 1).as(Right("loaded")))(transientOnly)
              .start
            _ <- enteredLoad.get
            // Close the cache while Supervisor is still open and the supervised fiber has not entered load.
            _ <- closeCache
            _ <- resumeLoad.complete(())
            result <- caller.joinWithNever
            _ <- IO.cede
            stats <- stored.stats
            count <- loads.get
          } yield (result, stats, count)
        }
    } yield outcome

    TestControl.executeEmbed(program).map { case (result, stats, count) =>
      assert(result.isLeft, clue = result)
      assertEquals(count, 0, "load must never be invoked after cache.close")
      assertEquals(stats.inFlight, 0)
      assertEquals(stats.coalescedWaiters, 0)
      assert(stats.closed)
    }
  }

  private def waitUntil(condition: IO[Boolean]): IO[Unit] =
    condition.flatMap(if _ then IO.unit else IO.cede *> waitUntil(condition))

  private def finite(value: Double): SampleValue.Finite =
    SampleValue.finite(value).fold(problem => fail(problem.toString), identity)
}
