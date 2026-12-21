package kui.cache

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*

import kui.kernel.ClusterId
import kui.testkit.KuiIOSuite

/** The four promises of ADR-016's bounded cache: it bounds, it expires, it loads once, and it says what it is
  * doing.
  */
final class BoundedCacheSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("prod-eu")

  private def cacheOf(
      maxSize: Long,
      ttl: Option[FiniteDuration]
  ): Resource[IO, (BoundedCache[IO, String, String], FakeCacheMetrics[IO])] =
    for {
      metrics <- Resource.eval(FakeCacheMetrics.create[IO])
      cache <- BoundedCache.make[IO, String, String]("test.cache", cluster, maxSize, ttl, metrics)
    } yield (cache, metrics)

  test("a value that was put is a value that is got") {
    cacheOf(10, None).use { (cache, _) =>
      cache.put("k", "v") >> cache.get("k").assertEquals(Some("v"))
    }
  }

  test("a key that was never written is a miss, not an error") {
    cacheOf(10, None).use((cache, _) => cache.get("absent").assertEquals(None))
  }

  test("it evicts at the bound rather than growing without limit") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        _ <- (1 to 500).toList.traverse_(n => cache.put(s"k$n", s"v$n"))
        stats <- cache.stats
        // Caffeine evicts approximately, keeping the entries actually being used, so the assertion is
        // that the cache stayed near its bound — not that it never held an eleventh entry for a moment.
        // The number that matters to an operator is that 500 writes into a cache of 10 did not retain 500.
        _ <- IO(assert(stats.size <= 20L, s"size was ${stats.size}"))
        _ <- IO(assert(stats.evictions > 0L, s"evictions were ${stats.evictions}"))
      } yield ()
    }
  }

  test("an entry expires after its time to live, and the cache does not hand back a stale value") {
    // Virtual time. The contract is about what is true an hour later, and a suite that waited an hour
    // would be untestable, while one that waited a second would be flaky.
    TestControl.executeEmbed {
      cacheOf(10, Some(1.hour)).use { (cache, _) =>
        for {
          _ <- cache.put("k", "v")
          _ <- IO.sleep(59.minutes)
          _ <- cache.get("k").assertEquals(Some("v"))
          _ <- IO.sleep(2.minutes)
          _ <- cache.get("k").assertEquals(None)
        } yield ()
      }
    }
  }

  test("a cache with no time to live keeps a value indefinitely, which is right for an immutable key") {
    TestControl.executeEmbed {
      cacheOf(10, None).use { (cache, _) =>
        cache.put("schema-42", "{}") >> IO.sleep(30.days) >> cache.get("schema-42").assertEquals(Some("{}"))
      }
    }
  }

  test("getOrLoad loads exactly once for concurrent callers, so a burst of reads is one upstream call") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        loads <- Ref.of[IO, Int](0)
        load = loads.update(_ + 1) >> IO.cede >> IO.pure("loaded")
        results <- List.fill(50)(cache.getOrLoad("k")(load)).parSequence
        _ <- IO(assertEquals(results.distinct, List("loaded")))
        // Fifty records of a page arriving at the same missing schema must produce one registry call.
        // Fifty would be a cache that turns a read burst into an upstream burst exactly when the
        // upstream is already the slow thing.
        _ <- loads.get.assertEquals(1)
      } yield ()
    }
  }

  test("getOrLoad runs misses for different keys concurrently") {
    val readers = 20

    TestControl.executeEmbed {
      cacheOf(readers, None).use { (cache, _) =>
        for {
          started <- IO.monotonic
          results <- (1 to readers).toList.parTraverse { index =>
            val key = s"k-$index"
            cache.getOrLoad(key)(IO.sleep(1.second).as(key))
          }
          finished <- IO.monotonic
        } yield {
          assertEquals(results, (1 to readers).toList.map(index => s"k-$index"))
          assertEquals(
            finished - started,
            1.second,
            clue = s"$readers independent cache misses were serialized"
          )
        }
      }
    }
  }

  test("concurrent callers share a failing load but a later caller retries") {
    val readers = 20
    val failure = new RuntimeException("upstream down")

    TestControl.executeEmbed {
      cacheOf(10, None).use { (cache, _) =>
        for {
          attempts <- Ref.of[IO, Int](0)
          load = attempts.update(_ + 1) >> IO.sleep(1.second) >> IO.raiseError[String](failure)
          answers <- List.fill(readers)(cache.getOrLoad("k")(load).attempt).parSequence
          firstBatch <- attempts.get
          retried <- cache.getOrLoad("k")(load).attempt
          afterRetry <- attempts.get
        } yield {
          assertEquals(answers.distinct, List(Left(failure)))
          assertEquals(firstBatch, 1, s"$readers concurrent callers made $firstBatch failing loads")
          assertEquals(retried, Left(failure))
          assertEquals(afterRetry, 2, "a failed load was cached instead of retried")
        }
      }
    }
  }

  test("cancelling a load releases callers waiting for the same key") {
    TestControl.executeEmbed {
      cacheOf(10, None).use { (cache, _) =>
        for {
          attempts <- Ref.of[IO, Int](0)
          started <- Deferred[IO, Unit]
          load = attempts.getAndUpdate(_ + 1).flatMap {
            case 0 => started.complete(()).void >> IO.never[String]
            case _ => IO.pure("recovered")
          }
          leader <- cache.getOrLoad("k")(load).start
          _ <- started.get
          waiting <- cache.getOrLoad("k")(load).start
          _ <- IO.sleep(1.millisecond)
          _ <- leader.cancel
          result <- waiting.joinWithNever.timeout(1.second)
          made <- attempts.get
        } yield {
          assertEquals(result, "recovered")
          assertEquals(made, 2)
        }
      }
    }
  }

  test("writeEntry failure cleans up inFlight, wakes parked waiters, and lets later callers recover") {
    TestControl.executeEmbed {
      cacheOf(10, None).use { (cache, _) =>
        for {
          entered <- Deferred[IO, Unit]
          release <- Deferred[IO, Unit]
          attempts <- Ref.of[IO, Int](0)
          load = attempts.getAndUpdate(_ + 1).flatMap {
            case 0 => entered.complete(()).void >> release.get.as(Option.empty[String].orNull)
            case _ => IO.pure("recovered")
          }
          leader <- cache.getOrLoad("k")(load).attempt.start
          _ <- entered.get
          waiter <- cache.getOrLoad("k")(load).attempt.start
          _ <- IO.sleep(1.millisecond)
          _ <- release.complete(())
          leaderOutcome <- leader.joinWithNever.timeout(1.second)
          waiterOutcome <- waiter.joinWithNever.timeout(1.second)
          recovered <- cache.getOrLoad("k")(load).timeout(1.second)
          stored <- cache.get("k")
          made <- attempts.get
        } yield {
          assert(leaderOutcome.left.exists(_.isInstanceOf[NullPointerException]), leaderOutcome.toString)
          assert(waiterOutcome.left.exists(_.isInstanceOf[NullPointerException]), waiterOutcome.toString)
          assertEquals(recovered, "recovered")
          assertEquals(stored, Some("recovered"))
          assertEquals(made, 2)
        }
      }
    }
  }

  test("a failing load is not cached: the next caller tries again") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        attempts <- Ref.of[IO, Int](0)
        failing = attempts.update(_ + 1) >> IO.raiseError[String](new RuntimeException("upstream down"))
        _ <- cache.getOrLoad("k")(failing).attempt
        _ <- cache.getOrLoad("k")(failing).attempt
        _ <- attempts.get.assertEquals(2)
        _ <- cache.get("k").assertEquals(None)
      } yield ()
    }
  }

  List(false, true).foreach { all =>
    test(s"invalidation fences active loaders and their waiters (all=$all)") {
      TestControl.executeEmbed {
        cacheOf(10, None).use { (cache, _) =>
          for {
            entered <- Deferred[IO, Unit]
            release <- Deferred[IO, Unit]
            attempts <- Ref.of[IO, Int](0)
            load = attempts.getAndUpdate(_ + 1).flatMap {
              case 0 => entered.complete(()).void >> release.get.as("old")
              case _ => IO.pure("new")
            }
            first <- cache.getOrLoad("k")(load).start
            _ <- entered.get
            waiter <- cache.getOrLoad("k")(load).start
            _ <- IO.sleep(1.millisecond)
            _ <- if all then cache.invalidateAll else cache.invalidate("k")
            _ <- release.complete(())
            a <- first.joinWithNever
            b <- waiter.joinWithNever
            stored <- cache.get("k")
          } yield {
            assertEquals(a, "new")
            assertEquals(b, "new")
            assertEquals(stored, Some("new"))
          }
        }
      }
    }
  }

  test("invalidate removes one key and leaves the rest") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        _ <- cache.put("a", "1") >> cache.put("b", "2")
        _ <- cache.invalidate("a")
        _ <- cache.get("a").assertEquals(None)
        _ <- cache.get("b").assertEquals(Some("2"))
      } yield ()
    }
  }

  test("put fences an active getOrLoad loader so stale loads cannot overwrite the newer put value") {
    TestControl.executeEmbed {
      cacheOf(10, None).use { (cache, _) =>
        for {
          entered <- Deferred[IO, Unit]
          release <- Deferred[IO, Unit]
          attempts <- Ref.of[IO, Int](0)
          staleLoad = attempts.getAndUpdate(_ + 1).flatMap {
            case 0 => entered.complete(()).void >> release.get.as("stale")
            case _ => IO.raiseError(new AssertionError("unexpected second load after put"))
          }
          leader <- cache.getOrLoad("k")(staleLoad).start
          _ <- entered.get
          waiter <- cache
            .getOrLoad("k")(IO.raiseError(new AssertionError("waiter should read put value, not reload")))
            .start
          _ <- IO.sleep(1.millisecond)
          _ <- cache.put("k", "fresh")
          // Waiter is released immediately by `put` and reads "fresh" without waiting for the stale loader.
          waiterResult <- waiter.joinWithNever
          // Release the displaced stale loader; it must not overwrite "fresh" in the cache.
          _ <- release.complete(())
          leaderResult <- leader.joinWithNever
          stored <- cache.get("k")
          loadCount <- attempts.get
        } yield {
          assertEquals(waiterResult, "fresh")
          assertEquals(leaderResult, "fresh")
          assertEquals(stored, Some("fresh"))
          assertEquals(loadCount, 1)
        }
      }
    }
  }

  test("post-race peek hit inside joinOrLoad does not reset expireAfterWrite TTL") {
    TestControl.executeEmbed {
      for {
        metrics <- FakeCacheMetrics.create[IO]
        _ <- BoundedCache
          .makeImpl[IO, String, String]("test.ttl", cluster, 10, Some(10.minutes), metrics)
          .use { impl =>
            for {
              _ <- impl.put("k", "v1")
              _ <- IO.sleep(6.minutes)
              // Simulates a fiber that missed the fast-path peek before `put` and later enters `joinOrLoad`.
              value <- impl.joinOrLoad("k")(
                IO.raiseError(new AssertionError("post-race peek should hit without calling load"))
              )
              hitsAfterJoin <- metrics.countOf("hit")
              missesAfterJoin <- metrics.countOf("miss")
              // 6m + 5m = 11m > 10m TTL from the original `put`. If `joinOrLoad` had re-written the entry
              // at t=6m, it would still be alive until t=16m.
              _ <- IO.sleep(5.minutes)
              afterExpiry <- impl.get("k")
            } yield {
              assertEquals(value, "v1")
              assertEquals(hitsAfterJoin, 1)
              assertEquals(missesAfterJoin, 0)
              assertEquals(afterExpiry, None)
            }
          }
      } yield ()
    }
  }

  test("invalidateAll drops everything, which is what a profile change needs") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        _ <- cache.put("a", "1") >> cache.put("b", "2")
        _ <- cache.invalidateAll
        _ <- cache.stats.map(_.size).assertEquals(0L)
      } yield ()
    }
  }

  test("hits and misses reach the metrics, which is ADR-016's requirement on every cache") {
    cacheOf(10, None).use { (cache, metrics) =>
      for {
        _ <- cache.get("absent")
        _ <- cache.put("k", "v")
        _ <- cache.get("k")
        _ <- metrics.countOf("miss").assertEquals(1)
        _ <- metrics.countOf("hit").assertEquals(1)
        entries <- metrics.entries
        _ <- IO(assert(entries.forall(e => e.cache == "test.cache" && e.cluster == cluster)))
      } yield ()
    }
  }

  test("getOrLoad counts a miss on the load and a hit on every read after it") {
    cacheOf(10, None).use { (cache, metrics) =>
      for {
        _ <- cache.getOrLoad("k")(IO.pure("v"))
        _ <- cache.getOrLoad("k")(IO.pure("v"))
        _ <- cache.getOrLoad("k")(IO.pure("v"))
        _ <- metrics.countOf("miss").assertEquals(1)
        _ <- metrics.countOf("hit").assertEquals(2)
      } yield ()
    }
  }

  test("stats report the counts Caffeine recorded, so an operator can see whether the cache is helping") {
    cacheOf(10, None).use { (cache, _) =>
      for {
        _ <- cache.get("absent")
        _ <- cache.put("k", "v")
        _ <- cache.get("k")
        stats <- cache.stats
        _ <- IO(assertEquals(stats.hits, 1L))
        _ <- IO(assertEquals(stats.misses, 1L))
        _ <- IO(assertEquals(stats.size, 1L))
      } yield ()
    }
  }

  test("releasing the resource empties the cache, so a closed cache holds nothing") {
    for {
      metrics <- FakeCacheMetrics.create[IO]
      escaped <- BoundedCache
        .make[IO, String, String]("test.cache", cluster, 10, None, metrics)
        .use(cache => cache.put("k", "v").as(cache))
      _ <- escaped.get("k").assertEquals(None)
    } yield ()
  }

  test("failing and synchronously throwing metrics never break get, getOrLoad, or poison waiters") {
    def metricsFailingWith(action: => IO[Unit]): CacheMetrics[IO] = new CacheMetrics[IO] {
      def hit(cache: String, cluster: ClusterId): IO[Unit] = action
      def miss(cache: String, cluster: ClusterId): IO[Unit] = action
      def staleRead(cache: String, cluster: ClusterId): IO[Unit] = action
      def refreshFailed(cache: String, cluster: ClusterId): IO[Unit] = action
    }

    val cases: List[(String, CacheMetrics[IO])] = List(
      "raised" -> metricsFailingWith(IO.raiseError(new RuntimeException("metrics down"))),
      "sync-throw" -> metricsFailingWith(throw new IllegalStateException("metrics sync throw"))
    )

    TestControl.executeEmbed {
      cases.traverse_ { case (label, brokenMetrics) =>
        BoundedCache.make[IO, String, String]("test.cache", cluster, 10, None, brokenMetrics).use { cache =>
          for {
            loads <- Ref.of[IO, Int](0)
            absent <- cache.get("missing")
            concurrent <- List
              .fill(20)(cache.getOrLoad("k")(loads.update(_ + 1) >> IO.sleep(100.millis).as("loaded")))
              .parSequence
            warm <- cache.get("k")
            warmOrLoad <- cache.getOrLoad("k")(IO.raiseError(new AssertionError("should not reload")))
            loadCount <- loads.get
          } yield {
            assertEquals(absent, None, clue = label)
            assertEquals(concurrent, List.fill(20)("loaded"), clue = label)
            assertEquals(warm, Some("loaded"), clue = label)
            assertEquals(warmOrLoad, "loaded", clue = label)
            assertEquals(loadCount, 1, clue = label)
          }
        }
      }
    }
  }

  test("otel4s metrics bind cleanly through BoundedCache and preserve expiry under concurrent TTL reads") {
    TestControl.executeEmbed {
      for {
        otelMetrics <- CacheMetrics.otel4s[IO](org.typelevel.otel4s.metrics.Meter.noop[IO])
        _ <- BoundedCache
          .make[IO, String, String]("test.ttl", cluster, 64, Some(10.minutes), otelMetrics)
          .use { cache =>
            for {
              _ <- cache.put("k", "v1")
              _ <- IO.sleep(5.minutes)
              before <- List.fill(20)(cache.get("k")).parSequence
              _ <- IO.sleep(6.minutes)
              after <- List.fill(20)(cache.get("k")).parSequence
            } yield {
              assertEquals(before.distinct, List(Some("v1")))
              assertEquals(after.distinct, List(None))
            }
          }
      } yield ()
    }
  }

  test("TypedBoundedCache.getOrLoadEither coalesces concurrent typed failures without caching them") {
    val readers = 20

    TestControl.executeEmbed {
      for {
        metrics <- FakeCacheMetrics.create[IO]
        _ <- BoundedCache
          .makeEither[IO, String, String, String]("test.either", cluster, 10, None, metrics)
          .use { cache =>
            for {
              attempts <- Ref.of[IO, Int](0)
              failMode <- Ref.of[IO, Boolean](true)
              load = attempts.update(_ + 1) >> IO.sleep(1.second) >> failMode.get.map {
                case true => Left("typed-error")
                case false => Right("recovered")
              }
              firstBatch <- List.fill(readers)(cache.getOrLoadEither("k")(load)).parSequence
              afterFirst <- attempts.get
              cachedAfterFail <- cache.get("k")
              _ <- failMode.set(false)
              secondBatch <- List.fill(readers)(cache.getOrLoadEither("k")(load)).parSequence
              afterSecond <- attempts.get
              warm <- cache.getOrLoadEither("k")(
                IO.raiseError(new AssertionError("warm entry should not reload"))
              )
            } yield {
              assertEquals(firstBatch.distinct, List(Left("typed-error")))
              assertEquals(afterFirst, 1, s"$readers concurrent typed failures made $afterFirst loads")
              assertEquals(cachedAfterFail, None, "a typed Left failure must never be cached")
              assertEquals(secondBatch.distinct, List(Right("recovered")))
              assertEquals(afterSecond, 2)
              assertEquals(warm, Right("recovered"))
            }
          }
      } yield ()
    }
  }

  test("TypedBoundedCache.getOrLoadEither propagates unexpected defects without caching and wakes waiters") {
    val defect = new IllegalStateException("unexpected boom")

    TestControl.executeEmbed {
      for {
        metrics <- FakeCacheMetrics.create[IO]
        _ <- BoundedCache
          .makeEither[IO, String, String, String]("test.either", cluster, 10, None, metrics)
          .use { cache =>
            for {
              attempts <- Ref.of[IO, Int](0)
              load = attempts.getAndUpdate(_ + 1).flatMap {
                case 0 => IO.sleep(1.second) >> IO.raiseError[Either[String, String]](defect)
                case _ => IO.pure(Right("ok"))
              }
              failed <- List.fill(10)(cache.getOrLoadEither("k")(load).attempt).parSequence
              afterFail <- attempts.get
              recovered <- cache.getOrLoadEither("k")(load)
              afterRecover <- attempts.get
            } yield {
              assertEquals(failed.distinct, List(Left(defect)))
              assertEquals(afterFail, 1)
              assertEquals(recovered, Right("ok"))
              assertEquals(afterRecover, 2)
            }
          }
      } yield ()
    }
  }

  test("TypedBoundedCache.getOrLoadEither cancellation releases waiters and put fences stale flights") {
    TestControl.executeEmbed {
      for {
        metrics <- FakeCacheMetrics.create[IO]
        _ <- BoundedCache
          .makeEither[IO, String, String, String]("test.either", cluster, 10, None, metrics)
          .use { cache =>
            for {
              // Cancellation of leader releases waiter.
              started <- Deferred[IO, Unit]
              attempts <- Ref.of[IO, Int](0)
              cancelLoad = attempts.getAndUpdate(_ + 1).flatMap {
                case 0 => started.complete(()).void >> IO.never[Either[String, String]]
                case _ => IO.pure(Right("after-cancel"))
              }
              leader <- cache.getOrLoadEither("cancel-k")(cancelLoad).start
              _ <- started.get
              waiter <- cache.getOrLoadEither("cancel-k")(cancelLoad).start
              _ <- IO.sleep(1.millisecond)
              _ <- leader.cancel
              waiterRes <- waiter.joinWithNever.timeout(1.second)

              // `put` fences a stale flight that would have returned Left.
              entered <- Deferred[IO, Unit]
              release <- Deferred[IO, Unit]
              staleLoad = entered.complete(()).void >> release.get.as(Left("stale-failure"))
              fencedLeader <- cache.getOrLoadEither("put-k")(staleLoad).start
              _ <- entered.get
              _ <- cache.put("put-k", "fresh-value")
              _ <- release.complete(())
              fencedRes <- fencedLeader.joinWithNever.timeout(1.second)
              stored <- cache.get("put-k")
            } yield {
              assertEquals(waiterRes, Right("after-cancel"))
              assertEquals(fencedRes, Right("fresh-value"))
              assertEquals(stored, Some("fresh-value"))
            }
          }
      } yield ()
    }
  }
}
