package kui.cluster.infrastructure.store

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*

import kui.cluster.domain.{ClusterProfile, ProfileVersion, StoreHealth as DomainHealth}
import kui.cluster.infrastructure.TestProfiles
import kui.config.store.{StoreChange, StoreHealth as ConfigHealth, StoreRecord}
import kui.kernel.ClusterId
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Store tail to registry reload, and the four ways it can be subtly wrong: reloading on its own writes,
  * walking a version backwards after a reconnect, losing an emission to one failure, and dying quietly.
  */
final class ProfileChangeListenerSuite extends KuiIOSuite {

  private val at = Instant.parse("2026-09-04T10:15:00Z")

  private def profile(id: String, version: Long): ClusterProfile =
    TestProfiles.profile(id = id, version = version)

  // ------------------------------------------------------------------ the pure part

  test("aClusterNobodyHasSeenIsAnAddition") {
    val (known, events) = ProfileChangeListener.diff(Map.empty, List(profile("prod", 3L)), at)

    assertEquals(events.map(e => (e.clusterId.value, e.kind)), List(("prod", ProfileChanged.Kind.Added)))
    assertEquals(known.get(ClusterId.unsafe("prod")).map(_.value), Some(3L))
  }

  test("aRecordAtAVersionAlreadyHeldIsANoOp") {
    // The store's feed carries this process's own writes back to it — that is how a write is confirmed at
    // all. Reacting to them would reload the registry once per write for no reason, and the first emission
    // after a subscribe, which repeats everything, would reload every cluster in the deployment.
    val known = Map(ClusterId.unsafe("prod") -> ProfileVersion.unsafe(3L))
    val (after, events) = ProfileChangeListener.diff(known, List(profile("prod", 3L)), at)

    assertEquals(events, Nil)
    assertEquals(after, known)
  }

  test("aReplayedOlderRecordNeverWalksTheVersionBackwards") {
    // A store reconnect replays records already applied. A version going backwards would make every
    // downstream service's comparison wrong in the silent direction: they would conclude nothing changed and
    // keep talking to the old brokers with the old credentials.
    val known = Map(ClusterId.unsafe("prod") -> ProfileVersion.unsafe(9L))
    val (after, events) = ProfileChangeListener.diff(known, List(profile("prod", 4L)), at)

    assertEquals(events, Nil)
    assertEquals(after.get(ClusterId.unsafe("prod")).map(_.value), Some(9L))
  }

  test("aClusterMissingFromACompleteListIsARemoval") {
    // Safe only because the store emits whole lists. With deltas, a removal missed during an outage would be
    // lost on that replica for ever, and it would keep serving a cluster that no longer exists.
    val known = Map(
      ClusterId.unsafe("prod") -> ProfileVersion.unsafe(1L),
      ClusterId.unsafe("staging") -> ProfileVersion.unsafe(1L)
    )
    val (after, events) = ProfileChangeListener.diff(known, List(profile("prod", 1L)), at)

    assertEquals(events.map(e => (e.clusterId.value, e.kind)), List(("staging", ProfileChanged.Kind.Removed)))
    assertEquals(after.keySet.map(_.value), Set("prod"))
  }

  test("anEmissionCanAddUpdateAndRemoveAtOnce") {
    val known = Map(
      ClusterId.unsafe("gone") -> ProfileVersion.unsafe(1L),
      ClusterId.unsafe("prod") -> ProfileVersion.unsafe(1L)
    )
    val (_, events) =
      ProfileChangeListener.diff(known, List(profile("prod", 2L), profile("new", 1L)), at)

    assertEquals(
      events.map(e => (e.clusterId.value, e.kind)).toSet,
      Set(
        ("prod", ProfileChanged.Kind.Updated),
        ("new", ProfileChanged.Kind.Added),
        ("gone", ProfileChanged.Kind.Removed)
      )
    )
  }

  // ------------------------------------------------------------------ the wired part

  private def listening[A](
      reconcile: List[ClusterProfile] => IO[Unit],
      initial: Map[ClusterId, ProfileVersion] = Map.empty
  )(use: (ProfileChangeListener[IO], StubConfigStore) => IO[A]): IO[A] =
    for {
      store <- StubConfigStore()
      logger <- FakeStructuredLogger[IO]
      result <- ClusterConfigStoreAdapter
        .resource[IO](store, logger)
        .flatMap(adapter => ProfileChangeListener.resource[IO](adapter, reconcile, logger, initial))
        .use(listener => use(listener, store))
    } yield result

  private def recordFor(p: ClusterProfile, version: Long): StoreRecord =
    StoreRecord(
      1,
      ClusterConfigStoreAdapter.keyFor(p.id).toOption.get,
      version,
      StubConfigStore.At,
      "someone",
      deleted = false,
      ClusterRecordCodec.encode(p)
    )

  test("aStoreChangeReachesTheRegistryOnceAndIsPublished") {
    TestControl.executeEmbed(
      for {
        reconciles <- Ref.of[IO, Int](0)
        seen <- listening(_ => reconciles.update(_ + 1)) { (listener, store) =>
          for {
            _ <- store.hold(recordFor(profile("prod", 1L), 1L))
            _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
            _ <- eventually(listener.known)(_.nonEmpty)
            // The same record again: the read-your-writes echo. It must change nothing.
            _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
            _ <- IO.sleep(10.seconds)
            known <- listener.known
          } yield known
        }
        count <- reconciles.get
      } yield {
        assertEquals(seen.get(ClusterId.unsafe("prod")).map(_.value), Some(1L))
        assertEquals(count, 1)
      }
    )
  }

  test("deletingTheOnlyStoredClusterKnownAtStartupReconcilesImmediately") {
    // Seeded with what the registry resolved at startup. Unseeded, this diffed an empty map against an
    // empty list, found nothing, skipped the reconcile, and left the deleted cluster live until a restart.
    val prod = profile("prod", 1L)

    TestControl.executeEmbed(
      for {
        reconciled <- Ref.of[IO, List[List[ClusterProfile]]](Nil)
        known <- listening(
          profiles => reconciled.update(_ :+ profiles),
          initial = Map(prod.id -> prod.version)
        ) { (listener, store) =>
          for {
            _ <- store.push(
              StoreChange.Deleted(
                ClusterConfigStoreAdapter.keyFor(prod.id).toOption.get,
                2L,
                StubConfigStore.At
              )
            )
            _ <- eventually(reconciled.get)(_.nonEmpty)
            // The versions are committed only after the reconcile succeeded, so wait for the commit too.
            result <- eventually(listener.known)(_.isEmpty)
          } yield result
        }
        calls <- reconciled.get
      } yield {
        assertEquals(calls, List(Nil))
        assertEquals(known, Map.empty[ClusterId, ProfileVersion])
        // The pure half names it: a removal, not silence.
        assertEquals(
          ProfileChangeListener
            .diff(Map(prod.id -> prod.version), Nil, at)
            ._2
            .map(e => (e.clusterId.value, e.kind)),
          List(("prod", ProfileChanged.Kind.Removed))
        )
      }
    )
  }

  test("aSeededListenerDoesNotAnnounceStartupClustersAsAdded") {
    // Every stored cluster resolved at startup used to be logged and published as `Added` on the first
    // unrelated change after it.
    val prod = profile("prod", 1L)
    val staging = profile("staging", 1L)

    TestControl.executeEmbed(
      for {
        reconciled <- Ref.of[IO, List[List[ClusterProfile]]](Nil)
        known <- listening(
          profiles => reconciled.update(_ :+ profiles),
          initial = Map(prod.id -> prod.version)
        ) { (listener, store) =>
          for {
            _ <- store.hold(recordFor(prod, 1L))
            _ <- store.hold(recordFor(staging, 1L))
            _ <- store.push(StoreChange.Upserted(recordFor(staging, 1L)))
            result <- eventually(listener.known)(_.contains(staging.id))
          } yield result
        }
        calls <- reconciled.get
      } yield {
        assertEquals(calls.size, 1)
        assertEquals(known.keySet.map(_.value), Set("prod", "staging"))
        assertEquals(
          ProfileChangeListener
            .diff(Map(prod.id -> prod.version), List(prod, staging), at)
            ._2
            .map(e => (e.clusterId.value, e.kind)),
          List(("staging", ProfileChanged.Kind.Added))
        )
      }
    )
  }

  test("aReconcileThatFailsIsRetriedAndTheEmissionIsNotLost") {
    // A store outage must degrade, not kill. A listener that gave up on the first failure would leave this
    // replica permanently behind, with no error anywhere after the first line.
    TestControl.executeEmbed(
      for {
        attempts <- Ref.of[IO, Int](0)
        succeeded <- Deferred[IO, Unit]
        reconcile = (_: List[ClusterProfile]) =>
          attempts.updateAndGet(_ + 1).flatMap { n =>
            if n < 2 then IO.raiseError(new RuntimeException("the registry was busy"))
            else succeeded.complete(()).void
          }
        known <- listening(reconcile) { (listener, store) =>
          for {
            _ <- store.hold(recordFor(profile("prod", 1L), 1L))
            _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
            _ <- succeeded.get
            result <- eventually(listener.known)(_.nonEmpty)
          } yield result
        }
        tries <- attempts.get
      } yield {
        assertEquals(known.get(ClusterId.unsafe("prod")).map(_.value), Some(1L))
        assert(tries >= 2, s"the failed reconcile was retried, got $tries attempts")
      }
    )
  }

  test("theListenerSurvivesAChangeItCannotDecode") {
    // The undecodable record is dropped by the store adapter, so the listener simply sees a list without it.
    // What must not happen is the feed stopping.
    TestControl.executeEmbed(
      for {
        reconciles <- Ref.of[IO, Int](0)
        known <- listening(_ => reconciles.update(_ + 1)) { (listener, store) =>
          val broken = recordFor(profile("broken", 1L), 1L).copy(payload = io.circe.Json.obj())

          for {
            _ <- store.hold(broken)
            _ <- store.push(StoreChange.Upserted(broken))
            _ <- IO.sleep(1.second)
            _ <- store.hold(recordFor(profile("prod", 1L), 1L))
            _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
            result <- eventually(listener.known)(_.nonEmpty)
          } yield result
        }
      } yield assertEquals(known.keySet.map(_.value), Set("prod"))
    )
  }

  test("subscribersReceiveTheChangeAndNeverTheProfile") {
    // The event carries an id and a version and nothing else. A whole profile on this stream would carry
    // secrets to a subscriber entitled only to a redacted view.
    TestControl.executeEmbed(
      listening(_ => IO.unit) { (listener, store) =>
        for {
          seen <- Ref.of[IO, List[ProfileChanged]](Nil)
          watching <- listener.changes.evalMap(event => seen.update(event :: _)).compile.drain.start
          /*
           * Subscribing is not ordered with respect to pushing. `changes` is `topic.subscribe(...)`, so the
           * fibre above may still be starting when the listener publishes, and a publication with no
           * subscriber is dropped. Pushing fresh clusters until one arrives makes the subscription
           * *observably* live before the change under test is pushed.
           */
          _ <- warmUntilSubscribed(store, seen)
          _ <- store.hold(recordFor(profile("prod", 1L), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
          _ <- eventually(seen.get)(_.exists(_.clusterId.value == "prod"))
          events <- seen.get.map(_.reverse.filter(_.clusterId.value == "prod"))
          _ <- watching.cancel
        } yield {
          assertEquals(events.map(_.clusterId.value), List("prod"))
          assertEquals(events.map(_.kind), List(ProfileChanged.Kind.Added))
        }
      }
    )
  }

  test("theStoreGoingAwayAndComingBackIsLoggedOnceInEachDirection") {
    TestControl.executeEmbed(
      for {
        store <- StubConfigStore()
        logger <- FakeStructuredLogger[IO]
        _ <- ClusterConfigStoreAdapter
          .resource[IO](store, logger)
          .flatMap(adapter => ProfileChangeListener.resource[IO](adapter, _ => IO.unit, logger))
          .use { listener =>
            for {
              _ <- store.hold(recordFor(profile("prod", 1L), 1L))
              _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
              _ <- eventually(listener.known)(_.nonEmpty)
              _ <- store.setHealth(ConfigHealth.Degraded("unreachable", StubConfigStore.At, 1L, Nil))
              _ <- store.hold(recordFor(profile("staging", 1L), 1L))
              _ <- store.push(StoreChange.Upserted(recordFor(profile("staging", 1L), 1L)))
              _ <- eventually(listener.known)(_.size == 2)
              _ <- store.setHealth(ConfigHealth.Healthy(2L, StubConfigStore.At, Nil))
              _ <- store.hold(recordFor(profile("third", 1L), 1L))
              _ <- store.push(StoreChange.Upserted(recordFor(profile("third", 1L), 1L)))
              _ <- eventually(listener.known)(_.size == 3)
            } yield ()
          }
        entries <- logger.entries
        messages = entries.map(_.message)
      } yield {
        // Once each, not once per emission: a line per change would bury the two transitions an operator is
        // actually looking for.
        assertEquals(messages.count(_.contains("has been degraded since")), 1, messages.toString)
        assertEquals(messages.count(_.contains("is available again")), 1, messages.toString)
      }
    )
  }

  test("releasingTheResourceDeregistersTheHandler") {
    // A handler left registered on a store that outlives this resource would keep calling a reconcile whose
    // owner is gone — and, in a test, would keep a fiber alive after the suite finished.
    TestControl.executeEmbed(
      for {
        store <- StubConfigStore()
        logger <- FakeStructuredLogger[IO]
        reconciles <- Ref.of[IO, Int](0)
        stagingDispatched <- Deferred[IO, Unit]
        adapterResource = ClusterConfigStoreAdapter.resource[IO](store, logger)
        _ <- adapterResource.use { adapter =>
          ProfileChangeListener
            .resource[IO](adapter, _ => reconciles.update(_ + 1), logger)
            .use { listener =>
              store.hold(recordFor(profile("prod", 1L), 1L)) *>
                store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L))) *>
                eventually(listener.known)(_.nonEmpty).void
            } *>
            // The listener is gone; the adapter is not. Confirm the change is dispatched through the
            // adapter while never reaching the released listener.
            adapter.onChange { profiles =>
              if profiles.exists(_.id.value == "staging") then stagingDispatched.complete(()).void
              else IO.unit
            } *>
            store.hold(recordFor(profile("staging", 1L), 1L)) *>
            store.push(StoreChange.Upserted(recordFor(profile("staging", 1L), 1L))) *>
            stagingDispatched.get *>
            IO.sleep(5.seconds)
        }
        count <- reconciles.get
      } yield assertEquals(count, 1)
    )
  }

  test("theHealthProjectionTheListenerReadsIsTheDomainsOwn") {
    TestControl.executeEmbed(
      for {
        store <- StubConfigStore()
        logger <- FakeStructuredLogger[IO]
        health <- ClusterConfigStoreAdapter.resource[IO](store, logger).use { adapter =>
          store.setHealth(ConfigHealth.ReadOnly("running from files", Nil)) *> adapter.health
        }
      } yield assertEquals(health, DomainHealth.NotConfigured)
    )
  }

  test("releaseCancelsSleepingRetriesImmediatelyAndLeavesStoreFeedUnblocked") {
    val scenario = for {
      store <- StubConfigStore()
      logger <- FakeStructuredLogger[IO]
      attempts <- Ref.of[IO, Int](0)
      firstAttempt <- Deferred[IO, Unit]
      siblingReceived <- Deferred[IO, List[ClusterProfile]]
      reconcile = (_: List[ClusterProfile]) =>
        attempts.update(_ + 1) *>
          firstAttempt.complete(()).void *>
          IO.raiseError[Unit](new RuntimeException("downstream unavailable"))
      _ <- ClusterConfigStoreAdapter.resource[IO](store, logger).use { adapter =>
        for {
          _ <- adapter.onChange { profiles =>
            if profiles.exists(_.id.value == "staging") then siblingReceived.complete(profiles).void
            else IO.unit
          }
          allocated <- ProfileChangeListener.resource[IO](adapter, reconcile, logger).allocated
          release = allocated._2
          _ <- store.hold(recordFor(profile("prod", 1L), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
          _ <- firstAttempt.get
          // Push a second change while the listener worker is sleeping in backoff: a sibling
          // onChange handler on the same adapter must receive it without waiting for backoff.
          _ <- store.hold(recordFor(profile("staging", 1L), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(profile("staging", 1L), 1L)))
          siblingProfiles <- siblingReceived.get
          beforeRelease <- IO.monotonic
          _ <- release
          afterRelease <- IO.monotonic
          attemptsAtRelease <- attempts.get
          _ <- IO.sleep(5.minutes)
          attemptsAfterWait <- attempts.get
        } yield {
          assert(siblingProfiles.exists(_.id.value == "staging"))
          assertEquals(afterRelease - beforeRelease, Duration.Zero)
          assertEquals(attemptsAfterWait, attemptsAtRelease)
        }
      }
    } yield ()

    TestControl.executeEmbed(scenario)
  }

  test("aPausedSubscriberBeyondQueueCapacityNeverBlocksReconcileAndReceivesCleanEofOnRelease") {
    val totalEvents = 300

    val scenario = for {
      store <- StubConfigStore()
      logger <- FakeStructuredLogger[IO]
      reconciledVersions <- Ref.of[IO, List[Long]](Nil)
      firstReceived <- Deferred[IO, Unit]
      resumeSubscriber <- Deferred[IO, Unit]
      received <- Ref.of[IO, Vector[ProfileChanged]](Vector.empty)
      _ <- ClusterConfigStoreAdapter.resource[IO](store, logger).use { adapter =>
        for {
          allocated <- ProfileChangeListener
            .resource[IO](
              adapter,
              profiles =>
                reconciledVersions.update(existing =>
                  profiles.find(_.id.value == "prod").fold(existing)(p => existing :+ p.version.value)
                ),
              logger
            )
            .allocated
          listener = allocated._1
          release = allocated._2
          subscribed <- Ref.of[IO, List[ProfileChanged]](Nil)
          // Subscribe and pause on the very first prod event so the hub's 256-entry buffer overflows.
          subscriber <- listener.changes
            .evalTap { event =>
              if event.clusterId.value == "prod" then
                received.update(_ :+ event) >>
                  firstReceived.tryGet.flatMap {
                    case None => firstReceived.complete(()) >> resumeSubscriber.get
                    case Some(_) => IO.unit
                  }
              else subscribed.update(event :: _)
            }
            .compile
            .drain
            .start
          _ <- warmUntilSubscribed(store, subscribed)
          // Push version 1 first to confirm the subscriber is registered and paused.
          _ <- store.hold(recordFor(profile("prod", 1L), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(profile("prod", 1L), 1L)))
          _ <- firstReceived.get
          // Push 299 more versions sequentially, waiting for each reconcile so every single event
          // is published into the hub while the subscriber remains completely paused.
          _ <- (2 to totalEvents).toList.traverse_ { v =>
            val rec = recordFor(profile("prod", v.toLong), v.toLong)
            store.hold(rec) *>
              store.push(StoreChange.Upserted(rec)) *>
              eventually(listener.known)(_.get(ClusterId.unsafe("prod")).exists(_.value == v.toLong)).void
          }
          knownAtEnd <- listener.known
          // Release the listener while the subscriber is still paused, then unpause the subscriber
          // and confirm it drains the retained bounded tail cleanly to EOF.
          _ <- release
          _ <- resumeSubscriber.complete(())
          _ <- subscriber.joinWithNever
          observed <- received.get
          reconciled <- reconciledVersions.get
        } yield {
          assertEquals(knownAtEnd.get(ClusterId.unsafe("prod")).map(_.value), Some(totalEvents.toLong))
          assertEquals(reconciled.lastOption, Some(totalEvents.toLong))
          assertEquals(observed.head.version.value, 1L)
          assertEquals(observed.last.version.value, totalEvents.toLong)
          // First element (v1) + at most 256 buffered drop-oldest events.
          assert(observed.size <= 257, s"expected bounded delivery <= 257, got ${observed.size}")
        }
      }
    } yield ()

    TestControl.executeEmbed(scenario)
  }

  test("aFailingLoggerDoesNotStopReconciliationOrEventPublication") {
    val scenario = for {
      store <- StubConfigStore()
      failingLogger = new FailingStructuredLogger[IO](new RuntimeException("log appender exploded"))
      attempts <- Ref.of[IO, Int](0)
      reconciled <- Ref.of[IO, List[Long]](Nil)
      reconcile = (profiles: List[ClusterProfile]) =>
        profiles.find(_.id.value == "prod") match {
          case None => IO.unit
          case Some(prod) =>
            attempts.updateAndGet(_ + 1).flatMap { n =>
              if n == 1 then IO.raiseError(new RuntimeException("transient reconcile failure"))
              else reconciled.update(_ :+ prod.version.value)
            }
        }
      seen <- Ref.of[IO, List[ProfileChanged]](Nil)
      _ <- ClusterConfigStoreAdapter.resource[IO](store, failingLogger).use { adapter =>
        ProfileChangeListener.resource[IO](adapter, reconcile, failingLogger).use { listener =>
          for {
            watching <- listener.changes.evalTap(ev => seen.update(_ :+ ev)).compile.drain.start
            _ <- warmUntilSubscribed(store, seen)
            first = recordFor(profile("prod", 1L), 1L)
            _ <- store.hold(first)
            _ <- store.push(StoreChange.Upserted(first))
            _ <- eventually(listener.known)(_.get(ClusterId.unsafe("prod")).exists(_.value == 1L))
            second = recordFor(profile("prod", 2L), 2L)
            _ <- store.hold(second)
            _ <- store.push(StoreChange.Upserted(second))
            _ <- eventually(listener.known)(_.get(ClusterId.unsafe("prod")).exists(_.value == 2L))
            _ <- eventually(seen.get)(_.exists(ev => ev.clusterId.value == "prod" && ev.version.value == 2L))
            _ <- watching.cancel
          } yield ()
        }
      }
      versions <- reconciled.get
      events <- seen.get.map(_.filter(_.clusterId.value == "prod"))
    } yield {
      assertEquals(versions, List(1L, 2L))
      assertEquals(events.map(_.version.value), List(1L, 2L))
    }

    TestControl.executeEmbed(scenario)
  }

  test("syncKnown adopts gap additions and deletions so subsequent changes reconcile accurately") {
    val prod = profile("prod", 1L)
    val staging = profile("staging", 2L)

    TestControl.executeEmbed(
      for {
        reconciled <- Ref.of[IO, List[List[ClusterProfile]]](Nil)
        result <- listening(
          profiles => reconciled.update(_ :+ profiles),
          initial = Map(prod.id -> prod.version)
        ) { (listener, store) =>
          for {
            // Simulate startup gap: `prod` was deleted and `staging@v2` was added before `onChange`
            // registered, then caught up by `registry.reload` and passed to `syncKnown`.
            _ <- listener.syncKnown(Map(staging.id -> staging.version))
            afterSync <- listener.known
            // Now delete `staging` — the listener must recognize `staging` as known and reconcile `Nil`.
            _ <- store.push(
              StoreChange.Deleted(
                ClusterConfigStoreAdapter.keyFor(staging.id).toOption.get,
                3L,
                StubConfigStore.At
              )
            )
            _ <- eventually(reconciled.get)(_.nonEmpty)
            afterDelete <- eventually(listener.known)(_.isEmpty)
          } yield (afterSync, afterDelete)
        }
        calls <- reconciled.get
      } yield {
        assertEquals(result._1, Map(staging.id -> staging.version))
        assertEquals(result._2, Map.empty[ClusterId, ProfileVersion])
        assertEquals(calls, List(Nil))
      }
    )
  }

  test("syncKnown preserves concurrent worker additions, updates, and removals without regressing") {
    val prod = profile("prod", 1L)
    val prodNewer = profile("prod", 4L)
    val added = profile("added", 1L)
    val gapCluster = profile("gap", 2L)

    TestControl.executeEmbed(
      listening(_ => IO.unit, initial = Map(prod.id -> prod.version)) { (listener, store) =>
        for {
          // Concurrent live worker event arrives before `syncKnown`: `prod` advances to v4 and `added@v1` appears.
          _ <- store.hold(recordFor(prodNewer, 4L))
          _ <- store.hold(recordFor(added, 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(added, 1L)))
          _ <- eventually(listener.known)(m =>
            m.get(prod.id).contains(prodNewer.version) && m.get(added.id).contains(added.version)
          )
          // Catch-up snapshot from slightly earlier reload has `prod@v2` and `gap@v2` (no `added`).
          _ <- listener.syncKnown(
            Map(prod.id -> ProfileVersion.unsafe(2L), gapCluster.id -> gapCluster.version)
          )
          known <- listener.known
        } yield {
          assertEquals(known.get(prod.id), Some(prodNewer.version))
          assertEquals(known.get(added.id), Some(added.version))
          assertEquals(known.get(gapCluster.id), Some(gapCluster.version))
        }
      }
    )
  }

  test("reconcilerResource reconciles changes and syncKnown without allocating a subscriber hub") {
    val prod = profile("prod", 1L)

    TestControl.executeEmbed(
      for {
        store <- StubConfigStore()
        logger <- FakeStructuredLogger[IO]
        reconciled <- Ref.of[IO, List[List[ClusterProfile]]](Nil)
        result <- ClusterConfigStoreAdapter
          .resource[IO](store, logger)
          .flatMap(adapter =>
            ProfileChangeListener.reconcilerResource[IO](
              adapter,
              profiles => reconciled.update(_ :+ profiles),
              logger
            )
          )
          .use { reconciler =>
            for {
              emptyChanges <- reconciler.changes.compile.toList
              _ <- store.hold(recordFor(prod, 1L))
              _ <- store.push(StoreChange.Upserted(recordFor(prod, 1L)))
              knownAfterAdd <- eventually(reconciler.known)(_.contains(prod.id))
              _ <- reconciler.syncKnown(Map(prod.id -> ProfileVersion.unsafe(5L)))
              knownAfterSync <- reconciler.known
            } yield (emptyChanges, knownAfterAdd, knownAfterSync)
          }
        calls <- reconciled.get
      } yield {
        assertEquals(result._1, Nil)
        assertEquals(result._2.get(prod.id), Some(prod.version))
        assertEquals(result._3.get(prod.id), Some(ProfileVersion.unsafe(5L)))
        assertEquals(calls.size, 1)
      }
    )
  }

  /** Pushes clusters nobody has seen until one comes back, which is the first moment the subscription in
    * `changes` is known to be registered. Each attempt uses a fresh id so that every push is a genuine
    * addition: re-pushing one the listener has already recorded publishes nothing at all, which is why
    * retrying the change under test would not have worked.
    */
  private def warmUntilSubscribed(store: StubConfigStore, seen: Ref[IO, List[ProfileChanged]]): IO[Unit] = {
    def attempt(n: Int, remaining: Int): IO[Unit] =
      if remaining <= 0 then
        IO.raiseError(
          new AssertionError("subscription did not become observable within bounded virtual steps")
        )
      else {
        val record = recordFor(profile(s"warm-$n", 1L), 1L)
        store.hold(record) *> store.push(StoreChange.Upserted(record)) *> IO.sleep(10.millis) *>
          seen.get.flatMap(observed => if observed.nonEmpty then IO.unit else attempt(n + 1, remaining - 1))
      }

    attempt(1, maxVirtualSteps)
  }

  private val maxVirtualSteps: Int = 500

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] = {
    def loop(remaining: Int): IO[A] =
      read.flatMap { value =>
        if holds(value) then IO.pure(value)
        else if remaining <= 0 then
          IO.raiseError(
            new AssertionError(
              s"condition did not hold within $maxVirtualSteps virtual-time steps; last value: $value"
            )
          )
        else IO.sleep(10.millis) *> loop(remaining - 1)
      }

    loop(maxVirtualSteps)
  }
}
