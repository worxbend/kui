package kui.cluster.infrastructure.store

import scala.concurrent.duration.*

import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import io.circe.Json

import kui.cluster.domain.{ClusterConfigStore, ClusterProfile, ProfileOrigin, ProfileVersion, StoreHealth}
import kui.cluster.infrastructure.TestProfiles
import kui.config.store.{
  ConfigStore,
  StoreChange,
  StoreHealth as ConfigHealth,
  StoreKey,
  StoreRecord,
  StoreSection
}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The cluster context's window onto the metadata store.
  *
  * Every case here is about a decision the adapter makes rather than about the store, which has its own suite
  * against a real broker: which key it writes, what a create looks like as opposed to an update, what happens
  * to one record it cannot read, and what the store's health means to a domain that must not see the store's
  * own types.
  */
final class ClusterConfigStoreAdapterSuite extends KuiIOSuite {

  private def adapter[A](use: (ClusterConfigStore[IO], StubConfigStore) => IO[A]): IO[A] =
    for {
      store <- StubConfigStore()
      logger <- FakeStructuredLogger[IO]
      result <- ClusterConfigStoreAdapter.resource[IO](store, logger).use(a => use(a, store))
    } yield result

  private def recordFor(profile: ClusterProfile, version: Long): StoreRecord =
    StoreRecord(
      envelopeVersion = 1,
      key = ClusterConfigStoreAdapter.keyFor(profile.id).toOption.get,
      version = version,
      updatedAt = StubConfigStore.At,
      updatedBy = "someone",
      deleted = false,
      payload = ClusterRecordCodec.encode(profile)
    )

  test("theKeyIsClusterSlashTheClusterId") {
    assertEquals(
      ClusterConfigStoreAdapter.keyFor(ClusterId.unsafe("prod-eu")).map(_.render),
      Right(StoreKey.cluster("prod-eu").toOption.get.render)
    )
    assertEquals(
      ClusterConfigStoreAdapter.clusterIdOf(StoreKey.cluster("prod-eu").toOption.get).map(_.value),
      Some("prod-eu")
    )
    // Everything outside this adapter's prefix is filtered out rather than misread as a cluster.
    assertEquals(ClusterConfigStoreAdapter.clusterIdOf(StoreKey.SettingsGlobal), None)
    assertEquals(ClusterConfigStoreAdapter.clusterIdOf(StoreKey.RbacRoles), None)
  }

  test("anEmptyStoreIsRightNilAndNotAFailure") {
    adapter((a, _) => a.list).assertEquals(Right(Nil))
  }

  test("listReturnsEveryStoredProfileInKeyOrder") {
    adapter { (a, store) =>
      for {
        _ <- store.hold(recordFor(TestProfiles.profile(id = "staging"), 3L))
        _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 7L))
        listed <- a.list
      } yield listed match {
        case Left(error) => fail(s"list failed: ${error.code.wire}")
        case Right(profiles) =>
          assertEquals(profiles.map(_.id.value), List("prod", "staging"))
          // A stored record carries its own version and is marked as coming from the store; the registry
          // that overlays it on static configuration decides the final origin.
          assertEquals(profiles.map(_.version.value), List(7L, 3L))
          assertEquals(profiles.map(_.origin).distinct, List(ProfileOrigin.Stored))
      }
    }
  }

  test("oneMalformedRecordIsSkippedAndTheOthersStillLoad") {
    // A startup that dies on one bad row is an outage caused by a typo — and it locks the operator out of
    // the very screen that would let them fix it.
    adapter { (a, store) =>
      val broken = recordFor(TestProfiles.profile(id = "broken"), 1L)
        .copy(payload = Json.obj("displayName" -> Json.fromString("only half a record")))

      for {
        _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 1L))
        _ <- store.hold(broken)
        listed <- a.list
      } yield assertEquals(listed.map(_.map(_.id.value)), Right(List("prod")))
    }
  }

  List(
    "Long.MinValue" -> Long.MinValue,
    "Long.MaxValue" -> Long.MaxValue,
    "just above FiniteDuration ceiling" -> ((Long.MaxValue / 1_000_000L) + 1L)
  ).foreach { case (label, badMs) =>
    test(s"listSkipsARecordWithOutOfRangeAdminDurationInsteadOfCrashing-$label") {
      adapter { (a, store) =>
        val badProfile = TestProfiles.profile(id = "corrupt-duration")
        val corruptPayload = ClusterRecordCodec
          .encode(badProfile)
          .deepMerge(Json.obj("admin" -> Json.obj("requestTimeoutMs" -> Json.fromLong(badMs))))
        val corruptRecord = recordFor(badProfile, 1L).copy(payload = corruptPayload)

        for {
          _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 1L))
          _ <- store.hold(corruptRecord)
          listed <- a.list
        } yield assertEquals(listed.map(_.map(_.id.value)), Right(List("prod")))
      }
    }
  }

  test("getDistinguishesAnAbsentKeyFromAnUnreadableOne") {
    adapter { (a, store) =>
      val broken = recordFor(TestProfiles.profile(id = "broken"), 1L).copy(payload = Json.obj())

      for {
        absent <- a.get(ClusterId.unsafe("nothing-here"))
        _ <- store.hold(broken)
        // Asked about *this* record by id, so a decode failure is a failure. Answering "there is no such
        // cluster" would send the caller off to create a duplicate.
        unreadable <- a.get(ClusterId.unsafe("broken"))
      } yield {
        assertEquals(absent, Right(None))
        assertEquals(unreadable.left.map(_.code), Left(ErrorCode.Validation))
      }
    }
  }

  test("listSkipsAndGetRejectsStoredRecordsWithNonPositiveVersion") {
    adapter { (a, store) =>
      val valid = recordFor(TestProfiles.profile(id = "prod"), 2L)
      val zeroVersion = recordFor(TestProfiles.profile(id = "zero-ver"), 0L)
      val negVersion = recordFor(TestProfiles.profile(id = "neg-ver"), -3L)

      for {
        _ <- store.hold(valid)
        _ <- store.hold(zeroVersion)
        _ <- store.hold(negVersion)
        listed <- a.list
        zeroGot <- a.get(ClusterId.unsafe("zero-ver"))
        negGot <- a.get(ClusterId.unsafe("neg-ver"))
      } yield {
        assertEquals(listed.map(_.map(_.id.value)), Right(List("prod")))
        assertEquals(zeroGot.left.map(_.code), Left(ErrorCode.Validation))
        assertEquals(negGot.left.map(_.code), Left(ErrorCode.Validation))
      }
    }
  }

  test("aCreateWritesWithNoBaseVersionAndAnUpdateWritesWithTheOneItRead") {
    // `ProfileVersion.Static` is zero and means "never stored". The store spells that as "this key must not
    // exist yet"; asking it to match version 0 instead would make every create look like a conflict.
    adapter { (a, store) =>
      for {
        _ <- a.put(TestProfiles.profile(id = "prod"), ProfileVersion.Static)
        _ <- a.put(TestProfiles.profile(id = "prod", version = 4L), ProfileVersion.unsafe(4L))
        writes <- store.writes.get
      } yield assertEquals(writes.map(_._2).reverse, List(None, Some(4L)))
    }
  }

  test("aSuccessfulWriteComesBackAtItsNewVersionAndAsStored") {
    adapter { (a, _) =>
      a.put(TestProfiles.profile(id = "prod"), ProfileVersion.Static).map {
        case Left(error) => fail(s"the write failed: ${error.code.wire}")
        case Right(profile) =>
          assertEquals(profile.version.value, 1L)
          assertEquals(profile.origin, ProfileOrigin.Stored)
      }
    }
  }

  test("aLostRaceComesBackAsTheVersionConflictTheApiAlreadyServes") {
    // The exit criterion names this code: the loser of a two-replica race sees exactly it. The store
    // classifies the failure; the adapter carries it through without reinterpreting it.
    adapter { (a, store) =>
      for {
        _ <- store.failWritesWith(
          ApplicationError.Remote(ErrorCode.ConfigVersionConflict, "stale version", Nil)
        )
        result <- a.put(TestProfiles.profile(), ProfileVersion.unsafe(2L))
      } yield assertEquals(result.left.map(_.code), Left(ErrorCode.ConfigVersionConflict))
    }
  }

  test("aWriteWithNoStoreIsRefusedAndNeverBuffered") {
    adapter { (a, store) =>
      for {
        _ <- store.failWritesWith(kui.config.store.ConfigStore.notConfigured)
        result <- a.put(TestProfiles.profile(), ProfileVersion.Static)
      } yield assertEquals(result.left.map(_.code), Left(ErrorCode.StoreNotConfigured))
    }
  }

  test("anUnreachableStoreRejectsAWriteRatherThanLosingIt") {
    // A queued configuration change that silently applies twenty minutes later is worse than a refusal.
    adapter { (a, store) =>
      for {
        _ <- store.failWritesWith(InfrastructureError.Unreachable("kui-store", "TimeoutException"))
        result <- a.put(TestProfiles.profile(), ProfileVersion.Static)
      } yield assertEquals(result.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
    }
  }

  test("deleteWithStaticVersionZeroIsRefusedWithoutTouchingTheStore") {
    adapter { (a, store) =>
      val id = ClusterId.unsafe("prod")
      for {
        _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 3L))
        result <- a.delete(id, ProfileVersion.Static)
        recorded <- store.deletes.get
        stillPresent <- a.get(id)
      } yield {
        result match {
          case Right(()) => fail("delete with ProfileVersion.Static must fail, not return fake success")
          case Left(invalid: ApplicationError.Invalid) =>
            assertEquals(invalid.code, ErrorCode.Validation)
            assertEquals(invalid.details.flatMap(_.field), List("version"))
          case Left(other) => fail(s"expected ApplicationError.Invalid, got $other")
        }
        assertEquals(recorded, Nil)
        assert(stillPresent.toOption.flatten.isDefined, "stored profile must not be deleted")
      }
    }
  }

  test("deleteForwardsKeyVersionAndWriterToTheStore") {
    adapter { (a, store) =>
      val id = ClusterId.unsafe("prod")
      val expectedKey = ClusterConfigStoreAdapter.keyFor(id).toOption.get
      for {
        _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 4L))
        result <- a.delete(id, ProfileVersion.unsafe(4L))
        recorded <- store.deletes.get
        after <- a.get(id)
      } yield {
        assertEquals(result, Right(()))
        assertEquals(recorded, List((expectedKey, 4L, ClusterConfigStoreAdapter.WrittenBy)))
        assertEquals(after, Right(None))
      }
    }
  }

  test("actorAttributedPutAndDeleteWriteKuiClusterSlashHashedActorId") {
    adapter { (a, store) =>
      val id = ClusterId.unsafe("prod")
      val expectedKey = ClusterConfigStoreAdapter.keyFor(id).toOption.get
      val actor = "0123456789abcdef"
      for {
        putRes <- a.put(TestProfiles.profile(id = "prod"), ProfileVersion.Static, actor)
        stored <- store.get(expectedKey)
        delRes <- a.delete(id, ProfileVersion.unsafe(1L), actor)
        recordedDeletes <- store.deletes.get
      } yield {
        assert(putRes.isRight, putRes.toString)
        assertEquals(stored.map(_.updatedBy), Some(s"kui-cluster/$actor"))
        assertEquals(delRes, Right(()))
        assertEquals(recordedDeletes, List((expectedKey, 1L, s"kui-cluster/$actor")))
      }
    }
  }

  test("deletePropagatesVersionConflictAndStoreErrors") {
    adapter { (a, store) =>
      val id = ClusterId.unsafe("prod")
      for {
        _ <- store.failDeletesWith(
          ApplicationError.Remote(ErrorCode.ConfigVersionConflict, "stale version", Nil)
        )
        conflict <- a.delete(id, ProfileVersion.unsafe(2L))
        _ <- store.failDeletesWith(InfrastructureError.Unreachable("kui-store", "TimeoutException"))
        unreachable <- a.delete(id, ProfileVersion.unsafe(2L))
      } yield {
        assertEquals(conflict.left.map(_.code), Left(ErrorCode.ConfigVersionConflict))
        assertEquals(unreachable.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
      }
    }
  }

  test("healthIsProjectedOntoTheThreeCasesTheDomainReasonsAbout") {
    adapter { (a, store) =>
      for {
        online <- a.health
        _ <- store.setHealth(ConfigHealth.Degraded("unreachable", StubConfigStore.At, 1L, Nil))
        degraded <- a.health
        _ <- store.setHealth(ConfigHealth.ReadOnly("running from files", Nil))
        unconfigured <- a.health
      } yield {
        assertEquals(online, StoreHealth.Online)
        assertEquals(degraded, StoreHealth.Degraded("unreachable", StubConfigStore.At))
        assertEquals(unconfigured, StoreHealth.NotConfigured)
      }
    }
  }

  test("aHandlerSeesTheWholeListOnEveryClusterChange") {
    // Whole lists rather than deltas: a subscriber never has to reconcile against a separate `list` call,
    // and a change missed during an outage is picked up by the next emission rather than lost for ever.
    TestControl.executeEmbed(
      adapter { (a, store) =>
        for {
          seen <- Ref.of[IO, List[List[String]]](Nil)
          _ <- a.onChange(profiles => seen.update(profiles.map(_.id.value) :: _))
          _ <- store.hold(recordFor(TestProfiles.profile(id = "prod"), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "prod"), 1L)))
          _ <- eventually(seen.get)(_.size == 1)
          _ <- store.hold(recordFor(TestProfiles.profile(id = "staging"), 1L))
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "staging"), 1L)))
          _ <- eventually(seen.get)(_.size == 2)
          emissions <- seen.get
        } yield assertEquals(emissions.reverse, List(List("prod"), List("prod", "staging")))
      }
    )
  }

  test("aChangeToAnotherSectionWakesNobody") {
    // A settings or role write is not this adapter's business. Waking every cluster subscriber for one would
    // make an unrelated section's write rate the cluster registry's problem.
    TestControl.executeEmbed(
      adapter { (a, store) =>
        for {
          seen <- Ref.of[IO, Int](0)
          _ <- a.onChange(_ => seen.update(_ + 1))
          _ <- store.push(
            StoreChange.Upserted(
              StoreRecord(1, StoreKey.SettingsGlobal, 1L, StubConfigStore.At, "someone", false, Json.obj())
            )
          )
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "prod"), 1L)))
          _ <- eventually(seen.get)(_ == 1)
          count <- seen.get
        } yield assertEquals(count, 1)
      }
    )
  }

  test("aDesynchronizedSubscriberAlwaysRereads") {
    // "You fell behind and lost changes" always concerns us: the view may be missing a removal, and only a
    // full re-read can tell. A subscriber that ignored it would show a cluster that is gone for the life of
    // the process.
    TestControl.executeEmbed(
      adapter { (a, store) =>
        for {
          seen <- Ref.of[IO, Int](0)
          _ <- a.onChange(_ => seen.update(_ + 1))
          _ <- store.push(StoreChange.Desynchronized(12L))
          _ <- eventually(seen.get)(_ == 1)
          count <- seen.get
        } yield assertEquals(count, 1)
      }
    )
  }

  test("aDeregisteredHandlerStopsBeingCalledAndDeregisteringTwiceIsFine") {
    // Releasing a resource twice is ordinary; a deregistration that failed the second time would turn a
    // clean shutdown into a crash.
    TestControl.executeEmbed(
      adapter { (a, store) =>
        for {
          seen <- Ref.of[IO, Int](0)
          stagingDispatched <- Deferred[IO, Unit]
          stop <- a.onChange(_ => seen.update(_ + 1))
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "prod"), 1L)))
          _ <- eventually(seen.get)(_ == 1)
          _ <- stop
          _ <- stop
          _ <- a.onChange(_ => stagingDispatched.complete(()).void)
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "staging"), 1L)))
          _ <- stagingDispatched.get
          _ <- IO.sleep(5.seconds)
          count <- seen.get
        } yield assertEquals(count, 1)
      }
    )
  }

  test("aHandlerThatThrowsDoesNotTakeTheChangeFeedDown") {
    TestControl.executeEmbed(
      adapter { (a, store) =>
        for {
          seen <- Ref.of[IO, Int](0)
          _ <- a.onChange(_ => IO.raiseError(new RuntimeException("the handler exploded")))
          _ <- a.onChange(_ => seen.update(_ + 1))
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "prod"), 1L)))
          _ <- store.push(StoreChange.Upserted(recordFor(TestProfiles.profile(id = "staging"), 1L)))
          _ <- eventually(seen.get)(_ == 2)
          count <- seen.get
        } yield assertEquals(count, 2)
      }
    )
  }

  test("aThrowingStoreListOrFailingLoggerDoesNotTerminateTheChangeFeed") {
    TestControl.executeEmbed(
      for {
        stub <- StubConfigStore()
        failList <- Ref.of[IO, Boolean](true)
        flakyStore = new ConfigStore[IO] {
          def get(key: StoreKey): IO[Option[StoreRecord]] = stub.get(key)
          def list(section: StoreSection): IO[List[StoreRecord]] =
            failList.get.flatMap { shouldFail =>
              if shouldFail then IO.raiseError(new RuntimeException("transient store list error"))
              else stub.list(section)
            }
          def put(
              key: StoreKey,
              payload: Json,
              baseVersion: Option[Long],
              updatedBy: String
          ): IO[Either[KuiError, StoreRecord]] = stub.put(key, payload, baseVersion, updatedBy)
          def delete(key: StoreKey, baseVersion: Long, updatedBy: String): IO[Either[KuiError, Unit]] =
            stub.delete(key, baseVersion, updatedBy)
          def changes: fs2.Stream[IO, StoreChange] = stub.changes
          def health: IO[ConfigHealth] = stub.health
        }
        failingLogger = new FailingStructuredLogger[IO](new RuntimeException("log sink down"))
        seen <- Ref.of[IO, List[List[String]]](Nil)
        _ <- ClusterConfigStoreAdapter.resource[IO](flakyStore, failingLogger).use { a =>
          val prod = recordFor(TestProfiles.profile(id = "prod"), 1L)
          val broken = recordFor(TestProfiles.profile(id = "broken"), 1L).copy(payload = Json.obj())
          val staging = recordFor(TestProfiles.profile(id = "staging"), 1L)
          for {
            _ <- a.onChange(_ => IO.raiseError(new RuntimeException("bad handler")))
            _ <- a.onChange(profiles => seen.update(_ :+ profiles.map(_.id.value)))
            _ <- stub.hold(prod)
            // First event hits a throwing `store.list` + failing logger: must not kill `follow`.
            _ <- stub.push(StoreChange.Upserted(prod))
            _ <- IO.sleep(100.millis)
            _ <- failList.set(false)
            // Second event includes a malformed record (failing logger in `decoded`) and a valid one.
            _ <- stub.hold(broken)
            _ <- stub.hold(staging)
            _ <- stub.push(StoreChange.Upserted(staging))
            _ <- eventually(seen.get)(_.nonEmpty)
          } yield ()
        }
        emissions <- seen.get
      } yield assertEquals(emissions, List(List("prod", "staging")))
    )
  }

  private val maxVirtualSteps: Int = 500

  /** Polls under virtual time until the condition holds, bounded so a broken invariant fails
    * deterministically.
    */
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
