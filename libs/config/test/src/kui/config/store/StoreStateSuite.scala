package kui.config.store

import java.time.Instant

import io.circe.Json
import org.scalacheck.{Gen, Prop}

import kui.testkit.KuiSuite

/** Where the store's design is actually tested.
  *
  * The version rule — a record is applied only when its version is exactly the next one for its key — is what
  * makes concurrent writes from several KUI replicas safe with no lock anywhere. Every replica folds the same
  * ordered partition through this same function, so every replica reaches the same answer about who won a
  * race without any of them talking to each other. The integration suite proves that end to end against a
  * broker; this suite proves it as a property, one layer down, where a counter-example is readable.
  */
final class StoreStateSuite extends KuiSuite {

  private val key = StoreKey(StoreSection.Cluster, "prod-eu")
  private val other = StoreKey(StoreSection.Cluster, "aardvark")
  private val at = Instant.parse("2026-09-03T10:00:00Z")

  private def record(
      k: StoreKey,
      version: Long,
      by: String = "replica-a",
      deleted: Boolean = false
  ): StoreRecord =
    StoreRecord(1, k, version, at, by, deleted, Json.obj("writer" -> Json.fromString(by)))

  private def fold(state: StoreState, entries: List[(StoreRecord, Long)]): StoreState =
    entries.foldLeft(state)((current, entry) => current.apply(entry._1, entry._2)._1)

  test("acceptsTheNextVersion") {
    val (afterFirst, first) = StoreState.empty.apply(record(key, 1L), 0L)
    assertEquals(first, StoreApplied.Accepted(StoreChange.Upserted(record(key, 1L))))
    assertEquals(afterFirst.get(key).map(_.version), Some(1L))
    val (_, second) = afterFirst.apply(record(key, 2L), 1L)
    assert(second.isInstanceOf[StoreApplied.Accepted])
  }

  test("ignoresAStaleVersion") {
    // The lost-race rule. Two replicas both read version 2 and both produced version 3; the one whose
    // record landed second in the partition lost, and every replica reaches that conclusion alone.
    val state = fold(
      StoreState.empty,
      List(record(key, 1L) -> 0L, record(key, 2L) -> 1L, record(key, 3L, "replica-a") -> 2L)
    )
    val (after, applied) = state.apply(record(key, 3L, "replica-b"), 3L)
    assertEquals(applied, StoreApplied.Ignored(key, 3L, 4L))
    assertEquals(after.get(key).flatMap(_.payload.hcursor.get[String]("writer").toOption), Some("replica-a"))
  }

  test("ignoresAFutureVersion") {
    // A gap means records were lost or the log was edited by hand. Accepting it would let a writer skip
    // the conflict check entirely by inventing a large version number.
    val state = fold(StoreState.empty, List(record(key, 1L) -> 0L, record(key, 2L) -> 1L))
    assertEquals(state.apply(record(key, 9L), 2L)._2, StoreApplied.Ignored(key, 9L, 3L))
  }

  property("twoWritersOnOneKeyConvergeWhicheverOrderIsReplayed") {
    // Every replica reads the same partition, so "any interleaving" means any single log order — and for
    // one fixed order, every replica must reach an identical state. This is the milestone's "both
    // converge on the winner's record" criterion as a property.
    val logs: Gen[List[(StoreRecord, Long)]] =
      Gen.listOfN(8, Gen.oneOf("replica-a", "replica-b")).flatMap { writers =>
        Gen.listOfN(8, Gen.choose(1L, 5L)).map { versions =>
          writers.zip(versions).zipWithIndex.map { case ((writer, version), index) =>
            record(key, version, writer) -> index.toLong
          }
        }
      }
    Prop.forAll(logs) { log =>
      val replicaOne = fold(StoreState.empty, log)
      val replicaTwo = fold(StoreState.empty, log)
      replicaOne == replicaTwo && replicaOne.get(key).forall(_.version == replicaOne.nextVersion(key) - 1L)
    }
  }

  test("tombstoneRemovesTheKeyAndKeepsTheVersion") {
    val state = fold(StoreState.empty, List(record(key, 1L) -> 0L, record(key, 2L, deleted = true) -> 1L))
    assertEquals(state.get(key), None)
    // The version keeps counting. If a re-create restarted at 1 it would collide with the version-1
    // record still sitting in the log, and one of them would be silently ignored.
    assertEquals(state.nextVersion(key), 3L)
    assert(state.apply(record(key, 3L), 2L)._2.isInstanceOf[StoreApplied.Accepted])
  }

  test("listSkipsTombstonesAndSortsByKey") {
    val state = fold(
      StoreState.empty,
      List(record(key, 1L) -> 0L, record(other, 1L) -> 1L, StoreRecord.tombstone(key, 2L, "x", at) -> 2L)
    )
    assertEquals(state.list(StoreSection.Cluster).map(_.key.render), List("cluster/aardvark"))
    assertEquals(state.list(StoreSection.Settings), Nil)
  }

  test("unreadableRecordDoesNotAdvanceTheVersion") {
    // KUI cannot know what version an unreadable record put the key at, and guessing would make the next
    // legitimate write look like a lost race.
    val state = fold(StoreState.empty, List(record(key, 1L) -> 0L))
    val (after, applied) = state.markUnreadable(key, 1L, "the field 'password' could not be decrypted")
    assertEquals(applied, StoreApplied.Unreadable(key, "the field 'password' could not be decrypted"))
    assertEquals(after.nextVersion(key), 2L)
    assertEquals(after.unreadableKeys, List(key))
    // A later readable record for the same key clears the mark.
    assertEquals(after.apply(record(key, 2L), 2L)._1.unreadableKeys, Nil)
  }

  property("lastAppliedOffsetIsMonotonic") {
    Prop.forAll(Gen.listOf(Gen.choose(0L, 1000L))) { offsets =>
      val states =
        offsets.scanLeft(StoreState.empty)((state, offset) => state.apply(record(key, 1L), offset)._1)
      states.map(_.lastAppliedOffset).sliding(2).forall {
        case List(before, after) => after >= before
        case _ => true
      }
    }
  }

  property("applyIsPureAndTotal") {
    val anyRecord: Gen[StoreRecord] = for {
      section <- Gen.oneOf(StoreSection.Cluster, StoreSection.Settings, StoreSection.Other("connect"))
      id <- Gen.oneOf("a", "prod-eu", "x9")
      version <- Gen.choose(-5L, 20L)
      deleted <- Gen.oneOf(true, false)
    } yield StoreRecord(1, StoreKey(section, id), version, at, "gen", deleted, Json.obj())

    Prop.forAll(Gen.listOf(anyRecord)) { records =>
      val finalState = records.zipWithIndex.foldLeft(StoreState.empty) { case (state, (record, index)) =>
        state.apply(record, index.toLong)._1
      }
      // Total: nothing threw, and every stored record is at the version the state agrees it is at.
      finalState.records.forall((k, r) => finalState.nextVersion(k) == r.version + 1L)
    }
  }

  test("outcomeIsRecordedPerOffset") {
    // A writer cannot learn whether it won by comparing the map to what it wrote: by the time it looks, a
    // third writer may have moved the key on again. It asks what the log did with *its own offset*, which
    // is a fact rather than an inference — so the outcome has to be retrievable by offset.
    val state =
      fold(StoreState.empty, List(record(key, 1L, "replica-a") -> 40L, record(key, 1L, "replica-b") -> 41L))
    state.outcomeAt(40L) match {
      case Some(StoreApplied.Accepted(StoreChange.Upserted(applied))) =>
        assertEquals(applied.updatedBy, "replica-a")
      case other => fail(s"offset 40 should have been accepted, got $other")
    }
    assertEquals(state.outcomeAt(41L), Some(StoreApplied.Ignored(key, 1L, 2L)))
    assertEquals(state.outcomeAt(999L), None)
  }

  test("anUnreadableRecordsOutcomeIsAlsoRetrievable") {
    val (state, _) = StoreState.empty.markUnreadable(key, 7L, "it is not valid JSON")
    assertEquals(state.outcomeAt(7L), Some(StoreApplied.Unreadable(key, "it is not valid JSON")))
  }

  test("outcomeRingBufferIsBounded") {
    // Unbounded history would grow for the life of the process, and its only reader is a writer asking
    // about an offset it produced seconds ago.
    val log = (0 until 2000).toList.map(i => record(StoreKey(StoreSection.Cluster, s"c$i"), 1L) -> i.toLong)
    val state = fold(StoreState.empty, log)
    assertEquals(state.outcomes.size, StoreState.OutcomeWindow)
    // The most recent outcome is never the one dropped.
    assert(state.outcomeAt(1999L).isDefined, "the newest outcome must survive")
    assertEquals(state.outcomeAt(0L), None)
  }

  test("outcomeWindowMaintainsExactBoundaryAcross1024LimitAndFindsOldestMiddleNewest") {
    val atLimit = fold(
      StoreState.empty,
      (0 until StoreState.OutcomeWindow).toList.map(i =>
        record(StoreKey(StoreSection.Cluster, s"k$i"), 1L) -> i.toLong
      )
    )
    assertEquals(atLimit.outcomes.size, StoreState.OutcomeWindow)
    assert(atLimit.outcomeAt(0L).isDefined)
    assert(atLimit.outcomeAt(512L).isDefined)
    assert(atLimit.outcomeAt((StoreState.OutcomeWindow - 1).toLong).isDefined)

    val onePast = atLimit
      .apply(
        record(StoreKey(StoreSection.Cluster, "k-next"), 1L),
        StoreState.OutcomeWindow.toLong
      )
      ._1
    assertEquals(onePast.outcomes.size, StoreState.OutcomeWindow)
    assertEquals(onePast.outcomeAt(0L), None)
    assert(onePast.outcomeAt(1L).isDefined)
    assert(onePast.outcomeAt(512L).isDefined)
    assert(onePast.outcomeAt(StoreState.OutcomeWindow.toLong).isDefined)
  }

  test("listIsolatesSectionsSkipsTombstonesAndMatchesRenderOrder") {
    val entries = List(
      record(StoreKey(StoreSection.Cluster, "zeta"), 1L) -> 0L,
      record(StoreKey(StoreSection.Cluster, "alpha"), 1L) -> 1L,
      record(StoreKey(StoreSection.Cluster, "middle"), 1L) -> 2L,
      StoreRecord.tombstone(StoreKey(StoreSection.Cluster, "middle"), 2L, "ops", at) -> 3L,
      record(StoreKey(StoreSection.Settings, "global"), 1L) -> 4L,
      record(StoreKey(StoreSection.Other("connect"), "b"), 1L) -> 5L,
      record(StoreKey(StoreSection.Other("connect"), "a"), 1L) -> 6L
    )
    val state = fold(StoreState.empty, entries)
    assertEquals(state.list(StoreSection.Cluster).map(_.key.render), List("cluster/alpha", "cluster/zeta"))
    assertEquals(state.list(StoreSection.Settings).map(_.key.render), List("settings/global"))
    assertEquals(
      state.list(StoreSection.Other("connect")).map(_.key.render),
      List("connect/a", "connect/b")
    )
    assertEquals(state.list(StoreSection.Alerts), Nil)
  }

  test("theEmptyStateReportsNoLog") {
    assertEquals(StoreState.empty.lastAppliedOffset, -1L)
    assertEquals(StoreState.empty.nextVersion(key), 1L)
    assertEquals(StoreState.empty.get(key), None)
  }

  test("applyPhysicalTombstoneDeletesLiveKeyClearsUnreadableAndAdvancesVersion") {
    val seeded = fold(StoreState.empty, List(record(key, 1L) -> 0L, record(key, 2L) -> 1L))
    val withUnreadable = seeded.markUnreadable(key, 2L, "corrupt update")._1
    val result = withUnreadable.applyPhysicalTombstone(key, 3L)
    val after = result._1
    val applied = result._2

    assertEquals(applied, StoreApplied.Accepted(StoreChange.Deleted(key, 3L, Instant.EPOCH)))
    assertEquals(after.get(key), None)
    assertEquals(after.list(StoreSection.Cluster), Nil)
    assertEquals(after.unreadableKeys, Nil)
    assertEquals(after.lastAppliedOffset, 3L)
    assertEquals(after.outcomeAt(3L), Some(applied))
    assertEquals(after.nextVersion(key), 4L)

    // Re-creation continues monotonically at nextVersion(key).
    val recreated = after.apply(record(key, 4L, "replica-b"), 4L)
    assert(recreated._2.isInstanceOf[StoreApplied.Accepted])
    assertEquals(recreated._1.get(key).map(_.version), Some(4L))
  }

  test("applyPhysicalTombstoneOnAbsentOrDeletedKeyAdvancesOffsetWithoutSpuriousDelete") {
    val absentResult = StoreState.empty.applyPhysicalTombstone(key, 5L)
    assertEquals(absentResult._2, StoreApplied.Ignored(key, 0L, 1L))
    assertEquals(absentResult._1.lastAppliedOffset, 5L)
    assertEquals(absentResult._1.get(key), None)
    assertEquals(absentResult._1.nextVersion(key), 1L)

    // An unreadable mark on a key with no live record is also cleared by a physical tombstone.
    val unreadableOnly = StoreState.empty.markUnreadable(key, 6L, "bad json")._1
    val cleared = unreadableOnly.applyPhysicalTombstone(key, 7L)
    assertEquals(cleared._2, StoreApplied.Ignored(key, 0L, 1L))
    assertEquals(cleared._1.unreadableKeys, Nil)
    assertEquals(cleared._1.lastAppliedOffset, 7L)

    // A physical tombstone after a logical tombstone keeps version monotonic and emits no second delete.
    val logicallyDeleted =
      fold(StoreState.empty, List(record(key, 1L) -> 0L, StoreRecord.tombstone(key, 2L, "ops", at) -> 1L))
    val duplicate = logicallyDeleted.applyPhysicalTombstone(key, 8L)
    assertEquals(duplicate._2, StoreApplied.Ignored(key, 0L, 3L))
    assertEquals(duplicate._1.lastAppliedOffset, 8L)
    assertEquals(duplicate._1.nextVersion(key), 3L)
  }

  test("applyReplayedAcceptsCompactedBaselineAboveVersionOneAndEnforcesStrictOrderingAfterwards") {
    val first = StoreState.empty.applyReplayed(record(key, 5L, "replica-a"), 10L)
    assertEquals(first._2, StoreApplied.Accepted(StoreChange.Upserted(record(key, 5L, "replica-a"))))
    assertEquals(first._1.get(key).map(_.version), Some(5L))
    assertEquals(first._1.nextVersion(key), 6L)

    // Once the baseline is established, stale versions and gaps are rejected just like live tail-following.
    val stale = first._1.applyReplayed(record(key, 5L, "replica-b"), 11L)
    assertEquals(stale._2, StoreApplied.Ignored(key, 5L, 6L))

    val gap = stale._1.applyReplayed(record(key, 8L, "replica-b"), 12L)
    assertEquals(gap._2, StoreApplied.Ignored(key, 8L, 6L))

    val next = gap._1.applyReplayed(record(key, 6L, "replica-b"), 13L)
    assertEquals(next._2, StoreApplied.Accepted(StoreChange.Upserted(record(key, 6L, "replica-b"))))
    assertEquals(next._1.get(key).map(_.version), Some(6L))
    assertEquals(next._1.nextVersion(key), 7L)

    // Non-positive versions are never accepted as a compacted baseline.
    val zero = StoreState.empty.applyReplayed(record(other, 0L), 14L)
    assertEquals(zero._2, StoreApplied.Ignored(other, 0L, 1L))

    // Compacted logical tombstone baseline keeps version monotonic for later re-creation.
    val tomb = StoreRecord.tombstone(other, 4L, "ops", at)
    val replayedTomb = StoreState.empty.applyReplayed(tomb, 15L)
    assertEquals(replayedTomb._2, StoreApplied.Accepted(StoreChange.Deleted(other, 4L, at)))
    assertEquals(replayedTomb._1.get(other), None)
    assertEquals(replayedTomb._1.nextVersion(other), 5L)
    assert(replayedTomb._1.applyReplayed(record(other, 5L), 16L)._2.isInstanceOf[StoreApplied.Accepted])

    // Live apply remains strict for unseen keys.
    assertEquals(StoreState.empty.apply(record(key, 5L), 17L)._2, StoreApplied.Ignored(key, 5L, 1L))
  }
}
