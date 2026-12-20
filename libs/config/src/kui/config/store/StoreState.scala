package kui.config.store

import java.time.Instant

import scala.annotation.tailrec

/** What happened when one record from the log was folded into the state. */
enum StoreApplied {

  case Accepted(change: StoreChange)

  /** A writer whose base version was stale. Normal, and worth seeing in a log. */
  case Ignored(key: StoreKey, recordVersion: Long, expectedVersion: Long)

  /** A record that could not be decoded or decrypted. That key is missing; everything else works. */
  case Unreadable(key: StoreKey, reason: String)
}

object StoreApplied {
  given CanEqual[StoreApplied, StoreApplied] = CanEqual.derived
}

/** The in-memory projection of `__kui_config`, and the rule that decides what the log means.
  *
  * Pure and free of any platform on purpose. Every interesting decision in the store — which of two racing
  * writers won, whether a record is a lost race, what the next version is — lives here and is testable
  * without a broker. What is left in the Kafka adapter is plumbing.
  */
final case class StoreState(
    records: Map[StoreKey, StoreRecord],
    lastAppliedOffset: Long,
    unreadable: Map[StoreKey, String],
    outcomes: Vector[(Long, StoreApplied)]
) {

  /** What the follower did with the record at one offset.
    *
    * A writer needs this and cannot get by with the resulting state. Two replicas both produce version 3 of
    * one key; the partition orders them; one is accepted and one is ignored. The loser has to learn that it
    * lost, and it cannot find out by comparing the map to what it wrote — by the time it looks, a third
    * writer may have moved the key on again. So it asks what happened to *its own offset*, which is a fact
    * about the log and not a guess about the present.
    */
  def outcomeAt(offset: Long): Option[StoreApplied] = {
    @tailrec
    def loop(index: Int): Option[StoreApplied] =
      if index < 0 then None
      else {
        val entry = outcomes(index)
        if entry._1 == offset then Some(entry._2)
        else loop(index - 1)
      }

    loop(outcomes.length - 1)
  }

  /** The live record for a key. `None` for a key that was never written and for one that was deleted: a
    * tombstone is kept in `records` so that versions keep counting, but it is not a value anybody reads.
    */
  def get(key: StoreKey): Option[StoreRecord] = records.get(key).filterNot(_.deleted)

  def list(section: StoreSection): List[StoreRecord] = {
    val matching = List.newBuilder[StoreRecord]
    records.foreach { (key, record) =>
      if key.section == section && !record.deleted then {
        val _ = matching += record
      }
    }
    matching.result().sortBy(_.key.id)
  }

  /** The version the next accepted write to this key must carry. */
  def nextVersion(key: StoreKey): Long = records.get(key).fold(1L)(_.version + 1L)

  /** Folds one decoded record in.
    *
    * **The version rule, which is the heart of the design.** A record is accepted only when its version is
    * exactly the next one for its key. Anything else is ignored.
    *
    * A *stale* version is a writer that lost a race: two replicas both read version 2, both produced version
    * 3, and the one whose record landed second in the partition lost. A *future* version is a gap, which
    * means records were lost or the log was edited by hand — and accepting it would let a writer skip the
    * conflict check entirely by inventing a large version number.
    *
    * Every replica applies this rule to the same ordered log, so every replica agrees on who won without any
    * of them talking to each other. That is what makes "the partition, not a lock, is the serialization
    * point" (ADR-042 §3) true rather than aspirational — and it is why the version rule, not the pre-write
    * check, is the correctness guarantee.
    */
  def apply(record: StoreRecord, offset: Long): (StoreState, StoreApplied) =
    foldRecord(record, offset, allowCompactedBaseline = false)

  /** Folds one decoded record read during startup replay of a compacted log.
    *
    * `__kui_config` uses `cleanup.policy=compact`, so after Kafka compaction removes earlier segments for an
    * updated key, the first record observed for that key on replay may already be at `version > 1`. When the
    * key has not been seen yet during replay and `record.version >= 1L`, it is accepted as the compacted
    * baseline so `nextVersion(key)` becomes `record.version + 1L`. Every subsequent record for the same key
    * must still satisfy the exact `record.version == nextVersion(key)` rule.
    */
  def applyReplayed(record: StoreRecord, offset: Long): (StoreState, StoreApplied) =
    foldRecord(record, offset, allowCompactedBaseline = true)

  /** Folds a physical Kafka tombstone (a record with a `null` value) into the state.
    *
    * KUI writes logical tombstones carrying `version`, `updatedAt` and `updatedBy`, but a compacted or
    * hand-edited topic may contain physical tombstones. When `key` is live, this writes a logical tombstone
    * at `nextVersion(key)`, clears any unreadable mark for `key`, advances `lastAppliedOffset`, and emits
    * `StoreChange.Deleted`. When `key` is already absent or deleted, `lastAppliedOffset` advances and any
    * unreadable mark is cleared without emitting a spurious delete.
    */
  def applyPhysicalTombstone(key: StoreKey, offset: Long): (StoreState, StoreApplied) = {
    val advanced = copy(lastAppliedOffset = math.max(lastAppliedOffset, offset))
    if get(key).isDefined then {
      val version = nextVersion(key)
      val tombstone = StoreRecord.tombstone(key, version, "compaction", Instant.EPOCH)
      val applied = StoreApplied.Accepted(StoreChange.Deleted(key, version, tombstone.updatedAt))
      (
        advanced
          .copy(
            records = advanced.records.updated(key, tombstone),
            unreadable = advanced.unreadable - key
          )
          .withOutcome(offset, applied),
        applied
      )
    } else {
      val ignored = StoreApplied.Ignored(key, 0L, nextVersion(key))
      (
        advanced
          .copy(unreadable = advanced.unreadable - key)
          .withOutcome(offset, ignored),
        ignored
      )
    }
  }

  private def foldRecord(
      record: StoreRecord,
      offset: Long,
      allowCompactedBaseline: Boolean
  ): (StoreState, StoreApplied) = {
    val expected = nextVersion(record.key)
    val advanced = copy(lastAppliedOffset = math.max(lastAppliedOffset, offset))
    val acceptedBaseline = allowCompactedBaseline && !records.contains(record.key) && record.version >= 1L
    if !acceptedBaseline && record.version != expected then {
      val ignored = StoreApplied.Ignored(record.key, record.version, expected)
      (advanced.withOutcome(offset, ignored), ignored)
    } else {
      val change =
        if record.deleted then StoreChange.Deleted(record.key, record.version, record.updatedAt)
        else StoreChange.Upserted(record)
      val applied = StoreApplied.Accepted(change)
      (
        advanced
          .copy(
            records = advanced.records.updated(record.key, record),
            unreadable = advanced.unreadable - record.key
          )
          .withOutcome(offset, applied),
        applied
      )
    }
  }

  /** Records that one entry of the log could not be read.
    *
    * The version is deliberately not advanced. An unreadable record is one this KUI cannot interpret, so it
    * cannot know what version the key is at, and guessing would make the next legitimate write look like a
    * lost race.
    */
  def markUnreadable(key: StoreKey, offset: Long, reason: String): (StoreState, StoreApplied) = {
    val applied = StoreApplied.Unreadable(key, reason)
    (
      copy(
        lastAppliedOffset = math.max(lastAppliedOffset, offset),
        unreadable = unreadable.updated(key, reason)
      ).withOutcome(offset, applied),
      applied
    )
  }

  def unreadableKeys: List[StoreKey] = unreadable.keys.toList.sortBy(_.render)

  /** Appends one outcome, dropping the oldest once the window is full.
    *
    * Bounded because it must be: an unbounded history would grow for the life of the process, and its only
    * reader is a writer asking about an offset it produced seconds ago.
    */
  private def withOutcome(offset: Long, applied: StoreApplied): StoreState = {
    val base =
      if outcomes.size >= StoreState.OutcomeWindow then
        outcomes.drop(outcomes.size - StoreState.OutcomeWindow + 1)
      else outcomes
    copy(outcomes = base :+ (offset -> applied))
  }
}

object StoreState {

  /** How many per-offset outcomes are kept for writers to look their own write up in.
    *
    * At one metadata write a second — far more than any real deployment produces — this is seventeen minutes
    * of history, which is orders of magnitude more than the seconds a writer waits. It is a window rather
    * than a map because the alternative grows for ever.
    */
  val OutcomeWindow: Int = 1024

  /** Offset `-1` means "nothing applied yet", which is also what a store with no log reports. */
  val empty: StoreState = StoreState(Map.empty, -1L, Map.empty, Vector.empty)

  given CanEqual[StoreState, StoreState] = CanEqual.derived
}
