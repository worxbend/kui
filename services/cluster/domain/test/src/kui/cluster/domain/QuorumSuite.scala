package kui.cluster.domain

import java.time.Instant

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.BrokerId
import kui.kernel.error.{DomainError, ErrorCode}
import kui.testkit.KuiSuite

/** Invariants and lag derivation of the KRaft metadata quorum model. */
final class QuorumSuite extends KuiSuite {

  private val fetchedAt: Instant = Instant.parse("2026-09-04T09:00:00Z")
  private val caughtUpAt: Instant = Instant.parse("2026-09-04T08:59:58Z")

  private def replica(
      id: Int,
      logEndOffset: Long,
      lastFetch: Option[Instant] = Some(fetchedAt),
      lastCaughtUp: Option[Instant] = Some(caughtUpAt)
  ): ReplicaState =
    ReplicaState(BrokerId.unsafe(id), logEndOffset, lastFetch, lastCaughtUp)

  test("validQuorumConstructsAndResolvesLeader") {
    val leaderReplica = replica(1, 500L)
    val followerReplica = replica(2, 480L)
    val observerReplica = replica(9, 450L, lastFetch = None, lastCaughtUp = None)

    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 4L,
      highWatermark = 500L,
      voters = List(leaderReplica, followerReplica),
      observers = List(observerReplica)
    )

    result match {
      case Right(quorum) =>
        assertEquals(quorum.leaderId, BrokerId.unsafe(1))
        assertEquals(quorum.leaderEpoch, 4L)
        assertEquals(quorum.highWatermark, 500L)
        assertEquals(quorum.voters.toList, List(leaderReplica, followerReplica))
        assertEquals(quorum.observers, List(observerReplica))
        assertEquals(quorum.leader, Some(leaderReplica))
        assertEquals(quorum.lagOf(leaderReplica), 0L)
        assertEquals(quorum.lagOf(followerReplica), 20L)
        assertEquals(quorum.lagOf(observerReplica), 50L)
      case Left(error) =>
        fail(s"expected valid quorum, got $error")
    }
  }

  test("zeroOffsetsAndEpochAreValidBoundaries") {
    val voter = replica(1, 0L)
    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 0L,
      highWatermark = 0L,
      voters = List(voter),
      observers = Nil
    )

    assert(result.isRight, s"zero boundaries must be accepted, got $result")
    assertEquals(result.toOption.flatMap(_.leader), Some(voter))
  }

  test("lagOfClampsRacingFollowerAheadOfHighWatermarkToZero") {
    val voter = replica(1, 100L)
    val racingFollower = replica(2, 125L)
    val quorum = QuorumInfo
      .from(
        leaderId = BrokerId.unsafe(1),
        leaderEpoch = 1L,
        highWatermark = 100L,
        voters = List(voter, racingFollower),
        observers = Nil
      )
      .fold(error => fail(s"expected valid quorum: $error"), identity)

    assertEquals(quorum.lagOf(racingFollower), 0L)
  }

  test("fromRejectsNegativeLeaderEpoch") {
    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = -1L,
      highWatermark = 10L,
      voters = List(replica(1, 10L)),
      observers = Nil
    )

    result match {
      case Left(error: DomainError.InvariantViolation) =>
        assertEquals(error.code, ErrorCode.Validation)
        assertEquals(error.details.flatMap(_.field), List("leaderEpoch"))
      case other => fail(s"expected InvariantViolation for leaderEpoch, got $other")
    }
  }

  test("fromRejectsNegativeHighWatermark") {
    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 1L,
      highWatermark = -5L,
      voters = List(replica(1, 10L)),
      observers = Nil
    )

    result match {
      case Left(error: DomainError.InvariantViolation) =>
        assertEquals(error.details.flatMap(_.field), List("highWatermark"))
      case other => fail(s"expected InvariantViolation for highWatermark, got $other")
    }
  }

  test("fromRejectsNegativeLogEndOffsetInVoterOrObserver") {
    val voterFail = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 1L,
      highWatermark = 10L,
      voters = List(replica(1, -2L)),
      observers = Nil
    )
    val observerFail = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 1L,
      highWatermark = 10L,
      voters = List(replica(1, 10L)),
      observers = List(replica(7, -3L))
    )

    assertEquals(voterFail.left.toOption.map(_.details.flatMap(_.field)), Some(List("logEndOffset")))
    assertEquals(
      voterFail.left.toOption.exists(_.details.flatMap(_.restrictions).exists(_.contains("broker 1"))),
      true
    )
    assertEquals(observerFail.left.toOption.map(_.details.flatMap(_.field)), Some(List("logEndOffset")))
    assertEquals(
      observerFail.left.toOption.exists(_.details.flatMap(_.restrictions).exists(_.contains("broker 7"))),
      true
    )
  }

  test("fromRejectsEmptyVotersWithoutDuplicatingLeaderIdError") {
    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = 1L,
      highWatermark = 10L,
      voters = Nil,
      observers = Nil
    )

    assertEquals(result.left.toOption.map(_.details.flatMap(_.field)), Some(List("voters")))
  }

  test("fromRejectsLeaderNotAmongVoters") {
    val result = QuorumInfo.from(
      leaderId = BrokerId.unsafe(99),
      leaderEpoch = 1L,
      highWatermark = 10L,
      voters = List(replica(1, 10L), replica(2, 10L)),
      observers = List(replica(99, 10L))
    )

    assertEquals(result.left.toOption.map(_.details.flatMap(_.field)), Some(List("leaderId")))
    assertEquals(
      result.left.toOption.exists(_.details.flatMap(_.restrictions).exists(_.contains("99"))),
      true
    )
  }

  test("fromAccumulatesEveryInvariantViolationInOnePass") {
    val withMissingLeader = QuorumInfo.from(
      leaderId = BrokerId.unsafe(9),
      leaderEpoch = -1L,
      highWatermark = -2L,
      voters = List(replica(1, -10L), replica(2, 5L)),
      observers = List(replica(3, -20L))
    )

    withMissingLeader match {
      case Left(error: DomainError.InvariantViolation) =>
        assertEquals(
          error.details.flatMap(_.field),
          List("leaderEpoch", "highWatermark", "logEndOffset", "logEndOffset", "leaderId")
        )
      case other => fail(s"expected accumulated InvariantViolation, got $other")
    }

    val withEmptyVoters = QuorumInfo.from(
      leaderId = BrokerId.unsafe(1),
      leaderEpoch = -1L,
      highWatermark = -2L,
      voters = Nil,
      observers = List(replica(4, -7L))
    )

    withEmptyVoters match {
      case Left(error: DomainError.InvariantViolation) =>
        assertEquals(
          error.details.flatMap(_.field),
          List("leaderEpoch", "highWatermark", "logEndOffset", "voters")
        )
      case other => fail(s"expected accumulated InvariantViolation with empty voters, got $other")
    }
  }

  private val genOffset: Gen[Long] =
    Gen.oneOf(Gen.const(0L), Gen.const(1L), Gen.const(Long.MaxValue), Gen.choose(0L, Long.MaxValue))

  property("lagOfIsAlwaysNonNegativeAndMatchesClampedDifferenceFromHighWatermark") {
    forAll(genOffset, genOffset, genOffset) { (hwm, leaderLeo, memberLeo) =>
      val leader = replica(1, leaderLeo)
      val member = replica(2, memberLeo)
      val quorum = QuorumInfo
        .from(
          leaderId = BrokerId.unsafe(1),
          leaderEpoch = 0L,
          highWatermark = hwm,
          voters = List(leader, member),
          observers = Nil
        )
        .fold(error => fail(s"valid offsets must build a quorum: $error"), identity)

      val lag = quorum.lagOf(member)
      assert(lag >= 0L, s"lag must never be negative: $lag")
      assertEquals(lag, math.max(0L, hwm - member.logEndOffset))
    }
  }
}
