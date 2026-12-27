package kui.consumer.application

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import scala.concurrent.duration.*

import cats.effect.{IO, Ref, SyncIO}
import cats.syntax.all.*
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.consumer.domain.*
import kui.consumer.domain.fixtures.GroupFixtures
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.group.{GroupState, ResetTarget}
import kui.kernel.{ClusterId, GroupId, Offset, PartitionId, Secret, TopicName, TopicPartition}
import kui.security.Principal
import kui.testkit.fakes.FakeStructuredLogger
import kui.testkit.{Generators, KuiIOSuite, KuiSuite}

/** Three rules of ADR-045's plan→token→confirm that `MutationSuite` leaves open. Each was found by mutation
  * against `./mill services.consumer.application.test` (48 cases, 5 suites), which stayed green for all
  * three.
  *
  *   - **`PlanToken.render` sorts the partitions it signs.** The comment on it says why — *"the token is only
  *     as good as the guarantee that the same plan renders to the same bytes"* — and dropping the `sortBy`
  *     left the suite green, because the planner happens to hand it a sorted list today. A token is a
  *     signature over text: the moment anything mints one from a plan assembled elsewhere, two identical
  *     plans sign to two different strings and a confirm compares unequal.
  *   - **`OffsetResetUseCase.TokenTtl` is five minutes.** Nothing read the constant. Setting it to five days
  *     left the suite green, and the expiry cases in `MutationSuite` pass their own instants, so the figure
  *     the comment argues for was checked by nothing (house rule 11).
  *   - **The audit record's `before` is the planned partitions only.** `currentOffsets` filters the window it
  *     read down to `plan.offsets.keySet`; removing that filter left the suite green, because the fake port
  *     answers every `offsetWindow` with a window covering exactly the planned partition. A record whose
  *     `before` names partitions the reset did not touch says a reset moved offsets it never wrote.
  */
final class ResetPlanTokenSuite extends KuiIOSuite {

  private val group: GroupId = GroupId.unsafe("orders-consumer")

  private val emptyGroup: ConsumerGroup =
    GroupFixtures.group(
      id = group.value,
      state = GroupState.Empty,
      partitions = List(GroupFixtures.state(0, Some(40L)))
    )

  private val scope: ResetScope = ResetScope(GroupFixtures.Orders, Set(GroupFixtures.partition(0)))

  /** A window that covers more than the plan does: partition 5 has a committed offset and is not in scope. */
  private val widerWindow: OffsetWindow = OffsetWindow(
    begin = Map(
      GroupFixtures.partition(0) -> Offset.unsafe(0L),
      GroupFixtures.partition(5) -> Offset.unsafe(0L)
    ),
    end = Map(
      GroupFixtures.partition(0) -> Offset.unsafe(100L),
      GroupFixtures.partition(5) -> Offset.unsafe(100L)
    ),
    committed = Map(
      GroupFixtures.partition(0) -> Offset.unsafe(40L),
      GroupFixtures.partition(5) -> Offset.unsafe(77L)
    ),
    atTimestamp = Map.empty,
    leaderless = Set.empty
  )

  private val tokens: PlanToken[IO] = PlanToken.make[IO](Secret("a-test-key".getBytes("UTF-8")))

  private val InvalidTokenMessage: String =
    "the reset plan token is not valid; plan the reset again and confirm the plan it returns"

  private def assertInvalidToken(result: Either[KuiError, ResetPlan], context: String): Unit =
    result match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation, clue = context)
        assertEquals(error.message, InvalidTokenMessage, clue = context)
      case Right(plan) =>
        fail(s"$context: expected invalid token refusal, got $plan")
    }

  // -- the canonical rendering -----------------------------------------------------------------------

  private def plannedPartition(n: Int, proposed: Long): PlannedPartition =
    PlannedPartition(GroupFixtures.partition(n), None, Offset.unsafe(proposed), None)

  private def planOf(partitions: List[PlannedPartition]): ResetPlan =
    ResetPlan(
      group = group,
      scope = ResetScope(GroupFixtures.Orders, partitions.map(_.partition).toSet),
      spec = ResetSpec.ToLatest,
      partitions = partitions,
      warnings = Nil,
      computedAt = Instant.parse("2026-09-11T09:00:00Z")
    )

  test("twoPlansOverTheSamePartitionsInAnyOrderMintTheSameToken") {
    val ascending = List(plannedPartition(0, 10L), plannedPartition(1, 20L), plannedPartition(2, 30L))
    val shuffled = List(plannedPartition(2, 30L), plannedPartition(0, 10L), plannedPartition(1, 20L))
    val expiresAt = Instant.parse("2026-09-11T09:05:00Z")

    for {
      first <- tokens.mint(ConsumerRig.Cluster, planOf(ascending), expiresAt)
      second <- tokens.mint(ConsumerRig.Cluster, planOf(shuffled), expiresAt)
      // And the other direction: a plan that really is different must not mint the same token, or the
      // assertion above would also hold for a `render` that signed a constant.
      elsewhere = planOf(ascending.map(_.copy(proposed = Offset.unsafe(99L))))
      third <- tokens.mint(ConsumerRig.Cluster, elsewhere, expiresAt)
    } yield {
      assertEquals(second, first)
      assertNotEquals(third, first)
    }
  }

  test("aTokenMintedFromAnUnsortedPlanVerifiesToTheSortedOffsets") {
    val shuffled = List(plannedPartition(2, 30L), plannedPartition(0, 10L), plannedPartition(1, 20L))
    val now = Instant.parse("2026-09-11T09:00:00Z")

    for {
      token <- tokens.mint(ConsumerRig.Cluster, planOf(shuffled), now.plusSeconds(60L))
      verified <- tokens.verify(ConsumerRig.Cluster, group, token, now)
    } yield verified match {
      case Right(plan) =>
        assertEquals(plan.partitions.map(_.partition.partition.value), List(0, 1, 2))
        assertEquals(
          plan.offsets.map((p, o) => p.partition.value -> o.value),
          Map(0 -> 10L, 1 -> 20L, 2 -> 30L)
        )
      case Left(error) => fail(s"the token did not verify: $error")
    }
  }

  test("groupIdsContainingSlashAndPipeRoundTripLosslessly") {
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val specialGroups = List(
      "team/orders-consumer",
      "org/sub/orders-consumer",
      "orders|billing|consumer",
      "org/team|orders:v1,beta.2"
    ).map(raw => GroupId.from(raw).fold(err => fail(err.message), identity))

    specialGroups.traverse_ { specialGroup =>
      val plan = ResetPlan(
        group = specialGroup,
        scope = ResetScope(GroupFixtures.Orders, Set(GroupFixtures.partition(0))),
        spec = ResetSpec.ToEarliest,
        partitions = List(plannedPartition(0, 12L)),
        warnings = Nil,
        computedAt = now
      )
      for {
        token <- tokens.mint(ConsumerRig.Cluster, plan, now.plusSeconds(60L))
        verified <- tokens.verify(ConsumerRig.Cluster, specialGroup, token, now)
        wrongGroup <- tokens.verify(ConsumerRig.Cluster, group, token, now)
      } yield {
        verified match {
          case Right(decoded) =>
            assertEquals(decoded.group, specialGroup)
            assertEquals(decoded.offsets.map((p, o) => p.partition.value -> o.value), Map(0 -> 12L))
          case Left(error) =>
            fail(s"groupId '${specialGroup.value}' failed round-trip: $error")
        }
        assertInvalidToken(
          wrongGroup,
          s"token for '${specialGroup.value}' accepted for '${group.value}'"
        )
      }
    }
  }

  test("everyResetTargetRoundTripsThroughPlanTokenWithoutCorruption") {
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val specs: List[(ResetTarget, ResetSpec)] = List(
      ResetTarget.Earliest -> ResetSpec.ToEarliest,
      ResetTarget.Latest -> ResetSpec.ToLatest,
      ResetTarget.Timestamp -> ResetSpec.ToTimestamp(Instant.parse("2026-09-10T00:00:00Z")),
      ResetTarget.Offset -> ResetSpec.ToOffsets(Map(GroupFixtures.partition(0) -> Offset.unsafe(42L))),
      ResetTarget.ShiftBy -> ResetSpec.ShiftBy(-250L),
      ResetTarget.Duration -> ResetSpec.ByDuration(30.minutes)
    )
    assertEquals(specs.map(_._1).toSet, ResetTarget.All.toSet)

    specs.traverse_ { (expectedTarget, spec) =>
      val plan = planOf(List(plannedPartition(0, 42L))).copy(spec = spec)
      for {
        token <- tokens.mint(ConsumerRig.Cluster, plan, now.plusSeconds(60L))
        verified <- tokens.verify(ConsumerRig.Cluster, group, token, now)
      } yield verified match {
        case Right(decoded) =>
          assertEquals(
            decoded.spec.target,
            expectedTarget,
            clue = s"target ${expectedTarget.wire} was corrupted to ${decoded.spec.target.wire}"
          )
        case Left(error) => fail(s"target ${expectedTarget.wire} failed verification: $error")
      }
    }
  }

  test("legacyV1TokensRemainVerifiableDuringRollingDeployIncludingSlashGroupIds") {
    val keyBytes = "a-test-key".getBytes(StandardCharsets.UTF_8)
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val expiresAt = now.plusSeconds(60L)
    val slashGroup = GroupId.from("team/orders-consumer").fold(err => fail(err.message), identity)
    val payload =
      s"v1|${PlanToken.qualify(ConsumerRig.Cluster, slashGroup)}|${GroupFixtures.Orders.value}|TIMESTAMP|0:42|${expiresAt.toEpochMilli}"
    val encoder = Base64.getUrlEncoder.withoutPadding
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"))
    val sig = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8))
    val v1Token =
      s"${encoder.encodeToString(payload.getBytes(StandardCharsets.UTF_8))}.${encoder.encodeToString(sig)}"

    for {
      verified <- tokens.verify(ConsumerRig.Cluster, slashGroup, v1Token, now)
      wrongCluster <- tokens.verify(kui.kernel.ClusterId.unsafe("staging"), slashGroup, v1Token, now)
      wrongGroup <- tokens.verify(ConsumerRig.Cluster, group, v1Token, now)
    } yield {
      verified match {
        case Right(decoded) =>
          assertEquals(decoded.group, slashGroup)
          assertEquals(decoded.spec.target, ResetTarget.Timestamp)
          assertEquals(decoded.offsets.map((p, o) => p.partition.value -> o.value), Map(0 -> 42L))
        case Left(error) => fail(s"legacy v1 token failed verification: $error")
      }
      assertInvalidToken(wrongCluster, "legacy v1 token accepted for wrong cluster")
      assertInvalidToken(wrongGroup, "legacy v1 token accepted for wrong group")
    }
  }

  test("aTokenWithTrailingDotDelimiterIsRefused") {
    val now = Instant.parse("2026-09-11T09:00:00Z")
    for {
      token <- tokens.mint(ConsumerRig.Cluster, planOf(List(plannedPartition(0, 10L))), now.plusSeconds(60L))
      withTrailingDot <- tokens.verify(ConsumerRig.Cluster, group, s"$token.", now)
      withTwoDots <- tokens.verify(ConsumerRig.Cluster, group, s"$token..", now)
    } yield {
      assertInvalidToken(withTrailingDot, "token with trailing '.' was accepted")
      assertInvalidToken(withTwoDots, "token with trailing '..' was accepted")
    }
  }

  test("largeMultiPartitionPlanTokenRoundTripsAndMalformedOffsetEntriesAreRefused") {
    val keyBytes = "a-test-key".getBytes(StandardCharsets.UTF_8)
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val expiresAt = now.plusSeconds(60L)
    val many = (0 until 256).map(i => plannedPartition(i, i.toLong * 100L)).toList

    def signRawOffsets(rawOffsets: String): String = {
      val encoder = Base64.getUrlEncoder.withoutPadding
      val enc = (s: String) => encoder.encodeToString(s.getBytes(StandardCharsets.UTF_8))
      val payload =
        List(
          "v2",
          enc(ConsumerRig.Cluster.value),
          enc(group.value),
          enc(GroupFixtures.Orders.value),
          ResetTarget.Latest.wire,
          rawOffsets,
          expiresAt.toEpochMilli.toString
        ).mkString("|")
      val mac = Mac.getInstance("HmacSHA256")
      mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"))
      val sig = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8))
      s"${enc(payload)}.${encoder.encodeToString(sig)}"
    }

    val malformedOffsets = List(
      "0:10,",
      ",0:10",
      "0:10,,1:20",
      "0:10:99",
      "0",
      "0:",
      ":10",
      "-1:10",
      "0:-1",
      "0:10,bad",
      "0:10,0:20",
      "0:10,1:20,0:30"
    )

    for {
      token <- tokens.mint(ConsumerRig.Cluster, planOf(many), expiresAt)
      verified <- tokens.verify(ConsumerRig.Cluster, group, token, now)
      emptyVerified <- tokens.verify(ConsumerRig.Cluster, group, signRawOffsets(""), now)
      badResults <- malformedOffsets.traverse(raw =>
        tokens.verify(ConsumerRig.Cluster, group, signRawOffsets(raw), now).map(raw -> _)
      )
    } yield {
      verified match {
        case Right(decoded) =>
          assertEquals(decoded.partitions.size, 256)
          assertEquals(decoded.partitions.map(_.partition.partition.value), (0 until 256).toList)
          assertEquals(decoded.partitions.map(_.proposed.value), (0 until 256).map(_.toLong * 100L).toList)
        case Left(err) => fail(s"256-partition token failed verification: $err")
      }
      assertEquals(emptyVerified.map(_.partitions), Right(Nil))
      badResults.foreach { (raw, res) =>
        assertInvalidToken(res, s"malformed offsets '$raw' was unexpectedly accepted")
      }
    }
  }

  // -- the lifetime ----------------------------------------------------------------------------------

  test("theTokenLifetimeIsTheFiguresItsCommentArguesFor") {
    // "Long enough to read a plan of a hundred partitions, short enough that the cluster it was computed
    // against is still recognisably the same one." Both halves, as bounds, so the constant cannot drift to
    // a value nobody would defend without this case saying so.
    assert(
      OffsetResetUseCase.TokenTtl >= 1.minute,
      s"${OffsetResetUseCase.TokenTtl} is too short to read a plan in"
    )
    assert(
      OffsetResetUseCase.TokenTtl <= 15.minutes,
      s"${OffsetResetUseCase.TokenTtl} outlives the cluster state the plan was computed against"
    )
  }

  test("aPlansExpiryIsExactlyTokenTtlAfterItWasComputed") {
    for {
      rigged <- rig()
      (reset, _, _) = rigged
      answered <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToLatest)
    } yield answered match {
      case Right(PlannedReset(plan, _, expiresAt)) =>
        assertEquals(
          expiresAt.toEpochMilli - plan.computedAt.toEpochMilli,
          OffsetResetUseCase.TokenTtl.toMillis
        )
      case Left(error) => fail(s"the plan failed: $error")
    }
  }

  test("aTokenIsRefusedOneMillisecondPastItsOwnLifetime") {
    // The end-to-end half: the constant reaches the expiry the verifier enforces, rather than only being a
    // number in the answer.
    for {
      rigged <- rig()
      (reset, _, _) = rigged
      answered <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToLatest)
      plannedReset = answered.getOrElse(fail("the plan must succeed"))
      // The token carries `expiresAt.toEpochMilli`, so the instant the verifier compares against is the
      // millisecond, not the nanosecond the plan was answered with. The boundary is asserted at that
      // resolution rather than at the answer's, which is where this case first failed.
      onTheWire = java.time.Instant.ofEpochMilli(plannedReset.expiresAt.toEpochMilli)
      anon = Principal.Anonymous.name.value
      freshVerifier = PlanToken.make[IO](Secret("a-test-key".getBytes("UTF-8")))
      justAlive <- tokens.verify(ConsumerRig.Cluster, group, plannedReset.token, onTheWire, anon)
      expired <- freshVerifier.verify(
        ConsumerRig.Cluster,
        group,
        plannedReset.token,
        onTheWire.plusMillis(1L),
        anon
      )
      wellInside <- freshVerifier.verify(
        ConsumerRig.Cluster,
        group,
        plannedReset.token,
        onTheWire.minusMillis(OffsetResetUseCase.TokenTtl.toMillis / 2),
        anon
      )
    } yield {
      wellInside match {
        case Right(decoded) =>
          assertEquals(decoded.group, group)
          assertEquals(decoded.offsets, plannedReset.plan.offsets)
        case Left(err) => fail(s"a token halfway through its lifetime was refused: $err")
      }
      justAlive match {
        case Right(decoded) =>
          assertEquals(decoded.group, group)
          assertEquals(decoded.offsets, plannedReset.plan.offsets)
        case Left(err) => fail(s"a token at its own expiry was refused: $err")
      }
      assertInvalidToken(expired, "a token past its expiry was accepted")
    }
  }

  // -- the audit record's `before` -------------------------------------------------------------------

  test("theAuditedBeforeNamesOnlyThePartitionsTheResetWrote") {
    for {
      rigged <- rig()
      (reset, audit, _) = rigged
      answered <- reset.plan(ConsumerRig.Cluster, group, scope, ResetSpec.ToLatest)
      plannedReset = answered.getOrElse(fail("the plan must succeed"))
      applied <- reset.apply(Principal.Anonymous, ConsumerRig.Cluster, group, plannedReset.token)
      records <- audit.written.get
    } yield {
      assert(applied.isRight, s"the apply failed: $applied")
      val succeeded = records.find(_.outcome == kui.security.audit.MutationOutcome.Succeeded)
      val before = succeeded.flatMap(_.before).getOrElse(fail("a successful reset records where it started"))

      // Partition 5 has a committed offset in the window the port answers with and is not in the plan.
      assertEquals(before, "orders-0=40")
      assert(!before.contains("orders-5"), s"the record names a partition the reset never wrote: $before")
    }
  }

  test("emptySigningKeyRefusesVerifyAndRaisesOnMintAndKeyArrayMutationDoesNotAffectToken") {
    val emptyTokens = PlanToken.make[IO](Secret(Array.emptyByteArray))
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val plan = planOf(List(plannedPartition(0, 10L)))

    val mutableKey = "initial-signing-key-32-bytes-ok!".getBytes(StandardCharsets.UTF_8)
    val snapshotted = PlanToken.make[IO](Secret(mutableKey))
    java.util.Arrays.fill(mutableKey, 0.toByte)

    for {
      mintEmpty <- emptyTokens.mint(ConsumerRig.Cluster, plan, now.plusSeconds(60L)).attempt
      verifyEmpty <- emptyTokens.verify(ConsumerRig.Cluster, group, "abc.def", now)
      minted <- snapshotted.mint(ConsumerRig.Cluster, plan, now.plusSeconds(60L))
      verified <- snapshotted.verify(ConsumerRig.Cluster, group, minted, now)
    } yield {
      assert(mintEmpty.left.exists(_.isInstanceOf[IllegalArgumentException]), mintEmpty.toString)
      assertInvalidToken(verifyEmpty, "empty key must return Left(invalid) without throwing")
      assertEquals(verified.map(_.group), Right(group))
    }
  }

  test("tokensExceedingMaxTokenLengthAndOutOfRangeEpochMillisAreRefused") {
    val keyBytes = "a-test-key".getBytes(StandardCharsets.UTF_8)
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val oversized = ("A" * PlanToken.MaxTokenLength) + ".B"

    def signWithExpiry(rawExpiry: String): String = {
      val encoder = Base64.getUrlEncoder.withoutPadding
      val enc = (s: String) => encoder.encodeToString(s.getBytes(StandardCharsets.UTF_8))
      val payload = List(
        "v2",
        enc(ConsumerRig.Cluster.value),
        enc(group.value),
        enc(GroupFixtures.Orders.value),
        ResetTarget.Latest.wire,
        "0:10",
        rawExpiry
      ).mkString("|")
      val mac = Mac.getInstance("HmacSHA256")
      mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"))
      val sig = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8))
      s"${enc(payload)}.${encoder.encodeToString(sig)}"
    }

    for {
      tooLong <- tokens.verify(ConsumerRig.Cluster, group, oversized, now)
      overflowExpiry <- tokens.verify(
        ConsumerRig.Cluster,
        group,
        signWithExpiry("99999999999999999999999999999"),
        now
      )
      minLongExpiry <- tokens.verify(ConsumerRig.Cluster, group, signWithExpiry(Long.MinValue.toString), now)
      nonNumericExpiry <- tokens.verify(ConsumerRig.Cluster, group, signWithExpiry("not-an-epoch"), now)
    } yield {
      assertInvalidToken(tooLong, "token exceeding MaxTokenLength must be refused")
      assertInvalidToken(overflowExpiry, "overflowing epoch millis must be refused")
      assertInvalidToken(minLongExpiry, "Long.MinValue expiry must be refused")
      assertInvalidToken(nonNumericExpiry, "non-numeric expiry must be refused")
    }
  }

  test("macIsVerifiedOverRawDecodedBytesBeforeUtf8Decoding") {
    // A payload containing a literal U+FFFD replacement character (UTF-8: EF BF BD) signed legitimately must
    // NOT validate when an attacker swaps those three bytes for an invalid single byte 0xFF that decodes
    // lossily to the same U+FFFD character under new String(bytes, UTF_8).
    val keyBytes = "a-test-key".getBytes(StandardCharsets.UTF_8)
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val expiresAt = now.plusSeconds(60L)
    val groupWithReplacement = GroupId.unsafe("orders-\ufffd-group")
    val v1Payload =
      s"v1|${PlanToken.qualify(ConsumerRig.Cluster, groupWithReplacement)}|${GroupFixtures.Orders.value}|LATEST|0:10|${expiresAt.toEpochMilli}"
    val legitimateBytes = v1Payload.getBytes(StandardCharsets.UTF_8)
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"))
    val sig = mac.doFinal(legitimateBytes)

    // Replace UTF-8 sequence EF BF BD with invalid single byte 0xFF (which decodes to U+FFFD).
    val idx = legitimateBytes.indexOf(0xef.toByte)
    assert(idx >= 0, "expected EF BF BD sequence in UTF-8 payload")
    val forgedBytes =
      legitimateBytes.slice(0, idx) ++ Array(0xff.toByte) ++ legitimateBytes.slice(
        idx + 3,
        legitimateBytes.length
      )
    assertEquals(new String(forgedBytes, StandardCharsets.UTF_8), v1Payload)

    val encoder = Base64.getUrlEncoder.withoutPadding
    val legitimateToken = s"${encoder.encodeToString(legitimateBytes)}.${encoder.encodeToString(sig)}"
    val forgedToken = s"${encoder.encodeToString(forgedBytes)}.${encoder.encodeToString(sig)}"

    for {
      legit <- tokens.verify(ConsumerRig.Cluster, groupWithReplacement, legitimateToken, now)
      forged <- tokens.verify(ConsumerRig.Cluster, groupWithReplacement, forgedToken, now)
    } yield {
      assertEquals(legit.map(_.group), Right(groupWithReplacement))
      assertInvalidToken(
        forged,
        "invalid UTF-8 bytes colliding under U+FFFD must be rejected by raw-byte MAC"
      )
    }
  }

  /** The use case, its audit sink and the port, over a window wider than the plan. */
  private def rig(): IO[(OffsetResetUseCase[IO], ConsumerRig.RecordingAudit, ConsumerRig.FakePort)] =
    for {
      port <- ConsumerRig.port(
        ConsumerRig.PortState.Empty.copy(
          listing = Right(ConsumerRig.listingOf(List(emptyGroup))),
          described = Right(Map(emptyGroup.groupId -> emptyGroup)),
          window = Right(widerWindow)
        )
      )
      profiles <- ConsumerRig.profiles()
      audit <- ConsumerRig.audit
      logger <- FakeStructuredLogger[IO]
      invalidations <- Ref.of[IO, List[String]](Nil)
      snapshots = new GroupSnapshots[IO] {
        def of(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def all = IO.pure(Nil)
        def previousOf(cluster: kui.kernel.ClusterId) = IO.pure(None)
        def requestRefresh(cluster: kui.kernel.ClusterId) = IO.pure(false)
        def invalidate(cluster: kui.kernel.ClusterId, reason: String) = invalidations.update(_ :+ reason)
      }
      guard = MutationGuard.make[IO](profiles, audit, snapshots, logger)
      useCase = OffsetResetUseCase.make[IO](_ => port, guard, profiles, tokens, logger)
    } yield (useCase, audit, port)

  test("SEC-11: rejects cross-principal redemption and single-use replay without burning on failure") {
    val fresh = PlanToken.make[IO](Secret("a-test-key".getBytes("UTF-8")))
    val cluster = ClusterId.unsafe("prod")
    val topic = TopicName.unsafe("orders")
    val now = Instant.parse("2026-09-11T09:00:00Z")
    val expiresAt = now.plusSeconds(300L)
    val plan = ResetPlan(
      group = group,
      scope = ResetScope(topic, Set(TopicPartition(topic, PartitionId.unsafe(0)))),
      spec = ResetSpec.ToLatest,
      partitions = List(
        PlannedPartition(TopicPartition(topic, PartitionId.unsafe(0)), None, Offset.unsafe(50L), None)
      ),
      warnings = Nil,
      computedAt = now
    )

    for {
      token <- fresh.mint(cluster, plan, expiresAt, "alice")
      wrongUser <- fresh.verify(cluster, group, token, now, "bob")
      unbound <- fresh.verify(cluster, group, token, now, "")
      first <- fresh.verify(cluster, group, token, now, "alice")
      replay <- fresh.verify(cluster, group, token, now, "alice")
    } yield {
      assertEquals(wrongUser.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(unbound.left.map(_.code), Left(ErrorCode.Validation))
      assert(first.isRight, first.toString)
      assertEquals(replay.left.map(_.code), Left(ErrorCode.Validation))
    }
  }
}

/** ScalaCheck invariants for [[PlanToken]]'s v2 wire codec, canonical sorting, and `@tailrec` offset parser.
  */
final class PlanTokenPropertiesSuite extends KuiSuite {

  private val InvalidTokenMessage: String =
    "the reset plan token is not valid; plan the reset again and confirm the plan it returns"

  private val primaryTokens: PlanToken[SyncIO] =
    PlanToken.make[SyncIO](Secret("plan-token-property-primary-key-32b".getBytes(StandardCharsets.UTF_8)))

  private val otherKeyTokens: PlanToken[SyncIO] =
    PlanToken.make[SyncIO](Secret("plan-token-property-another-key-32b".getBytes(StandardCharsets.UTF_8)))

  private val clusterGen: Gen[ClusterId] = Generators.validSlug.map(ClusterId.unsafe)

  private val delimiterRichChar: Gen[Char] = Gen.frequency(
    6 -> Gen.alphaNumChar,
    2 -> Gen.oneOf('/', '|', ':', ',', '.'),
    1 -> Gen.asciiPrintableChar
  )

  private val groupGen: Gen[GroupId] = Gen
    .frequency(
      2 -> Gen.chooseNum(1, 64).flatMap(n => Gen.listOfN(n, delimiterRichChar).map(_.mkString)),
      1 -> Generators.validBoundedName
    )
    .map(GroupId.unsafe)

  private val topicGen: Gen[TopicName] = Generators.validTopicName.map(TopicName.unsafe)

  private val specGen: Gen[ResetSpec] = Gen.oneOf(ResetTarget.All).map {
    case ResetTarget.Earliest => ResetSpec.ToEarliest
    case ResetTarget.Latest => ResetSpec.ToLatest
    case ResetTarget.Timestamp => ResetSpec.ToTimestamp(Instant.parse("2026-09-10T00:00:00Z"))
    case ResetTarget.Offset => ResetSpec.ToOffsets(Map.empty)
    case ResetTarget.ShiftBy => ResetSpec.ShiftBy(-10L)
    case ResetTarget.Duration => ResetSpec.ByDuration(5.minutes)
  }

  private val offsetsMapGen: Gen[Map[PartitionId, Offset]] =
    for {
      size <- Gen.chooseNum(0, 24)
      pairs <- Gen.listOfN(
        size,
        for {
          pid <- Gen.chooseNum(0, 10_000).map(PartitionId.unsafe)
          offset <- Gen.chooseNum(0L, Long.MaxValue).map(Offset.unsafe)
        } yield pid -> offset
      )
    } yield pairs.toMap

  private val expiresAtGen: Gen[Instant] =
    Gen.chooseNum(1L, 4_102_444_800_000L).map(Instant.ofEpochMilli)

  private def shuffle[A](items: List[A], seed: Long): List[A] = {
    val rng = new scala.util.Random(seed)
    rng.shuffle(items)
  }

  private def buildPlan(
      group: GroupId,
      topic: TopicName,
      spec: ResetSpec,
      orderedOffsets: List[(PartitionId, Offset)]
  ): ResetPlan = {
    val partitions = orderedOffsets.map { (pid, offset) =>
      PlannedPartition(TopicPartition(topic, pid), None, offset, None)
    }
    ResetPlan(
      group = group,
      scope = ResetScope(topic, partitions.map(_.partition).toSet),
      spec = spec,
      partitions = partitions,
      warnings = Nil,
      computedAt = Instant.EPOCH
    )
  }

  private def assertInvalid(result: Either[KuiError, ResetPlan], context: String): Unit =
    result match {
      case Left(err) =>
        assertEquals(err.code, ErrorCode.Validation, clue = context)
        assertEquals(err.message, InvalidTokenMessage, clue = context)
      case Right(plan) =>
        fail(s"$context: expected invalid token, got $plan")
    }

  private def tamperToken(token: String, index: Int): String = {
    val chars = token.toCharArray
    val pos = math.floorMod(index, chars.length)
    val orig = chars(pos)
    // Pick a different base64url character (never '.', so the 2-part shape stays intact when tampering
    // payload or signature bytes).
    val replacement =
      if orig == '.' then 'A'
      else if orig == 'A' then 'B'
      else 'A'
    chars(pos) = replacement
    new String(chars)
  }

  property("PlanToken v2 round-trips losslessly and mints permutation-invariant token bytes") {
    val gen = for {
      cluster <- clusterGen
      group <- groupGen
      topic <- topicGen
      spec <- specGen
      offsets <- offsetsMapGen
      expiresAt <- expiresAtGen
      seed1 <- Gen.long
      seed2 <- Gen.long
    } yield (cluster, group, topic, spec, offsets, expiresAt, seed1, seed2)

    forAll(gen) { (cluster, group, topic, spec, offsets, expiresAt, seed1, seed2) =>
      val plan1 = buildPlan(group, topic, spec, shuffle(offsets.toList, seed1))
      val plan2 = buildPlan(group, topic, spec, shuffle(offsets.toList, seed2))

      val fresh1 = PlanToken.make[SyncIO](Secret("primary-property-key-for-plan-token".getBytes("UTF-8")))
      val fresh2 = PlanToken.make[SyncIO](Secret("primary-property-key-for-plan-token".getBytes("UTF-8")))

      val token1 = fresh1.mint(cluster, plan1, expiresAt).unsafeRunSync()
      val token2 = fresh2.mint(cluster, plan2, expiresAt).unsafeRunSync()
      assertEquals(token1, token2, "identical plans in different partition orders must mint equal tokens")

      val verifiedAtBoundary = fresh1.verify(cluster, group, token1, expiresAt).unsafeRunSync()
      val verifiedBefore =
        fresh2.verify(cluster, group, token1, expiresAt.minusMillis(1L)).unsafeRunSync()

      val expectedOffsets = offsets.map((pid, off) => TopicPartition(topic, pid) -> off)
      val expectedPartitionOrder = offsets.keys.map(_.value).toList.sorted

      List(verifiedAtBoundary, verifiedBefore).foreach {
        case Right(decoded) =>
          assertEquals(decoded.group, group)
          assertEquals(decoded.scope.topic, topic)
          assertEquals(decoded.spec.target, spec.target)
          assertEquals(decoded.partitions.map(_.partition.partition.value), expectedPartitionOrder)
          assertEquals(decoded.offsets, expectedOffsets)
          assertEquals(decoded.scope.partitions, expectedOffsets.keySet)
        case Left(err) =>
          fail(s"valid token failed verification: $err")
      }
    }
  }

  property(
    "PlanToken rejects tampering, wrong cluster, wrong group, wrong key, and expiry with uniform error"
  ) {
    val gen = for {
      cluster <- clusterGen
      otherCluster <- clusterGen.suchThat(_ != cluster)
      group <- groupGen
      otherGroup <- groupGen.suchThat(_ != group)
      topic <- topicGen
      spec <- specGen
      offsets <- offsetsMapGen
      expiresAt <- expiresAtGen
      tamperPos <- Gen.chooseNum(0, 1000)
    } yield (cluster, otherCluster, group, otherGroup, topic, spec, offsets, expiresAt, tamperPos)

    forAll(gen) { (cluster, otherCluster, group, otherGroup, topic, spec, offsets, expiresAt, tamperPos) =>
      val plan = buildPlan(group, topic, spec, offsets.toList)
      val token = primaryTokens.mint(cluster, plan, expiresAt).unsafeRunSync()

      assertInvalid(
        primaryTokens.verify(cluster, group, token, expiresAt.plusMillis(1L)).unsafeRunSync(),
        "expired token"
      )
      assertInvalid(
        primaryTokens.verify(otherCluster, group, token, expiresAt).unsafeRunSync(),
        "wrong cluster"
      )
      assertInvalid(
        primaryTokens.verify(cluster, otherGroup, token, expiresAt).unsafeRunSync(),
        "wrong group"
      )
      assertInvalid(
        otherKeyTokens.verify(cluster, group, token, expiresAt).unsafeRunSync(),
        "wrong signing key"
      )
      val tampered = tamperToken(token, tamperPos)
      assertInvalid(
        primaryTokens.verify(cluster, group, tampered, expiresAt).unsafeRunSync(),
        s"tampered token at pos=$tamperPos"
      )
    }
  }
}
