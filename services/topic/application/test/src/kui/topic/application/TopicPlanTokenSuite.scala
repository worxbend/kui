package kui.topic.application

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import cats.effect.{IO, SyncIO}
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, Secret, TopicName}
import kui.testkit.{KuiIOSuite, KuiSuite}
import kui.topic.domain.{TopicGenerators, TopicMutation}

final class TopicPlanTokenSuite extends KuiIOSuite {

  private val keyBytes: Array[Byte] =
    "a-test-secret-key-for-topic-plan-tokens".getBytes(StandardCharsets.UTF_8)
  private val tokens: TopicPlanToken[IO] = TopicPlanToken.make[IO](Secret(keyBytes))
  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val topic: TopicName = TopicName.unsafe("orders.v1")
  private val now: Instant = Instant.parse("2026-09-04T09:00:00Z")
  private val expiresAt: Instant = now.plus(TopicPlanToken.Ttl)

  test("round-trips a minted token including empty detail and exact expiry instant") {
    for {
      token <- tokens.mint(cluster, topic, TopicMutation.IncreasePartitions, "12", expiresAt)
      verified <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, token, now)
      atExpiryToken <- tokens.mint(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        "12",
        expiresAt.plusMillis(1L)
      )
      atExpiry <- tokens.verify(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        atExpiryToken,
        expiresAt.plusMillis(1L)
      )
      emptyToken <- tokens.mint(cluster, topic, TopicMutation.Delete, "", expiresAt)
      emptyVerified <- tokens.verify(cluster, topic, TopicMutation.Delete, emptyToken, now)
    } yield {
      assertEquals(verified, Right("12"))
      assertEquals(atExpiry, Right("12"))
      assertEquals(emptyVerified, Right(""))
    }
  }

  test("SEC-11: rejects cross-principal redemption and single-use replay without burning on failure") {
    val fresh = TopicPlanToken.make[IO](Secret(keyBytes))
    for {
      token <- fresh.mint(
        cluster,
        topic,
        TopicMutation.Delete,
        "delete-v3;abc;3;false;10",
        expiresAt,
        "alice"
      )
      wrongUser <- fresh.verify(cluster, topic, TopicMutation.Delete, token, now, "bob")
      unbound <- fresh.verify(cluster, topic, TopicMutation.Delete, token, now, "")
      // Wrong-principal attempts must not burn Alice's token; Alice's first redemption succeeds.
      first <- fresh.verify(cluster, topic, TopicMutation.Delete, token, now, "alice")
      // Replaying the already-redeemed token must fail closed.
      replay <- fresh.verify(cluster, topic, TopicMutation.Delete, token, now, "alice")
    } yield {
      assertEquals(wrongUser.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(unbound.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(first, Right("delete-v3;abc;3;false;10"))
      assertEquals(replay.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("rejects trailing-dot and leading-dot tokens") {
    for {
      token <- tokens.mint(cluster, topic, TopicMutation.IncreasePartitions, "12", expiresAt)
      oneTrailingDot <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, s"$token.", now)
      manyTrailingDots <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, s"$token...", now)
      leadingDot <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, s".$token", now)
    } yield {
      assertEquals(oneTrailingDot.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(manyTrailingDots.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(leadingDot.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("rejects expired tokens, mismatched subjects, mismatched operations, and tampered signatures") {
    for {
      token <- tokens.mint(cluster, topic, TopicMutation.IncreasePartitions, "12", expiresAt)
      expired <- tokens.verify(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        token,
        expiresAt.plusMillis(1L)
      )
      otherCluster <- tokens.verify(
        ClusterId.unsafe("prod"),
        topic,
        TopicMutation.IncreasePartitions,
        token,
        now
      )
      otherTopic <- tokens.verify(
        cluster,
        TopicName.unsafe("payments.v1"),
        TopicMutation.IncreasePartitions,
        token,
        now
      )
      otherOp <- tokens.verify(cluster, topic, TopicMutation.Delete, token, now)
      tamperedSig <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, s"${token}A", now)
    } yield {
      assertEquals(expired.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(otherCluster.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(otherTopic.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(otherOp.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(tamperedSig.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("verifies HMAC over raw payload bytes rather than lossy UTF-8 re-encoding") {
    // Construct invalid UTF-8 bytes whose UTF-8 replacement string ("v1|local/orders.v1|...|\uFFFD|...")
    // would produce a different byte sequence after String round-trip. Signing the lossy replacement string
    // must NOT verify against the original raw non-UTF-8 bytes.
    val prefix = s"v1|${cluster.value}/${topic.value}|${TopicMutation.Delete.operation}|"
      .getBytes(StandardCharsets.UTF_8)
    val suffix = s"|${expiresAt.toEpochMilli}".getBytes(StandardCharsets.UTF_8)
    val rawInvalidUtf8 = prefix ++ Array[Byte](0x80.toByte) ++ suffix
    val lossyReencoded = new String(rawInvalidUtf8, StandardCharsets.UTF_8).getBytes(StandardCharsets.UTF_8)

    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(keyBytes, "HmacSHA256"))
    val lossySig = mac.doFinal(lossyReencoded)

    val encoder = Base64.getUrlEncoder.withoutPadding
    val forged = s"${encoder.encodeToString(rawInvalidUtf8)}.${encoder.encodeToString(lossySig)}"

    tokens.verify(cluster, topic, TopicMutation.Delete, forged, now).map { result =>
      assertEquals(result.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("rejects tokens exceeding MaxTokenLength even when validly signed") {
    val oversizedRaw = "a" * (TopicPlanToken.MaxTokenLength + 1)
    val hugeDetail = "x" * TopicPlanToken.MaxTokenLength

    for {
      rejectedRaw <- tokens.verify(cluster, topic, TopicMutation.Delete, oversizedRaw, now)
      oversizedSigned <- tokens.mint(cluster, topic, TopicMutation.Delete, hugeDetail, expiresAt)
      _ = assert(
        oversizedSigned.length > TopicPlanToken.MaxTokenLength,
        s"expected signed token > ${TopicPlanToken.MaxTokenLength}, got ${oversizedSigned.length}"
      )
      rejectedSigned <- tokens.verify(cluster, topic, TopicMutation.Delete, oversizedSigned, now)
    } yield {
      assertEquals(rejectedRaw.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(rejectedSigned.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("round-trips sub-millisecond expiry Instants at millisecond granularity") {
    val subMillisExpiry = Instant.parse("2026-09-04T09:05:00.123456789Z")
    val sameMilliLaterNanos = Instant.parse("2026-09-04T09:05:00.123999999Z")
    val nextMilli = Instant.parse("2026-09-04T09:05:00.124Z")

    val fresh1 = TopicPlanToken.make[IO](Secret(keyBytes))
    val fresh2 = TopicPlanToken.make[IO](Secret(keyBytes))
    for {
      token <- fresh1.mint(cluster, topic, TopicMutation.IncreasePartitions, "12", subMillisExpiry)
      atExact <- fresh1.verify(cluster, topic, TopicMutation.IncreasePartitions, token, subMillisExpiry)
      withinMilli <- fresh2.verify(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        token,
        sameMilliLaterNanos
      )
      afterMilli <- fresh1.verify(cluster, topic, TopicMutation.IncreasePartitions, token, nextMilli)
    } yield {
      assertEquals(atExact, Right("12"))
      assertEquals(withinMilli, Right("12"))
      assertEquals(afterMilli.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("round-trips detail strings containing pipe delimiters") {
    val pipeDetails = List("|", "||", "a|b", "12|extra|fields", "|leading", "trailing|")

    pipeDetails.foldLeft(IO.unit) { (acc, detail) =>
      acc >> (for {
        token <- tokens.mint(cluster, topic, TopicMutation.Delete, detail, expiresAt)
        verified <- tokens.verify(cluster, topic, TopicMutation.Delete, token, now)
      } yield assertEquals(verified, Right(detail), s"failed round-trip for detail '$detail'"))
    }
  }

  test("empty signing key fails mint cleanly and returns Left(Validation) on verify without throwing") {
    val emptyTokens = TopicPlanToken.make[IO](Secret(Array.emptyByteArray))

    for {
      validToken <- tokens.mint(cluster, topic, TopicMutation.Delete, "12", expiresAt)
      mintAttempt <- emptyTokens.mint(cluster, topic, TopicMutation.Delete, "12", expiresAt).attempt
      verified <- emptyTokens.verify(cluster, topic, TopicMutation.Delete, validToken, now)
    } yield {
      assert(mintAttempt.left.exists(_.isInstanceOf[IllegalArgumentException]), s"got $mintAttempt")
      assertEquals(verified.left.map(_.code), Left(ErrorCode.Validation))
    }
  }

  test("checked rejects keys shorter than MinKeyBytes and accepts keys of at least MinKeyBytes") {
    assertEquals(TopicPlanToken.MinKeyBytes, 32)
    for {
      empty <- TopicPlanToken.checked[IO](Secret(Array.emptyByteArray)).attempt
      short <- TopicPlanToken.checked[IO](Secret(Array.fill[Byte](31)(1))).attempt
      exact <- TopicPlanToken.checked[IO](Secret(Array.fill[Byte](32)(1)))
      token <- exact.mint(cluster, topic, TopicMutation.Delete, "12", expiresAt)
      verified <- exact.verify(cluster, topic, TopicMutation.Delete, token, now)
    } yield {
      assert(empty.left.exists(_.isInstanceOf[IllegalArgumentException]), s"got $empty")
      assert(short.left.exists(_.isInstanceOf[IllegalArgumentException]), s"got $short")
      assertEquals(verified, Right("12"))
    }
  }

  test("snapshots signing key bytes at construction so caller mutations do not invalidate tokens") {
    val mutableKey = "initial-secret-key-for-snapshot-check".getBytes(StandardCharsets.UTF_8)
    val snapshotted = TopicPlanToken.make[IO](Secret(mutableKey))

    for {
      tokenBefore <- snapshotted.mint(cluster, topic, TopicMutation.IncreasePartitions, "24", expiresAt)
      _ <- IO(java.util.Arrays.fill(mutableKey, 0.toByte))
      verifiedBefore <- snapshotted.verify(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        tokenBefore,
        now
      )
      tokenAfter <- snapshotted.mint(cluster, topic, TopicMutation.IncreasePartitions, "48", expiresAt)
      verifiedAfter <- snapshotted.verify(
        cluster,
        topic,
        TopicMutation.IncreasePartitions,
        tokenAfter,
        now
      )
    } yield {
      assertEquals(verifiedBefore, Right("24"))
      assertEquals(verifiedAfter, Right("48"))
    }
  }
}

final class TopicPlanTokenPropertySuite extends KuiSuite {

  private val keyBytes: Array[Byte] =
    "property-test-secret-key-for-topic-plan-tokens".getBytes(StandardCharsets.UTF_8)

  private val clusterGen: Gen[ClusterId] =
    for {
      first <- Gen.alphaLowerChar
      middle <- Gen.listOfN(4, Gen.oneOf(Gen.alphaLowerChar, Gen.numChar, Gen.const('-')))
      last <- Gen.alphaLowerChar
    } yield ClusterId.unsafe((first :: middle ::: List(last)).mkString)

  private val detailGen: Gen[String] =
    Gen
      .listOf(Gen.oneOf(Gen.alphaNumChar, Gen.const('|'), Gen.const('/'), Gen.const('.'), Gen.const(' ')))
      .map(_.take(200).mkString)

  private val subMillisInstantGen: Gen[Instant] =
    for {
      epochSec <- Gen.choose(0L, 4_000_000_000L)
      nanos <- Gen.choose(0, 999_999_999)
    } yield Instant.ofEpochSecond(epochSec, nanos.toLong)

  property("mint and verify round-trip arbitrary subjects, operations, pipe-bearing details, and instants") {
    val gen = for {
      cluster <- clusterGen
      topic <- TopicGenerators.topicName
      op <- Gen.oneOf(TopicMutation.All)
      detail <- detailGen
      expiresAt <- subMillisInstantGen
    } yield (cluster, topic, op, detail, expiresAt)

    forAll(gen) { case (cluster, topic, op, detail, expiresAt) =>
      val fresh1 = TopicPlanToken.make[SyncIO](Secret(keyBytes))
      val fresh2 = TopicPlanToken.make[SyncIO](Secret(keyBytes))
      val token = fresh1.mint(cluster, topic, op, detail, expiresAt).unsafeRunSync()
      assertEquals(fresh1.verify(cluster, topic, op, token, expiresAt).unsafeRunSync(), Right(detail))
      assertEquals(
        fresh2.verify(cluster, topic, op, token, expiresAt.minusMillis(1L)).unsafeRunSync(),
        Right(detail)
      )
      assertEquals(
        fresh1.verify(cluster, topic, op, token, expiresAt.plusMillis(1L)).unsafeRunSync().left.map(_.code),
        Left(ErrorCode.Validation)
      )
    }
  }
}
