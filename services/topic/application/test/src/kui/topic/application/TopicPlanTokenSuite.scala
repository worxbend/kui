package kui.topic.application

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import cats.effect.IO

import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, Secret, TopicName}
import kui.testkit.KuiIOSuite
import kui.topic.domain.TopicMutation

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
      atExpiry <- tokens.verify(cluster, topic, TopicMutation.IncreasePartitions, token, expiresAt)
      emptyToken <- tokens.mint(cluster, topic, TopicMutation.Delete, "", expiresAt)
      emptyVerified <- tokens.verify(cluster, topic, TopicMutation.Delete, emptyToken, now)
    } yield {
      assertEquals(verified, Right("12"))
      assertEquals(atExpiry, Right("12"))
      assertEquals(emptyVerified, Right(""))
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
}
