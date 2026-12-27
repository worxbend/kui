package kui.message.application.purge

import java.time.Instant

import cats.effect.IO

import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName}
import kui.message.domain.PlannedPurge

/** The token that makes "delete exactly what I was shown" enforceable rather than aspirational.
  *
  * Every case here is a way an operator could end up deleting something they never agreed to lose, and each
  * one is refused.
  */
final class PurgeTokenSuite extends munit.CatsEffectSuite {

  private val cluster = ClusterId.unsafe("prod")
  private val topic = TopicName.unsafe("orders.v1")
  private val at = Instant.parse("2026-09-04T09:00:00Z")
  private val later = at.plusSeconds(60)

  private def tokens: PurgeToken[IO] =
    PurgeToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
  private def other: PurgeToken[IO] =
    PurgeToken.make[IO](Secret("a different key, equally long here".getBytes("UTF-8")))

  private val planned: List[PlannedPurge] = List(
    PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(900L), Offset.unsafe(1000L)),
    PlannedPurge(PartitionId.unsafe(1), Offset.unsafe(0L), Offset.unsafe(5L))
  )

  private def mint: IO[String] = tokens.mint(cluster, topic, planned, at.plusSeconds(300))

  test("aTokenCarriesBackTheExactOffsetsItWasMintedWith") {
    // Both watermarks, not just the delete-before offset: after the purge the log's start *is* its end, so
    // the number of records destroyed cannot be read off the cluster afterwards at all.
    for {
      token <- mint
      verified <- tokens.verify(cluster, topic, token, later)
    } yield assertEquals(verified, Right(planned))
  }

  test("aTamperedTokenIsRefused") {
    for {
      token <- mint
      verified <- tokens.verify(cluster, topic, s"${token}x", later)
    } yield assert(verified.isLeft, verified.toString)
  }

  test("aTokenSignedWithAnotherKeyIsRefused") {
    // What stops a token minted by one deployment being spent against another.
    for {
      token <- other.mint(cluster, topic, planned, at.plusSeconds(300))
      verified <- tokens.verify(cluster, topic, token, later)
    } yield assert(verified.isLeft, verified.toString)
  }

  test("aTokenForAnotherTopicOrClusterIsRefused") {
    // The failure this prevents is concrete: the same topic name on staging and on production, two tabs
    // open, and a plan read on one confirmed against the other.
    for {
      token <- mint
      elsewhere <- tokens.verify(cluster, TopicName.unsafe("payments.v1"), token, later)
      otherCluster <- tokens.verify(ClusterId.unsafe("staging"), topic, token, later)
    } yield {
      assert(elsewhere.isLeft, elsewhere.toString)
      assert(otherCluster.isLeft, otherCluster.toString)
    }
  }

  test("anExpiredTokenIsRefused") {
    // Five minutes (ADR-045). Past that the cluster has probably moved and the numbers on the operator's
    // screen no longer describe it.
    for {
      token <- mint
      verified <- tokens.verify(cluster, topic, token, at.plusSeconds(301))
    } yield assert(verified.isLeft, verified.toString)
  }

  test("aTokenIsAcceptedRightUpToItsExpiryAndNotAfter") {
    for {
      token <- mint
      onTheDot <- tokens.verify(cluster, topic, token, at.plusSeconds(300))
      justAfter <- tokens.verify(cluster, topic, token, at.plusSeconds(300).plusMillis(1))
    } yield {
      assert(onTheDot.isRight, onTheDot.toString)
      assert(justAfter.isLeft, justAfter.toString)
    }
  }

  test("theSamePlanInAnyOrderMintsTheSameTokenByteForByte") {
    /*
     * Ungated until now: removing `.sortBy(_.partition.value)` from `PurgeToken.render` left
     * `./mill services.message.__.test` at 1442/1442 green, because every case in this file passes
     * `planned`, which is already in partition order, and nothing compared two mintings of one plan.
     *
     * The canonical rendering is what makes the token a statement about a *plan* rather than about the
     * order a list happened to arrive in. `KafkaRecordDeleter.watermarks` builds its partitions from a
     * `describeTopics` answer and `PurgePlan.of` sorts them, but the token is minted from whatever list it
     * is handed; an unsorted rendering means two replicas that resolved the same partitions in different
     * orders mint two different tokens for one plan, and a plan read on one cannot be confirmed against
     * the other.
     */
    for {
      ordered <- tokens.mint(cluster, topic, planned, at.plusSeconds(300))
      reversed <- tokens.mint(cluster, topic, planned.reverse, at.plusSeconds(300))
      verified <- tokens.verify(cluster, topic, reversed, later)
    } yield {
      assertEquals(
        reversed,
        ordered,
        clue = "one plan minted two tokens: the rendering is not canonical"
      )
      // And the offsets come back in the canonical order too, so the receipt reads the same either way.
      assertEquals(verified, Right(planned))
    }
  }

  test("somethingThatIsNotATokenAtAllIsRefusedRatherThanCrashing") {
    // A codec that parses before it verifies is one an attacker can drive with a payload they never had to
    // sign; a codec that throws on rubbish is one a stray request turns into a 500.
    val rubbish = List("", ".", "not-base64.not-base64", "a.b.c")

    rubbish
      .foldLeft(IO.unit)((checked, raw) =>
        checked.flatMap(_ =>
          tokens.verify(cluster, topic, raw, later).map(verified => assert(verified.isLeft, raw))
        )
      )
  }

  test("anOversizedTokenIsRefusedBeforeDecoding") {
    val oversized = s"${"A" * (PurgeToken.DefaultMaxBytes + 1)}.sig"
    for {
      verified <- tokens.verify(cluster, topic, oversized, later)
      claims <- tokens.verifyClaims(cluster, topic, oversized, later)
    } yield {
      assert(verified.isLeft, verified.toString)
      assert(claims.isLeft, claims.toString)
    }
  }

  test("aTokenWithTrailingSeparatorIsRefused") {
    for {
      token <- mint
      verified <- tokens.verify(cluster, topic, s"$token.", later)
    } yield assert(verified.isLeft, verified.toString)
  }

  test("hmacIsVerifiedOverRawDecodedBytesNotReplacementUtf8") {
    // Bytes 0x80 and 0x81 are invalid UTF-8 and both decode to U+FFFD under new String(bytes, UTF_8).
    // Signing raw decoded bytes rejects a payload whose raw bytes differ from what was signed.
    val rawKey = "a key long enough for HMAC-SHA256".getBytes("UTF-8")
    val invalidUtf8Payload = Array[Byte](0x80.toByte, 0x81.toByte)
    val replacementBytes = new String(invalidUtf8Payload, "UTF-8").getBytes("UTF-8")
    val mac = javax.crypto.Mac.getInstance("HmacSHA256")
    mac.init(new javax.crypto.spec.SecretKeySpec(rawKey, "HmacSHA256"))
    val sigOverReplacement = mac.doFinal(replacementBytes)
    val enc = java.util.Base64.getUrlEncoder.withoutPadding
    val forged = s"${enc.encodeToString(invalidUtf8Payload)}.${enc.encodeToString(sigOverReplacement)}"

    tokens.verify(cluster, topic, forged, later).map(verified => assert(verified.isLeft, verified.toString))
  }

  test("verifyClaimsRecoversSignedTopicIdAndRejectsWrongSubject") {
    for {
      token <- tokens.mint(cluster, topic, planned, at.plusSeconds(300), "topic-uuid-42")
      verified <- tokens.verifyClaims(cluster, topic, token, later)
      wrongTopic <- tokens.verifyClaims(cluster, TopicName.unsafe("payments.v1"), token, later)
      wrongCluster <- tokens.verifyClaims(ClusterId.unsafe("staging"), topic, token, later)
    } yield {
      assertEquals(verified, Right(VerifiedPurgeToken(planned, "topic-uuid-42")))
      assert(wrongTopic.isLeft, wrongTopic.toString)
      assert(wrongCluster.isLeft, wrongCluster.toString)
    }
  }

  test("signedTokensWithMalformedDelimitersDuplicatePartitionsOrInvertedWatermarksAreRejected") {
    val rawKey = "a key long enough for HMAC-SHA256".getBytes("UTF-8")
    val enc = java.util.Base64.getUrlEncoder.withoutPadding
    val expiresMillis = at.plusSeconds(300).toEpochMilli

    def signOffsets(offsetsField: String): String = {
      val payload = s"v2|${cluster.value}/${topic.value}/|message.purge|$offsetsField|$expiresMillis"
      val bytes = payload.getBytes("UTF-8")
      val mac = javax.crypto.Mac.getInstance("HmacSHA256")
      mac.init(new javax.crypto.spec.SecretKeySpec(rawKey, "HmacSHA256"))
      s"${enc.encodeToString(bytes)}.${enc.encodeToString(mac.doFinal(bytes))}"
    }

    val invalidOffsets = List(
      "0:10:20,",
      ",0:10:20",
      "0:10:20,,1:0:5",
      "0:10:20:",
      "0:10:20,0:30:40",
      "0:20:10"
    )

    for {
      _ <- invalidOffsets.foldLeft(IO.unit) { (checked, offsetsField) =>
        val forged = signOffsets(offsetsField)
        checked.flatMap(_ =>
          for {
            verified <- tokens.verify(cluster, topic, forged, later)
            claims <- tokens.verifyClaims(cluster, topic, forged, later)
          } yield {
            assert(verified.isLeft, s"expected verify to reject '$offsetsField', got $verified")
            assert(claims.isLeft, s"expected verifyClaims to reject '$offsetsField', got $claims")
          }
        )
      }
      emptyPlan <- tokens.verify(cluster, topic, signOffsets(""), later)
      zeroWidth <- tokens.verify(cluster, topic, signOffsets("0:10:10"), later)
    } yield {
      assertEquals(emptyPlan, Right(Nil))
      assertEquals(
        zeroWidth,
        Right(List(PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(10L))))
      )
    }
  }

  test("mintCheckedEnforcesTheExactMaxBytesLimitSharedWithVerify") {
    val rawKey = Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8"))
    for {
      rawToken <- tokens.mint(cluster, topic, planned, at.plusSeconds(300), "topic-uuid-1")
      exactBound = PurgeToken.make[IO](rawKey, maxBytes = rawToken.length)
      tooSmall = PurgeToken.make[IO](rawKey, maxBytes = rawToken.length - 1)
      accepted <- exactBound.mintChecked(cluster, topic, planned, at.plusSeconds(300), "topic-uuid-1")
      verified <- accepted match {
        case Right(token) => exactBound.verifyClaims(cluster, topic, token, later)
        case Left(error) => fail(s"expected exact boundary token to succeed, got $error")
      }
      refused <- tooSmall.mintChecked(cluster, topic, planned, at.plusSeconds(300), "topic-uuid-1")
    } yield {
      assertEquals(exactBound.maxBytes, rawToken.length)
      assertEquals(accepted, Right(rawToken))
      assertEquals(verified, Right(VerifiedPurgeToken(planned, "topic-uuid-1")))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.InvalidState))
    }
  }

  test("mintCheckedRefusesHighPartitionTopicInsteadOfEmittingUnverifiableToken") {
    val manyPartitions = (0 until 500).toList.map(p =>
      PlannedPurge(PartitionId.unsafe(p), Offset.unsafe(1000L), Offset.unsafe(200000L))
    )
    for {
      unchecked <- tokens.mint(cluster, topic, manyPartitions, at.plusSeconds(300), "topic-uuid-500")
      verifyUnchecked <- tokens.verifyClaims(cluster, topic, unchecked, later)
      checked <- tokens.mintChecked(cluster, topic, manyPartitions, at.plusSeconds(300), "topic-uuid-500")
    } yield {
      assert(unchecked.length > PurgeToken.DefaultMaxBytes)
      assert(verifyUnchecked.isLeft)
      assertEquals(checked.left.map(_.code), Left(ErrorCode.InvalidState))
    }
  }

  test("makeRejectsEmptyKeyEagerlyAtConstruction") {
    intercept[IllegalArgumentException] {
      val _ = PurgeToken.make[IO](Secret(Array.emptyByteArray))
    }
  }

  test("makeCopiesKeyBytesEagerlySoPostConstructionMutationDoesNotAffectMintOrVerify") {
    val raw = "mutable-purge-key-bytes-for-hmac".getBytes("UTF-8")
    val first = PurgeToken.make[IO](Secret(raw))
    val second = PurgeToken.make[IO](Secret(raw.clone()))
    java.util.Arrays.fill(raw, 0.toByte)

    for {
      token <- first.mint(cluster, topic, planned, at.plusSeconds(300))
      verified <- second.verify(cluster, topic, token, later)
    } yield assertEquals(verified, Right(planned))
  }

  test("defaultMintCheckedOnCustomPurgeTokenRespectsMaxBytes") {
    val custom = new PurgeToken[IO] {
      override def maxBytes: Int = 10
      def mint(
          cluster: ClusterId,
          topic: TopicName,
          partitions: List[PlannedPurge],
          expiresAt: Instant,
          topicId: String,
          principal: String
      ): IO[String] = IO.pure("0123456789x")
      def verify(
          cluster: ClusterId,
          topic: TopicName,
          token: String,
          now: Instant,
          topicId: String,
          principal: String
      ): IO[Either[KuiError, List[PlannedPurge]]] =
        IO.pure(Left(ApplicationError.Invalid("unused", Nil)))
    }

    custom
      .mintChecked(cluster, topic, planned, at.plusSeconds(300), "topic-uuid")
      .map(result => assertEquals(result.left.map(_.code), Left(ErrorCode.InvalidState)))
  }

  test("mintCheckedRejectsDuplicatePartitionsAndInvertedWatermarksWithoutMintingUnverifiableTokens") {
    val duplicated = List(
      PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(20L)),
      PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(30L), Offset.unsafe(40L))
    )
    val inverted = List(
      PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(20L), Offset.unsafe(10L))
    )
    val zeroWidth = List(
      PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(10L))
    )

    for {
      dupResult <- tokens.mintChecked(cluster, topic, duplicated, at.plusSeconds(300), "topic-uuid")
      invResult <- tokens.mintChecked(cluster, topic, inverted, at.plusSeconds(300), "topic-uuid")
      emptyResult <- tokens.mintChecked(cluster, topic, Nil, at.plusSeconds(300), "topic-uuid")
      zeroWidthResult <- tokens.mintChecked(cluster, topic, zeroWidth, at.plusSeconds(300), "topic-uuid")
      verifiedZero <- zeroWidthResult match {
        case Right(token) => tokens.verifyClaims(cluster, topic, token, later)
        case Left(error) => fail(s"expected zero-width plan to succeed, got $error")
      }
    } yield {
      assertEquals(dupResult.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(dupResult.left.map(_.details.flatMap(_.field)), Left(List("partitions")))
      assertEquals(invResult.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(invResult.left.map(_.details.flatMap(_.field)), Left(List("partitions")))
      assert(emptyResult.isRight, s"expected empty plan to be accepted, got $emptyResult")
      assertEquals(verifiedZero, Right(VerifiedPurgeToken(zeroWidth, "topic-uuid")))
    }
  }

  test("mintCheckedRejectsExtremeExpiresAtInstantsInsteadOfThrowingArithmeticException") {
    val outOfRange = List(
      Instant.MIN,
      Instant.ofEpochSecond(Long.MinValue / 1000L - 1L),
      Instant.ofEpochSecond(Long.MaxValue / 1000L + 1L),
      Instant.MAX
    )
    val minRepresentable = Instant.ofEpochMilli(Long.MinValue)
    val maxRepresentable = Instant.ofEpochMilli(Long.MaxValue)

    for {
      _ <- outOfRange.foldLeft(IO.unit) { (acc, badExpiry) =>
        acc.flatMap(_ =>
          tokens.mintChecked(cluster, topic, planned, badExpiry, "topic-uuid").map { result =>
            assertEquals(result.left.map(_.code), Left(ErrorCode.Validation), s"for expiresAt=$badExpiry")
            assertEquals(
              result.left.map(_.details.flatMap(_.field)),
              Left(List("expiresAt")),
              s"for expiresAt=$badExpiry"
            )
          }
        )
      }
      minToken <- tokens.mintChecked(cluster, topic, planned, minRepresentable, "topic-uuid")
      maxToken <- tokens.mintChecked(cluster, topic, planned, maxRepresentable, "topic-uuid")
      verifiedMax <- maxToken match {
        case Right(token) => tokens.verifyClaims(cluster, topic, token, later)
        case Left(error) => fail(s"expected max representable expiry to succeed, got $error")
      }
    } yield {
      assert(minToken.isRight, s"expected Long.MinValue epoch millis to succeed, got $minToken")
      assertEquals(verifiedMax, Right(VerifiedPurgeToken(planned, "topic-uuid")))
    }
  }

  test("SEC-11: rejects cross-principal redemption and single-use replay without burning on failure") {
    val fresh = PurgeToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    for {
      token <- fresh.mint(cluster, topic, planned, at.plusSeconds(300), "topic-uuid", "alice")
      wrongUser <- fresh.verifyClaims(cluster, topic, token, later, "bob")
      unbound <- fresh.verifyClaims(cluster, topic, token, later, "")
      first <- fresh.verifyClaims(cluster, topic, token, later, "alice")
      replay <- fresh.verifyClaims(cluster, topic, token, later, "alice")
    } yield {
      assertEquals(wrongUser.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(unbound.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(first, Right(VerifiedPurgeToken(planned, "topic-uuid")))
      assertEquals(replay.left.map(_.code), Left(ErrorCode.Validation))
    }
  }
}
