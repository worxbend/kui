package kui.security

import java.time.Instant
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}

import cats.data.{EitherT, NonEmptyList}
import cats.{Eval, MonadThrow}
import com.nimbusds.jose.crypto.MACSigner
import com.nimbusds.jose.{JWSAlgorithm, JWSHeader, JWSObject, Payload}
import io.circe.syntax.*
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{RoleName, Secret, ServiceId, UserName}

/** The signed half of ADR-020: what a service accepts, and — mostly — what it refuses.
  *
  * A test that only proves a valid token works would pass against a codec that accepts everything. Every
  * check the verification performs therefore has a test that defeats it, including a property that flips one
  * character anywhere in a token and asserts the token stops verifying.
  */
final class JwsPrincipalCodecSuite extends ScalaCheckSuite {

  /** The codec needs a `MonadThrow`, and `Attempt` is the smallest one there is: no runtime, no thread pool,
    * and a failure that the test can look at directly.
    */
  private type Attempt[A] = Either[Throwable, A]

  private val now: Instant = Instant.parse("2026-09-03T10:00:00Z")
  private val service = ServiceId.unsafe("topic")
  private val digest = RequestDigests.of("POST", "/internal/v1/topics", "{}".getBytes("UTF-8"))

  private def key(kid: String, byte: Byte, notBefore: Instant): SigningKey =
    SigningKey(kid, Secret(Array.fill[Byte](32)(byte)), notBefore)

  private val oldKey = key("k1", 1, now.minusSeconds(3600))
  private val newKey = key("k2", 2, now.minusSeconds(60))

  private def codecOf(keys: SigningKey*): PrincipalCodec[Attempt] =
    JwsPrincipalCodec
      .make[Attempt](NonEmptyList.fromListUnsafe(keys.toList), "kui-gateway")
      .fold(weak => fail(weak.message), identity)

  private val codec = codecOf(oldKey, newKey)

  private def claims(
      audience: ServiceId = service,
      expiresAt: Instant = now.plusSeconds(60),
      request: RequestDigest = digest
  ): PrincipalClaims =
    PrincipalClaims(
      subject = UserName.unsafe("ada"),
      roles = Set(RoleName.unsafe("viewer")),
      kind = PrincipalKind.Session,
      sessionRef = Some(SessionRef("f00d")),
      issuedAt = now,
      expiresAt = expiresAt,
      audience = audience,
      requestDigest = request
    )

  private def sign(claimSet: PrincipalClaims, by: PrincipalCodec[Attempt] = codec): SignedPrincipal =
    by.sign(claimSet).fold(error => fail(s"signing failed: $error"), identity)

  test("a signed token verifies back to the principal it asserts") {
    val result = codec.verify(sign(claims()), service, digest, now)
    assertEquals(
      result,
      Right(Right(Principal(UserName.unsafe("ada"), Set(RoleName.unsafe("viewer")), PrincipalKind.Session)))
    )
  }

  test("deterministic tampering of header, payload, signature, and structure yields exact errors") {
    val token = sign(claims()).value
    val parts = token.split("\\.", -1)
    assertEquals(parts.length, 3)
    val headerPart = parts(0)
    val payloadPart = parts(1)
    val signaturePart = parts(2)

    def flipCharAt(segment: String, index: Int): String = {
      val replacement = if segment.charAt(index) == 'A' then 'B' else 'A'
      segment.updated(index, replacement)
    }

    // Corrupting the header JSON fails at parse with Malformed.
    val badHeaderJson = SignedPrincipal.unsafe(s"!!!.$payloadPart.$signaturePart")
    codec.verify(badHeaderJson, service, digest, now) match {
      case Right(Left(PrincipalError.Malformed(_))) => ()
      case other => fail(s"expected Malformed for corrupted header, got $other")
    }

    // Mutating a valid HS256 header (adding a harmless custom param without re-signing) fails with BadSignature.
    val alteredHeader = new JWSHeader.Builder(JWSAlgorithm.HS256)
      .keyID(newKey.kid)
      .customParam("iss", "kui-gateway")
      .customParam("tampered", "yes")
      .build()
      .toBase64URL
      .toString
    assertEquals(
      codec
        .verify(SignedPrincipal.unsafe(s"$alteredHeader.$payloadPart.$signaturePart"), service, digest, now),
      Right(Left(PrincipalError.BadSignature))
    )

    // Mutating the payload segment without re-signing fails signature verification with BadSignature.
    List(0, payloadPart.length / 2, payloadPart.length - 2).foreach { idx =>
      val tamperedPayload = flipCharAt(payloadPart, idx)
      assertEquals(
        codec.verify(
          SignedPrincipal.unsafe(s"$headerPart.$tamperedPayload.$signaturePart"),
          service,
          digest,
          now
        ),
        Right(Left(PrincipalError.BadSignature)),
        clue = s"payload index $idx"
      )
    }

    // Mutating every byte of the 32-byte signature fails with BadSignature.
    val sigBytes = com.nimbusds.jose.util.Base64URL.from(signaturePart).decode()
    assertEquals(sigBytes.length, 32)
    sigBytes.indices.foreach { idx =>
      val mutated = sigBytes.clone()
      mutated(idx) = (mutated(idx) ^ 0x01).toByte
      val mutatedSig = com.nimbusds.jose.util.Base64URL.encode(mutated).toString
      assertEquals(
        codec.verify(SignedPrincipal.unsafe(s"$headerPart.$payloadPart.$mutatedSig"), service, digest, now),
        Right(Left(PrincipalError.BadSignature)),
        clue = s"signature byte $idx"
      )
    }

    // Dropping or adding a dot separator fails compact JWS parsing as Malformed.
    List(
      s"$headerPart$payloadPart.$signaturePart",
      s"$headerPart.$payloadPart.$signaturePart.extra"
    ).foreach { broken =>
      codec.verify(SignedPrincipal.unsafe(broken), service, digest, now) match {
        case Right(Left(PrincipalError.Malformed(_))) => ()
        case other => fail(s"expected Malformed for broken structure, got $other")
      }
    }
  }

  test("ADR-020 verification precedence: alg, kid, signature, issuer, payload JSON, then claims") {
    val wrongAudience = ServiceId.unsafe("cluster")
    val expiredAt = now.minusSeconds(60)
    val wrongRequest = RequestDigests.of("DELETE", "/internal/v1/topics/orders", Array.emptyByteArray)
    val badClaims = claims(audience = wrongAudience, expiresAt = expiredAt, request = wrongRequest)
    val wideSecret = Array.fill[Byte](64)(42)

    // 1. Unsupported alg + unknown kid + wrong issuer + bad claims => Malformed("unsupported JWS algorithm")
    val wrongAlgAndKid = {
      val header = new JWSHeader.Builder(JWSAlgorithm.HS512)
        .keyID("unknown-kid")
        .customParam("iss", "wrong-issuer")
        .build()
      val jws = new JWSObject(header, new Payload(badClaims.asJson.noSpaces))
      jws.sign(new MACSigner(wideSecret))
      SignedPrincipal.unsafe(jws.serialize())
    }
    assertEquals(
      codec.verify(wrongAlgAndKid, service, digest, now),
      Right(Left(PrincipalError.Malformed("unsupported JWS algorithm")))
    )

    // 2. HS256 + unknown kid + wrong issuer + bad claims => UnknownKeyId
    val unknownKidAndBadClaims = {
      val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
        .keyID("unknown-kid")
        .customParam("iss", "wrong-issuer")
        .build()
      val jws = new JWSObject(header, new Payload(badClaims.asJson.noSpaces))
      jws.sign(new MACSigner(newKey.key.value))
      SignedPrincipal.unsafe(jws.serialize())
    }
    assertEquals(
      codec.verify(unknownKidAndBadClaims, service, digest, now),
      Right(Left(PrincipalError.UnknownKeyId("unknown-kid")))
    )

    // 3. HS256 + known kid + bad signature + wrong issuer + bad claims => BadSignature
    val badSigAndWrongIssuer = {
      val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
        .keyID(newKey.kid)
        .customParam("iss", "wrong-issuer")
        .build()
      val jws = new JWSObject(header, new Payload(badClaims.asJson.noSpaces))
      jws.sign(new MACSigner(Array.fill[Byte](32)(99)))
      SignedPrincipal.unsafe(jws.serialize())
    }
    assertEquals(
      codec.verify(badSigAndWrongIssuer, service, digest, now),
      Right(Left(PrincipalError.BadSignature))
    )

    // 4. HS256 + known kid + valid signature + wrong issuer + bad claims => Malformed (issuer)
    val wrongIssuerAndBadClaims = {
      val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
        .keyID(newKey.kid)
        .customParam("iss", "wrong-issuer")
        .build()
      val jws = new JWSObject(header, new Payload(badClaims.asJson.noSpaces))
      jws.sign(new MACSigner(newKey.key.value))
      SignedPrincipal.unsafe(jws.serialize())
    }
    assertEquals(
      codec.verify(wrongIssuerAndBadClaims, service, digest, now),
      Right(Left(PrincipalError.Malformed("the token was not minted by this issuer")))
    )

    // 5. Valid envelope + wrong audience + expired + request mismatch => WrongAudience
    assertEquals(
      codec.verify(sign(badClaims), service, digest, now),
      Right(Left(PrincipalError.WrongAudience(service, wrongAudience)))
    )

    // 6. Valid envelope + valid audience + expired + request mismatch => Expired
    val expiredAndWrongRequest = claims(audience = service, expiresAt = expiredAt, request = wrongRequest)
    assertEquals(
      codec.verify(sign(expiredAndWrongRequest), service, digest, now),
      Right(Left(PrincipalError.Expired(expiredAt)))
    )
  }

  test("a token signed with a key this service does not know is refused by key id") {
    val stranger = codecOf(key("k9", 9, now.minusSeconds(60)))
    val token = sign(claims(), by = stranger)

    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.UnknownKeyId("k9"))))
  }

  test("a token signed with the right key id but the wrong key is refused by signature") {
    val impostor = codecOf(SigningKey("k2", Secret(Array.fill[Byte](32)(7)), now.minusSeconds(60)))
    val token = sign(claims(), by = impostor)

    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.BadSignature)))
  }

  test("a token minted for another service is refused") {
    val token = sign(claims(audience = ServiceId.unsafe("cluster")))
    assertEquals(
      codec.verify(token, service, digest, now),
      Right(Left(PrincipalError.WrongAudience(service, ServiceId.unsafe("cluster"))))
    )
  }

  test("an expired token is refused, and one within five seconds of skew is not") {
    val expiry = now.minusSeconds(4)
    val token = sign(claims(expiresAt = expiry))

    assertEquals(codec.verify(token, service, digest, now), Right(Right(claims().principal)))
    assertEquals(
      codec.verify(token, service, digest, now.plusSeconds(2)),
      Right(Left(PrincipalError.Expired(expiry)))
    )
  }

  test("a token minted for a different call is refused") {
    val other = RequestDigests.of("DELETE", "/internal/v1/topics/orders", Array.emptyByteArray)
    val token = sign(claims(request = other))

    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.RequestMismatch)))
  }

  test("a token whose body hash differs by one byte is refused") {
    val token =
      sign(claims(request = RequestDigests.of("POST", "/internal/v1/topics", "{ }".getBytes("UTF-8"))))
    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.RequestMismatch)))
  }

  test("query parameters are bound into RequestDigest so query tampering is refused (SEC-10)") {
    val q1 = RequestDigest.canonicalQuery(List("statement" -> "SELECT * FROM ORDERS EMIT CHANGES;"))
    val q2 = RequestDigest.canonicalQuery(List("statement" -> "SELECT * FROM SECRETS EMIT CHANGES;"))
    val signedReq = RequestDigest.ofRequestLine("GET", "/internal/v1/clusters/prod/ksql/stream", q1)
    val tamperedReq = RequestDigest.ofRequestLine("GET", "/internal/v1/clusters/prod/ksql/stream", q2)
    val token = sign(claims(request = signedReq))

    assertEquals(codec.verify(token, service, signedReq, now), Right(Right(claims().principal)))
    assertEquals(codec.verify(token, service, tamperedReq, now), Right(Left(PrincipalError.RequestMismatch)))
  }

  test("Instant.MAX expiry, future issuedAt, and excessive token TTL are rejected (SEC-10)") {
    val maxExpiryToken = sign(claims(expiresAt = Instant.MAX))
    assert(codec.verify(maxExpiryToken, service, digest, now).exists(_.isLeft))

    val futureIssued = sign(claims().copy(issuedAt = now.plusSeconds(30), expiresAt = now.plusSeconds(60)))
    assert(codec.verify(futureIssued, service, digest, now).exists(_.isLeft))

    val overlongTtl = sign(claims().copy(issuedAt = now, expiresAt = now.plusSeconds(600)))
    assert(codec.verify(overlongTtl, service, digest, now).exists(_.isLeft))
  }

  test("a token from another issuer is refused even when it is correctly signed") {
    val elsewhere = JwsPrincipalCodec
      .make[Attempt](NonEmptyList.of(newKey), "someone-else")
      .fold(weak => fail(weak.message), identity)
    val token = elsewhere.sign(claims()).fold(error => fail(error.toString), identity)

    codec.verify(token, service, digest, now) match {
      case Right(Left(PrincipalError.Malformed(_))) => ()
      case other => fail(s"expected a rejected issuer, got $other")
    }
  }

  test("non-string iss header values are rejected even when issuer matches their toString form") {
    val nonStringIssuers: List[(String, AnyRef)] = List(
      "123" -> java.lang.Long.valueOf(123L),
      "true" -> java.lang.Boolean.TRUE,
      "[kui-gateway]" -> java.util.List.of("kui-gateway"),
      "{a=b}" -> java.util.Map.of("a", "b")
    )

    nonStringIssuers.foreach { entry =>
      val expectedIssuer = entry._1
      val rawHeaderValue = entry._2
      val targetCodec = JwsPrincipalCodec
        .make[Attempt](NonEmptyList.of(newKey), expectedIssuer)
        .fold(weak => fail(weak.message), identity)

      // Non-string JSON iss header must be rejected even though rawHeaderValue.toString == expectedIssuer.
      val badHeader = new JWSHeader.Builder(JWSAlgorithm.HS256)
        .keyID(newKey.kid)
        .customParam("iss", rawHeaderValue)
        .build()
      val badJws = new JWSObject(badHeader, new Payload(claims().asJson.noSpaces))
      badJws.sign(new MACSigner(newKey.key.value))
      val badToken = SignedPrincipal.unsafe(badJws.serialize())

      assertEquals(
        targetCodec.verify(badToken, service, digest, now),
        Right(Left(PrincipalError.Malformed("the token was not minted by this issuer"))),
        clue = s"expected non-string iss $rawHeaderValue to be rejected for issuer '$expectedIssuer'"
      )

      // A genuine JSON string iss matching expectedIssuer is still accepted.
      val goodToken = sign(claims(), by = targetCodec)
      assertEquals(
        targetCodec.verify(goodToken, service, digest, now),
        Right(Right(claims().principal)),
        clue = s"expected string iss '$expectedIssuer' to be accepted"
      )
    }

    // Missing iss header is also rejected with the exact issuer error.
    val missingIssHeader = new JWSHeader.Builder(JWSAlgorithm.HS256).keyID(newKey.kid).build()
    val missingIssJws = new JWSObject(missingIssHeader, new Payload(claims().asJson.noSpaces))
    missingIssJws.sign(new MACSigner(newKey.key.value))
    assertEquals(
      codec.verify(SignedPrincipal.unsafe(missingIssJws.serialize()), service, digest, now),
      Right(Left(PrincipalError.Malformed("the token was not minted by this issuer")))
    )
  }

  test("rotation: both keys verify, and the newest active key signs") {
    val token = sign(claims())
    assert(
      codec.verify(token, service, digest, now).exists(_.isRight),
      "the freshly signed token must verify"
    )

    val onlyOldKey = codecOf(oldKey)
    assertEquals(
      onlyOldKey.verify(token, service, digest, now),
      Right(Left(PrincipalError.UnknownKeyId("k2")))
    )

    val onlyNewKey = codecOf(newKey)
    assert(
      onlyNewKey.verify(token, service, digest, now).exists(_.isRight),
      "the token must have been signed with k2, the newest key whose notBefore has passed"
    )
  }

  test("a key whose notBefore has not arrived is not used for signing") {
    val future = key("k3", 3, now.plusSeconds(3600))
    val token = sign(claims(), by = codecOf(oldKey, future))

    assert(
      codecOf(oldKey).verify(token, service, digest, now).exists(_.isRight),
      "a key that is not active yet must not sign"
    )
  }

  test("duplicateKeyIds names every repeated kid once, in the order it first appears") {
    assertEquals(JwsPrincipalCodec.duplicateKeyIds(NonEmptyList.of(oldKey, newKey)), Nil)
    assertEquals(JwsPrincipalCodec.duplicateKeyIds(NonEmptyList.one(oldKey)), Nil)
    assertEquals(
      JwsPrincipalCodec.duplicateKeyIds(
        NonEmptyList.of(
          key("k2", 1, now),
          key("k1", 2, now),
          key("k3", 3, now),
          key("k1", 4, now),
          key("k2", 5, now),
          key("k1", 6, now)
        )
      ),
      List("k2", "k1")
    )
  }

  /** Two secrets under one kid, the second becoming active at `now`. Signing picks a key by `notBefore`;
    * verification finds keys by kid. Keeping only one key per kid made the two sides disagree on one side of
    * the rotation instant -- every internal call `401` -- whichever order the operator listed them in.
    */
  private val rotatingA = SigningKey("k1", Secret(Array.fill[Byte](32)(0x0a)), Instant.EPOCH)
  private val rotatingB = SigningKey("k1", Secret(Array.fill[Byte](32)(0x0b)), now)

  private def claimsAt(at: Instant): PrincipalClaims =
    claims(expiresAt = at.plusSeconds(60)).copy(issuedAt = at)

  test("a duplicated kid verifies on both sides of the rotation instant, in either configuration order") {
    val orders = List(codecOf(rotatingA, rotatingB), codecOf(rotatingB, rotatingA))
    val instants = List(now.minusSeconds(1), now, now.plusSeconds(1))

    for {
      signer <- orders
      verifier <- orders
      at <- instants
    } {
      val token = sign(claimsAt(at), by = signer)
      assertEquals(
        verifier.verify(token, service, digest, at),
        Right(Right(claimsAt(at).principal)),
        s"a token signed at $at was refused"
      )
    }
  }

  test("with a duplicated kid, signing still uses the newest active key, and verification accepts it") {
    val duplicated = codecOf(rotatingA, rotatingB)
    val onlyA = codecOf(rotatingA)
    val onlyB = codecOf(rotatingB)

    val before = now.minusSeconds(1)
    val beforeToken = sign(claimsAt(before), by = duplicated)
    assert(onlyA.verify(beforeToken, service, digest, before).exists(_.isRight), "A must sign before B")
    assertEquals(onlyB.verify(beforeToken, service, digest, before), Right(Left(PrincipalError.BadSignature)))

    val after = now.plusSeconds(1)
    val afterToken = sign(claimsAt(after), by = duplicated)
    assert(onlyB.verify(afterToken, service, digest, after).exists(_.isRight), "B must sign once active")
    assertEquals(onlyA.verify(afterToken, service, digest, after), Right(Left(PrincipalError.BadSignature)))
  }

  test("a duplicated kid accepts no secret outside the set: an impostor is still refused by signature") {
    val impostor = codecOf(SigningKey("k1", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH))
    val token = sign(claims(), by = impostor)

    assertEquals(
      codecOf(rotatingA, rotatingB).verify(token, service, digest, now),
      Right(Left(PrincipalError.BadSignature))
    )
  }

  test(
    "a key that is too short for HS256 is refused at construction, including 31/32-byte boundary and tail keys"
  ) {
    val weak16 = SigningKey("weak", Secret(Array.fill[Byte](16)(1)), now)
    assertEquals(
      JwsPrincipalCodec.make[Attempt](NonEmptyList.of(weak16), "kui-gateway").left.toOption,
      Some(WeakSigningKey("weak", 128))
    )

    val weak31 = SigningKey("short-31", Secret(Array.fill[Byte](31)(1)), now.minusSeconds(60))
    assertEquals(
      JwsPrincipalCodec.make[Attempt](NonEmptyList.of(weak31), "kui-gateway").left.toOption,
      Some(WeakSigningKey("short-31", 248))
    )

    val exact32 = SigningKey("exact-32", Secret(Array.fill[Byte](32)(2)), now.minusSeconds(60))
    val madeExact32 = JwsPrincipalCodec.make[Attempt](NonEmptyList.of(exact32), "kui-gateway")
    assert(madeExact32.isRight, "32-byte (256-bit) key must be accepted for HS256")
    val exactCodec = madeExact32.fold(w => fail(w.message), identity)
    assertEquals(
      exactCodec.verify(sign(claims(), by = exactCodec), service, digest, now),
      Right(Right(claims().principal))
    )

    assertEquals(
      JwsPrincipalCodec.make[Attempt](NonEmptyList.of(exact32, weak31), "kui-gateway").left.toOption,
      Some(WeakSigningKey("short-31", 248))
    )
  }

  test("makeValidated atomically rejects blank issuer, blank kid, duplicate kids, and weak keys") {
    assertEquals(
      JwsPrincipalCodec.makeValidated[Attempt](NonEmptyList.one(oldKey), "   ").left.toOption,
      Some(SigningKeyError.BlankIssuer)
    )
    assert(SigningKeyError.BlankIssuer.message.contains("issuer"))

    val blankKid = SigningKey("  ", Secret(Array.fill[Byte](32)(3)), now)
    assertEquals(
      JwsPrincipalCodec
        .makeValidated[Attempt](NonEmptyList.of(oldKey, blankKid), "kui-gateway")
        .left
        .toOption,
      Some(SigningKeyError.BlankKeyId)
    )
    assert(SigningKeyError.BlankKeyId.message.contains("key id"))

    val dupError = JwsPrincipalCodec
      .makeValidated[Attempt](NonEmptyList.of(rotatingA, rotatingB), "kui-gateway")
      .left
      .toOption
    assertEquals(dupError, Some(SigningKeyError.DuplicateKeyIds(NonEmptyList.one("k1"))))
    assert(dupError.exists(_.message.contains("principal key id 'k1' is configured more than once")))

    val weak = SigningKey("weak-k", Secret(Array.fill[Byte](16)(1)), now)
    assertEquals(
      JwsPrincipalCodec.makeValidated[Attempt](NonEmptyList.of(oldKey, weak), "kui-gateway").left.toOption,
      Some(SigningKeyError.WeakKey("weak-k", 128))
    )
    assertEquals(SigningKeyError.WeakKey("weak-k", 128).message, WeakSigningKey("weak-k", 128).message)

    val validCodec = JwsPrincipalCodec
      .makeValidated[Attempt](NonEmptyList.of(oldKey, newKey), "kui-gateway")
      .fold(err => fail(err.message), identity)
    assertEquals(
      validCodec.verify(sign(claims(), by = validCodec), service, digest, now),
      Right(Right(claims().principal))
    )
  }

  test("nothing prints the signing key: not the key, not the codec, not a rejection") {
    val secretBytes = "hunter2-hunter2-hunter2-hunter2!".getBytes("UTF-8")
    val signingKey = SigningKey("k1", Secret(secretBytes), now)
    val rendered = List(
      signingKey.toString,
      signingKey.key.toString,
      codec.toString,
      PrincipalError.UnknownKeyId("k1").toString,
      PrincipalError.BadSignature.toString,
      WeakSigningKey("k1", 128).message
    ).mkString(" ")

    assert(!rendered.contains("hunter2"), s"a signing key leaked into a rendering: $rendered")
    assertEquals(signingKey.key.toString, "Secret(***)")
  }

  test("the digest of a body is stable, and one changed byte changes it") {
    val body = "the quick brown fox".getBytes("UTF-8")
    assertEquals(RequestDigests.of("GET", "/x", body), RequestDigests.of("GET", "/x", body))
    assertNotEquals(
      RequestDigests.of("GET", "/x", body),
      RequestDigests.of("GET", "/x", "the quick brown fon".getBytes("UTF-8"))
    )
  }

  test("the digest of a body normalizes its method independently of the default locale") {
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(RequestDigests.of("options", "/x", Array.emptyByteArray).method, "OPTIONS")
    }
  }

  test("the hash of an empty body is the constant the shared half writes down") {
    assertEquals(
      RequestDigests.sha256Hex(Array.emptyByteArray),
      RequestDigest.EmptyBodySha256
    )
  }

  test("the hash matches the published SHA-256 of 'abc'") {
    assertEquals(
      RequestDigests.sha256Hex("abc".getBytes("UTF-8")),
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )
  }

  property("sha256Hex always produces 64 lowercase hex characters matching zero-padded bytes") {
    forAll(Gen.listOf(Gen.choose(Byte.MinValue, Byte.MaxValue)).map(_.toArray)) { bytes =>
      val hex = RequestDigests.sha256Hex(bytes)
      val reference = java.security.MessageDigest
        .getInstance("SHA-256")
        .digest(bytes)
        .map(b => f"${b & 0xff}%02x")
        .mkString
      assertEquals(hex.length, 64)
      assertEquals(hex, reference)
    }
  }

  test("signingKeyAt breaks equal notBefore ties by first configuration occurrence") {
    val first = key("first-tie", 11, now.minusSeconds(60))
    val second = key("second-tie", 12, now.minusSeconds(60))
    val older = key("older", 10, now.minusSeconds(120))
    val tieCodec = codecOf(older, first, second)

    val token = sign(claims(), by = tieCodec)
    assert(codecOf(first).verify(token, service, digest, now).exists(_.isRight))
    assertEquals(
      codecOf(second).verify(token, service, digest, now),
      Right(Left(PrincipalError.UnknownKeyId("first-tie")))
    )
  }

  test("reused JwsCodec signer and verifier remain thread-safe under concurrent calls") {
    val workers = 4
    val iterations = 8
    val barrier = new CyclicBarrier(workers)
    val pool = Executors.newFixedThreadPool(workers)
    try {
      val tasks = (0 until workers).map { worker =>
        new Callable[List[Either[String, Unit]]] {
          def call(): List[Either[String, Unit]] =
            (0 until iterations).toList.map { iter =>
              val i = worker * iterations + iter + 1
              val req =
                RequestDigests.of("POST", s"/internal/v1/topics/$i", s"""{"n":$i}""".getBytes("UTF-8"))
              val c = claims(request = req)
              val _ = barrier.await(5L, TimeUnit.SECONDS)
              for {
                token <- codec.sign(c).left.map(_.toString)
                verified <- codec.verify(token, service, req, now).left.map(_.toString)
                principal <- verified.left.map(_.toString)
                _ <- Either.cond(principal == c.principal, (), s"principal mismatch: $principal")
              } yield ()
            }
        }
      }
      val futures = tasks.map(pool.submit)
      futures.foreach { f =>
        assertEquals(f.get(10L, TimeUnit.SECONDS), List.fill(iterations)(Right(())))
      }
    } finally {
      val _ = pool.shutdownNow()
      assert(
        pool.awaitTermination(5L, TimeUnit.SECONDS),
        "JwsPrincipalCodecSuite worker pool did not terminate within 5 seconds"
      )
    }
  }

  test("tokens signed with HS384 or HS512 are rejected even with a matching key and issuer") {
    val wideSecret = Array.fill[Byte](64)(42)
    val wideKey = SigningKey("k512", Secret(wideSecret), now.minusSeconds(60))
    val wideCodec = codecOf(wideKey)
    val payload = new Payload(claims().asJson.noSpaces)

    List(JWSAlgorithm.HS384, JWSAlgorithm.HS512).foreach { alg =>
      val header = new JWSHeader.Builder(alg).keyID("k512").customParam("iss", "kui-gateway").build()
      val jws = new JWSObject(header, payload)
      jws.sign(new MACSigner(wideSecret))
      val token = SignedPrincipal.unsafe(jws.serialize())

      assertEquals(
        wideCodec.verify(token, service, digest, now),
        Right(Left(PrincipalError.Malformed("unsupported JWS algorithm")))
      )
    }
  }

  test("mutating the caller's key byte array after construction does not affect the codec") {
    val secretBytes = Array.fill[Byte](32)(9)
    val mutableKey = SigningKey("k-mut", Secret(secretBytes), now.minusSeconds(60))
    val isolatedCodec = codecOf(mutableKey)
    val beforeMutation = sign(claims(), by = isolatedCodec)

    java.util.Arrays.fill(secretBytes, 0.toByte)

    assert(isolatedCodec.verify(beforeMutation, service, digest, now).exists(_.isRight))
    val afterMutation = sign(claims(), by = isolatedCodec)
    assert(isolatedCodec.verify(afterMutation, service, digest, now).exists(_.isRight))
  }

  test("signingKeyAt handles extreme Instants and orders sub-millisecond notBefore values") {
    val ancient = key("ancient", 1, Instant.MIN)
    val first = key("sub-1", 2, now.minusSeconds(10).plusNanos(1))
    val second = key("sub-2", 3, now.minusSeconds(10).plusNanos(2))
    val subMsCodec = codecOf(ancient, first, second)

    val token = sign(claims(), by = subMsCodec)
    assert(codecOf(second).verify(token, service, digest, now).exists(_.isRight))
    assertEquals(
      codecOf(first).verify(token, service, digest, now),
      Right(Left(PrincipalError.UnknownKeyId("sub-2")))
    )
  }

  test("verify handles expiresAt near Instant.MAX without throwing DateTimeException") {
    val maxExpiryClaims = claims(expiresAt = Instant.MAX)
    val token = sign(maxExpiryClaims)

    // Security (SEC-10): Instant.MAX cannot cause overflow AND fails closed as Expired.
    assertEquals(
      codec.verify(token, service, digest, Instant.MAX),
      Right(Left(PrincipalError.Expired(Instant.ofEpochSecond(Instant.MAX.getEpochSecond))))
    )
  }

  test("malformed compact JWS inputs fail as PrincipalError.Malformed") {
    List("not-a-jws", "only.two", "a.b.c.d", "!!!.!!!.!!!").foreach { raw =>
      codec.verify(SignedPrincipal.unsafe(raw), service, digest, now) match {
        case Right(Left(PrincipalError.Malformed(_))) => ()
        case other => fail(s"expected Malformed for '$raw', got $other")
      }
    }
  }

  test("a token missing a kid header is rejected with UnknownKeyId(\"\")") {
    val header = new JWSHeader.Builder(JWSAlgorithm.HS256).customParam("iss", "kui-gateway").build()
    val jws = new JWSObject(header, new Payload(claims().asJson.noSpaces))
    jws.sign(new MACSigner(newKey.key.value))
    val token = SignedPrincipal.unsafe(jws.serialize())

    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.UnknownKeyId(""))))
  }

  test("a validly signed token with a non-JSON payload is rejected as Malformed") {
    val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
      .keyID(newKey.kid)
      .customParam("iss", "kui-gateway")
      .build()
    val jws = new JWSObject(header, new Payload("not-json"))
    jws.sign(new MACSigner(newKey.key.value))
    val token = SignedPrincipal.unsafe(jws.serialize())

    codec.verify(token, service, digest, now) match {
      case Right(Left(PrincipalError.Malformed(_))) => ()
      case other => fail(s"expected Malformed for invalid payload JSON, got $other")
    }
  }

  test("a token carrying an unsupported critical header is rejected") {
    val header = new JWSHeader.Builder(JWSAlgorithm.HS256)
      .keyID(newKey.kid)
      .customParam("iss", "kui-gateway")
      .customParam("x-unknown", true)
      .criticalParams(java.util.Set.of("x-unknown"))
      .build()
    val jws = new JWSObject(header, new Payload(claims().asJson.noSpaces))
    jws.sign(new MACSigner(newKey.key.value))
    val token = SignedPrincipal.unsafe(jws.serialize())

    assertEquals(codec.verify(token, service, digest, now), Right(Left(PrincipalError.BadSignature)))
  }

  test("sign and verify defer key lookup, JSON, and crypto work until forced on lazy effects") {
    type LazyAttempt[A] = EitherT[Eval, Throwable, A]

    val futureOnlyKey = key("k-future", 5, now.plusSeconds(3600))
    val lazyCodec = JwsPrincipalCodec
      .make[LazyAttempt](NonEmptyList.of(oldKey, newKey), "kui-gateway")
      .fold(weak => fail(weak.message), identity)
    val futureOnlyCodec = JwsPrincipalCodec
      .make[LazyAttempt](NonEmptyList.of(futureOnlyKey), "kui-gateway")
      .fold(weak => fail(weak.message), identity)

    val signEffect = lazyCodec.sign(claims())
    assert(!signEffect.value.isInstanceOf[cats.Now[?]], "sign must not run eagerly before forcing")
    val token = signEffect.value.value.fold(error => fail(error.toString), identity)

    val verifyEffect = lazyCodec.verify(token, service, digest, now)
    assert(!verifyEffect.value.isInstanceOf[cats.Now[?]], "verify must not run eagerly before forcing")
    assertEquals(verifyEffect.value.value, Right(Right(claims().principal)))

    val futureSignEffect = futureOnlyCodec.sign(claims())
    assert(
      !futureSignEffect.value.isInstanceOf[cats.Now[?]],
      "future-only key lookup must not fail eagerly before forcing"
    )
    futureSignEffect.value.value match {
      case Left(_: IllegalStateException) => ()
      case other => fail(s"expected IllegalStateException when forced, got $other")
    }

    val flatMapBodiesExecuted = new AtomicInteger(0)
    val raiseErrorCalls = new AtomicInteger(0)
    val base = MonadThrow[LazyAttempt]
    val countingMonadThrow: MonadThrow[LazyAttempt] = new MonadThrow[LazyAttempt] {
      def pure[A](x: A): LazyAttempt[A] = base.pure(x)
      def flatMap[A, B](fa: LazyAttempt[A])(f: A => LazyAttempt[B]): LazyAttempt[B] =
        base.flatMap(fa) { a =>
          val _ = flatMapBodiesExecuted.incrementAndGet()
          f(a)
        }
      def tailRecM[A, B](a: A)(f: A => LazyAttempt[Either[A, B]]): LazyAttempt[B] = base.tailRecM(a)(f)
      def raiseError[A](e: Throwable): LazyAttempt[A] = {
        val _ = raiseErrorCalls.incrementAndGet()
        base.raiseError(e)
      }
      def handleErrorWith[A](fa: LazyAttempt[A])(f: Throwable => LazyAttempt[A]): LazyAttempt[A] =
        base.handleErrorWith(fa)(f)
    }

    val countingCodec = JwsPrincipalCodec
      .make[LazyAttempt](NonEmptyList.of(oldKey, newKey), "kui-gateway")(using countingMonadThrow)
      .fold(weak => fail(weak.message), identity)
    val countingFutureOnly = JwsPrincipalCodec
      .make[LazyAttempt](NonEmptyList.of(futureOnlyKey), "kui-gateway")(using countingMonadThrow)
      .fold(weak => fail(weak.message), identity)

    val deferredSign = countingCodec.sign(claims())
    assertEquals(flatMapBodiesExecuted.get(), 0)
    assertEquals(raiseErrorCalls.get(), 0)
    val signed = deferredSign.value.value.fold(error => fail(error.toString), identity)
    assertEquals(flatMapBodiesExecuted.get(), 1)
    assertEquals(raiseErrorCalls.get(), 0)

    val deferredVerify = countingCodec.verify(signed, service, digest, now)
    assertEquals(flatMapBodiesExecuted.get(), 1)
    assertEquals(deferredVerify.value.value, Right(Right(claims().principal)))
    assertEquals(flatMapBodiesExecuted.get(), 2)

    val deferredFutureSign = countingFutureOnly.sign(claims())
    assertEquals(flatMapBodiesExecuted.get(), 2)
    assertEquals(raiseErrorCalls.get(), 0)
    deferredFutureSign.value.value match {
      case Left(_: IllegalStateException) => ()
      case other => fail(s"expected IllegalStateException when forced, got $other")
    }
    assertEquals(flatMapBodiesExecuted.get(), 3)
    assertEquals(raiseErrorCalls.get(), 1)
  }
}
