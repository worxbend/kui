package kui.message.application

import java.nio.charset.StandardCharsets

import munit.FunSuite

import kui.kernel.Secret

final class SignedEnvelopeSuite extends FunSuite {

  private val key = Secret("signed-envelope-test-key-32bytes".getBytes(StandardCharsets.UTF_8))
  private val otherKey = Secret("different-envelope-test-key-32by".getBytes(StandardCharsets.UTF_8))

  test("seal and verify round-trip UTF-8 text, empty bytes, and invalid UTF-8 raw bytes") {
    val envelope = SignedEnvelope.make(key)
    val rawInvalidUtf8 = Array[Byte](0x80.toByte, 0x81.toByte, 0xff.toByte)

    val utf8Token = envelope.sealUtf8("v1|cluster|topic|payload")
    val emptyToken = envelope.seal(Array.emptyByteArray)
    val rawToken = envelope.seal(rawInvalidUtf8)

    assertEquals(
      envelope.verify(utf8Token).map(new String(_, StandardCharsets.UTF_8)),
      Right("v1|cluster|topic|payload")
    )
    assertEquals(envelope.verify(emptyToken).map(_.toSeq), Right(Seq.empty[Byte]))
    assertEquals(envelope.verify(rawToken).map(_.toSeq), Right(rawInvalidUtf8.toSeq))
  }

  test("verify reports distinct typed failures for size, segment count, Base64, and MAC mismatch") {
    val envelope = SignedEnvelope.make(key, maxBytes = 128)
    val valid = envelope.sealUtf8("hello")
    val exactBound = SignedEnvelope.make(key, maxBytes = valid.length)
    val oneTooSmall = SignedEnvelope.make(key, maxBytes = valid.length - 1)
    val other = SignedEnvelope.make(otherKey)

    assertEquals(exactBound.verify(valid).map(new String(_, StandardCharsets.UTF_8)), Right("hello"))
    assertEquals(oneTooSmall.verify(valid), Left(SignedEnvelope.VerifyFailure.TooLarge(valid.length - 1)))

    List("", "nodot", s"$valid.", s".$valid", "a.b.c").foreach { malformed =>
      assertEquals(
        envelope.verify(malformed),
        Left(SignedEnvelope.VerifyFailure.MalformedSegments),
        malformed
      )
    }

    List("not!base64.AAAA", "AAAA.not!base64", "a.AAAA").foreach { badBase64 =>
      assertEquals(envelope.verify(badBase64), Left(SignedEnvelope.VerifyFailure.InvalidBase64), badBase64)
    }

    assertEquals(other.verify(valid), Left(SignedEnvelope.VerifyFailure.SignatureMismatch))
  }

  test("splitLiteral preserves empty leading, internal, and trailing segments") {
    assertEquals(SignedEnvelope.splitLiteral("", '|'), List(""))
    assertEquals(SignedEnvelope.splitLiteral("|", '|'), List("", ""))
    assertEquals(SignedEnvelope.splitLiteral("a|", '|'), List("a", ""))
    assertEquals(SignedEnvelope.splitLiteral("|a", '|'), List("", "a"))
    assertEquals(SignedEnvelope.splitLiteral("a||b|", '|'), List("a", "", "b", ""))
    assertEquals(SignedEnvelope.splitLiteral("plain", '|'), List("plain"))
  }

  test("make rejects an empty key with the supplied message and isolates post-construction mutation") {
    val error = intercept[IllegalArgumentException] {
      val _ = SignedEnvelope.make(Secret(Array.emptyByteArray), emptyKeyMessage = "custom empty key message")
    }
    assert(error.getMessage.contains("custom empty key message"), error.getMessage)

    val raw = "mutable-envelope-key-bytes-12345".getBytes(StandardCharsets.UTF_8)
    val first = SignedEnvelope.make(Secret(raw))
    val second = SignedEnvelope.make(Secret(raw.clone()))
    java.util.Arrays.fill(raw, 0.toByte)

    val token = first.sealUtf8("stable")
    assertEquals(second.verify(token).map(new String(_, StandardCharsets.UTF_8)), Right("stable"))
  }
}
