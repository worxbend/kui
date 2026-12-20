package kui.observability.audit

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Property-based invariants for [[AuditLogSanitizer]] and [[LoggingAuditSink.sanitize]]. */
final class AuditLogSanitizerPropertySuite extends ScalaCheckSuite {

  private val TruncatedSuffix: String = "...(truncated)"

  private def isUnsafe(c: Char): Boolean =
    c < 0x20 || c == 0x7f || (c >= 0x80 && c <= 0x9f) || c == '\u2028' || c == '\u2029'

  private def hasUnpairedSurrogate(value: String): Boolean = {
    def loop(index: Int): Boolean =
      if index >= value.length then false
      else {
        val current = value.charAt(index)
        if Character.isHighSurrogate(current) then {
          if index + 1 < value.length && Character.isLowSurrogate(value.charAt(index + 1)) then
            loop(index + 2)
          else true
        } else if Character.isLowSurrogate(current) then true
        else loop(index + 1)
      }

    loop(0)
  }

  private val genUnsafeChar: Gen[String] =
    Gen.oneOf(
      Gen.choose(0x00, 0x1f).map(_.toChar.toString),
      Gen.const("\u007f"),
      Gen.choose(0x80, 0x9f).map(_.toChar.toString),
      Gen.const("\u2028"),
      Gen.const("\u2029")
    )

  private val genSafeToken: Gen[String] =
    Gen.oneOf(
      Gen.alphaNumChar.map(_.toString),
      Gen.oneOf(" ", ".", "-", "_", "/", ":", "[", "]", "\\", "é", "ü", "€", "日", "本"),
      Gen.oneOf("\uD83D\uDE00", "\uD83D\uDE80", "\uD83C\uDF89")
    )

  private val genValidUnicodeString: Gen[String] =
    Gen
      .chooseNum(0, 64)
      .flatMap(n => Gen.listOfN(n, Gen.frequency(3 -> genSafeToken, 2 -> genUnsafeChar)).map(_.mkString))

  private val genSafeOnlyUnicodeString: Gen[String] =
    Gen.chooseNum(0, 64).flatMap(n => Gen.listOfN(n, genSafeToken).map(_.mkString))

  private val genStraddlingCase: Gen[(String, Int)] =
    for {
      maxLength <- Gen.oneOf(Gen.chooseNum(0, 32), Gen.const(AuditLogSanitizer.MaxFieldLength))
      prefixLen <-
        if maxLength == 0 then Gen.const(0)
        else Gen.oneOf(maxLength - 1, math.max(0, maxLength - 2), maxLength)
      prefix <- Gen
        .listOfN(prefixLen, Gen.frequency(4 -> Gen.alphaNumChar.map(_.toString), 1 -> genUnsafeChar))
        .map(_.mkString.take(prefixLen))
      surrogate <- Gen.oneOf("\uD83D\uDE00", "\uD83D\uDE80", "\uD83C\uDF89")
      suffix <- Gen.chooseNum(0, 8).flatMap(n => Gen.listOfN(n, genSafeToken).map(_.mkString))
    } yield (prefix + surrogate + suffix, maxLength)

  property("sanitize eliminates all C0, DEL, C1, U+2028, and U+2029 characters across arbitrary inputs") {
    forAll(genValidUnicodeString, Gen.chooseNum(0, 128)) { (raw, maxLength) =>
      val sanitized = AuditLogSanitizer.sanitize(raw, maxLength)
      assert(
        !sanitized.exists(isUnsafe),
        s"unsafe character survived in sanitized output (maxLength=$maxLength): $sanitized"
      )
    }
  }

  property("LoggingAuditSink.sanitize agrees with AuditLogSanitizer.sanitize on all inputs") {
    forAll(genValidUnicodeString) { raw =>
      assertEquals(LoggingAuditSink.sanitize(raw), AuditLogSanitizer.sanitize(raw))
    }
  }

  property("sanitize never splits a UTF-16 surrogate pair at any truncation boundary") {
    forAll(genValidUnicodeString, Gen.chooseNum(0, 128)) { (raw, maxLength) =>
      val sanitized = AuditLogSanitizer.sanitize(raw, maxLength)
      assert(!hasUnpairedSurrogate(sanitized), s"unpaired surrogate survived (maxLength=$maxLength)")
    }
  }

  property("sanitize preserves surrogate integrity when a surrogate pair straddles maxLength") {
    forAll(genStraddlingCase) { (raw, maxLength) =>
      val sanitized = AuditLogSanitizer.sanitize(raw, maxLength)
      assert(!sanitized.exists(isUnsafe), s"unsafe character survived (maxLength=$maxLength)")
      assert(!hasUnpairedSurrogate(sanitized), s"surrogate split at maxLength=$maxLength")
      assertEquals(sanitized.endsWith(TruncatedSuffix), raw.length > maxLength)
    }
  }

  property("safe strings within maxLength pass through unchanged and oversized inputs are marked truncated") {
    forAll(genSafeOnlyUnicodeString, Gen.chooseNum(0, 128)) { (raw, maxLength) =>
      val sanitized = AuditLogSanitizer.sanitize(raw, maxLength)
      if raw.length <= maxLength then assertEquals(sanitized, raw)
      else assert(sanitized.endsWith(TruncatedSuffix), s"missing truncation marker: $sanitized")
    }
  }

  property("sanitizing already sanitized output with sufficient budget is a fixed point") {
    forAll(genValidUnicodeString, Gen.chooseNum(0, 128)) { (raw, maxLength) =>
      val once = AuditLogSanitizer.sanitize(raw, maxLength)
      val twice = AuditLogSanitizer.sanitize(once, once.length)
      assertEquals(twice, once)
    }
  }
}
