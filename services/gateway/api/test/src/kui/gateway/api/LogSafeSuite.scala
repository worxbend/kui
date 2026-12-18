package kui.gateway.api

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** That a value a caller chose cannot split, forge or flood a gateway log line. */
final class LogSafeSuite extends ScalaCheckSuite {

  private def isControl(c: Char): Boolean =
    c < 0x20 || c == 0x7f || (c >= 0x80 && c <= 0x9f) || c == '\u2028' || c == '\u2029'

  private val anyText: Gen[String] =
    Gen
      .listOf(
        Gen.oneOf(
          Gen.alphaNumChar,
          Gen.oneOf('\r', '\n', '\t', '\u0000', '\u001b', '\u0085', '\u2028', '.', '-')
        )
      )
      .map(_.mkString)

  property("no control character survives, so no value can start a second log line") {
    forAll(anyText) { raw =>
      val safe = LogSafe(raw)
      assert(!safe.exists(isControl), s"'$safe' still carries a control character")
    }
  }

  property("an ordinary value passes through unchanged") {
    forAll(Gen.listOf(Gen.oneOf(Gen.alphaNumChar, Gen.oneOf('.', '-', '_', '/'))).map(_.mkString)) { raw =>
      if raw.length <= LogSafe.DefaultMaxLength then assertEquals(LogSafe(raw), raw)
    }
  }

  property("the output is bounded whatever the caller sent") {
    forAll(Gen.choose(0, 4096), Gen.choose(1, 128)) { (length, limit) =>
      val raw = "a" * length
      val safe = LogSafe(raw, limit)
      assert(safe.length <= limit + "...(truncated)".length, s"${safe.length} > $limit")
      assertEquals(safe.startsWith("a" * math.min(length, limit)), true)
    }
  }

  test("CR, LF and TAB become their visible escapes, and other controls become \\u escapes") {
    assertEquals(LogSafe("orders\r\nWARN forged entry"), "orders\\r\\nWARN forged entry")
    assertEquals(LogSafe("a\tb"), "a\\tb")
    assertEquals(LogSafe("bell\u0007"), "bell\\u0007")
    assertEquals(LogSafe("line\u2028separator"), "line\\u2028separator")
  }

  test("a value cut at the bound never ends in half a surrogate pair") {
    val emoji = "\uD83D\uDE00"
    val safe = LogSafe("a" + emoji, 2)
    assertEquals(safe, "a...(truncated)")
  }
}
