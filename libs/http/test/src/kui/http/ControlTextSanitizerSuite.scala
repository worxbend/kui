package kui.http

import munit.FunSuite

final class ControlTextSanitizerSuite extends FunSuite {

  test("isControlChar matches C0, DEL, C1, U+2028, and U+2029 without flagging ordinary characters") {
    val forbidden =
      List('\u0000', '\t', '\n', '\r', '\u001b', '\u007f', '\u0080', '\u0085', '\u009f', '\u2028', '\u2029')
    forbidden.foreach(c => assert(ControlTextSanitizer.isControlChar(c), f"0x${c.toInt}%04x"))

    val allowed = List(' ', 'A', 'z', '0', '/', '-', 'é', '日')
    allowed.foreach(c => assert(!ControlTextSanitizer.isControlChar(c), f"0x${c.toInt}%04x"))
  }

  test(
    "sanitize preserves clean short strings unchanged, replaces controls, and truncates surrogate-safely"
  ) {
    val clean = "clean-value"
    assert(ControlTextSanitizer.sanitize(clean, maxLength = 64) eq clean)

    assertEquals(
      ControlTextSanitizer.sanitize("bad\r\n\t\u001b\u2028\u2029end", maxLength = 64, replacement = '?'),
      "bad??????end"
    )
    assertEquals(ControlTextSanitizer.sanitize("abcdef", maxLength = 0), "")
    assertEquals(ControlTextSanitizer.sanitize("abcdef", maxLength = 3), "abc")
    assertEquals(ControlTextSanitizer.sanitize("abcdef", maxLength = 5), "ab...")

    val emoji = "\uD83D\uDE00"
    val withSurrogateAtCut = ("a" * 6) + emoji + "tail"
    assertEquals(ControlTextSanitizer.sanitize(withSurrogateAtCut, maxLength = 10), "aaaaaa...")
  }

  test("sanitizeNonBlank trims, drops blank-only results, and keeps surrogate-safe ellipsis truncation") {
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("  \r\n\t  ", maxLength = 64), None)
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("\u0000\u001b\u2028\u2029", maxLength = 64), None)
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("abc", maxLength = 0), None)
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("  ok  ", maxLength = 64), Some("ok"))
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("\u0000hello\r\nworld\u0000", maxLength = 64),
      Some("hello  world")
    )
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("abcdef", maxLength = 3), Some("abc"))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("abcdef", maxLength = 5), Some("ab..."))
  }
}
