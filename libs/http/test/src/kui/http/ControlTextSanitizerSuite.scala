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

  test("sanitizeNonBlank trims non-C0 control characters before measuring truncation bounds") {
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("\u2028\u2028hello", maxLength = 5), Some("hello"))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("\u2028hello", maxLength = 5), Some("hello"))
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("a\u2028\u2028\u2028\u2028\u2028", maxLength = 5),
      Some("a")
    )
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("\u007f\u0085hello\u009f\u2029", maxLength = 5),
      Some("hello")
    )
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("a\u2028\u2028\u2028bc", maxLength = 5), Some("a..."))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank("a   bc", maxLength = 5), Some("a..."))
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("\u2028hello\u2029", maxLength = 10, replacement = '?'),
      Some("?hello?")
    )
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("a\nbcdef", maxLength = 5, replacement = '?'),
      Some("a?...")
    )
    assertEquals(
      ControlTextSanitizer.sanitizeNonBlank("a \nbcdef", maxLength = 5, replacement = '?'),
      Some("a...")
    )
  }

  test("sanitizeNonBlank handles leading surrogate pairs across small maxLength boundaries") {
    val emoji = "\uD83D\uDE00"
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abc", maxLength = 4), Some("..."))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abc", maxLength = 5), Some(s"${emoji}abc"))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abcd", maxLength = 5), Some(s"$emoji..."))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abc", maxLength = 3), Some(s"${emoji}a"))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abc", maxLength = 2), Some(emoji))
    assertEquals(ControlTextSanitizer.sanitizeNonBlank(s"${emoji}abc", maxLength = 1), None)
  }

  test("sanitizeUpstreamDetail redacts standard and split-authority URL credentials while keeping benign @") {
    val standard = "upstream https://admin:super@secret@connect.internal:8083/connectors failed"
    assertEquals(
      ControlTextSanitizer.sanitizeUpstreamDetail(standard, maxLength = 512),
      Some("upstream https://***@connect.internal:8083/connectors failed")
    )

    val splitSlash = "failed calling https://ops:pa/ss?w#ord@connect.internal:8083/connectors"
    val sanitizedSplit = ControlTextSanitizer
      .sanitizeUpstreamDetail(splitSlash, maxLength = 512)
      .getOrElse(fail("expected Some"))
    assert(!sanitizedSplit.contains("pa/ss"), sanitizedSplit)
    assert(!sanitizedSplit.contains("w#ord"), sanitizedSplit)
    assertEquals(sanitizedSplit, "failed calling https://***@connect.internal:8083/connectors")

    val benignAt = "see https://example.com:8443/users/a@b?q=1"
    assertEquals(
      ControlTextSanitizer.sanitizeUpstreamDetail(benignAt, maxLength = 512),
      Some(benignAt)
    )
  }

  test("sanitizeUpstreamDetail collapses controls, drops blanks, and truncates surrogate-safely") {
    assertEquals(ControlTextSanitizer.sanitizeUpstreamDetail("\r\n\t\u0000\u0085\u2028\u2029  ", 64), None)
    assertEquals(
      ControlTextSanitizer.sanitizeUpstreamDetail("  hello\r\n\u001b\u0085\u2028  world  ", 64),
      Some("hello world")
    )
    assertEquals(ControlTextSanitizer.sanitizeUpstreamDetail("abcdef", maxLength = 2), Some("a..."))
    assertEquals(ControlTextSanitizer.sanitizeUpstreamDetail("abcdef", maxLength = 5), Some("ab..."))

    val emoji = "\uD83D\uDE00"
    assertEquals(
      ControlTextSanitizer.sanitizeUpstreamDetail(("a" * 6) + emoji + "tail", maxLength = 10),
      Some("aaaaaa...")
    )
    assertEquals(
      ControlTextSanitizer.sanitizeUpstreamDetail(("a" * 5) + emoji + "tail", maxLength = 10),
      Some(s"aaaaa$emoji...")
    )
  }
}
