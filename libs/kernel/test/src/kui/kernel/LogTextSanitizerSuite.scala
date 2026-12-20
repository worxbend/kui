package kui.kernel

import munit.FunSuite

final class LogTextSanitizerSuite extends FunSuite {

  test("sanitize returns clean strings within MaxFieldLength unchanged without allocating") {
    val clean = "orders-consumer-group.v1/prod:9092"
    val result = LogTextSanitizer.sanitize(clean)
    assert(result eq clean)

    val exactBound = "a" * LogTextSanitizer.MaxFieldLength
    assert(LogTextSanitizer.sanitize(exactBound) eq exactBound)
  }

  test("sanitize escapes CR, LF, TAB, remaining C0, DEL, C1, and Unicode line/paragraph separators") {
    val raw = "a\rb\nc\td\u0000e\u001bf\u007fg\u0080h\u0085i\u009fj\u2028k\u2029l"
    assertEquals(
      LogTextSanitizer.sanitize(raw),
      "a\\rb\\nc\\td\\u0000e\\u001bf\\u007fg\\u0080h\\u0085i\\u009fj\\u2028k\\u2029l"
    )
  }

  test("sanitize truncates oversized strings without splitting UTF-16 surrogate pairs") {
    val emoji = "\uD83D\uDE00"
    val straddling = ("a" * (LogTextSanitizer.MaxFieldLength - 1)) + emoji + "tail"
    assertEquals(
      LogTextSanitizer.sanitize(straddling),
      s"${"a" * (LogTextSanitizer.MaxFieldLength - 1)}...(truncated)"
    )

    val fitting = ("a" * (LogTextSanitizer.MaxFieldLength - 2)) + emoji + "z"
    assertEquals(
      LogTextSanitizer.sanitize(fitting),
      s"${"a" * (LogTextSanitizer.MaxFieldLength - 2)}$emoji...(truncated)"
    )

    assertEquals(LogTextSanitizer.sanitize(emoji, maxLength = 1), "...(truncated)")
    assertEquals(LogTextSanitizer.sanitize("abc", maxLength = 0), "...(truncated)")
    assertEquals(LogTextSanitizer.sanitize("", maxLength = 0), "")
    assertEquals(LogTextSanitizer.sanitize("abc", maxLength = -5), "...(truncated)")
    assertEquals(LogTextSanitizer.sanitize("", maxLength = -5), "")
  }

  test("sanitizing already sanitized text with sufficient budget is idempotent") {
    val dirty = "line1\r\nline2\u001b[31m\u0085\u2028\u2029" + ("x" * 600)
    val once = LogTextSanitizer.sanitize(dirty)
    val twice = LogTextSanitizer.sanitize(once, once.length)
    assertEquals(twice, once)
  }
}
