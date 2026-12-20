package kui.kernel

import scala.annotation.tailrec

/** Shared control-character escaping and UTF-16 surrogate-safe truncation for untrusted strings written to
  * operational or audit logs and MDC fields.
  *
  * Escapes `\r`, `\n`, `\t`, all remaining ISO control characters (C0 `0x00..0x1f`, DEL `0x7f`, C1
  * `0x80..0x9f`), and Unicode line/paragraph separators (`U+2028`, `U+2029`) without splitting surrogate
  * pairs at the length boundary. Clean single-line strings within the bound pass through unchanged.
  */
private[kui] object LogTextSanitizer {

  val MaxFieldLength: Int = 512
  private[kui] val TruncatedSuffix: String = "...(truncated)"
  private val HexDigits: String = "0123456789abcdef"

  def sanitize(raw: String): String =
    sanitize(raw, MaxFieldLength)

  def sanitize(raw: String, maxLength: Int): String = {
    val limit = math.max(0, maxLength)
    val truncated = raw.length > limit
    val end =
      if !truncated then raw.length
      else if limit > 0 && Character.isHighSurrogate(raw.charAt(limit - 1)) then limit - 1
      else limit

    if !truncated && !hasUnsafe(raw, 0, end) then raw
    else {
      val extra = (if truncated then TruncatedSuffix.length else 0) + 16
      val builder = new java.lang.StringBuilder(end + extra)
      appendEscaped(builder, raw, 0, end)
      if truncated then {
        val _ = builder.append(TruncatedSuffix)
      }
      builder.toString
    }
  }

  private def isUnsafe(c: Char): Boolean =
    ValidationError.isControlOrLineSeparator(c)

  @tailrec
  private def hasUnsafe(value: String, index: Int, end: Int): Boolean =
    if index >= end then false
    else if isUnsafe(value.charAt(index)) then true
    else hasUnsafe(value, index + 1, end)

  @tailrec
  private def appendEscaped(builder: java.lang.StringBuilder, value: String, index: Int, end: Int): Unit =
    if index >= end then ()
    else {
      val ch = value.charAt(index)
      val _ = ch match {
        case '\r' => builder.append("\\r")
        case '\n' => builder.append("\\n")
        case '\t' => builder.append("\\t")
        case c if isUnsafe(c) =>
          val code = c.toInt
          builder
            .append("\\u")
            .append(HexDigits.charAt((code >>> 12) & 0xf))
            .append(HexDigits.charAt((code >>> 8) & 0xf))
            .append(HexDigits.charAt((code >>> 4) & 0xf))
            .append(HexDigits.charAt(code & 0xf))
        case c => builder.append(c)
      }
      appendEscaped(builder, value, index + 1, end)
    }
}
