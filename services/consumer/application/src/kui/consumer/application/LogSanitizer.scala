package kui.consumer.application

/** Sanitizes untrusted strings (such as Kafka `GroupId` values up to 32 KiB) before writing them to
  * operational log messages or MDC context fields.
  *
  * Mirrors `AuditLogSanitizer` without introducing a cross-layer dependency on `libs/observability`: escapes
  * C0/C1 control characters, DEL, and Unicode line/paragraph separators (U+2028, U+2029), and bounds length
  * without splitting a UTF-16 surrogate pair. Normal single-line strings within the bound pass through
  * unchanged.
  */
private[application] object LogSanitizer {

  private[application] val MaxFieldLength: Int = 512
  private val TruncatedSuffix: String = "...(truncated)"

  def sanitize(raw: String): String =
    sanitize(raw, MaxFieldLength)

  def sanitize(raw: String, maxLength: Int): String = {
    val truncated = raw.length > maxLength
    val bounded =
      if !truncated then raw
      else {
        val limit =
          if maxLength > 0 && Character.isHighSurrogate(raw.charAt(maxLength - 1)) then maxLength - 1
          else maxLength
        raw.take(limit)
      }
    val escaped = if bounded.exists(isUnsafe) then escape(bounded) else bounded
    if truncated then s"$escaped$TruncatedSuffix" else escaped
  }

  private def isUnsafe(c: Char): Boolean =
    c < 0x20 || c == 0x7f || (c >= 0x80 && c <= 0x9f) || c == '\u2028' || c == '\u2029'

  private def escape(value: String): String = {
    val builder = new java.lang.StringBuilder(value.length + 16)
    value.foreach {
      case '\r' => val _ = builder.append("\\r")
      case '\n' => val _ = builder.append("\\n")
      case '\t' => val _ = builder.append("\\t")
      case c if isUnsafe(c) => val _ = builder.append(f"\\u${c.toInt}%04x")
      case c => val _ = builder.append(c)
    }
    builder.toString
  }
}
