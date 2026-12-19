package kui.observability.audit

/** Sanitizes untrusted strings before writing them to audit log messages or MDC fields.
  *
  * In text log mode (`logback-text.xml` renders `%msg%n`), unescaped CR/LF or ANSI escape sequences inside an
  * unauthenticated login subject or a Kafka resource name can split lines and forge arbitrary audit log
  * entries. Normal single-line strings within the length bound pass through unchanged.
  */
private[audit] object AuditLogSanitizer {

  private[audit] val MaxFieldLength: Int = 512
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
