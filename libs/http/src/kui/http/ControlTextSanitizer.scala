package kui.http

/** Shared control-character sanitization and UTF-16 surrogate-safe truncation for log lines, reflected user
  * input, and upstream error messages.
  */
private[kui] object ControlTextSanitizer {

  /** True for all ISO control characters (C0 `0x00..0x1f`, DEL `0x7f`, C1 `0x80..0x9f`) plus Unicode line and
    * paragraph separators (`U+2028`, `U+2029`).
    */
  def isControlChar(c: Char): Boolean =
    Character.isISOControl(c) || c == '\u2028' || c == '\u2029'

  /** Replaces control characters with `replacement` and truncates to at most `maxLength` UTF-16 code units
    * without splitting a surrogate pair, appending `"..."` when `maxLength >= 4` and truncation occurred.
    */
  def sanitize(raw: String, maxLength: Int, replacement: Char = '?'): String =
    if maxLength <= 0 then ""
    else {
      val truncated = raw.length > maxLength
      if !truncated && !raw.exists(isControlChar) then raw
      else {
        val ellipsis = if maxLength >= 4 then "..." else ""
        val prefix = sanitizePrefix(raw, maxLength, truncated, ellipsis.length, replacement)
        if truncated && ellipsis.nonEmpty then prefix + ellipsis else prefix
      }
    }

  /** Trims `raw`, replaces control characters with `replacement`, truncates safely to `maxLength`, and
    * returns `None` if `maxLength <= 0` or nothing non-blank remains after sanitization.
    */
  def sanitizeNonBlank(raw: String, maxLength: Int, replacement: Char = ' '): Option[String] = {
    val trimmed = raw.trim
    if trimmed.isEmpty || maxLength <= 0 then None
    else {
      val truncated = trimmed.length > maxLength
      if !truncated && !trimmed.exists(isControlChar) then Some(trimmed)
      else {
        val ellipsis = if maxLength >= 4 then "..." else ""
        val cleaned = sanitizePrefix(trimmed, maxLength, truncated, ellipsis.length, replacement)
        if cleaned.trim.isEmpty then None
        else if truncated then Some(cleaned + ellipsis)
        else Some(cleaned.trim)
      }
    }
  }

  private def sanitizePrefix(
      text: String,
      maxLength: Int,
      truncated: Boolean,
      ellipsisLength: Int,
      replacement: Char
  ): String = {
    val rawLimit = if truncated then maxLength - ellipsisLength else text.length
    val limit =
      if truncated && rawLimit > 0 && Character.isHighSurrogate(text.charAt(rawLimit - 1)) then rawLimit - 1
      else rawLimit
    val sb = new java.lang.StringBuilder(limit)
    0.until(limit).foreach { i =>
      val c = text.charAt(i)
      val _ = sb.append(if isControlChar(c) then replacement else c)
    }
    sb.toString
  }
}
