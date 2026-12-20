package kui.http

import scala.annotation.tailrec

import kui.config.SafeUrl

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
      if !truncated && !hasControlChar(raw, 0, raw.length) then raw
      else {
        val ellipsis = if maxLength >= 4 then "..." else ""
        val rawLimit = if truncated then maxLength - ellipsis.length else raw.length
        val limit =
          if truncated && rawLimit > 0 && Character.isHighSurrogate(raw.charAt(rawLimit - 1)) then
            rawLimit - 1
          else rawLimit
        val prefix = sanitizeRange(raw, 0, limit, replacement)
        if truncated && ellipsis.nonEmpty then prefix + ellipsis else prefix
      }
    }

  /** Trims `raw`, replaces control characters with `replacement`, truncates safely to `maxLength`, and
    * returns `None` if `maxLength <= 0` or nothing non-blank remains after sanitization.
    */
  def sanitizeNonBlank(raw: String, maxLength: Int, replacement: Char = ' '): Option[String] =
    if maxLength <= 0 then None
    else {
      val start = findStart(raw, 0, replacement)
      if start >= raw.length then None
      else {
        val end = findEnd(raw, start, raw.length, replacement)
        val contentLen = end - start
        if contentLen <= maxLength then {
          if !hasControlChar(raw, start, end) then
            Some(if start == 0 && end == raw.length then raw else raw.substring(start, end))
          else Some(sanitizeRange(raw, start, end, replacement))
        } else {
          val ellipsis = if maxLength >= 4 then "..." else ""
          val rawLimit = maxLength - ellipsis.length
          val limit =
            if rawLimit > 0 && Character.isHighSurrogate(raw.charAt(start + rawLimit - 1)) then rawLimit - 1
            else rawLimit
          val prefixEnd = findTrimmedPrefixEnd(raw, start, start + limit, replacement)
          if prefixEnd == start && ellipsis.isEmpty then None
          else {
            val cleaned = sanitizeRange(raw, start, prefixEnd, replacement)
            Some(if ellipsis.nonEmpty then cleaned + ellipsis else cleaned)
          }
        }
      }
    }

  /** Sanitizes an upstream error detail or capability degradation reason:
    *   1. redacts URL authority userinfo (including split-authority credentials) via
    *      [[SafeUrl.redactUserInfo]] before truncation so secrets straddling the length boundary are never
    *      partially exposed;
    *   2. collapses ISO control characters (`0x00..0x1f`, `0x7f..0x9f`), Unicode line/paragraph separators
    *      (`\u2028`, `\u2029`), and runs of ASCII spaces into single spaces, trimming outer spaces;
    *   3. bounds the result to `math.max(4, maxLength)` UTF-16 code units with `"..."` truncation without
    *      splitting surrogate pairs, returning `None` if nothing non-blank remains.
    */
  def sanitizeUpstreamDetail(raw: String, maxLength: Int): Option[String] = {
    val redacted = SafeUrl.redactUserInfo(raw)
    val targetLen = math.max(4, maxLength)
    val maxBeforeEllipsis = targetLen - 3
    val sb = new java.lang.StringBuilder(math.min(redacted.length, targetLen + 16))

    @tailrec
    def loop(index: Int, prevSpace: Boolean): Boolean =
      if index >= redacted.length then false
      else {
        val ch = redacted.charAt(index)
        if isControlChar(ch) || ch == ' ' then {
          if !prevSpace && sb.length < targetLen then {
            val _ = sb.append(' ')
          }
          loop(index + 1, prevSpace = true)
        } else if sb.length < targetLen then {
          val _ = sb.append(ch)
          loop(index + 1, prevSpace = false)
        } else true
      }

    @tailrec
    def trimTrailingSpaces(): Unit =
      if sb.length > 0 && sb.charAt(sb.length - 1) == ' ' then {
        sb.setLength(sb.length - 1)
        trimTrailingSpaces()
      }

    val truncated = loop(0, prevSpace = true)
    trimTrailingSpaces()

    if sb.length == 0 then None
    else if !truncated then Some(sb.toString)
    else {
      val cut =
        if maxBeforeEllipsis > 0 && maxBeforeEllipsis < sb.length &&
          Character.isHighSurrogate(sb.charAt(maxBeforeEllipsis - 1))
        then maxBeforeEllipsis - 1
        else maxBeforeEllipsis
      sb.setLength(math.min(cut, sb.length))
      trimTrailingSpaces()
      val _ = sb.append("...")
      Some(sb.toString)
    }
  }

  private def isBoundaryBlank(c: Char, replacement: Char): Boolean =
    c <= ' ' || (replacement <= ' ' && isControlChar(c))

  private def isSanitizedBlank(c: Char, replacement: Char): Boolean =
    (if isControlChar(c) then replacement else c) <= ' '

  @tailrec
  private def findStart(raw: String, index: Int, replacement: Char): Int =
    if index >= raw.length || !isBoundaryBlank(raw.charAt(index), replacement) then index
    else findStart(raw, index + 1, replacement)

  @tailrec
  private def findEnd(raw: String, start: Int, endExclusive: Int, replacement: Char): Int =
    if endExclusive <= start || !isBoundaryBlank(raw.charAt(endExclusive - 1), replacement) then endExclusive
    else findEnd(raw, start, endExclusive - 1, replacement)

  @tailrec
  private def findTrimmedPrefixEnd(raw: String, start: Int, endExclusive: Int, replacement: Char): Int =
    if endExclusive <= start || !isSanitizedBlank(raw.charAt(endExclusive - 1), replacement) then endExclusive
    else findTrimmedPrefixEnd(raw, start, endExclusive - 1, replacement)

  @tailrec
  private def hasControlChar(text: String, index: Int, endExclusive: Int): Boolean =
    if index >= endExclusive then false
    else if isControlChar(text.charAt(index)) then true
    else hasControlChar(text, index + 1, endExclusive)

  private def sanitizeRange(
      text: String,
      start: Int,
      endExclusive: Int,
      replacement: Char
  ): String = {
    val len = endExclusive - start
    if len <= 0 then ""
    else {
      val sb = new java.lang.StringBuilder(len)
      start.until(endExclusive).foreach { i =>
        val c = text.charAt(i)
        val _ = sb.append(if isControlChar(c) then replacement else c)
      }
      sb.toString
    }
  }
}
