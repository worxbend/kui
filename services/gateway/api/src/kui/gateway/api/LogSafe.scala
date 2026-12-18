package kui.gateway.api

/** A value a caller chose, made safe to put in a log line.
  *
  * The gateway logs a few things that come straight off a request: the path of a refused call, a
  * `Sec-Fetch-Site` header, a topic name inside an RBAC denial reason. Each of them is URL-decoded or raw
  * header text, so a caller can put a CR or an LF in it — and in text log mode (`%msg%n`) that splits one
  * entry into two and lets the second say whatever the caller wrote. A forged "permission granted" line under
  * a real refusal is the kind of evidence that ends up in an incident report.
  *
  * The rule matches `libs/observability`'s audit sanitiser and `libs/http`'s `RbacGuard`: the common
  * whitespace controls become their visible escapes, every other control character becomes `\uXXXX`, and the
  * value is bounded so that one request cannot write a megabyte into the log. Ordinary values — every topic
  * name and path a real browser sends — pass through unchanged and unallocated.
  */
private[api] object LogSafe {

  /** Long enough for any path or name a person would read, short enough that a log line stays a line. */
  val DefaultMaxLength: Int = 512

  private val TruncatedSuffix: String = "...(truncated)"

  def apply(raw: String): String = apply(raw, DefaultMaxLength)

  def apply(raw: String, maxLength: Int): String = {
    val limit = math.max(0, maxLength)
    val bounded = if raw.length <= limit then raw else boundedPrefix(raw, limit)
    val escaped = if bounded.exists(isUnsafe) then bounded.flatMap(escape) else bounded
    if raw.length > limit then s"$escaped$TruncatedSuffix" else escaped
  }

  /** The first `limit` characters, without splitting a surrogate pair in half. */
  private def boundedPrefix(raw: String, limit: Int): String =
    if limit > 0 && Character.isHighSurrogate(raw.charAt(limit - 1)) then raw.take(limit - 1)
    else raw.take(limit)

  private def isUnsafe(c: Char): Boolean =
    c < 0x20 || c == 0x7f || (c >= 0x80 && c <= 0x9f) || c == '\u2028' || c == '\u2029'

  private def escape(c: Char): String =
    c match {
      case '\r' => "\\r"
      case '\n' => "\\n"
      case '\t' => "\\t"
      case unsafe if isUnsafe(unsafe) => f"\\u${unsafe.toInt}%04x"
      case safe => safe.toString
    }
}
