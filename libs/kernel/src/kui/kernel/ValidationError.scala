package kui.kernel

import scala.annotation.tailrec

/** Why a value was refused by a smart constructor.
  *
  * Validation failures are values, never exceptions: a caller that builds a `TopicName` from something a user
  * typed gets an `Either` back and has to decide what to do about the bad half. The three cases exist because
  * they are the three shapes an operator-facing message needs — "that is not the right shape", "that number
  * is out of bounds", "those two fields disagree" — and because `libs/contracts-core` renders each of them
  * into the `details` array of the HTTP error envelope (ADR-034).
  */
enum ValidationError {

  /** The value has the wrong shape. `expected` describes the shape in words an operator can act on, not as a
    * bare regular expression.
    */
  case Format(field: String, expected: String, got: String)

  /** The value is a number outside the allowed interval. `min` and `max` are `None` when that end is
    * unbounded, and are strings so that the same case can describe an `Int`, a `Long` or a size.
    */
  case Range(field: String, min: Option[String], max: Option[String], got: String)

  /** Two or more values are individually fine but disagree with each other, such as an offset range whose
    * start is after its end.
    */
  case Invariant(field: String, rule: String)

  /** One sentence, safe to show a user. It never echoes anything but a bounded, single-line preview of the
    * value that was rejected, which the caller supplied in the first place.
    */
  def message: String = this match {
    case Format(field, expected, got) => s"$field must be $expected, got '${ValidationError.renderGot(got)}'"
    case Range(field, min, max, got) =>
      val bounds = (min, max) match {
        case (Some(low), Some(high)) => s"between $low and $high"
        case (Some(low), None) => s"at least $low"
        case (None, Some(high)) => s"at most $high"
        case (None, None) => "a valid number"
      }
      s"$field must be $bounds, got '${ValidationError.renderGot(got)}'"
    case Invariant(field, rule) => s"$field is invalid: $rule"
  }

  /** The field the failure is about, for the `details[].field` of the error envelope.
    *
    * It is not called `field`: all three cases already have a constructor parameter of that name, and a
    * method of the same name on the enum itself would clash with every one of them.
    */
  def fieldName: String = this match {
    case Format(field, _, _) => field
    case Range(field, _, _, _) => field
    case Invariant(field, _) => field
  }
}

object ValidationError {
  private val MaxRenderedGotLength: Int = 128
  private val HexDigits: String = "0123456789abcdef"

  /** A bounded, single-line preview of a rejected input value, safe to embed in validation or decoding
    * failure messages. Printable values up to 128 characters are returned verbatim; longer values are
    * truncated without splitting surrogate pairs, and ISO control characters and Unicode line separators are
    * escaped.
    */
  def preview(got: String): String = renderGot(got)

  private[kernel] def renderGot(got: String): String =
    if got.length <= MaxRenderedGotLength && !needsEscaping(got, 0) then got
    else {
      val truncated = got.length > MaxRenderedGotLength
      val previewEnd =
        if !truncated then got.length
        else if Character.isHighSurrogate(got.charAt(MaxRenderedGotLength - 1)) &&
          Character.isLowSurrogate(got.charAt(MaxRenderedGotLength))
        then MaxRenderedGotLength - 1
        else MaxRenderedGotLength

      val sb = new java.lang.StringBuilder(previewEnd + 24)
      appendEscaped(sb, got, 0, previewEnd)
      if truncated then {
        val _ = sb.append("... (").append(got.length).append(" chars)")
      }
      sb.toString
    }

  private[kernel] def isControlOrLineSeparator(ch: Char): Boolean =
    Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029'

  @tailrec
  private def needsEscaping(value: String, index: Int): Boolean =
    if index >= value.length then false
    else if isControlOrLineSeparator(value.charAt(index)) then true
    else needsEscaping(value, index + 1)

  @tailrec
  private def appendEscaped(sb: java.lang.StringBuilder, value: String, index: Int, end: Int): Unit =
    if index >= end then ()
    else {
      val ch = value.charAt(index)
      val _ = ch match {
        case '\r' => sb.append("\\r")
        case '\n' => sb.append("\\n")
        case '\t' => sb.append("\\t")
        case c if isControlOrLineSeparator(c) =>
          val code = c.toInt
          sb.append("\\u")
            .append(HexDigits.charAt((code >>> 12) & 0xf))
            .append(HexDigits.charAt((code >>> 8) & 0xf))
            .append(HexDigits.charAt((code >>> 4) & 0xf))
            .append(HexDigits.charAt(code & 0xf))
        case c => sb.append(c)
      }
      appendEscaped(sb, value, index + 1, end)
    }

  given CanEqual[ValidationError, ValidationError] = CanEqual.derived
}

/** The checks the smart constructors in this module share.
  *
  * They live in one place so that "non-empty and at most 255 characters" means exactly the same thing, and
  * produces exactly the same `ValidationError`, for every identifier that says it.
  */
private[kernel] object Checks {

  def isAsciiLetter(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')

  def isAsciiDigit(c: Char): Boolean =
    c >= '0' && c <= '9'

  def isLowerAsciiAlnum(c: Char): Boolean =
    (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')

  def isAsciiAlnum(c: Char): Boolean =
    isAsciiLetter(c) || isAsciiDigit(c)

  def isAsciiSlug(raw: String, maxLen: Int): Boolean = {
    val len = raw.length
    if len == 0 || len > maxLen then false
    else if !isLowerAsciiAlnum(raw.charAt(0)) || !isLowerAsciiAlnum(raw.charAt(len - 1)) then false
    else {
      @tailrec
      def loop(index: Int, end: Int): Boolean =
        if index >= end then true
        else {
          val c = raw.charAt(index)
          if isLowerAsciiAlnum(c) || c == '-' then loop(index + 1, end)
          else false
        }

      loop(1, len - 1)
    }
  }

  def asciiSlug(field: String, maxLen: Int, expected: String)(
      raw: String
  ): Either[ValidationError, String] =
    if isAsciiSlug(raw, maxLen) then Right(raw)
    else Left(ValidationError.Format(field, expected, raw))

  def allChars(raw: String, minLen: Int, maxLen: Int)(pred: Char => Boolean): Boolean = {
    val len = raw.length
    if len < minLen || len > maxLen then false
    else allCharsFrom(raw, 0, len)(pred)
  }

  @tailrec
  def allCharsFrom(raw: String, index: Int, end: Int)(pred: Char => Boolean): Boolean =
    if index >= end then true
    else if pred(raw.charAt(index)) then allCharsFrom(raw, index + 1, end)(pred)
    else false

  def matchingChars(field: String, minLen: Int, maxLen: Int, expected: String)(pred: Char => Boolean)(
      raw: String
  ): Either[ValidationError, String] =
    if allChars(raw, minLen, maxLen)(pred) then Right(raw)
    else Left(ValidationError.Format(field, expected, raw))

  /** Non-empty and no longer than `max` characters: the rule almost every free-form Kafka name follows, where
    * Kafka itself imposes no stricter shape.
    */
  def bounded(field: String, max: Int)(raw: String): Either[ValidationError, String] =
    if raw.nonEmpty && raw.length <= max then Right(raw)
    else Left(ValidationError.Format(field, s"1 to $max characters", raw))

  /** Non-empty, non-blank, no longer than `max` characters, and free of ISO control characters or Unicode
    * line separators. Runs [[bounded]] first so empty and over-long errors keep the exact `1 to max` message.
    */
  def boundedNonBlankSingleLine(field: String, max: Int)(raw: String): Either[ValidationError, String] =
    bounded(field, max)(raw).flatMap { value =>
      if value.trim.isEmpty || value.forall(Character.isWhitespace) then
        Left(ValidationError.Format(field, "a non-blank value", value))
      else if !allCharsFrom(value, 0, value.length)(c => !ValidationError.isControlOrLineSeparator(c)) then
        Left(ValidationError.Format(field, "free of control characters and line separators", value))
      else Right(value)
    }

  def nonNegative(field: String)(n: Int): Either[ValidationError, Int] =
    if n >= 0 then Right(n) else Left(ValidationError.Range(field, Some("0"), None, n.toString))

  def nonNegativeLong(field: String)(n: Long): Either[ValidationError, Long] =
    if n >= 0L then Right(n) else Left(ValidationError.Range(field, Some("0"), None, n.toString))

  def positive(field: String)(n: Int): Either[ValidationError, Int] =
    if n > 0 then Right(n) else Left(ValidationError.Range(field, Some("1"), None, n.toString))

  def within(field: String, min: Int, max: Int)(n: Int): Either[ValidationError, Int] =
    if n >= min && n <= max then Right(n)
    else Left(ValidationError.Range(field, Some(min.toString), Some(max.toString), n.toString))
}
