package kui.filter

import java.util.Locale

import scala.annotation.tailrec

import cats.Applicative

/** MS-006: does this record contain this text anywhere?
  *
  * "Anywhere" is the key as text, the value as text, and every header *value*. Header names are excluded on
  * purpose: a search for `trace` should not match every record in a topic whose producer sets a `trace-id`
  * header, which is what searching names would do and what makes such a search useless.
  *
  * Case-insensitive, because a user typing a search box is not choosing a case, and matching case would make
  * `FAILED` and `failed` two different searches over the same data.
  *
  * The empty filter matches everything, and it matches everything **through this code path** rather than by
  * being special-cased away by the caller — the same reason [[MessagePredicate.always]] exists.
  */
object StringContainsFilter {

  def apply[F[_]: Applicative](needle: String): MessagePredicate[F] = {
    // Lower-cased once, at construction, not once per record. On a page of twenty thousand records the
    // difference is twenty thousand string allocations that do nothing.
    val lowered = needle.toLowerCase(Locale.ROOT)
    val asciiNeedle = isAscii(lowered)
    val matched: F[Either[FilterError, Boolean]] = Applicative[F].pure(Right(true))
    val unmatched: F[Either[FilterError, Boolean]] = Applicative[F].pure(Right(false))

    new MessagePredicate[F] {
      def test(record: FilterableRecord): F[Either[FilterError, Boolean]] =
        if matchesPrepared(record, lowered, asciiNeedle) then matched else unmatched
    }
  }

  /** The match itself, as a pure function, so it is a table test rather than an effect. */
  def matches(record: FilterableRecord, loweredNeedle: String): Boolean =
    matchesPrepared(record, loweredNeedle, isAscii(loweredNeedle))

  private def matchesPrepared(
      record: FilterableRecord,
      loweredNeedle: String,
      asciiNeedle: Boolean
  ): Boolean =
    if loweredNeedle.isEmpty then true
    else
      contains(record.keyAsText, loweredNeedle, asciiNeedle) ||
      contains(record.valueAsText, loweredNeedle, asciiNeedle) ||
      (record.headers.nonEmpty && record.headers.valuesIterator.exists(
        contains(_, loweredNeedle, asciiNeedle)
      ))

  private def contains(haystack: String, loweredNeedle: String, asciiNeedle: Boolean): Boolean =
    if asciiNeedle then containsAsciiIgnoreCase(haystack, loweredNeedle)
    else haystack.toLowerCase(Locale.ROOT).contains(loweredNeedle)

  private def isAscii(value: String): Boolean = {
    @tailrec
    def loop(index: Int): Boolean =
      if index >= value.length then true
      else if value.charAt(index) >= 128 then false
      else loop(index + 1)

    loop(0)
  }

  private def asciiLower(c: Char): Char =
    if c >= 'A' && c <= 'Z' then (c + 32).toChar else c

  private def containsAsciiIgnoreCase(haystack: String, lowerNeedle: String): Boolean = {
    val needleLength = lowerNeedle.length
    if needleLength == 0 then true
    else {
      val haystackLength = haystack.length
      val first = lowerNeedle.charAt(0)

      @tailrec
      def matchAt(start: Int, offset: Int): Int =
        if offset == needleLength then 1
        else {
          val c = haystack.charAt(start + offset)
          if c >= 128 then -1
          else if asciiLower(c) == lowerNeedle.charAt(offset) then matchAt(start, offset + 1)
          else 0
        }

      @tailrec
      def scan(index: Int): Boolean =
        if index >= haystackLength then false
        else {
          val c = haystack.charAt(index)
          if c >= 128 then haystack.toLowerCase(Locale.ROOT).contains(lowerNeedle)
          else if index <= haystackLength - needleLength && asciiLower(c) == first then
            matchAt(index, 1) match {
              case 1 => true
              case -1 => haystack.toLowerCase(Locale.ROOT).contains(lowerNeedle)
              case _ => scan(index + 1)
            }
          else scan(index + 1)
        }

      scan(0)
    }
  }
}
