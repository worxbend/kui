package kui.security

import scala.annotation.tailrec

/** The account key used by credential lookup, stored overrides and edge throttling.
  *
  * Lowercases ASCII and non-ASCII letters independently of the host locale without ever folding a non-ASCII
  * character into ASCII (blocking cross-script collisions such as `U+212A` Kelvin sign -> `'k'`).
  */
object AccountName {

  def canonical(raw: String): String = {
    val trimmed = raw.trim
    val len = trimmed.length

    @tailrec
    def firstChanged(index: Int): Int =
      if index >= len then -1
      else {
        val ch = trimmed.charAt(index)
        if canonicalChar(ch) != ch then index
        else firstChanged(index + 1)
      }

    val changeAt = firstChanged(0)
    if changeAt < 0 then trimmed
    else {
      val sb = new java.lang.StringBuilder(len)
      val _ = sb.append(trimmed, 0, changeAt)

      @tailrec
      def appendRest(index: Int): String =
        if index >= len then sb.toString
        else {
          val _ = sb.append(canonicalChar(trimmed.charAt(index)))
          appendRest(index + 1)
        }

      appendRest(changeAt)
    }
  }

  private def canonicalChar(ch: Char): Char =
    if ch >= 'A' && ch <= 'Z' then (ch + 32).toChar
    else if ch <= 0x7f then ch
    else {
      val lower = Character.toLowerCase(ch)
      if lower <= 0x7f then ch else lower
    }
}
