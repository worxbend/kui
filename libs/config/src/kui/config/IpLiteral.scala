package kui.config

import java.net.InetAddress

import scala.annotation.tailrec
import scala.util.Try

/** Literal addresses only: never perform DNS on untrusted forwarding headers or proxy configuration. */
object IpLiteral {

  /** Canonical string representation of a strict decimal IPv4 literal or an RFC 4291 IPv6 literal, computed
    * solely from parsed address bytes via `InetAddress.getByAddress` so DNS is never invoked.
    *
    * IPv4-mapped IPv6 literals (`::ffff:a.b.c.d`) unwrap to their canonical dotted-quad IPv4 form via
    * `InetAddress.getByAddress`. Ambiguous IPv4 spellings such as leading-zero octets (`010.0.0.1`) or
    * shorthand forms (`127.1`) are rejected.
    */
  def canonical(raw: String): Option[String] =
    parseAddress(raw).map(_.getHostAddress)

  private[config] def parseAddress(raw: String): Option[InetAddress] =
    parseIpv4Bytes(raw)
      .orElse(parseIpv6Bytes(raw))
      .flatMap(bytes => Try(InetAddress.getByAddress(bytes)).toOption)

  private[config] def parseIpv6Address(raw: String): Option[InetAddress] =
    parseIpv6Bytes(raw).flatMap(bytes => Try(InetAddress.getByAddress(bytes)).toOption)

  /** Strict canonical dotted-quad IPv4: four decimal octets `0` or `[1-9][0-9]{0,2}` in `0..255` with no
    * leading zeros.
    */
  private[config] def parseIpv4Bytes(raw: String): Option[Array[Byte]] = {
    val len = raw.length
    if len < 7 || len > 15 then None
    else {
      @tailrec
      def loop(pos: Int, octetIndex: Int, packed: Int): Option[Array[Byte]] =
        if octetIndex == 4 then
          if pos == len then
            Some(
              Array(
                ((packed >>> 24) & 0xff).toByte,
                ((packed >>> 16) & 0xff).toByte,
                ((packed >>> 8) & 0xff).toByte,
                (packed & 0xff).toByte
              )
            )
          else None
        else if pos >= len then None
        else {
          val dotAt = raw.indexOf('.', pos)
          val end =
            if octetIndex < 3 then if dotAt < 0 then -1 else dotAt
            else if dotAt >= 0 then -1
            else len
          if end < 0 then None
          else {
            val octet = parseDecimalOctet(raw, pos, end)
            if octet < 0 then None
            else {
              val nextPos = if octetIndex < 3 then end + 1 else end
              loop(nextPos, octetIndex + 1, (packed << 8) | octet)
            }
          }
        }

      loop(0, 0, 0)
    }
  }

  /** Pure RFC 4291 IPv6 literal parser returning the 16 raw address bytes: 1..4 ASCII hex digits per group,
    * at most one `::` zero-compression covering at least one 16-bit group, and an optional strict dotted-quad
    * IPv4 tail occupying the final 32 bits.
    */
  private[config] def parseIpv6Bytes(raw: String): Option[Array[Byte]] = {
    val len = raw.length
    if len < 2 || len > 45 || !raw.contains(':') then None
    else {
      val doubleColon = raw.indexOf("::")
      if doubleColon >= 0 then
        if raw.indexOf("::", doubleColon + 1) >= 0 then None
        else {
          val leftRaw = raw.substring(0, doubleColon)
          val rightRaw = raw.substring(doubleColon + 2)
          for {
            leftParsed <- parseGroups(leftRaw, allowIpv4Tail = false)
            rightParsed <- parseGroups(rightRaw, allowIpv4Tail = true)
            totalGroups =
              leftParsed._1.size + rightParsed._1.size + (if rightParsed._2.isDefined then 2 else 0)
            if totalGroups < 8
          } yield assembleIpv6Bytes(leftParsed._1, 8 - totalGroups, rightParsed._1, rightParsed._2)
        }
      else
        for {
          parsed <- parseGroups(raw, allowIpv4Tail = true)
          totalGroups = parsed._1.size + (if parsed._2.isDefined then 2 else 0)
          if totalGroups == 8
        } yield assembleIpv6Bytes(parsed._1, 0, Nil, parsed._2)
    }
  }

  private def parseDecimalOctet(s: String, start: Int, end: Int): Int = {
    val width = end - start
    if width < 1 || width > 3 || (width > 1 && s.charAt(start) == '0') then -1
    else {
      @tailrec
      def loop(i: Int, value: Int): Int =
        if i == end then if value <= 255 then value else -1
        else {
          val ch = s.charAt(i)
          if ch >= '0' && ch <= '9' then loop(i + 1, value * 10 + (ch - '0'))
          else -1
        }

      loop(start, 0)
    }
  }

  private def parseGroups(
      s: String,
      allowIpv4Tail: Boolean
  ): Option[(List[Int], Option[Array[Byte]])] = {
    val len = s.length
    if len == 0 then Some((Nil, None))
    else if s.charAt(0) == ':' || s.charAt(len - 1) == ':' then None
    else {
      @tailrec
      def loop(pos: Int, hexAcc: List[Int]): Option[(List[Int], Option[Array[Byte]])] = {
        val colonAt = s.indexOf(':', pos)
        val isLast = colonAt < 0
        val end = if isLast then len else colonAt
        if end == pos then None
        else if isLast && allowIpv4Tail && hasDot(s, pos, end) then
          parseIpv4Bytes(s.substring(pos, end)).map(v4 => (hexAcc.reverse, Some(v4)))
        else
          parseHexGroup(s, pos, end) match {
            case None => None
            case Some(group) =>
              if isLast then Some(((group :: hexAcc).reverse, None))
              else loop(end + 1, group :: hexAcc)
          }
      }

      loop(0, Nil)
    }
  }

  private def parseHexGroup(s: String, start: Int, end: Int): Option[Int] = {
    val width = end - start
    if width < 1 || width > 4 then None
    else {
      @tailrec
      def loop(i: Int, value: Int): Option[Int] =
        if i == end then Some(value)
        else {
          val digit = hexValue(s.charAt(i))
          if digit < 0 then None
          else loop(i + 1, (value << 4) | digit)
        }

      loop(start, 0)
    }
  }

  private def hexValue(ch: Char): Int =
    if ch >= '0' && ch <= '9' then ch - '0'
    else if ch >= 'a' && ch <= 'f' then ch - 'a' + 10
    else if ch >= 'A' && ch <= 'F' then ch - 'A' + 10
    else -1

  private def hasDot(s: String, start: Int, end: Int): Boolean = {
    val dot = s.indexOf('.', start)
    dot >= 0 && dot < end
  }

  private def assembleIpv6Bytes(
      left: List[Int],
      zeroGroups: Int,
      right: List[Int],
      ipv4: Option[Array[Byte]]
  ): Array[Byte] = {
    val out = new Array[Byte](16)

    @tailrec
    def writeGroups(groups: List[Int], offset: Int): Int =
      groups match {
        case head :: tail =>
          out(offset) = ((head >> 8) & 0xff).toByte
          out(offset + 1) = (head & 0xff).toByte
          writeGroups(tail, offset + 2)
        case Nil => offset
      }

    val afterLeft = writeGroups(left, 0)
    val afterRight = writeGroups(right, afterLeft + (zeroGroups << 1))
    ipv4.foreach(v4 => System.arraycopy(v4, 0, out, afterRight, 4))
    out
  }
}
