package kui.serde.builtin

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction, StandardCharsets}

import scala.annotation.tailrec

/** The two questions every built-in serde asks about a payload, answered in one place.
  *
  * They are here rather than duplicated in each serde because auto-detection depends on the exact answers:
  * `Int32` claims four bytes only when they are *not* text, and `String` claims bytes only when they are, so
  * the two rules have to be each other's complement or a four-byte payload is claimed by both or by neither.
  */
private[serde] object Payloads {

  private val ScanRejected: Int = 0
  private val ScanPureAscii: Int = 1
  private val ScanNonAscii: Int = 2

  /** The bytes as text, or `None` when they are not valid UTF-8.
    *
    * Strict, unlike `FallbackSerde`'s decoder: the whole point of the `String` serde is that it *refuses*
    * bytes that are not text, so that refusing is what makes the fallback marker appear.
    */
  def asUtf8(bytes: Array[Byte]): Option[String] =
    asUtf8Slice(bytes, 0, bytes.length)

  /** Zero-copy slice variant of [[asUtf8]] over `[offset, offset + length)`. */
  def asUtf8Slice(bytes: Array[Byte], offset: Int, length: Int): Option[String] =
    if length == 0 then Some("")
    else if isAscii(bytes, offset, offset + length) then
      Some(new String(bytes, offset, length, StandardCharsets.UTF_8))
    else decodeUtf8Strict(bytes, offset, length)

  /** Decodes `bytes` as printable UTF-8 text in a single pass, returning `None` for invalid UTF-8 or control
    * characters other than tab, newline, and carriage return.
    */
  def asPrintableText(bytes: Array[Byte]): Option[String] =
    asPrintableTextSlice(bytes, 0, bytes.length)

  /** Zero-copy slice variant of [[asPrintableText]] over `[offset, offset + length)`. */
  def asPrintableTextSlice(bytes: Array[Byte], offset: Int, length: Int): Option[String] =
    if length == 0 then Some("")
    else
      scanPrintable(bytes, offset, offset + length, sawNonAscii = false) match {
        case ScanRejected => None
        case ScanPureAscii => Some(new String(bytes, offset, length, StandardCharsets.UTF_8))
        case _ => decodeUtf8Strict(bytes, offset, length).filter(isPrintable)
      }

  /** Whether these bytes look like something a person wrote: valid UTF-8, with no control characters other
    * than tab, newline and carriage return.
    *
    * A control character is the tell. Four bytes of a serialised integer are valid UTF-8 surprisingly often —
    * every value below 128 in each byte is — and what distinguishes them from the word `list` is that an
    * integer's bytes are usually below 32.
    */
  def looksLikeText(bytes: Array[Byte]): Boolean =
    scanPrintable(bytes, 0, bytes.length, sawNonAscii = false) match {
      case ScanRejected => false
      case ScanPureAscii => true
      case _ => decodeUtf8Strict(bytes, 0, bytes.length).exists(isPrintable)
    }

  @tailrec
  private def isAscii(bytes: Array[Byte], index: Int, until: Int): Boolean =
    if index >= until then true
    else if bytes(index) < 0 then false
    else isAscii(bytes, index + 1, until)

  @tailrec
  private def scanPrintable(bytes: Array[Byte], index: Int, until: Int, sawNonAscii: Boolean): Int =
    if index >= until then if sawNonAscii then ScanNonAscii else ScanPureAscii
    else {
      val b = bytes(index)
      if b < 0 then scanPrintable(bytes, index + 1, until, sawNonAscii = true)
      else if isDisallowedAsciiControl(b) then ScanRejected
      else scanPrintable(bytes, index + 1, until, sawNonAscii)
    }

  private def isDisallowedAsciiControl(byte: Byte): Boolean =
    (byte < 0x20 && byte != '\t'.toByte && byte != '\n'.toByte && byte != '\r'.toByte) ||
      byte == 0x7f.toByte

  private def decodeUtf8Strict(bytes: Array[Byte], offset: Int, length: Int): Option[String] = {
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Some(decoder.decode(ByteBuffer.wrap(bytes, offset, length)).toString)
    catch { case _: CharacterCodingException => None }
  }

  private def isPrintable(text: String): Boolean =
    text.forall(c => !c.isControl || c == '\t' || c == '\n' || c == '\r')
}
