package kui.serde.builtin

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec
import scala.collection.mutable

import cats.Applicative
import io.circe.{parser, Json, JsonNumber, JsonObject}

import kui.serde.*

/** JSON, and only JSON that is an object or an array.
  *
  * A bare `123` and a bare `"hello"` are both valid JSON documents, and neither is what a user means when
  * they say a topic is a JSON topic. Accepting them would make this serde claim every number payload and
  * every quoted string, and — more damagingly — mark them `PayloadKind.Json`, which is what the table view
  * uses to decide it can flatten a record into columns. A table view offered a column layout for a payload of
  * `123` is a table view with one nameless column.
  *
  * The text KUI sends is **compact**, not pretty-printed. Pretty-printing on the server multiplies the bytes
  * on the wire by roughly three for no gain: the browser re-formats for display anyway (MSG-036), and it is
  * the browser that knows how wide the window is.
  */
object JsonSerde {

  private val Summary: String =
    "Parses the payload as JSON and marks it as JSON, which is what lets the table view flatten records " +
      "into columns. Only objects and arrays are accepted: a bare number or a bare quoted string is valid " +
      "JSON but is not a JSON document in the sense a topic means. Sent compact; the browser formats it."

  def apply[F[_]: Applicative]: Serde[F] = new Impl[F]

  private val SpaceByte: Byte = ' '.toByte
  private val TabByte: Byte = '\t'.toByte
  private val CrByte: Byte = '\r'.toByte
  private val LfByte: Byte = '\n'.toByte
  private val OpenBraceByte: Byte = '{'.toByte
  private val OpenBracketByte: Byte = '['.toByte

  /** Security bound (SEC-01): rejects excessively large JSON payloads before parsing. Matches Confluent
    * Avro/Protobuf decoded JSON ceilings (16 MiB).
    */
  val MaxJsonBytes: Int = 16 * 1024 * 1024

  /** Security bound (SEC-01): rejects deeply nested JSON containers before Circe/Jawn parsing or printing can
    * exhaust the JVM stack with `StackOverflowError`. Matches `CelEnvironment.MaxJsonDepth`.
    */
  val MaxJsonDepth: Int = 500

  private val HexDigits: String = "0123456789abcdef"

  /** Fast O(leading whitespace) pre-check used by `claims`: every valid JSON object or array starts with `{`
    * or `[` after optional RFC 8259 whitespace. `SerdeAutodetect` follows up with an authoritative `decode`,
    * so malformed payloads like `{broken` are still rejected without parsing every valid document twice.
    */
  private def looksLikeJsonDocument(sample: Array[Byte]): Boolean = {
    @tailrec
    def loop(index: Int): Boolean =
      if index >= sample.length then false
      else
        sample(index) match {
          case SpaceByte | TabByte | CrByte | LfByte => loop(index + 1)
          case OpenBraceByte | OpenBracketByte => true
          case _ => false
        }

    loop(0)
  }

  /** Pure, zero-allocation pre-parse scan that checks whether JSON container nesting exceeds `maxDepth`.
    * Brackets inside string literals are ignored so string data never triggers false rejections.
    */
  private def exceedsMaxDepth(text: String, maxDepth: Int): Boolean = {
    val len = text.length

    @tailrec
    def scan(index: Int, depth: Int, inString: Boolean, escaped: Boolean): Boolean =
      if index >= len then false
      else {
        val c = text.charAt(index)
        if inString then
          if escaped then scan(index + 1, depth, inString = true, escaped = false)
          else if c == '\\' then scan(index + 1, depth, inString = true, escaped = true)
          else if c == '"' then scan(index + 1, depth, inString = false, escaped = false)
          else scan(index + 1, depth, inString = true, escaped = false)
        else if c == '"' then scan(index + 1, depth, inString = true, escaped = false)
        else if c == '{' || c == '[' then {
          val next = depth + 1
          if next > maxDepth then true
          else scan(index + 1, next, inString = false, escaped = false)
        } else if c == '}' || c == ']' then
          scan(index + 1, math.max(0, depth - 1), inString = false, escaped = false)
        else scan(index + 1, depth, inString = false, escaped = false)
      }

    scan(0, 0, inString = false, escaped = false)
  }

  /** Whether these bytes parse as a JSON object or array within safety size and depth bounds. */
  private def parseDocument(bytes: Array[Byte]): Either[String, Json] =
    if bytes.length > MaxJsonBytes then
      Left(s"the JSON payload exceeds the maximum supported size of $MaxJsonBytes bytes")
    else
      Payloads.asUtf8(bytes) match {
        case None => Left("the payload is not valid UTF-8, so it cannot be JSON")
        case Some(text) => parseDocumentText(text)
      }

  private def parseDocumentText(text: String): Either[String, Json] =
    if text.length > MaxJsonBytes then
      Left(s"the JSON payload exceeds the maximum supported size of $MaxJsonBytes characters")
    else if exceedsMaxDepth(text, MaxJsonDepth) then
      Left(s"the JSON payload exceeds the maximum supported nesting depth of $MaxJsonDepth levels")
    else
      try
        parser.parse(text) match {
          case Left(failure) => Left(explain(text, failure))
          case Right(json) =>
            if json.isObject || json.isArray then Right(json)
            else
              Left(
                "this is valid JSON but not a JSON document: it is a single value, and this serde accepts " +
                  "only an object (starting with `{`) or an array (starting with `[`). To send a bare " +
                  "number or a bare piece of text, choose a different serde - String, or one of the number " +
                  "formats"
              )
        }
      catch {
        case _: StackOverflowError =>
          Left(s"the JSON payload exceeds the maximum supported nesting depth of $MaxJsonDepth levels")
      }

  private enum RenderStep {
    case Emit(json: Json)
    case ArrayNext(iter: Iterator[Json])
    case ObjectNext(iter: Iterator[(String, Json)])
    case CloseArray
    case CloseObject
  }

  /** Stack-safe compact JSON serializer matching Circe's `Json.noSpaces` without JVM call-stack recursion.
    * Circe 0.14's `Printer.noSpaces` recurses per nesting level and can throw `StackOverflowError`.
    */
  private def renderNoSpaces(root: Json): String = {
    val sb = new java.lang.StringBuilder(64)
    val stack = new mutable.ArrayDeque[RenderStep](8)

    val folder: Json.Folder[Unit] = new Json.Folder[Unit] {
      def onNull: Unit = { val _ = sb.append("null") }
      def onBoolean(value: Boolean): Unit = { val _ = sb.append(if value then "true" else "false") }
      def onNumber(value: JsonNumber): Unit = { val _ = sb.append(value.toString) }
      def onString(value: String): Unit = appendJsonString(sb, value)

      def onArray(values: Vector[Json]): Unit =
        if values.isEmpty then { val _ = sb.append("[]") }
        else {
          val _ = sb.append('[')
          val iter = values.iterator
          val first = iter.next()
          val _ = stack.append(if iter.hasNext then RenderStep.ArrayNext(iter) else RenderStep.CloseArray)
          if first.isArray || first.isObject then { val _ = stack.append(RenderStep.Emit(first)) }
          else first.foldWith(this)
        }

      def onObject(obj: JsonObject): Unit = {
        val entries = obj.toIterable.iterator
        if !entries.hasNext then { val _ = sb.append("{}") }
        else {
          val first = entries.next()
          val _ = sb.append('{')
          appendJsonString(sb, first._1)
          val _ = sb.append(':')
          val _ =
            stack.append(if entries.hasNext then RenderStep.ObjectNext(entries) else RenderStep.CloseObject)
          if first._2.isArray || first._2.isObject then { val _ = stack.append(RenderStep.Emit(first._2)) }
          else first._2.foldWith(this)
        }
      }
    }

    @tailrec
    def loop(): Unit =
      if stack.isEmpty then ()
      else {
        stack.last match {
          case RenderStep.Emit(json) =>
            val _ = stack.removeLast()
            json.foldWith(folder)
          case RenderStep.ArrayNext(iter) =>
            if iter.hasNext then {
              val _ = sb.append(',')
              iter.next().foldWith(folder)
            } else {
              val _ = stack.removeLast()
              val _ = sb.append(']')
            }
          case RenderStep.ObjectNext(iter) =>
            if iter.hasNext then {
              val entry = iter.next()
              val _ = sb.append(',')
              appendJsonString(sb, entry._1)
              val _ = sb.append(':')
              entry._2.foldWith(folder)
            } else {
              val _ = stack.removeLast()
              val _ = sb.append('}')
            }
          case RenderStep.CloseArray =>
            val _ = stack.removeLast()
            val _ = sb.append(']')
          case RenderStep.CloseObject =>
            val _ = stack.removeLast()
            val _ = sb.append('}')
        }
        loop()
      }

    root.foldWith(folder)
    loop()
    sb.toString
  }

  private def appendJsonString(sb: java.lang.StringBuilder, value: String): Unit = {
    val _ = sb.append('"')
    val len = value.length

    @tailrec
    def loop(index: Int, chunkStart: Int): Unit =
      if index >= len then {
        if chunkStart < len then { val _ = sb.append(value, chunkStart, len) }
        val _ = sb.append('"')
      } else {
        val ch = value.charAt(index)
        val escaped: Char = ch match {
          case '"' => '"'
          case '\\' => '\\'
          case '\b' => 'b'
          case '\f' => 'f'
          case '\n' => 'n'
          case '\r' => 'r'
          case '\t' => 't'
          case c if Character.isISOControl(c) => '\u0001'
          case _ => '\u0000'
        }
        if escaped == '\u0000' then loop(index + 1, chunkStart)
        else {
          if chunkStart < index then { val _ = sb.append(value, chunkStart, index) }
          val _ = sb.append('\\')
          if escaped == '\u0001' then {
            val code = ch.toInt
            val _ = sb
              .append('u')
              .append(HexDigits.charAt((code >>> 12) & 0xf))
              .append(HexDigits.charAt((code >>> 8) & 0xf))
              .append(HexDigits.charAt((code >>> 4) & 0xf))
              .append(HexDigits.charAt(code & 0xf))
          } else {
            val _ = sb.append(escaped)
          }
          loop(index + 1, index + 1)
        }
      }

    loop(0, 0)
  }

  /** What to tell a person when their text is not JSON.
    *
    * The parser's own message is written for whoever is debugging the parser: `expected null got 'not js...'
    * (line 1, column 1)` describes one branch the parser tried on its way to giving up, and it reads as
    * though KUI wanted `null`. It does not. Somebody looking at a publish form needs to know what is wrong
    * with what they typed and what to do instead, so this says that in a sentence and keeps the parser's
    * *position* - the one genuinely useful thing in its message - when there is one.
    *
    * Three shapes cover essentially everything a form produces:
    *
    *   - nothing at all, usually a field left empty by accident;
    *   - text that never even starts like JSON, which is nearly always plain text typed into a JSON field -
    *     so the sentence names the serde to pick instead rather than only saying no;
    *   - text that starts correctly and breaks somewhere inside, where the actionable advice is the short
    *     list of things that are actually wrong with hand-typed JSON, plus the position to look at.
    */
  private def explain(text: String, failure: io.circe.ParsingFailure): String = {
    val trimmed = text.trim
    val at = positionIn(failure.message).fold("")(where => s" $where")

    if trimmed.isEmpty then "there is nothing here to send: a JSON document is at least `{}` or `[]`"
    else if trimmed.startsWith("{") || trimmed.startsWith("[") then
      s"this starts like JSON but does not parse$at. Check for a quote, comma or closing bracket that is " +
        "missing, a comma left before a `}` or `]`, or single quotes where JSON requires double ones"
    else
      s"this is not JSON: a JSON document has to start with `{` or `[`, and this one starts with " +
        s"${describeFirst(trimmed)}. If you meant to send it as plain text, choose the String serde instead"
  }

  /** The `(line L, column C)` circe puts at the end of its message, if it is there.
    *
    * Taken from the message rather than recomputed, because the parser is the only thing that knows where it
    * stopped. Nothing here depends on finding it: a message in some other shape simply yields no position,
    * and the sentence above is still a sentence.
    */
  private def positionIn(message: String): Option[String] =
    PositionPattern
      .findFirstMatchIn(message)
      .map(found => s"at line ${found.group(1)}, column ${found.group(2)}")

  private val PositionPattern: scala.util.matching.Regex = """\(line (\d+), column (\d+)\)""".r

  /** The offending first character, named in a way a reader can match against their own screen.
    *
    * The character itself for anything printable, and a description for the ones that would print as nothing
    * or would mislead: "starts with " followed by an invisible character is a puzzle rather than a message,
    * and a leading `<` is worth naming because it means somebody pasted XML or HTML.
    */
  private def describeFirst(trimmed: String): String =
    trimmed.head match {
      case '\'' => "a single quote"
      case '<' => "`<`, which looks like XML or HTML rather than JSON"
      case first if first.isControl => "a control character"
      case first => s"`$first`"
    }

  final private class Impl[F[_]: Applicative] extends SimpleSerde[F] {

    val name: SerdeName = SerdeName.Json
    val summary: String = Summary

    def decode(headers: List[RawHeader], bytes: Array[Byte]): Either[DeserializeFailure, DeserializeResult] =
      parseDocument(bytes) match {
        case Left(reason) => failure(reason)
        case Right(json) => Right(DeserializeResult.json(renderNoSpaces(json)))
      }

    def encode(input: String, headers: List[RawHeader]): Either[SerializeFailure, Array[Byte]] =
      // Encoding is held to the same rule as decoding on purpose. A produce that accepted a bare `123`
      // would put a record in the topic that this serde then refuses to read back, and the user would see
      // their own message rendered through the fallback a second after sending it.
      parseDocumentText(input) match {
        case Left(reason) => encodeFailure(reason)
        case Right(json) => Right(renderNoSpaces(json).getBytes(StandardCharsets.UTF_8))
      }

    def claims(sample: Array[Byte]): Boolean = looksLikeJsonDocument(sample)
  }
}
