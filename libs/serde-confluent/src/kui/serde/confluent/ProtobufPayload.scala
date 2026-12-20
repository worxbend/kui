package kui.serde.confluent

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.{Arrays, Base64, Objects}

import scala.annotation.tailrec
import scala.util.control.NoStackTrace

import io.circe.{Json, Printer}

import kui.serde.builtin.Payloads

/** Protobuf binary to JSON text, against a schema the registry supplied.
  *
  * Pure functions over a parsed [[ProtoFile]] and some bytes: no effect, no registry, no cache. Which schema
  * applies and which message inside it is the caller's decision, so this file is a codec and is tested as
  * one.
  *
  * ==Why the JSON looks the way it does==
  *
  * It follows Protobuf's own canonical JSON mapping where that mapping has an opinion, because an operator
  * comparing KUI's output with `protoc --decode` or with their own service's logs should see the same values:
  *
  *   - field names are the names declared in the `.proto`, not lowerCamelCase, because that is the spelling
  *     in the schema panel next to the record;
  *   - 64-bit integers are rendered as JSON *strings*, as the canonical mapping requires — a JSON number
  *     cannot hold every `int64` exactly, and a viewer that silently rounded an order id would be worse than
  *     one that quoted it;
  *   - `bytes` fields are base64, which is the canonical mapping and the only lossless rendering;
  *   - enum values are their names, falling back to the number when the schema does not declare it, which is
  *     what a record written by a newer producer looks like;
  *   - a `map<k, v>` is a JSON object, and repeated fields are arrays.
  *
  * ==Unknown fields are shown, not dropped==
  *
  * A field number the schema does not declare is rendered as `"unknown_7"` with the best reading of its
  * bytes. Protobuf is designed so that a reader tolerates fields it does not know, and in a viewer that
  * tolerance is exactly wrong to apply silently: the commonest reason for an unknown field is that the record
  * was written with a newer schema than the subject's latest version, and an operator staring at a record
  * with a field missing has no way to discover that. Showing it answers the question.
  */
object ProtobufPayload {

  /** The wire types, as the encoding defines them. Types 3 and 4 are proto2 groups, which are deprecated and
    * which [[decode]] reports rather than guesses at.
    */
  private val VarintWire: Int = 0
  private val Fixed64Wire: Int = 1
  private val LengthDelimitedWire: Int = 2
  private val StartGroupWire: Int = 3
  private val EndGroupWire: Int = 4
  private val Fixed32Wire: Int = 5

  /** Parses the schema text a registry returned. Separate from decoding because parsing is the expensive half
    * and the result is reused for every record written with that schema id.
    */
  def parse(definition: String): Either[String, ProtoFile] = ProtoSchema.parse(definition)

  /** The message-index prefix Confluent writes between the schema id and the message itself.
    *
    * A `.proto` file can declare many messages, and the record has to say which one it is. The format is a
    * varint count followed by that many varints naming a path through the file's declaration order, with one
    * special case: a single `0` byte means "the first message", which is what a producer writes for the
    * overwhelmingly common one-message schema. Reading this wrong shifts every subsequent byte, so it is the
    * first thing that must be right about a Protobuf payload — and it is the reason Avro's five-byte header
    * is not enough for this format.
    */
  def readIndexes(body: Array[Byte]): Either[String, (List[Int], Array[Byte])] =
    readIndexOffset(body, 0, body.length).map((path, offset) =>
      (path, Arrays.copyOfRange(body, offset, body.length))
    )

  private def readIndexOffset(bytes: Array[Byte], from: Int, until: Int): Either[String, (List[Int], Int)] =
    if from >= until then Left("the record has a Schema Registry header and no body")
    else
      readVarint(bytes, from, until).flatMap { (rawCount, afterCount) =>
        val count = zigZag(rawCount)
        if count == 0L then Right((Nil, afterCount))
        else if count < 0L || count > MaxIndexDepth then
          Left(
            s"the record says its message-index path is $count levels deep, which no Protobuf schema is. " +
              "These bytes were probably not written by a Schema-Registry-aware Protobuf producer"
          )
        else readIndexPath(bytes, afterCount, until, count.toInt, Nil)
      }

  /** Maximum size of decoded Protobuf JSON output in UTF-8 bytes, bounding heap growth from small nested
    * payloads that expand dramatically when pretty-printed.
    */
  val MaxDecodedJsonBytes: Int = 16 * 1024 * 1024

  /** Maximum cumulative number of wire fields and packed elements decoded in a single Protobuf payload. */
  val MaxDecodedElements: Long = 1_000_000L

  /** Nobody nests messages a hundred deep; a larger count means the bytes are not what they claim. */
  private val MaxIndexDepth: Long = 100L

  /** Maximum nested-message recursion depth, matching Protobuf's own default limit so crafted recursive
    * payloads fail cleanly instead of throwing `StackOverflowError`.
    */
  private val MaxMessageDepth: Int = 100

  /** Maximum legal Protobuf field number (`2^29 - 1 = 536870911`). */
  private val MaxFieldNumber: Long = (1L << 29) - 1L

  @tailrec
  private def readIndexPath(
      bytes: Array[Byte],
      offset: Int,
      until: Int,
      remaining: Int,
      collected: List[Int]
  ): Either[String, (List[Int], Int)] =
    if remaining == 0 then Right((collected.reverse, offset))
    else
      readVarint(bytes, offset, until) match {
        case Left(problem) => Left(problem)
        case Right((rawValue, next)) =>
          val value = zigZag(rawValue)
          if value < 0L || value > Int.MaxValue then
            Left(s"the record's message-index path contains $value, which is not a message number")
          else readIndexPath(bytes, next, until, remaining - 1, value.toInt :: collected)
      }

  /** One Protobuf message as JSON text.
    *
    * `Left` carries display text and never an exception, because every caller is on the record-decoding path
    * where a failure belongs on the record rather than on the stream (ADR-035).
    */
  def decode(file: ProtoFile, body: Array[Byte]): Either[String, String] =
    decodeSlice(file, body, 0, body.length)

  /** Decodes a Confluent-framed Protobuf body slice `[from, until)` without copying the payload array. */
  private[confluent] def decodeSlice(
      file: ProtoFile,
      bytes: Array[Byte],
      from: Int,
      until: Int
  ): Either[String, String] =
    decodeSliceBounded(file, bytes, from, until, MaxDecodedJsonBytes, MaxDecodedElements)

  /** Decodes a Confluent-framed Protobuf body with explicit decoded-byte and element ceilings. */
  private[confluent] def decodeBounded(
      file: ProtoFile,
      body: Array[Byte],
      maxDecodedBytes: Int,
      maxDecodedElements: Long
  ): Either[String, String] =
    decodeSliceBounded(file, body, 0, body.length, maxDecodedBytes, maxDecodedElements)

  /** Decodes a Confluent-framed Protobuf body slice `[from, until)` with explicit resource ceilings. */
  private[confluent] def decodeSliceBounded(
      file: ProtoFile,
      bytes: Array[Byte],
      from: Int,
      until: Int,
      maxDecodedBytes: Int,
      maxDecodedElements: Long
  ): Either[String, String] =
    readIndexOffset(bytes, from, until).flatMap { (path, offset) =>
      val resolved = file.resolved
      val budget = new ElementBudget(maxDecodedElements)
      resolved
        .messageAt(path)
        .flatMap(declared =>
          decodeMessageSlices(resolved, declared, bytes, List((offset, until)), depth = 0, budget)
        )
        .flatMap(renderJsonBounded(_, maxDecodedBytes))
    }

  /** Decodes one message across one or more wire slices into a JSON object.
    *
    * Per the Protobuf wire specification (`MergeFrom`), multiple occurrences of a singular embedded message
    * field must be merged rather than last-write-wins at the outer object level: later scalars overwrite
    * earlier scalars, repeated subfields concatenate in wire order, map entries merge, and nested singular
    * embedded messages merge recursively. Collecting all byte slices of each singular embedded message field
    * and decoding them sequentially in one pass implements the exact `MergeFrom` semantics.
    *
    * Fields are collected in wire order and then emitted in the order the *schema* declares them, with
    * unknown numbers last. Wire order is an encoder's private business — two producers of the same message
    * may write the same fields in different orders — so rendering in wire order would make two identical
    * records look different on screen.
    */
  private def decodeMessageSlices(
      file: ProtoFile,
      message: ProtoMessage,
      bytes: Array[Byte],
      slices: List[(Int, Int)],
      depth: Int,
      budget: ElementBudget
  ): Either[String, Json] = {

    @tailrec
    def scan(
        offset: Int,
        until: Int,
        restSlices: List[(Int, Int)],
        collected: List[(Int, Json)],
        singularSlices: Map[Int, List[(Int, Int)]]
    ): Either[String, (List[(Int, Json)], Map[Int, List[(Int, Int)]])] =
      if offset >= until then
        restSlices match {
          case Nil => Right((collected, singularSlices))
          case (nextFrom, nextUntil) :: tail =>
            scan(nextFrom, nextUntil, tail, collected, singularSlices)
        }
      else
        readVarint(bytes, offset, until) match {
          case Left(problem) => Left(problem)
          case Right((tag, afterTag)) =>
            val rawNumber = tag >>> 3
            val wireType = (tag & 0x7L).toInt
            if rawNumber < 1L || rawNumber > MaxFieldNumber then
              Left(
                s"the record contains field number $rawNumber, and Protobuf field numbers must be " +
                  s"between 1 and $MaxFieldNumber"
              )
            else {
              val number = rawNumber.toInt
              val declared = message.byNumber.get(number)
              if wireType == LengthDelimitedWire && declared.exists(isSingularMessage(file, _)) then
                budget.consume(1L) match {
                  case Left(problem) => Left(problem)
                  case Right(()) =>
                    readVarint(bytes, afterTag, until) match {
                      case Left(problem) => Left(problem)
                      case Right((length, afterLength)) =>
                        if length < 0L || length > until - afterLength then
                          Left(
                            s"a length-delimited field claims $length bytes and the record has " +
                              s"${until - afterLength} left. The record is truncated or is not Protobuf"
                          )
                        else {
                          val end = afterLength + length.toInt
                          val prev = singularSlices.getOrElse(number, Nil)
                          scan(
                            end,
                            until,
                            restSlices,
                            collected,
                            singularSlices.updated(number, (afterLength, end) :: prev)
                          )
                        }
                    }
                }
              else
                readValue(file, declared, wireType, bytes, afterTag, until, depth, budget) match {
                  case Left(problem) => Left(problem)
                  case Right((value, next)) =>
                    scan(next, until, restSlices, (number -> value) :: collected, singularSlices)
                }
            }
        }

    @tailrec
    def decodeSingularFields(
        fields: List[ProtoField],
        singularSlices: Map[Int, List[(Int, Int)]],
        acc: List[(Int, Json)]
    ): Either[String, List[(Int, Json)]] =
      fields match {
        case Nil => Right(acc.reverse)
        case field :: tail =>
          singularSlices.get(field.number) match {
            case None => decodeSingularFields(tail, singularSlices, acc)
            case Some(revSlices) =>
              if depth >= MaxMessageDepth then
                Left(
                  s"the record nests messages more than $MaxMessageDepth levels deep, which exceeds KUI's " +
                    "Protobuf recursion limit"
                )
              else
                field.fieldType match {
                  case ProtoType.Named(reference) =>
                    resolve(file, field, reference) match {
                      case Left(problem) => Left(problem)
                      case Right(nested) =>
                        decodeMessageSlices(
                          file,
                          nested,
                          bytes,
                          revSlices.reverse,
                          depth + 1,
                          budget
                        ) match {
                          case Left(problem) => Left(problem)
                          case Right(decoded) =>
                            decodeSingularFields(tail, singularSlices, (field.number -> decoded) :: acc)
                        }
                    }
                  case _ => decodeSingularFields(tail, singularSlices, acc)
                }
          }
      }

    slices match {
      case Nil => Right(assemble(file, message, Nil))
      case (firstFrom, firstUntil) :: rest =>
        scan(firstFrom, firstUntil, rest, Nil, Map.empty).flatMap { (revEntries, singularSlices) =>
          if singularSlices.isEmpty then Right(assemble(file, message, revEntries.reverse))
          else
            decodeSingularFields(message.fields, singularSlices, Nil).map(merged =>
              // `merged.reverse_:::(revEntries)` computes `revEntries.reverse ::: merged` in one pass.
              assemble(file, message, merged.reverse_:::(revEntries))
            )
        }
    }
  }

  private def isSingularMessage(file: ProtoFile, field: ProtoField): Boolean =
    field.label != ProtoLabel.Repeated &&
      field.mapEntry.isEmpty &&
      (field.fieldType match {
        case ProtoType.Named(reference) => enumType(file, reference).isEmpty
        case _ => false
      })

  /** Wire entries as one JSON object, grouped by field and ordered by the schema. */
  private def assemble(file: ProtoFile, message: ProtoMessage, entries: List[(Int, Json)]): Json = {
    val grouped: Map[Int, List[Json]] = entries.groupMap(_._1)(_._2)

    val declared = message.fields.flatMap { field =>
      grouped.get(field.number).map(values => field.name -> render(file, field, values))
    }

    if !grouped.keysIterator.exists(number => !message.byNumber.contains(number)) then Json.obj(declared*)
    else {
      val unknown = grouped.iterator
        .filterNot((number, _) => message.byNumber.contains(number))
        .toList
        .sortBy((number, _) => number)
        .map((number, values) =>
          s"unknown_$number" -> (if values.sizeIs == 1 then values.head else Json.arr(values*))
        )

      Json.obj((declared ++ unknown)*)
    }
  }

  /** How a field's occurrences become one JSON value.
    *
    * A repeated field is always an array, even with one element, because a viewer that showed a
    * single-element list as a bare value would make the schema look different from what it is. A map is an
    * object built from its entry messages. A non-repeated field that somehow appeared twice keeps the last
    * occurrence, which is what every Protobuf implementation does.
    */
  private def render(file: ProtoFile, field: ProtoField, values: List[Json]): Json =
    field.mapEntry match {
      case Some(entrySchema) =>
        val defaultKey = entrySchema.byNumber.get(1).map(keyField => defaultValue(file, keyField.fieldType))
        val defaultVal =
          entrySchema.byNumber.get(2).map(valueField => defaultValue(file, valueField.fieldType))
        val fields = Vector.newBuilder[(String, Json)]
        values.foreach { entry =>
          val obj = entry.asObject
          val keyOpt = obj.flatMap(_("key")).orElse(defaultKey)
          keyOpt.foreach { key =>
            val value = obj.flatMap(_("value")).orElse(defaultVal).getOrElse(Json.Null)
            val _ = fields += (keyText(key) -> value)
          }
        }
        Json.fromFields(fields.result())
      case None =>
        field.label match {
          // A packed run arrives as one array; an unpacked one arrives as several separate values, and an
          // encoder may mix the two in a single record. Flattening is what makes those three encodings of
          // the same list render identically, which is the whole promise of a packed field.
          case ProtoLabel.Repeated if isPackable(file, field.fieldType) =>
            values match {
              case single :: Nil if single.isArray => single
              case _ =>
                val builder = Vector.newBuilder[Json]
                values.foreach { value =>
                  value.asArray match {
                    case Some(arr) => val _ = builder ++= arr
                    case None => val _ = builder += value
                  }
                }
                Json.fromValues(builder.result())
            }
          case ProtoLabel.Repeated => Json.fromValues(values)
          case _ => values.lastOption.getOrElse(Json.Null)
        }
    }

  /** The proto3 wire default for a field whose tag was omitted on the wire, formatted identically to the
    * explicit wire decoder (`varintAs`, `fixed32As`, `fixed64As`, and `lengthDelimited`).
    */
  private def defaultValue(file: ProtoFile, fieldType: ProtoType): Json = fieldType match {
    case ProtoType.Bool => Json.fromBoolean(false)
    case ProtoType.Int32 | ProtoType.SFixed32 => Json.fromInt(0)
    case ProtoType.UInt32 | ProtoType.Fixed32 => Json.fromLong(0L)
    case ProtoType.SInt32 | ProtoType.SInt64 | ProtoType.Int64 | ProtoType.SFixed64 => longJson(0L)
    case ProtoType.UInt64 | ProtoType.Fixed64 => unsignedJson(0L)
    case ProtoType.Float | ProtoType.Double => doubleJson(0.0)
    case ProtoType.Str | ProtoType.Bytes => Json.fromString("")
    case ProtoType.Named(reference) =>
      enumType(file, reference) match {
        case Some(declared) => declared.values.get(0).map(Json.fromString).getOrElse(longJson(0L))
        case None => Json.obj()
      }
  }

  /** A map key as an object member name. JSON objects are keyed by strings, and the canonical mapping says an
    * integer or boolean key is written as its own text.
    */
  private def keyText(key: Json): String = key.asString.getOrElse(key.noSpaces)

  /** One tag's value, and where the next tag starts.
    *
    * `declared` is `None` for a field the schema does not know. Its bytes are still read — the wire type says
    * exactly how many to consume, which is why an unknown field never derails the rest of the message — and
    * rendered as the most useful reading available.
    */
  private def readValue(
      file: ProtoFile,
      declared: Option[ProtoField],
      wireType: Int,
      bytes: Array[Byte],
      offset: Int,
      until: Int,
      depth: Int,
      budget: ElementBudget
  ): Either[String, (Json, Int)] =
    wireType match {
      case VarintWire =>
        budget
          .consume(1L)
          .flatMap(_ =>
            readVarint(bytes, offset, until).map((raw, next) => (varintAs(file, declared, raw), next))
          )

      case Fixed64Wire =>
        budget
          .consume(1L)
          .flatMap(_ =>
            readFixed64(bytes, offset, until).map((raw, next) => (fixed64As(declared, raw), next))
          )

      case Fixed32Wire =>
        budget
          .consume(1L)
          .flatMap(_ =>
            readFixed32(bytes, offset, until).map((raw, next) => (fixed32As(declared, raw), next))
          )

      case LengthDelimitedWire =>
        readVarint(bytes, offset, until).flatMap { (length, afterLength) =>
          if length < 0L || length > until - afterLength then
            Left(
              s"a length-delimited field claims $length bytes and the record has " +
                s"${until - afterLength} left. The record is truncated or is not Protobuf"
            )
          else {
            val end = afterLength + length.toInt
            lengthDelimited(file, declared, bytes, afterLength, end, depth, budget).map(value => (value, end))
          }
        }

      case StartGroupWire | EndGroupWire =>
        Left(
          "the record uses a proto2 group, a construct deprecated in 2015 that KUI's Protobuf reader does " +
            "not decode"
        )

      case other =>
        Left(s"the record contains wire type $other, and Protobuf defines 0, 1, 2, 3, 4 and 5")
    }

  /** A length-delimited run: a string, some bytes, a nested message, or a packed run of numbers. */
  private def lengthDelimited(
      file: ProtoFile,
      declared: Option[ProtoField],
      bytes: Array[Byte],
      from: Int,
      until: Int,
      depth: Int,
      budget: ElementBudget
  ): Either[String, Json] =
    declared match {
      case Some(field) =>
        field.fieldType match {
          case ProtoType.Str => budget.consume(1L).map(_ => Json.fromString(text(bytes, from, until)))
          case ProtoType.Bytes => budget.consume(1L).map(_ => Json.fromString(base64(bytes, from, until)))
          case named @ ProtoType.Named(_) if field.label == ProtoLabel.Repeated && isPackable(file, named) =>
            packed(file, field, bytes, from, until, budget)
          case ProtoType.Named(reference) =>
            budget.consume(1L).flatMap { _ =>
              if depth >= MaxMessageDepth then
                Left(
                  s"the record nests messages more than $MaxMessageDepth levels deep, which exceeds KUI's " +
                    "Protobuf recursion limit"
                )
              else
                resolve(file, field, reference) match {
                  case Right(nested) =>
                    decodeMessageSlices(file, nested, bytes, List((from, until)), depth + 1, budget)
                  case Left(problem) => Left(problem)
                }
            }
          case scalar if field.label == ProtoLabel.Repeated && scalar.isPackable =>
            packed(file, field, bytes, from, until, budget)
          case _ =>
            // A single scalar arriving length-delimited is a packed run of one, which is legal.
            packed(file, field, bytes, from, until, budget).map(array =>
              array.asArray.flatMap(_.headOption).getOrElse(array)
            )
        }

      case None =>
        // Nothing says what these bytes are. Valid UTF-8 is overwhelmingly likely to be the string it looks
        // like; anything else is shown as base64, which at least lets someone copy it out.
        budget
          .consume(1L)
          .map(_ => Json.fromString(printable(bytes, from, until).getOrElse(base64(bytes, from, until))))
    }

  private def enumType(file: ProtoFile, reference: String): Option[ProtoEnum] =
    file.enumByReference(reference)

  private def isPackable(file: ProtoFile, fieldType: ProtoType): Boolean = fieldType match {
    case ProtoType.Named(reference) => enumType(file, reference).isDefined
    case scalar => scalar.isPackable
  }

  /** A packed repeated field: values of one type, one after another, with no tags between them. */
  private def packed(
      file: ProtoFile,
      field: ProtoField,
      bytes: Array[Byte],
      from: Int,
      until: Int,
      budget: ElementBudget
  ): Either[String, Json] =
    if from >= until then budget.consume(1L).map(_ => Json.arr())
    else {
      val builder = Vector.newBuilder[Json]

      @tailrec
      def loop(offset: Int): Either[String, Json] =
        if offset >= until then Right(Json.fromValues(builder.result()))
        else
          budget.consume(1L) match {
            case Left(problem) => Left(problem)
            case Right(()) =>
              packedOne(file, field, bytes, offset, until) match {
                case Left(problem) => Left(problem)
                case Right((value, next)) =>
                  val _ = builder += value
                  loop(next)
              }
          }

      loop(from)
    }

  private def packedOne(
      file: ProtoFile,
      field: ProtoField,
      bytes: Array[Byte],
      offset: Int,
      until: Int
  ): Either[String, (Json, Int)] =
    field.fieldType match {
      case ProtoType.Fixed32 | ProtoType.SFixed32 | ProtoType.Float =>
        readFixed32(bytes, offset, until).map((raw, next) => (fixed32As(Some(field), raw), next))
      case ProtoType.Fixed64 | ProtoType.SFixed64 | ProtoType.Double =>
        readFixed64(bytes, offset, until).map((raw, next) => (fixed64As(Some(field), raw), next))
      case _ =>
        readVarint(bytes, offset, until).map((raw, next) => (varintAs(file, Some(field), raw), next))
    }

  /** A varint's value, read as the declared type says to read it.
    *
    * The three integer families differ only here, and getting it wrong is silent: a `sint32` read as an
    * `int32` shows -1 as 4294967295, which looks like data rather than like a bug.
    */
  private def varintAs(file: ProtoFile, declared: Option[ProtoField], raw: Long): Json =
    declared.map(_.fieldType) match {
      case Some(ProtoType.Bool) => Json.fromBoolean(raw != 0L)
      case Some(ProtoType.SInt32) | Some(ProtoType.SInt64) => longJson(zigZag(raw))
      case Some(ProtoType.Int32) | Some(ProtoType.SFixed32) => Json.fromInt(raw.toInt)
      case Some(ProtoType.UInt32) => Json.fromLong(raw & 0xffffffffL)
      case Some(ProtoType.Int64) | Some(ProtoType.SFixed64) => longJson(raw)
      case Some(ProtoType.UInt64) => unsignedJson(raw)
      case Some(ProtoType.Named(reference)) =>
        // An enum, or a message field carrying a varint, which can only mean the record and the schema
        // disagree. The enum case is the real one and is named; the other renders as a number.
        enumType(file, reference)
          .flatMap(_.values.get(raw.toInt))
          .map(Json.fromString)
          .getOrElse(longJson(raw))
      case _ => longJson(raw)
    }

  private def fixed64As(declared: Option[ProtoField], raw: Long): Json =
    declared.map(_.fieldType) match {
      case Some(ProtoType.Double) => doubleJson(java.lang.Double.longBitsToDouble(raw))
      case Some(ProtoType.SFixed64) => longJson(raw)
      case Some(ProtoType.Fixed64) => unsignedJson(raw)
      case _ => unsignedJson(raw)
    }

  private def fixed32As(declared: Option[ProtoField], raw: Int): Json =
    declared.map(_.fieldType) match {
      case Some(ProtoType.Float) => doubleJson(java.lang.Float.intBitsToFloat(raw).toDouble)
      case Some(ProtoType.SFixed32) => Json.fromInt(raw)
      case Some(ProtoType.Fixed32) => Json.fromLong(raw & 0xffffffffL)
      case _ => Json.fromLong(raw & 0xffffffffL)
    }

  /** 64-bit integers as strings, which is Protobuf's canonical JSON mapping.
    *
    * A JSON number is a double to most readers, and a double cannot hold every `int64`: an order id of
    * 9007199254740993 would render as ...92, which is a wrong value shown with no warning. A quoted string is
    * exact and is what every other Protobuf tool prints.
    */
  private def longJson(value: Long): Json = Json.fromString(value.toString)

  private def unsignedJson(value: Long): Json = Json.fromString(java.lang.Long.toUnsignedString(value))

  /** A floating-point value, with the two non-finite cases spelled as the canonical mapping spells them —
    * JSON has no literal for either, and dropping them would turn a real value into an absent field.
    */
  private def doubleJson(value: Double): Json =
    if value.isNaN then Json.fromString("NaN")
    else if value.isPosInfinity then Json.fromString("Infinity")
    else if value.isNegInfinity then Json.fromString("-Infinity")
    else Json.fromDoubleOrString(value)

  /** ZigZag: how `sint32` and `sint64` encode negative numbers compactly. */
  private def zigZag(raw: Long): Long = (raw >>> 1) ^ -(raw & 1L)

  /** References have already been bound to the lexical symbol, before deciding packability. */
  private def resolve(file: ProtoFile, field: ProtoField, reference: String): Either[String, ProtoMessage] =
    field.mapEntry
      .orElse(file.messageByReference(reference))
      .toRight(unresolved(file, field, reference))

  private def unresolved(file: ProtoFile, field: ProtoField, reference: String): String =
    if file.imports.nonEmpty then
      s"field '${field.name}' has type '$reference', which this schema imports from " +
        s"${file.imports.mkString(", ")}. KUI decodes a Protobuf schema on its own and does not follow a " +
        "schema's references yet, so a message using an imported type cannot be decoded"
    else
      s"field '${field.name}' has type '$reference', and the schema does not declare it. The registry " +
        "returned a schema that is not self-contained"

  /** A varint, and the offset after it.
    *
    * Ten bytes is the maximum: a 64-bit value in seven-bit groups. An eleventh continuation bit means the
    * bytes are not a varint, and saying so is better than looping until the array ends.
    */
  private def readVarint(bytes: Array[Byte], offset: Int, until: Int): Either[String, (Long, Int)] = {
    @tailrec
    def loop(index: Int, shift: Int, acc: Long): Either[String, (Long, Int)] =
      if index >= until then
        Left("the record ends in the middle of a number; it is truncated or is not Protobuf")
      else if shift >= 70 || (shift == 63 && (bytes(index) & 0xfe) != 0) then
        Left("the record contains a ten-byte number that never ends; these bytes are not Protobuf")
      else {
        val byte = bytes(index)
        val next = acc | ((byte & 0x7fL) << shift)
        if (byte & 0x80) == 0 then Right((next, index + 1))
        else loop(index + 1, shift + 7, next)
      }

    loop(offset, 0, 0L)
  }

  /** A 32-bit little-endian fixed-width value, and the offset after it. */
  private def readFixed32(bytes: Array[Byte], offset: Int, until: Int): Either[String, (Int, Int)] =
    if 4 > until - offset then
      Left("the record ends in the middle of a 4-byte value; it is truncated or is not Protobuf")
    else {
      val value =
        (bytes(offset) & 0xff) |
          ((bytes(offset + 1) & 0xff) << 8) |
          ((bytes(offset + 2) & 0xff) << 16) |
          ((bytes(offset + 3) & 0xff) << 24)
      Right((value, offset + 4))
    }

  /** A 64-bit little-endian fixed-width value, and the offset after it. */
  private def readFixed64(bytes: Array[Byte], offset: Int, until: Int): Either[String, (Long, Int)] =
    if 8 > until - offset then
      Left("the record ends in the middle of a 8-byte value; it is truncated or is not Protobuf")
    else {
      val value =
        (bytes(offset) & 0xffL) |
          ((bytes(offset + 1) & 0xffL) << 8) |
          ((bytes(offset + 2) & 0xffL) << 16) |
          ((bytes(offset + 3) & 0xffL) << 24) |
          ((bytes(offset + 4) & 0xffL) << 32) |
          ((bytes(offset + 5) & 0xffL) << 40) |
          ((bytes(offset + 6) & 0xffL) << 48) |
          ((bytes(offset + 7) & 0xffL) << 56)
      Right((value, offset + 8))
    }

  private def text(bytes: Array[Byte], from: Int, until: Int): String =
    new String(bytes, from, until - from, StandardCharsets.UTF_8)

  private def base64(bytes: Array[Byte], from: Int, until: Int): String =
    if from >= until then ""
    else {
      val encoded = Base64.getEncoder.encode(ByteBuffer.wrap(bytes, from, until - from))
      if encoded.hasArray then
        new String(
          encoded.array(),
          encoded.arrayOffset() + encoded.position(),
          encoded.remaining(),
          StandardCharsets.ISO_8859_1
        )
      else {
        val out = new Array[Byte](encoded.remaining())
        val _ = encoded.get(out)
        new String(out, StandardCharsets.ISO_8859_1)
      }
    }

  /** The bytes as text, when they are text: valid UTF-8 with no control characters in it.
    *
    * The control-character test is what stops a nested message from being shown as mojibake — a message's
    * encoding starts with a small tag byte, which decodes to a control character, so this rejects almost
    * every non-string run while accepting almost every real string.
    */
  private def printable(bytes: Array[Byte], from: Int, until: Int): Option[String] =
    Payloads.asPrintableTextSlice(bytes, from, until - from)

  /** Cumulative decoded element/field budget for a single Protobuf payload.
    *
    * Strictly confined to a single synchronous decode invocation, so plain JDK 21 loads/stores (`getPlain` /
    * `setPlain`) avoid per-element volatile barriers while preserving `.scalafix-pure.conf` compliance.
    */
  final private class ElementBudget(maxElements: Long) {
    private val count = new AtomicLong(0L)

    def consume(elements: Long = 1L): Either[String, Unit] = {
      val prev = count.getPlain
      if maxElements < 0L || elements > maxElements - prev then
        Left(s"Protobuf payload exceeded the $maxElements-element decoding limit")
      else {
        count.setPlain(prev + elements)
        Right(())
      }
    }
  }

  final private class DecodeLimitExceeded(reason: String) extends RuntimeException(reason) with NoStackTrace

  /** `Appendable` overrides communicate abort by throwing; the exception is private to this object and caught
    * immediately in `boundedAppend` and turned into `Left(...)`.
    */
  private def failLimit(reason: String): Nothing =
    // scalafix:off DisableSyntax.throw
    throw new DecodeLimitExceeded(reason)
    // scalafix:on DisableSyntax.throw

  /** Pretty-prints `json` with `Printer.spaces2` into a UTF-8 byte-bounded `Appendable` so small deeply
    * nested Protobuf payloads cannot amplify into unbounded JSON strings on the heap.
    */
  private def renderJsonBounded(json: Json, maxDecodedBytes: Int): Either[String, String] =
    boundedAppend(maxDecodedBytes)(out => Printer.spaces2.unsafePrintToAppendable(json, out))

  private[confluent] def boundedAppend(maxDecodedBytes: Int)(
      write: Appendable => Unit
  ): Either[String, String] =
    if maxDecodedBytes < 0 then Left(s"Protobuf decoded JSON exceeded the $maxDecodedBytes-byte output limit")
    else
      try {
        val out = new BoundedAppendable(maxDecodedBytes)
        write(out)
        Right(out.result)
      } catch {
        case limit: DecodeLimitExceeded => Left(limit.getMessage)
      }

  final private class BoundedAppendable(maxBytes: Int) extends Appendable {
    private val sb = new java.lang.StringBuilder(math.min(256, math.max(0, maxBytes)))
    private val byteCount = new AtomicLong(0L)
    private val pendingHighSurrogate = new AtomicBoolean(false)

    private def failOutputLimit(): Nothing =
      failLimit(s"Protobuf decoded JSON exceeded the $maxBytes-byte output limit")

    private def accountChar(ch: Char): Unit = {
      val wasHigh = pendingHighSurrogate.getPlain
      val delta =
        if !wasHigh && ch < 0x80 then 1L
        else if wasHigh then {
          if Character.isLowSurrogate(ch) then {
            pendingHighSurrogate.setPlain(false)
            1L
          } else if ch < 0x80 then {
            pendingHighSurrogate.setPlain(false)
            1L
          } else if ch < 0x800 then {
            pendingHighSurrogate.setPlain(false)
            2L
          } else if Character.isHighSurrogate(ch) then 3L
          else {
            pendingHighSurrogate.setPlain(false)
            3L
          }
        } else if ch < 0x800 then 2L
        else if Character.isHighSurrogate(ch) then {
          pendingHighSurrogate.setPlain(true)
          3L
        } else 3L

      val prev = byteCount.getPlain
      if delta > maxBytes.toLong - prev then failOutputLimit()
      byteCount.setPlain(prev + delta)
    }

    @tailrec
    private def accountRange(
        csq: CharSequence,
        index: Int,
        end: Int,
        accBytes: Long,
        wasHigh: Boolean
    ): Unit =
      if index >= end then {
        byteCount.setPlain(accBytes)
        if wasHigh != pendingHighSurrogate.getPlain then pendingHighSurrogate.setPlain(wasHigh)
      } else {
        val ch = csq.charAt(index)
        if !wasHigh && ch < 0x80 then {
          val nextBytes = accBytes + 1L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = false)
        } else if wasHigh && Character.isLowSurrogate(ch) then {
          val nextBytes = accBytes + 1L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = false)
        } else if ch < 0x80 then {
          val nextBytes = accBytes + 1L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = false)
        } else if ch < 0x800 then {
          val nextBytes = accBytes + 2L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = false)
        } else if Character.isHighSurrogate(ch) then {
          val nextBytes = accBytes + 3L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = true)
        } else {
          val nextBytes = accBytes + 3L
          if nextBytes > maxBytes.toLong then failOutputLimit()
          accountRange(csq, index + 1, end, nextBytes, wasHigh = false)
        }
      }

    override def append(c: Char): Appendable = {
      accountChar(c)
      val _ = sb.append(c)
      this
    }

    override def append(csq: CharSequence): Appendable = {
      val seq: CharSequence = if Objects.isNull(csq) then "null" else csq
      append(seq, 0, seq.length())
    }

    override def append(csq: CharSequence, start: Int, end: Int): Appendable = {
      val seq: CharSequence = if Objects.isNull(csq) then "null" else csq
      val len = end - start
      if len > 0 then {
        val current = byteCount.getPlain
        if len.toLong > maxBytes.toLong - current then failOutputLimit()
        accountRange(seq, start, end, current, pendingHighSurrogate.getPlain)
        val _ = sb.append(seq, start, end)
      }
      this
    }

    def result: String = sb.toString
  }
}
