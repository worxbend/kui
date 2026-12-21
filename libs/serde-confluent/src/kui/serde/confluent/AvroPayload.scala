package kui.serde.confluent

import java.io.{ByteArrayOutputStream, EOFException, OutputStream}
import java.nio.charset.StandardCharsets
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

import scala.annotation.tailrec
import scala.util.control.{NoStackTrace, NonFatal}
import scala.util.matching.Regex

import org.apache.avro.Schema
import org.apache.avro.generic.{GenericData, GenericDatumReader, GenericDatumWriter}
import org.apache.avro.io.{
  BinaryDecoder,
  Decoder,
  DecoderFactory,
  EncoderFactory,
  JsonEncoder,
  ResolvingDecoder
}

/** Avro binary to JSON text and back, against a schema the registry supplied.
  *
  * Pure functions over a parsed schema and some bytes. No effect, no registry, no cache: everything about
  * *which* schema applies is decided by the caller, so this file is a codec and can be tested as one.
  *
  * ==Why Apache Avro and not Confluent's serializer==
  *
  * `io.confluent:kafka-avro-serializer` would do this too, and what it adds on top of the Avro library is a
  * registry client and a schema cache. KUI has to own both of those anyway — the client so that the registry
  * gets `libs/http`'s circuit breaker and failover rather than a second, invisible retry loop, and the cache
  * so that it is one of ADR-016's two primitives and reports the same metrics as every other cache in the
  * product. What is left is `GenericDatumReader`, which is Avro's, is Apache-2.0, and is on Maven Central.
  *
  * ==On the JSON this produces==
  *
  * Avro's own JSON encoding, not a hand-rolled one. It is verbose in exactly one place: a value of a union
  * type is written as `{"string": "hello"}` rather than as `"hello"`, because a union is genuinely ambiguous
  * without the branch name and Avro will not guess. That is the same text every other Avro tool prints, which
  * matters more than brevity — an operator comparing KUI's output with `avro-tools` or with Kafbat should see
  * the same characters.
  */
object AvroPayload {

  /** Maximum size of decoded Avro JSON output (and encoded Avro binary output), bounding heap growth from
    * small payloads that expand dramatically when rendered as JSON.
    */
  val MaxDecodedJsonBytes: Int = 16 * 1024 * 1024

  /** Maximum cumulative number of elements across all arrays and maps in a single Avro datum. Prevents
    * zero-byte-element schemas (such as `{"type":"array","items":"null"}`) from turning a 5-byte varint into
    * tens of millions of heap allocations before JSON encoding even begins.
    */
  val MaxCollectionElements: Long = 1_000_000L

  /** Maximum nesting depth of recursive Avro `GenericDatumReader.read` calls in a single payload. Prevents
    * small recursive records (1 byte per nesting level) from overflowing the JVM call stack with an uncaught
    * `StackOverflowError`.
    */
  val MaxRecursionDepth: Int = 100

  private val MaxInitialOutputBytes: Int = 64 * 1024

  /** Parses schema text into the form the codec needs.
    *
    * Separate from decoding because parsing is the expensive half and the result is reusable: one schema
    * covers every record a producer wrote with it, and a page of five hundred records must parse it once. The
    * caller holds the parsed schemas; this function only makes them.
    */
  def parse(definition: String): Either[String, Schema] =
    try Right(new Schema.Parser().parse(definition))
    catch {
      case NonFatal(failure) =>
        Left(s"the registry's Avro schema could not be parsed: ${message(failure)}")
    }

  /** Avro binary to Avro JSON.
    *
    * The writer's schema is used as the reader's schema as well. That is correct for the registry case and
    * only for it: the bytes carry the id of the schema they were written with, so the exact writer schema is
    * always available, and schema *resolution* — reading old bytes through a newer reader schema — is a
    * producer/consumer concern that a viewer has no reason to impose.
    */
  def decode(schema: Schema, body: Array[Byte]): Either[String, String] =
    decodeBounded(schema, body, MaxDecodedJsonBytes, MaxCollectionElements, MaxRecursionDepth)

  // scalafix:off DisableSyntax.null
  //
  // Avro's reader and writer factories take a *reuse* argument: an object to decode into, or an encoder to
  // recycle, so that a hot loop allocates nothing. `null` is how that API spells "allocate a fresh one",
  // and there is no overload that omits it. Wrapping it in an `Option` would not remove the `null` - it
  // would only move it one line further from the call that needs it - so the ban is lifted for exactly
  // these arguments and turned back on immediately below.
  private[confluent] def decodeBounded(
      schema: Schema,
      body: Array[Byte],
      maxDecodedBytes: Int,
      maxCollectionElements: Long,
      maxDepth: Int = MaxRecursionDepth
  ): Either[String, String] =
    try {
      val reader = new BoundedGenericDatumReader(schema, maxCollectionElements, maxDepth)
      val decoder = DecoderFactory.get().binaryDecoder(body, null)
      val datum = reader.read(null, decoder)
      val out =
        new BoundedByteArrayOutputStream(initialOutputSize(body.length), maxDecodedBytes, "decoded JSON")
      val encoder = EncoderFactory.get().jsonEncoder(schema, out)
      val writer = new GenericDatumWriter[Object](schema)
      writer.write(datum, encoder)
      encoder.flush()
      Right(out.toString(StandardCharsets.UTF_8))
    } catch {
      case limit: DecodeLimitExceeded => Left(limit.getMessage)
      case NonFatal(failure) => Left(decodeFailure(failure))
    }

  /** Pre-compiled decoder state cached alongside a parsed Avro schema.
    *
    * Avro's `JsonEncoder` compiles a `JsonGrammarGenerator` grammar and allocates a Jackson `JsonFactory` on
    * construction, which dominates per-record cost if rebuilt for every message on a browse page. Sharing one
    * immutable `GenericDatumWriter` and pooling a bounded number of `(BoundedGenericDatumReader,
    * BinaryDecoder, JsonEncoder)` slots avoids recompiling the grammar while keeping concurrent decodes
    * isolated. Slots are only returned to the pool after `flush()` succeeds and both buffers are
    * unconditionally detached so a malformed payload can never poison a reused encoder and idle slots never
    * pin input or JSON buffers on the heap.
    */
  final private[confluent] class Compiled(
      schema: Schema,
      maxDecodedBytes: Int = MaxDecodedJsonBytes,
      maxCollectionElements: Long = MaxCollectionElements,
      maxDepth: Int = MaxRecursionDepth
  ) {
    private val writer = new GenericDatumWriter[Object](schema)
    private val pool = new ArrayBlockingQueue[DecodeSlot](SlotPoolCapacity)

    def decode(bytes: Array[Byte], offset: Int, length: Int): Either[String, String] =
      try {
        val out =
          new BoundedByteArrayOutputStream(initialOutputSize(length), maxDecodedBytes, "decoded JSON")
        val slot = Option(pool.poll()) match {
          case Some(existing) =>
            val decoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, existing.binaryDecoder)
            val encoder = existing.jsonEncoder.configure(out)
            if (decoder eq existing.binaryDecoder) && (encoder eq existing.jsonEncoder) then existing
            else DecodeSlot(existing.reader, decoder, encoder)
          case None =>
            DecodeSlot(
              reader = new BoundedGenericDatumReader(schema, maxCollectionElements, maxDepth),
              binaryDecoder = DecoderFactory.get().binaryDecoder(bytes, offset, length, null),
              jsonEncoder = EncoderFactory.get().jsonEncoder(schema, out)
            )
        }
        val datum = slot.reader.read(null, slot.binaryDecoder)
        writer.write(datum, slot.jsonEncoder)
        slot.jsonEncoder.flush()
        val result = out.toString(StandardCharsets.UTF_8)
        // Unconditionally detach caller input bytes and per-call output stream before returning the
        // slot to the pool so idle slots never pin payload or JSON buffers on the heap.
        val _ = DecoderFactory.get().binaryDecoder(Array.emptyByteArray, 0, 0, slot.binaryDecoder)
        val _ = slot.jsonEncoder.configure(OutputStream.nullOutputStream())
        val _ = pool.offer(slot)
        Right(result)
      } catch {
        case limit: DecodeLimitExceeded => Left(limit.getMessage)
        case NonFatal(failure) => Left(decodeFailure(failure))
      }

    private[confluent] def peekSlotForTest: Option[(BinaryDecoder, JsonEncoder)] =
      Option(pool.peek()).map(slot => (slot.binaryDecoder, slot.jsonEncoder))
  }

  private[confluent] def compile(schema: Schema): Compiled = new Compiled(schema)

  private[confluent] def compileBounded(
      schema: Schema,
      maxDecodedBytes: Int,
      maxCollectionElements: Long,
      maxDepth: Int = MaxRecursionDepth
  ): Compiled =
    new Compiled(schema, maxDecodedBytes, maxCollectionElements, maxDepth)

  final private case class DecodeSlot(
      reader: BoundedGenericDatumReader,
      binaryDecoder: BinaryDecoder,
      jsonEncoder: JsonEncoder
  )

  private val SlotPoolCapacity: Int =
    math.max(4, math.min(32, Runtime.getRuntime.availableProcessors * 2))

  private def initialOutputSize(inputLength: Int): Int =
    math.max(64, math.min(inputLength.toLong * 2L, MaxInitialOutputBytes.toLong).toInt)

  private def decodeFailure(failure: Throwable): String =
    "these bytes do not match the schema the record says wrote them " +
      s"(schema id in the record, Avro's complaint: ${message(failure)})"

  /** Avro JSON to Avro binary, for the produce form.
    *
    * The input is Avro's JSON encoding, which is what [[decode]] emits — so "copy a record, change a field,
    * send it" works, and that round trip is the single most common thing anyone does with a produce form.
    */
  def encode(schema: Schema, json: String): Either[String, Array[Byte]] =
    encodeBounded(schema, json, MaxDecodedJsonBytes, MaxCollectionElements, MaxRecursionDepth)

  private[confluent] def encodeBounded(
      schema: Schema,
      json: String,
      maxEncodedBytes: Int,
      maxCollectionElements: Long,
      maxDepth: Int = MaxRecursionDepth
  ): Either[String, Array[Byte]] =
    JsonSchemaPayload.validateJsonInput(json).flatMap { _ =>
      try {
        val reader = new BoundedGenericDatumReader(schema, maxCollectionElements, maxDepth)
        val decoder = DecoderFactory.get().jsonDecoder(schema, json)
        val datum = reader.read(null, decoder)
        val out =
          new BoundedByteArrayOutputStream(initialOutputSize(json.length), maxEncodedBytes, "encoded payload")
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        val writer = new GenericDatumWriter[Object](schema)
        writer.write(datum, encoder)
        encoder.flush()
        Right(out.toByteArray)
      } catch {
        case limit: DecodeLimitExceeded => Left(limit.getMessage)
        case NonFatal(failure) =>
          Left(
            "this does not match the topic's Avro schema. Note that Avro's JSON encoding names the branch " +
              "of a union explicitly - a nullable string is `{\"string\": \"hello\"}` or `null`, not " +
              s"`\"hello\"`. Avro's complaint: ${sanitizeEncodeComplaint(failure)}"
          )
      }
    }

  /** Shared `GenericData` with Avro's fast-reader path disabled so `BoundedGenericDatumReader`'s `readArray`
    * and `readMap` bounds cannot be bypassed even when `-Dorg.apache.avro.fastread=true` is set on the JVM.
    */
  private val NoFastReadData: GenericData = new GenericData {
    override def isFastReaderEnabled(): Boolean = false
  }

  final private class DecodeLimitExceeded(reason: String) extends RuntimeException(reason) with NoStackTrace

  /** Java overrides (`OutputStream.write`, `GenericDatumReader.readArray`/`readMap`) communicate abort by
    * throwing; every throw is private to this object and caught immediately in `decode`/`Compiled.decode`
    * /`encode` and turned into `Left(...)`.
    */
  private def failLimit(reason: String): Nothing =
    // scalafix:off DisableSyntax.throw
    throw new DecodeLimitExceeded(reason)
    // scalafix:on DisableSyntax.throw

  private def failEof(reason: String): Nothing =
    // scalafix:off DisableSyntax.throw
    throw new EOFException(reason)
    // scalafix:on DisableSyntax.throw

  final private class BoundedByteArrayOutputStream(initialSize: Int, maxBytes: Int, kind: String)
      extends ByteArrayOutputStream(math.max(1, math.min(initialSize, math.max(1, maxBytes)))) {

    override def write(b: Int): Unit = {
      if size().toLong + 1L > maxBytes.toLong then
        failLimit(s"Avro $kind exceeded the $maxBytes-byte output limit")
      super.write(b)
    }

    override def write(b: Array[Byte], off: Int, len: Int): Unit = {
      if len > 0 && size().toLong + len.toLong > maxBytes.toLong then
        failLimit(s"Avro $kind exceeded the $maxBytes-byte output limit")
      super.write(b, off, len)
    }
  }

  /** `GenericDatumReader` enforcing both a cumulative element budget across all arrays and maps and a
    * recursion nesting depth limit in one `read` invocation, preventing small payloads with zero-byte
    * elements or deeply recursive schemas from exhausting heap or call stack.
    */
  final private class BoundedGenericDatumReader(
      schema: Schema,
      maxElements: Long,
      maxDepth: Int = MaxRecursionDepth
  ) extends GenericDatumReader[Object](schema, schema, NoFastReadData) {

    private val elementsRead = new AtomicLong(0L)
    private val currentDepth = new AtomicInteger(0)

    override def read(reuse: Object, in: Decoder): Object = {
      elementsRead.set(0L)
      currentDepth.set(0)
      super.read(reuse, in)
    }

    override protected def read(old: Object, expected: Schema, in: ResolvingDecoder): Object = {
      val depth = currentDepth.incrementAndGet()
      try {
        if depth > maxDepth then failLimit(s"Avro payload exceeded the $maxDepth-level nesting limit")
        super.read(old, expected, in)
      } finally {
        val _ = currentDepth.decrementAndGet()
      }
    }

    private def recordElements(count: Long): Unit = {
      if count < 0L then failLimit(s"Avro payload declared negative collection size $count")
      val prev = elementsRead.get()
      if count > maxElements - prev then
        failLimit(s"Avro payload exceeded the $maxElements-element collection limit")
      elementsRead.set(prev + count)
    }

    private def ensureAvailableMapBytes(in: Decoder, count: Long, valueType: Schema): Unit = {
      GenericDatumReader.ensureAvailableCollectionBytes(in, count, valueType)
      val remaining = in.remainingBytes()
      if remaining >= 0 && count > remaining.toLong then
        failEof(s"map declares $count entries but only $remaining bytes remain in payload")
    }

    override protected def readArray(old: Object, expected: Schema, in: ResolvingDecoder): Object = {
      val expectedType = expected.getElementType
      val initial = in.readArrayStart()
      if initial > 0L then {
        recordElements(initial)
        GenericDatumReader.ensureAvailableCollectionBytes(in, initial, expectedType)
        val array = newArray(old, GenericDatumReader.initialCollectionCapacity(initial), expected)

        @tailrec
        def readItems(base: Long, index: Long, limit: Long): Unit =
          if index < limit then {
            val elem = read(peekArray(array), expectedType, in)
            addToArray(array, base + index, elem)
            readItems(base, index + 1L, limit)
          }

        @tailrec
        def readBlocks(blockSize: Long, total: Long): Unit = {
          readItems(total, 0L, blockSize)
          val next = in.arrayNext()
          if next > 0L then {
            recordElements(next)
            GenericDatumReader.ensureAvailableCollectionBytes(in, next, expectedType)
            readBlocks(next, total + blockSize)
          }
        }

        readBlocks(initial, 0L)
        array
      } else newArray(old, 0, expected)
    }

    override protected def readMap(old: Object, expected: Schema, in: ResolvingDecoder): Object = {
      val valueType = expected.getValueType
      val initial = in.readMapStart()
      if initial > 0L then {
        recordElements(initial)
        ensureAvailableMapBytes(in, initial, valueType)
        val map = newMap(old, GenericDatumReader.initialCollectionCapacity(initial))

        @tailrec
        def readEntries(index: Long, limit: Long): Unit =
          if index < limit then {
            val key = readMapKey(null, expected, in)
            val value = read(null, valueType, in)
            addToMap(map, key, value)
            readEntries(index + 1L, limit)
          }

        @tailrec
        def readBlocks(blockSize: Long): Unit = {
          readEntries(0L, blockSize)
          val next = in.mapNext()
          if next > 0L then {
            recordElements(next)
            ensureAvailableMapBytes(in, next, valueType)
            readBlocks(next)
          }
        }

        readBlocks(initial)
        map
      } else newMap(old, 0)
    }
  }

  // scalafix:on DisableSyntax.null

  private val FieldMismatchPrefix: Regex =
    """(?s)^Field "([A-Za-z0-9_.\-$]+)" content mismatch: (.*)$""".r

  private val SafeExpectedGotPattern: Regex =
    """^Expected [A-Za-z0-9_.\- ]+\. Got (?:[A-Z0-9_]+|null)$""".r

  private val SafeExpectedFieldPattern: Regex =
    """^Expected field name not found: [A-Za-z0-9_.\-$]+$""".r

  private val SafeFixedLengthPattern: Regex =
    """^(?:Incorrect length for fixed binary: expected \d+ but received \d+ bytes\.|Expected fixed length \d+, but got\s*\d+)$""".r

  /** Keeps Avro's safe structural type/field diagnostics while never reflecting raw payload tokens, enum
    * symbols, unknown union branch keys, unknown field names, or Jackson parser excerpts.
    */
  private def sanitizeEncodeComplaint(failure: Throwable): String =
    failure match {
      case _: EOFException => "unexpected end of input"
      case _ if failure.getClass.getName.startsWith("com.fasterxml.jackson.") =>
        "a JSON value is malformed or out of range for the expected Avro type"
      case _ =>
        @tailrec
        def peel(text: String, prefix: String): String =
          text match {
            case FieldMismatchPrefix(field, rest) =>
              peel(rest.trim, s"""${prefix}Field "$field" content mismatch: """)
            case inner =>
              val sanitized =
                if inner.startsWith("Unknown union branch ") then "Unknown union branch"
                else if inner.startsWith("Unknown symbol in enum ") then "Unknown symbol in enum"
                else if inner.startsWith("Unknown fields:") then "Unknown fields in input object"
                else if SafeExpectedGotPattern.matches(inner) ||
                  SafeExpectedFieldPattern.matches(inner) ||
                  SafeFixedLengthPattern.matches(inner)
                then inner
                else failure.getClass.getSimpleName
              s"$prefix$sanitized"
          }

        peel(Option(failure.getMessage).map(_.trim).getOrElse(""), "")
    }

  /** An exception's message, or its class when it has none.
    *
    * Never the stack trace and never the payload: `DeserializeFailure.cause` is display text and follows
    * `KuiError`'s rule, and an Avro failure's message can already be long.
    */
  private def message(failure: Throwable): String =
    Option(failure.getMessage).filter(_.nonEmpty).getOrElse(failure.getClass.getSimpleName)
}
