package kui.ksql.infrastructure

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec

import fs2.{Chunk, Pipe, Pull, Stream}

import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}

/** Byte-chunk line framing for chunked ksqlDB `/query` responses with a strict per-line byte ceiling. */
private[infrastructure] object KsqlStreamFraming {

  private val InitialBufferCapacity: Int = 256
  private val ShrinkThresholdBytes: Int = 64 * 1024

  /** Flat growable byte buffer capped at `maxLineBytes`. Allocated per stream run inside `Stream.suspend` so
    * split or 1-byte chunks never amplify heap via per-chunk slice wrappers or retain full upstream socket
    * buffers while awaiting a newline.
    */
  final private class LineBuffer(maxLineBytes: Int) {
    private var buf: Array[Byte] = Array.emptyByteArray
    private var len: Int = 0

    def length: Int = len

    def append(src: Array[Byte], offset: Int, count: Int): Unit =
      if count > 0 then {
        val required = len + count
        if required > buf.length then grow(required)
        System.arraycopy(src, offset, buf, len, count)
        len = required
      }

    def finishLine(tailArr: Array[Byte], tailStart: Int, tailLen: Int): String = {
      if tailLen > 0 then append(tailArr, tailStart, tailLen)
      val effectiveLen = if len > 0 && buf(len - 1) == '\r'.toByte then len - 1 else len
      val line =
        if effectiveLen == 0 then ""
        else new String(buf, 0, effectiveLen, StandardCharsets.UTF_8)
      len = 0
      if buf.length > ShrinkThresholdBytes then buf = Array.emptyByteArray
      line
    }

    def finishAndRelease(): String = {
      val effectiveLen = if len > 0 && buf(len - 1) == '\r'.toByte then len - 1 else len
      val line =
        if effectiveLen == 0 then ""
        else new String(buf, 0, effectiveLen, StandardCharsets.UTF_8)
      clearAndRelease()
      line
    }

    def clearAndRelease(): Unit = {
      len = 0
      buf = Array.emptyByteArray
    }

    private def grow(required: Int): Unit = {
      val startCap = math.max(buf.length, math.min(InitialBufferCapacity, maxLineBytes))

      @tailrec
      def nextCapacity(current: Long): Int =
        if current >= required.toLong then current.toInt
        else nextCapacity(math.min(current * 2L, maxLineBytes.toLong))

      val newCap = nextCapacity(startCap.toLong)
      val next = new Array[Byte](newCap)
      if len > 0 then System.arraycopy(buf, 0, next, 0, len)
      buf = next
    }
  }

  /** Splits an upstream byte stream into UTF-8 lines while enforcing a strict per-line byte ceiling so a
    * hostile or newline-free upstream cannot exhaust JVM heap.
    */
  def boundedLines[F[_]](
      maxLineBytes: Int
  ): Pipe[F, Byte, Either[KuiError, String]] = {
    require(maxLineBytes > 0, "maxLineBytes must be positive")
    val maxBytes = maxLineBytes.toLong

    @tailrec
    def indexOfNewline(arr: Array[Byte], idx: Int, end: Int): Int =
      if idx >= end then -1
      else if arr(idx) == '\n'.toByte then idx
      else indexOfNewline(arr, idx + 1, end)

    def toSingleSliceLine(arr: Array[Byte], start: Int, len: Int): String =
      if len == 0 then ""
      else {
        val effectiveLen = if arr(start + len - 1) == '\r'.toByte then len - 1 else len
        if effectiveLen == 0 then ""
        else new String(arr, start, effectiveLen, StandardCharsets.UTF_8)
      }

    def frameTooLarge: KuiError =
      InfrastructureError.Remote(
        ErrorCode.UpstreamKsql,
        s"the ksqlDB cluster sent a query frame larger than the $maxLineBytes-byte limit KUI enforces",
        Nil
      )

    def processChunk(
        chunk: Chunk[Byte],
        acc: LineBuffer,
        tail: Stream[F, Byte]
    ): Pull[F, Either[KuiError, String], Unit] =
      if chunk.isEmpty then go(tail, acc)
      else {
        val slice = chunk.toArraySlice[Byte]
        val arr = slice.values
        val end = slice.offset + slice.length
        val out = List.newBuilder[Either[KuiError, String]]

        @tailrec
        def scan(start: Int): Boolean =
          if start >= end then false
          else {
            val nlPos = indexOfNewline(arr, start, end)
            if nlPos >= 0 then {
              val segLen = nlPos - start
              if acc.length.toLong + segLen.toLong > maxBytes then {
                acc.clearAndRelease()
                val _ = out += Left(frameTooLarge)
                true
              } else {
                val line =
                  if acc.length == 0 then toSingleSliceLine(arr, start, segLen)
                  else acc.finishLine(arr, start, segLen)
                val _ = out += Right(line)
                scan(nlPos + 1)
              }
            } else {
              val remLen = end - start
              if acc.length.toLong + remLen.toLong > maxBytes then {
                acc.clearAndRelease()
                val _ = out += Left(frameTooLarge)
                true
              } else {
                acc.append(arr, start, remLen)
                false
              }
            }
          }

        val overflowed = scan(slice.offset)
        val lines = out.result()
        if lines.isEmpty then if overflowed then Pull.done else go(tail, acc)
        else if overflowed then Pull.output(Chunk.from(lines))
        else Pull.output(Chunk.from(lines)) >> go(tail, acc)
      }

    def go(
        stream: Stream[F, Byte],
        acc: LineBuffer
    ): Pull[F, Either[KuiError, String], Unit] =
      stream.pull.uncons.flatMap {
        case None =>
          if acc.length == 0 then {
            acc.clearAndRelease()
            Pull.done
          } else Pull.output1(Right(acc.finishAndRelease()))
        case Some((chunk, tail)) =>
          processChunk(chunk, acc, tail)
      }

    in =>
      Stream.suspend {
        val acc = new LineBuffer(maxLineBytes)
        go(in, acc).stream
      }
  }
}
