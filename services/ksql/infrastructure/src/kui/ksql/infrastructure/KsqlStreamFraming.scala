package kui.ksql.infrastructure

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec

import fs2.{Chunk, Pipe, Pull, Stream}

import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}

/** Byte-chunk line framing for chunked ksqlDB `/query` responses with a strict per-line byte ceiling. */
private[infrastructure] object KsqlStreamFraming {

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

    def toMultiChunkLine(
        acc: Vector[Chunk.ArraySlice[Byte]],
        accLen: Int,
        tailArr: Array[Byte],
        tailStart: Int,
        tailLen: Int
    ): String = {
      val totalLen = accLen + tailLen
      if totalLen == 0 then ""
      else {
        val lastByte =
          if tailLen > 0 then tailArr(tailStart + tailLen - 1)
          else {
            val last = acc.last
            last.values(last.offset + last.length - 1)
          }
        val effectiveLen = if lastByte == '\r'.toByte then totalLen - 1 else totalLen
        if effectiveLen == 0 then ""
        else {
          val buf = new Array[Byte](effectiveLen)

          @tailrec
          def copyAcc(idx: Int, pos: Int): Int =
            if idx >= acc.size || pos >= effectiveLen then pos
            else {
              val slice = acc(idx)
              val n = math.min(slice.length, effectiveLen - pos)
              System.arraycopy(slice.values, slice.offset, buf, pos, n)
              copyAcc(idx + 1, pos + n)
            }

          val copied = copyAcc(0, 0)
          val remaining = effectiveLen - copied
          if remaining > 0 then System.arraycopy(tailArr, tailStart, buf, copied, remaining)
          new String(buf, 0, effectiveLen, StandardCharsets.UTF_8)
        }
      }
    }

    def frameTooLarge: KuiError =
      InfrastructureError.Remote(
        ErrorCode.UpstreamKsql,
        s"the ksqlDB cluster sent a query frame larger than the $maxLineBytes-byte limit KUI enforces",
        Nil
      )

    def processChunk(
        chunk: Chunk[Byte],
        acc: Vector[Chunk.ArraySlice[Byte]],
        accLen: Int,
        tail: Stream[F, Byte]
    ): Pull[F, Either[KuiError, String], Unit] =
      if chunk.isEmpty then go(tail, acc, accLen)
      else {
        val slice = chunk.toArraySlice[Byte]
        val arr = slice.values
        val end = slice.offset + slice.length
        val out = List.newBuilder[Either[KuiError, String]]

        @tailrec
        def scan(
            start: Int,
            curAcc: Vector[Chunk.ArraySlice[Byte]],
            curAccLen: Int
        ): (Vector[Chunk.ArraySlice[Byte]], Int, Boolean) =
          if start >= end then (curAcc, curAccLen, false)
          else {
            val nlPos = indexOfNewline(arr, start, end)
            if nlPos >= 0 then {
              val segLen = nlPos - start
              if curAccLen.toLong + segLen.toLong > maxBytes then {
                val _ = out += Left(frameTooLarge)
                (Vector.empty, 0, true)
              } else {
                val line =
                  if curAccLen == 0 then toSingleSliceLine(arr, start, segLen)
                  else toMultiChunkLine(curAcc, curAccLen, arr, start, segLen)
                val _ = out += Right(line)
                scan(nlPos + 1, Vector.empty, 0)
              }
            } else {
              val remLen = end - start
              val nextLen = curAccLen.toLong + remLen.toLong
              if nextLen > maxBytes then {
                val _ = out += Left(frameTooLarge)
                (Vector.empty, 0, true)
              } else (curAcc :+ Chunk.ArraySlice(arr, start, remLen), nextLen.toInt, false)
            }
          }

        val scanned = scan(slice.offset, acc, accLen)
        val lines = out.result()
        val overflowed = scanned._3
        if lines.isEmpty then if overflowed then Pull.done else go(tail, scanned._1, scanned._2)
        else if overflowed then Pull.output(Chunk.from(lines))
        else Pull.output(Chunk.from(lines)) >> go(tail, scanned._1, scanned._2)
      }

    def go(
        stream: Stream[F, Byte],
        acc: Vector[Chunk.ArraySlice[Byte]],
        accLen: Int
    ): Pull[F, Either[KuiError, String], Unit] =
      stream.pull.uncons.flatMap {
        case None =>
          if accLen == 0 then Pull.done
          else if acc.size == 1 then {
            val slice = acc.head
            Pull.output1(Right(toSingleSliceLine(slice.values, slice.offset, slice.length)))
          } else Pull.output1(Right(toMultiChunkLine(acc, accLen, Array.emptyByteArray, 0, 0)))
        case Some((chunk, tail)) =>
          processChunk(chunk, acc, accLen, tail)
      }

    in => go(in, Vector.empty, 0).stream
  }
}
