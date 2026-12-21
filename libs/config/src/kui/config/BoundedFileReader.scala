package kui.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.util.Using
import scala.util.control.NonFatal

/** Reads a regular UTF-8 file up to an explicit byte bound using `Using.resource`, preventing oversized or
  * special files from exhausting heap or blocking startup and avoiding exception masking if closing fails.
  */
private[config] object BoundedFileReader {

  enum Failure {
    case NotFound
    case NotRegularFile
    case TooLarge(size: Option[Long], limit: Long)
    case IoError(cause: Throwable)
  }

  /** Reads `path` as UTF-8 when it exists, resolves to a regular file (following symlinks for mounted
    * ConfigMaps and Secrets), and does not exceed `maxBytes`.
    */
  def readUtf8(path: Path, maxBytes: Long): Either[Failure, String] = {
    val limit = math.max(0L, maxBytes)
    if !Files.exists(path) then Left(Failure.NotFound)
    else if !Files.isRegularFile(path) then Left(Failure.NotRegularFile)
    else
      try {
        val size = Files.size(path)
        if size > limit then Left(Failure.TooLarge(Some(size), limit))
        else {
          val cap = math.min(limit, Int.MaxValue.toLong - 1L).toInt
          val bytes = Using.resource(Files.newInputStream(path))(_.readNBytes(cap + 1))
          if bytes.length.toLong > limit then Left(Failure.TooLarge(None, limit))
          else Right(new String(bytes, StandardCharsets.UTF_8))
        }
      } catch {
        case NonFatal(error) => Left(Failure.IoError(error))
      }
  }
}
