package kui.observability

import java.util.HexFormat
import java.util.concurrent.ThreadLocalRandom

import scala.util.control.NonFatal

import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.otel4s.trace.Tracer

import kui.kernel.CorrelationId

/** The id that ties one HTTP response to the log lines and the trace it produced.
  *
  * A user reports "it failed at about ten past three". Without a correlation id, finding that request in a
  * log system means guessing from timestamps across several services. With one, the id is in the error the
  * user is looking at, in every log line the request produced and in the span, so all three are one search
  * away from each other.
  */
object Correlation {

  /** The request and response header the id travels in. */
  val HeaderName: String = "X-Kui-Correlation-Id"

  private val Hex: HexFormat = HexFormat.of()

  /** The current span's id when there is a span, and a fresh random one otherwise.
    *
    * Deriving it from the span id rather than always generating one means the correlation id in an error body
    * and the span id in the trace backend are the same 16 characters, so an operator can paste one into the
    * other. Outside a span — a scheduler, a startup path — there is nothing to derive from, so a random id is
    * generated; it is still unique, it just does not point at a trace.
    */
  def fromSpanOrRandom[F[_]: {Sync, Tracer}]: F[CorrelationId] =
    Sync[F]
      .defer(
        Tracer[F].currentSpanOrNoop.map { span =>
          val context = span.context
          if context.isValid then accept(context.spanIdHex)
          else None
        }
      )
      .recover { case NonFatal(_) => None }
      .flatMap {
        case Some(id) => Sync[F].pure(id)
        case None => newRandom[F]
      }

  /** A fresh id, with no span involved. */
  def newRandom[F[_]: Sync]: F[CorrelationId] =
    Sync[F].delay(CorrelationId.unsafe(Hex.toHexDigits(ThreadLocalRandom.current().nextLong())))

  /** Accepts a caller-supplied id, or `None` when it is not one KUI can use.
    *
    * An id from outside is echoed rather than replaced, so that a caller who logs "I sent request X" can find
    * X on this side too. It is validated first — `CorrelationId` allows letters, digits and dashes up to 64
    * characters — because the value ends up in a response header and in log output, and an unchecked header
    * is how a newline gets into a log file.
    */
  def accept(raw: String): Option[CorrelationId] = CorrelationId.from(raw).toOption
}
