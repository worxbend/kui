package kui.testkit.fakes

import cats.effect.kernel.Sync
import org.typelevel.log4cats.StructuredLogger

/** A logger whose every call fails with `failure`.
  *
  * The fallback path of an audit write is "the sink failed, so log it". A suite proving that the fallback
  * itself cannot replace a mutation's result — a full log disk failing the logger too — needs a logger that
  * raises, and the failure has to be raised in `F` rather than thrown, because that is how a real appender's
  * failure reaches the effect.
  */
final class FailingStructuredLogger[F[_]: Sync](failure: Throwable) extends StructuredLogger[F] {

  private def fail: F[Unit] = Sync[F].raiseError(failure)

  def trace(message: => String): F[Unit] = fail
  def debug(message: => String): F[Unit] = fail
  def info(message: => String): F[Unit] = fail
  def warn(message: => String): F[Unit] = fail
  def error(message: => String): F[Unit] = fail

  def trace(t: Throwable)(message: => String): F[Unit] = fail
  def debug(t: Throwable)(message: => String): F[Unit] = fail
  def info(t: Throwable)(message: => String): F[Unit] = fail
  def warn(t: Throwable)(message: => String): F[Unit] = fail
  def error(t: Throwable)(message: => String): F[Unit] = fail

  def trace(ctx: Map[String, String])(message: => String): F[Unit] = fail
  def debug(ctx: Map[String, String])(message: => String): F[Unit] = fail
  def info(ctx: Map[String, String])(message: => String): F[Unit] = fail
  def warn(ctx: Map[String, String])(message: => String): F[Unit] = fail
  def error(ctx: Map[String, String])(message: => String): F[Unit] = fail

  def trace(ctx: Map[String, String], t: Throwable)(message: => String): F[Unit] = fail
  def debug(ctx: Map[String, String], t: Throwable)(message: => String): F[Unit] = fail
  def info(ctx: Map[String, String], t: Throwable)(message: => String): F[Unit] = fail
  def warn(ctx: Map[String, String], t: Throwable)(message: => String): F[Unit] = fail
  def error(ctx: Map[String, String], t: Throwable)(message: => String): F[Unit] = fail
}
