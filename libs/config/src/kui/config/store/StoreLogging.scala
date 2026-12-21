package kui.config.store

import scala.util.control.NonFatal

import cats.effect.Async
import cats.syntax.all.*

/** Isolates advisory logging calls across the metadata store so a failing or synchronously throwing logger
  * never masks a `StoreError`, aborts store acquisition, fails a committed write, or terminates the follower.
  */
private[store] object StoreLogging {

  def safe[F[_]: Async](effect: => F[Unit]): F[Unit] =
    Async[F].defer(effect).recover { case NonFatal(_) => () }
}
