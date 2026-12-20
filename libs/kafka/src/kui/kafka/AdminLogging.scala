package kui.kafka

import cats.effect.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.Logger

/** Best-effort logging helper shared across `libs/kafka` adapters.
  *
  * Logging failures (such as a full disk appender) must never replace a Kafka exception or fail an otherwise
  * healthy admin call.
  */
private[kafka] object AdminLogging {

  def bestEffort[F[_]: Sync](log: Option[Logger[F]])(write: Logger[F] => F[Unit]): F[Unit] =
    log.fold(Sync[F].unit)(logger => Sync[F].defer(write(logger)).attempt.void)
}
