package kui.gateway.application.session

import java.util.concurrent.TimeUnit

import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Clock, Resource}
import cats.effect.std.Supervisor
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

/** Periodic expiry sweep for a [[SessionStore]] (ADR-019, ADR-010).
  *
  * `InMemorySessionStore.get` intentionally reports expired sessions as absent without evicting them, and a
  * store nobody queries must still reclaim expired sessions (along with their principals and CSRF secrets)
  * and expired retirement markers. Scheduling lives here rather than inside the store itself so the
  * composition root owns the background fiber lifecycle and tests can drive it deterministically under
  * `TestControl`.
  */
object SessionSweep {

  /** Starts a supervised background fiber that sleeps `interval`, calls `store.sweep` with the current wall
    * clock, recovers and logs unexpected errors so the loop never dies silently, and cancels cleanly when the
    * resource is released.
    *
    * A non-positive interval is a no-op rather than a tight infinite loop.
    */
  def resource[F[_]: Async](
      store: SessionStore[F],
      interval: FiniteDuration,
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    if interval <= FiniteDuration(0L, TimeUnit.NANOSECONDS) then Resource.unit[F]
    else
      Supervisor[F](await = false).evalMap { supervisor =>
        supervisor.supervise(loop[F](store, interval, logger)).void
      }

  private def loop[F[_]: Async](
      store: SessionStore[F],
      interval: FiniteDuration,
      logger: StructuredLogger[F]
  ): F[Unit] =
    (Async[F].sleep(interval) *> sweepOnce[F](store, logger)).foreverM

  private[session] def sweepOnce[F[_]: Async](
      store: SessionStore[F],
      logger: StructuredLogger[F]
  ): F[Unit] =
    Clock[F].realTimeInstant
      .flatMap(store.sweep)
      .void
      .recoverWith { case NonFatal(error) =>
        Async[F]
          .defer(
            logger.warn(Map("operation" -> "kui.gateway.session.sweep"), error)(
              s"session expiry sweep failed: ${error.getMessage}"
            )
          )
          .recover { case NonFatal(_) => () }
      }
}
