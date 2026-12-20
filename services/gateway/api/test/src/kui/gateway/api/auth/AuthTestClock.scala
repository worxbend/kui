package kui.gateway.api.auth

import scala.concurrent.duration.FiniteDuration

import cats.effect.IO
import cats.effect.kernel.{Ref, Sync}
import cats.syntax.all.*

/** Shared test `Sync[IO]` whose wall clock (`realTime`) can be shifted independently of `monotonic`, proving
  * monotonic expiry tables are immune to NTP / wall-clock jumps.
  */
private[auth] object AuthTestClock {

  def wallClockShiftedSync(wallShift: Ref[IO, FiniteDuration]): Sync[IO] =
    new Sync[IO] {
      private val base = IO.asyncForIO
      export base.{
        canceled,
        flatMap,
        forceR,
        handleErrorWith,
        monotonic,
        onCancel,
        pure,
        raiseError,
        rootCancelScope,
        suspend,
        tailRecM,
        uncancelable
      }
      override def realTime: IO[FiniteDuration] =
        (base.realTime, wallShift.get).mapN(_ + _)
    }
}
