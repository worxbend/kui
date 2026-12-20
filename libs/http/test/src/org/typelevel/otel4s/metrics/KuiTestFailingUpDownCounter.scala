package org.typelevel.otel4s.metrics

import scala.collection.immutable

import cats.effect.IO
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `UpDownCounter[IO, Long]` whose `inc`/`dec`/`add` delegates to caller-supplied effects so unit
  * tests can exercise metric failures (both raised errors and synchronous throws) on active-stream gauges.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingUpDownCounter {

  def apply(
      onInc: => IO[Unit],
      onDec: => IO[Unit]
  ): UpDownCounter[IO, Long] =
    UpDownCounter.fromBackend(
      new UpDownCounter.Backend.Unsealed[IO, Long] {
        def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]

        def add(value: Long, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
          if value >= 0L then onInc else onDec

        def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onInc

        def dec(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onDec
      }
    )
}
