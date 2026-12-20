package org.typelevel.otel4s.metrics

import scala.collection.immutable

import cats.effect.IO
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `Counter[IO, Long]` whose `inc`/`add` delegates to a caller-supplied handler so unit tests can
  * exercise metric failures (both raised errors and synchronous throws) on masking read counters.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingCounter {

  def apply(
      onInc: immutable.Iterable[Attribute[?]] => IO[Unit]
  ): Counter[IO, Long] =
    Counter.fromBackend(
      new Counter.Backend.Unsealed[IO, Long] {
        def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]

        def add(value: Long, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
          onInc(attributes)

        def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
          onInc(attributes)
      }
    )
}
