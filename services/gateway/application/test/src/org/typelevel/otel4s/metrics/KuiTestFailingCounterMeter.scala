package org.typelevel.otel4s.metrics

import scala.collection.immutable

import cats.effect.IO
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `Meter[IO]` whose counters delegate `add`/`inc` to a caller-supplied handler so unit tests can
  * exercise metric failures (both raised errors and synchronous throws) through the public `Telemetry` seam.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingCounterMeter {

  def apply(onRecord: immutable.Iterable[Attribute[?]] => IO[Unit]): Meter[IO] = {
    val noop = Meter.noop[IO]
    new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def histogram[A: MeasurementValue](name: String): Histogram.Builder[IO, A] = noop.histogram[A](name)
      def upDownCounter[A: MeasurementValue](name: String): UpDownCounter.Builder[IO, A] =
        noop.upDownCounter[A](name)
      def gauge[A: MeasurementValue](name: String): Gauge.Builder[IO, A] = noop.gauge[A](name)
      def observableGauge[A: MeasurementValue](name: String): ObservableGauge.Builder[IO, A] =
        noop.observableGauge[A](name)
      def observableCounter[A: MeasurementValue](name: String): ObservableCounter.Builder[IO, A] =
        noop.observableCounter[A](name)
      def observableUpDownCounter[A: MeasurementValue](
          name: String
      ): ObservableUpDownCounter.Builder[IO, A] = noop.observableUpDownCounter[A](name)
      def batchCallback: BatchCallback[IO] = noop.batchCallback

      def counter[A: MeasurementValue](name: String): Counter.Builder[IO, A] =
        new Counter.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Counter.Builder[IO, A] = this
          def withDescription(description: String): Counter.Builder[IO, A] = this
          def create: IO[Counter[IO, A]] =
            IO.pure(
              Counter.fromBackend(
                new Counter.Backend.Unsealed[IO, A] {
                  def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
                  def add(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    onRecord(attributes)
                  def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    onRecord(attributes)
                }
              )
            )
        }
    }
  }
}
