package org.typelevel.otel4s.metrics

import cats.effect.IO
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `Meter[IO]` whose `gauge.create` and `histogram.create` fail with a caller-supplied effect so
  * `libs/http` suites can verify telemetry instrument-creation fault isolation.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingCreateMeter {

  def apply(onCreate: => IO[Unit]): Meter[IO] = {
    val noop = Meter.noop[IO]
    new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def counter[A: MeasurementValue](name: String): Counter.Builder[IO, A] = noop.counter[A](name)
      def upDownCounter[A: MeasurementValue](name: String): UpDownCounter.Builder[IO, A] =
        noop.upDownCounter[A](name)
      def observableGauge[A: MeasurementValue](name: String): ObservableGauge.Builder[IO, A] =
        noop.observableGauge[A](name)
      def observableCounter[A: MeasurementValue](name: String): ObservableCounter.Builder[IO, A] =
        noop.observableCounter[A](name)
      def observableUpDownCounter[A: MeasurementValue](
          name: String
      ): ObservableUpDownCounter.Builder[IO, A] = noop.observableUpDownCounter[A](name)
      def batchCallback: BatchCallback[IO] = noop.batchCallback

      def gauge[A: MeasurementValue](name: String): Gauge.Builder[IO, A] =
        new Gauge.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Gauge.Builder[IO, A] = this
          def withDescription(description: String): Gauge.Builder[IO, A] = this
          def create: IO[Gauge[IO, A]] = onCreate.flatMap(_ => noop.gauge[A](name).create)
        }

      def histogram[A: MeasurementValue](name: String): Histogram.Builder[IO, A] =
        new Histogram.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Histogram.Builder[IO, A] = this
          def withDescription(description: String): Histogram.Builder[IO, A] = this
          def withExplicitBucketBoundaries(boundaries: BucketBoundaries): Histogram.Builder[IO, A] = this
          def create: IO[Histogram[IO, A]] = onCreate.flatMap(_ => noop.histogram[A](name).create)
        }
    }
  }
}
