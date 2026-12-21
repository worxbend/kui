package org.typelevel.otel4s.metrics

import java.util.concurrent.TimeUnit

import scala.collection.immutable

import cats.effect.{IO, Resource}
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `Meter[IO]` and `MeterProvider[IO]` whose histograms delegate `record` to a caller-supplied
  * effect so unit tests can exercise telemetry failures (both raised errors and synchronous throws).
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingMeter {

  def failingHistogramCreateProvider(onCreate: => IO[Histogram[IO, Double]]): MeterProvider[IO] = {
    val noop = Meter.noop[IO]
    val failingMeter = new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def counter[A: MeasurementValue](name: String): Counter.Builder[IO, A] = noop.counter[A](name)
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

      def histogram[A: MeasurementValue](name: String): Histogram.Builder[IO, A] =
        new Histogram.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Histogram.Builder[IO, A] = this
          def withDescription(description: String): Histogram.Builder[IO, A] = this
          def withExplicitBucketBoundaries(boundaries: BucketBoundaries): Histogram.Builder[IO, A] = this
          def create: IO[Histogram[IO, A]] =
            onCreate.flatMap(_ => noop.histogram[A](name).create)
        }
    }
    new MeterProvider.Unsealed[IO] {
      def meter(name: String): MeterBuilder[IO] =
        new MeterBuilder.Unsealed[IO] {
          def withVersion(version: String): MeterBuilder[IO] = this
          def withSchemaUrl(schemaUrl: String): MeterBuilder[IO] = this
          def get: IO[Meter[IO]] = IO.pure(failingMeter)
        }
    }
  }

  def provider(onRecord: => IO[Unit]): MeterProvider[IO] = {
    val failingMeter = apply(onRecord)
    new MeterProvider.Unsealed[IO] {
      def meter(name: String): MeterBuilder[IO] =
        new MeterBuilder.Unsealed[IO] {
          def withVersion(version: String): MeterBuilder[IO] = this
          def withSchemaUrl(schemaUrl: String): MeterBuilder[IO] = this
          def get: IO[Meter[IO]] = IO.pure(failingMeter)
        }
    }
  }

  def apply(onRecord: => IO[Unit]): Meter[IO] = {
    val noop = Meter.noop[IO]
    new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def counter[A: MeasurementValue](name: String): Counter.Builder[IO, A] = noop.counter[A](name)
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

      def histogram[A: MeasurementValue](name: String): Histogram.Builder[IO, A] =
        new Histogram.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Histogram.Builder[IO, A] = this
          def withDescription(description: String): Histogram.Builder[IO, A] = this
          def withExplicitBucketBoundaries(boundaries: BucketBoundaries): Histogram.Builder[IO, A] = this
          def create: IO[Histogram[IO, A]] =
            IO.pure(
              Histogram.fromBackend(
                new Histogram.Backend.Unsealed[IO, A] {
                  def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
                  def record(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onRecord
                  def recordDuration(
                      timeUnit: TimeUnit,
                      attributes: Resource.ExitCase => immutable.Iterable[Attribute[?]]
                  ): Resource[IO, Unit] = Resource.eval(onRecord)
                }
              )
            )
        }
    }
  }
}
