package org.typelevel.otel4s.metrics

import scala.collection.immutable

import cats.effect.IO
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `MeterProvider[IO]` allowing unit tests in `services/cluster/client/test` to simulate failing or
  * synchronously throwing `Counter`, `UpDownCounter`, and `Meter` lookup calls.
  */
object ClusterClientTestFailingMeter {

  def provider(
      onCounterAdd: => IO[Unit],
      onUpDownCounterAdd: => IO[Unit] = IO.unit,
      failMeterLookup: Boolean = false
  ): MeterProvider[IO] = {
    val noop = Meter.noop[IO]
    val failingMeter: Meter[IO] = new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]

      def counter[A: MeasurementValue](name: String): Counter.Builder[IO, A] =
        new Counter.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): Counter.Builder[IO, A] = this
          def withDescription(description: String): Counter.Builder[IO, A] = this
          def create: IO[Counter[IO, A]] =
            IO.pure(
              Counter.fromBackend(new Counter.Backend.Unsealed[IO, A] {
                def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
                def add(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onCounterAdd
                def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onCounterAdd
              })
            )
        }

      def upDownCounter[A: MeasurementValue](name: String): UpDownCounter.Builder[IO, A] =
        new UpDownCounter.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): UpDownCounter.Builder[IO, A] = this
          def withDescription(description: String): UpDownCounter.Builder[IO, A] = this
          def create: IO[UpDownCounter[IO, A]] =
            IO.pure(
              UpDownCounter.fromBackend(new UpDownCounter.Backend.Unsealed[IO, A] {
                def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
                def add(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                  onUpDownCounterAdd
                def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onUpDownCounterAdd
                def dec(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onUpDownCounterAdd
              })
            )
        }

      def histogram[A: MeasurementValue](name: String): Histogram.Builder[IO, A] = noop.histogram[A](name)
      def gauge[A: MeasurementValue](name: String): Gauge.Builder[IO, A] = noop.gauge[A](name)
      def observableGauge[A: MeasurementValue](name: String): ObservableGauge.Builder[IO, A] =
        noop.observableGauge[A](name)
      def observableCounter[A: MeasurementValue](name: String): ObservableCounter.Builder[IO, A] =
        noop.observableCounter[A](name)
      def observableUpDownCounter[A: MeasurementValue](
          name: String
      ): ObservableUpDownCounter.Builder[IO, A] = noop.observableUpDownCounter[A](name)
      def batchCallback: BatchCallback[IO] = noop.batchCallback
    }

    new MeterProvider.Unsealed[IO] {
      def meter(name: String): MeterBuilder[IO] =
        new MeterBuilder.Unsealed[IO] {
          def withVersion(version: String): MeterBuilder[IO] = this
          def withSchemaUrl(schemaUrl: String): MeterBuilder[IO] = this
          def get: IO[Meter[IO]] =
            if failMeterLookup then IO.raiseError(new RuntimeException("meter provider failed"))
            else IO.pure(failingMeter)
        }
    }
  }
}
