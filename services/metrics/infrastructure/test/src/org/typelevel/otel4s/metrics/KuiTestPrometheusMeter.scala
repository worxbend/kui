package org.typelevel.otel4s.metrics

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, TimeUnit}

import scala.collection.immutable
import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Resource}
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.meta.InstrumentMeta

/** Test-only `Meter[IO]` that records every instrument invocation synchronously before delegating to a
  * caller-supplied hook so unit tests can inject both raised `IO` errors and synchronous throws on individual
  * instruments and verify sibling finalizer isolation.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestPrometheusMeter {

  final case class RecordedCall(
      name: String,
      operation: String,
      amount: Double,
      attributes: Map[String, String]
  )

  def create(
      onCall: (String, String, Int) => IO[Unit]
  ): IO[(Meter[IO], IO[List[RecordedCall]])] =
    IO.delay {
      val calls = new ConcurrentLinkedQueue[RecordedCall]()
      val counts = new ConcurrentHashMap[String, AtomicInteger]()
      val readCalls = IO.delay(calls.asScala.toList)
      (build(calls, counts, onCall), readCalls)
    }

  private def build(
      calls: ConcurrentLinkedQueue[RecordedCall],
      counts: ConcurrentHashMap[String, AtomicInteger],
      onCall: (String, String, Int) => IO[Unit]
  ): Meter[IO] = {
    val noop = Meter.noop[IO]

    def recordCall(
        name: String,
        operation: String,
        amount: Double,
        attributes: immutable.Iterable[Attribute[?]]
    ): IO[Unit] = {
      val attrMap = attributes.map(a => a.key.name -> a.value.toString).toMap
      val index = counts.computeIfAbsent(name, _ => new AtomicInteger(0)).incrementAndGet()
      val _ = calls.add(RecordedCall(name, operation, amount, attrMap))
      onCall(name, operation, index)
    }

    def toDouble[A](value: A): Double =
      value.toString.toDoubleOption.getOrElse(0.0)

    new Meter.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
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
                    recordCall(name, "add", toDouble(value), attributes)
                  def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    recordCall(name, "inc", 1.0, attributes)
                }
              )
            )
        }

      def upDownCounter[A: MeasurementValue](name: String): UpDownCounter.Builder[IO, A] =
        new UpDownCounter.Builder.Unsealed[IO, A] {
          def withUnit(unit: String): UpDownCounter.Builder[IO, A] = this
          def withDescription(description: String): UpDownCounter.Builder[IO, A] = this
          def create: IO[UpDownCounter[IO, A]] =
            IO.pure(
              UpDownCounter.fromBackend(
                new UpDownCounter.Backend.Unsealed[IO, A] {
                  def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
                  def add(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    recordCall(name, "add", toDouble(value), attributes)
                  def inc(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    recordCall(name, "inc", 1.0, attributes)
                  def dec(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    recordCall(name, "dec", -1.0, attributes)
                }
              )
            )
        }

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
                  def record(value: A, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
                    recordCall(name, "record", toDouble(value), attributes)
                  def recordDuration(
                      timeUnit: TimeUnit,
                      attributes: Resource.ExitCase => immutable.Iterable[Attribute[?]]
                  ): Resource[IO, Unit] =
                    Resource.eval(recordCall(name, "recordDuration", 0.0, Nil))
                }
              )
            )
        }
    }
  }
}
