package org.typelevel.otel4s.trace

import scala.collection.immutable
import scala.concurrent.duration.FiniteDuration

import cats.arrow.FunctionK
import cats.effect.{IO, Resource}
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.context.propagation.{TextMapGetter, TextMapUpdater}
import org.typelevel.otel4s.trace.meta.InstrumentMeta

/** Test-only `Tracer[IO]`, `Span[IO]`, and `TracerProvider[IO]` helpers for `services/cluster/infrastructure`
  * tests exercising failing/throwing OTel span builders, acquisition, scoping, attributes, and release.
  */
object ClusterInfraTestFailingTracer {

  def tracer(
      onSpanBuilder: Option[() => SpanBuilder[IO]] = None,
      acquire: () => Resource[IO, SpanOps.Res[IO]] = () =>
        Resource.pure(SpanOps.Res(Span.fromBackend(Span.Backend.noop[IO]), FunctionK.id[IO]))
  ): Tracer[IO] = {
    val noop = Tracer.noop[IO]
    new Tracer.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def currentSpanContext: IO[Option[SpanContext]] = noop.currentSpanContext
      def currentSpanOrNoop: IO[Span[IO]] = noop.currentSpanOrNoop
      def currentSpanOrThrow: IO[Span[IO]] = noop.currentSpanOrThrow
      def withCurrentSpanOrNoop[A](f: Span[IO] => IO[A]): IO[A] = noop.withCurrentSpanOrNoop(f)
      def spanBuilder(name: String): SpanBuilder[IO] =
        onSpanBuilder.fold[SpanBuilder[IO]](
          new SpanBuilder.Unsealed[IO] {
            def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
            def modifyState(f: SpanBuilder.State => SpanBuilder.State): SpanBuilder[IO] = this
            def build: SpanOps[IO] = new SpanOps.Unsealed[IO] {
              def startUnmanaged: IO[Span[IO]] = acquire().allocated.map(_._1.span)
              def resource: Resource[IO, SpanOps.Res[IO]] = acquire()
              def use[A](f: Span[IO] => IO[A]): IO[A] = resource.use(res => res.trace(f(res.span)))
              def use_ : IO[Unit] = use(_ => IO.unit)
            }
          }
        )(_())
      def childScope[A](parent: SpanContext)(fa: IO[A]): IO[A] = noop.childScope(parent)(fa)
      def joinOrRoot[A, C: TextMapGetter](carrier: C)(fa: IO[A]): IO[A] = noop.joinOrRoot(carrier)(fa)
      def rootScope[A](fa: IO[A]): IO[A] = noop.rootScope(fa)
      def noopScope[A](fa: IO[A]): IO[A] = noop.noopScope(fa)
      def propagate[C: TextMapUpdater](carrier: C): IO[C] = noop.propagate(carrier)
    }
  }

  def failingSpan(onAddAttributes: () => IO[Unit]): Span[IO] =
    Span.fromBackend(new Span.Backend.Unsealed[IO] {
      def meta: Span.Meta[IO] = Span.Meta.enabled[IO]
      def context: SpanContext = Span.Backend.noop[IO].context
      def isRecording: IO[Boolean] = IO.pure(true)
      def updateName(name: String): IO[Unit] = IO.unit
      def addAttributes(attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = onAddAttributes()
      def addEvent(name: String, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = IO.unit
      def addEvent(
          name: String,
          timestamp: FiniteDuration,
          attributes: immutable.Iterable[Attribute[?]]
      ): IO[Unit] = IO.unit
      def addLink(spanContext: SpanContext, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] = IO.unit
      def recordException(exception: Throwable, attributes: immutable.Iterable[Attribute[?]]): IO[Unit] =
        IO.unit
      def setStatus(status: StatusCode): IO[Unit] = IO.unit
      def setStatus(status: StatusCode, description: String): IO[Unit] = IO.unit
      def end: IO[Unit] = IO.unit
      def end(timestamp: FiniteDuration): IO[Unit] = IO.unit
    })

  def noopSpan: Span[IO] = Span.fromBackend(Span.Backend.noop[IO])

  def spanRes(span: Span[IO], traceFn: FunctionK[IO, IO] = FunctionK.id[IO]): SpanOps.Res[IO] =
    SpanOps.Res(span, traceFn)

  def failingProvider(failure: Throwable): TracerProvider[IO] =
    new TracerProvider.Unsealed[IO] {
      def tracer(name: String): TracerBuilder[IO] =
        new TracerBuilder.Unsealed[IO] {
          def withVersion(version: String): TracerBuilder[IO] = this
          def withSchemaUrl(schemaUrl: String): TracerBuilder[IO] = this
          def get: IO[Tracer[IO]] = IO.raiseError(failure)
        }
    }
}
