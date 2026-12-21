package org.typelevel.otel4s.trace

import scala.collection.immutable
import scala.concurrent.duration.FiniteDuration

import cats.arrow.FunctionK
import cats.effect.IO
import cats.effect.kernel.Resource
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.context.propagation.{TextMapGetter, TextMapUpdater}
import org.typelevel.otel4s.trace.meta.InstrumentMeta
import scodec.bits.ByteVector

/** Test-only `Tracer[IO]` and `Span[IO]` helpers allowing unit tests to exercise failing span lookup,
  * acquisition, context access, scoping, attribute recording, and release (both raised errors and synchronous
  * throws) without touching production code.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestFailingTracer {

  def withSpanOps(
      spanOps: () => SpanOps[IO],
      onCurrentSpanOrNoop: () => IO[Span[IO]] = () => Tracer.noop[IO].currentSpanOrNoop
  ): Tracer[IO] = {
    val noop = Tracer.noop[IO]
    new Tracer.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def currentSpanContext: IO[Option[SpanContext]] = noop.currentSpanContext
      def currentSpanOrNoop: IO[Span[IO]] = onCurrentSpanOrNoop()
      def currentSpanOrThrow: IO[Span[IO]] = noop.currentSpanOrThrow
      def withCurrentSpanOrNoop[A](f: Span[IO] => IO[A]): IO[A] = noop.withCurrentSpanOrNoop(f)
      def spanBuilder(name: String): SpanBuilder[IO] = new SpanBuilder.Unsealed[IO] {
        def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
        def modifyState(f: SpanBuilder.State => SpanBuilder.State): SpanBuilder[IO] = this
        def build: SpanOps[IO] = spanOps()
      }
      def childScope[A](parent: SpanContext)(fa: IO[A]): IO[A] = noop.childScope(parent)(fa)
      def joinOrRoot[A, C: TextMapGetter](carrier: C)(fa: IO[A]): IO[A] = noop.joinOrRoot(carrier)(fa)
      def rootScope[A](fa: IO[A]): IO[A] = noop.rootScope(fa)
      def noopScope[A](fa: IO[A]): IO[A] = noop.noopScope(fa)
      def propagate[C: TextMapUpdater](carrier: C): IO[C] = noop.propagate(carrier)
    }
  }

  def throwingSpanBuilder(onSpanBuilder: () => SpanBuilder[IO]): Tracer[IO] = {
    val noop = Tracer.noop[IO]
    new Tracer.Unsealed[IO] {
      def meta: InstrumentMeta[IO] = InstrumentMeta.enabled[IO]
      def currentSpanContext: IO[Option[SpanContext]] = noop.currentSpanContext
      def currentSpanOrNoop: IO[Span[IO]] = noop.currentSpanOrNoop
      def currentSpanOrThrow: IO[Span[IO]] = noop.currentSpanOrThrow
      def withCurrentSpanOrNoop[A](f: Span[IO] => IO[A]): IO[A] = noop.withCurrentSpanOrNoop(f)
      def spanBuilder(name: String): SpanBuilder[IO] = onSpanBuilder()
      def childScope[A](parent: SpanContext)(fa: IO[A]): IO[A] = noop.childScope(parent)(fa)
      def joinOrRoot[A, C: TextMapGetter](carrier: C)(fa: IO[A]): IO[A] = noop.joinOrRoot(carrier)(fa)
      def rootScope[A](fa: IO[A]): IO[A] = noop.rootScope(fa)
      def noopScope[A](fa: IO[A]): IO[A] = noop.noopScope(fa)
      def propagate[C: TextMapUpdater](carrier: C): IO[C] = noop.propagate(carrier)
    }
  }

  def failingCurrentSpan(onCurrentSpan: () => IO[Span[IO]]): Tracer[IO] =
    withSpanOps(() => Tracer.noop[IO].spanBuilder("noop").build, onCurrentSpanOrNoop = onCurrentSpan)

  def failingSpan(
      onAddAttributes: () => IO[Unit] = () => IO.unit,
      onContext: () => SpanContext = () => Span.Backend.noop[IO].context
  ): Span[IO] =
    Span.fromBackend(new Span.Backend.Unsealed[IO] {
      def meta: Span.Meta[IO] = Span.Meta.enabled[IO]
      def context: SpanContext = onContext()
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

  def customSpanContext(
      traceIdHexValue: String,
      spanIdHexValue: String,
      sampled: Boolean = true,
      valid: Boolean = true
  ): SpanContext =
    if !valid then SpanContext.invalid
    else
      SpanContext.createInternal(
        traceId = ByteVector.fromValidHex(traceIdHexValue),
        spanId = ByteVector.fromValidHex(spanIdHexValue),
        traceFlags = if sampled then TraceFlags.Sampled else TraceFlags.Default,
        traceState = TraceState.empty,
        remote = false,
        isValid = true
      )

  def spanOps(acquire: () => Resource[IO, SpanOps.Res[IO]]): SpanOps[IO] =
    new SpanOps.Unsealed[IO] {
      def startUnmanaged: IO[Span[IO]] = acquire().allocated.map(_._1.span)
      def resource: Resource[IO, SpanOps.Res[IO]] = acquire()
      def use[A](f: Span[IO] => IO[A]): IO[A] = resource.use(res => res.trace(f(res.span)))
      def use_ : IO[Unit] = use(_ => IO.unit)
    }

  def spanRes(
      span: Span[IO],
      traceFn: FunctionK[IO, IO] = FunctionK.id[IO]
  ): SpanOps.Res[IO] =
    SpanOps.Res(span, traceFn)
}
