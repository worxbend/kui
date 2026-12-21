package kui.observability

import java.net.SocketTimeoutException
import java.net.http.HttpTimeoutException
import java.util.concurrent.TimeoutException

import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Outcome, Poll, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.otel4s.metrics.{Histogram, Meter}
import org.typelevel.otel4s.trace.{Span, SpanKind, Tracer}
import org.typelevel.otel4s.{Attribute, Attributes}
import sttp.capabilities.Effect
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{Backend, GenericRequest, Response, SttpClientException}
import sttp.model.Method

/** The client-side half of the observability standard: one span and one measurement per call to another
  * system.
  *
  * A KUI process is mostly a caller. When a page is slow, the first question is always "was it us, or was it
  * the thing we called", and answering it needs the outbound call to be a span of its own inside the
  * request's span, with a duration recorded under an outcome an operator can group by.
  *
  * ==Why the outcome matters more than the status==
  *
  * `outcome` distinguishes success, client error, server error, timeout, circuit open, unreachable and
  * external cancellation because these lead to different actions. A dashboard grouped by HTTP status cannot
  * distinguish "the upstream refused the connection" from "we gave up waiting", and those have different
  * causes and different fixes.
  */
object UpstreamInstrumentation {

  /** Wraps a backend so every call it makes is traced and measured.
    *
    * `traceparent` is injected into the outgoing request, which is what joins KUI's span to the upstream's
    * own trace when the upstream is also instrumented — the difference between seeing "the call took 4
    * seconds" and seeing what the other system spent those 4 seconds on.
    *
    * @param upstream
    *   the label for this upstream in metrics and errors, e.g. `schema-registry`. A name, never a URL: a URL
    *   contains a host and sometimes a port, and a label whose values multiply is how a metrics backend runs
    *   out of memory.
    */
  def wrap[F[_]: Async](
      backend: Backend[F],
      telemetry: Telemetry[F],
      serviceName: String,
      upstream: String,
      classify: Either[Throwable, Int] => UpstreamOutcome = outcomeOf
  ): F[Backend[F]] = {
    val scope = s"kui.${KuiInterceptors.contextOf(serviceName)}.upstream"
    for {
      tracer <- safeTracer[F](telemetry, scope)
      duration <- safeDurationHistogram[F](
        telemetry,
        scope,
        MetricNames.UpstreamDuration,
        "How long a call to another system took, and how it ended"
      )
    } yield new InstrumentedBackend[F](backend, tracer, duration, serviceName, upstream, classify)
  }

  /** Attempt measurements are separate from logical calls and do not create extra logical spans. */
  def measureAttempts[F[_]: Async](
      backend: Backend[F],
      telemetry: Telemetry[F],
      serviceName: String,
      upstream: String
  ): F[Backend[F]] = {
    val scope = s"kui.${KuiInterceptors.contextOf(serviceName)}.upstream"
    Async[F]
      .defer(
        telemetry
          .meter(scope)
          .flatMap(
            _.histogram[Double](MetricNames.UpstreamAttemptDuration)
              .withUnit("s")
              .withDescription("Duration of individual transport attempts, excluding retry backoff")
              .create
          )
      )
      .map { histogram =>
        val metricAttrsByOutcome = metricAttributesByOutcome(serviceName, upstream)
        new DelegateBackend[F, Any](backend) with Backend[F] {
          override def send[T](request: GenericRequest[T, Any & Effect[F]]): F[Response[T]] =
            Async[F].monotonic.flatMap { started =>
              backend.send(request).guaranteeCase { exit =>
                for {
                  outcome <- classifyExit(exit, outcomeOf)
                  ended <- Async[F].monotonic
                  _ <- Async[F]
                    .defer(
                      histogram.record(
                        elapsedSeconds(started, ended),
                        metricAttrsByOutcome(outcome.ordinal)
                      )
                    )
                    .recover { case NonFatal(_) => () }
                } yield ()
              }
            }
        }: Backend[F]
      }
      .recover { case NonFatal(_) => backend }
  }

  private def safeTracer[F[_]: Async](telemetry: Telemetry[F], scope: String): F[Tracer[F]] =
    Async[F]
      .defer(telemetry.tracer(scope))
      .recover { case NonFatal(_) => Tracer.noop[F] }

  private def safeDurationHistogram[F[_]: Async](
      telemetry: Telemetry[F],
      scope: String,
      metricName: String,
      description: String
  ): F[Histogram[F, Double]] =
    Async[F]
      .defer(
        telemetry
          .meter(scope)
          .flatMap(
            _.histogram[Double](metricName)
              .withUnit("s")
              .withDescription(description)
              .create
          )
      )
      .recoverWith { case NonFatal(_) =>
        Meter.noop[F].histogram[Double](metricName).create
      }

  /** Adds `traceparent` for `span`, unless the caller already set one or the span context is invalid.
    *
    * The header is written from the span context by hand rather than through a propagator, because the W3C
    * format is four fixed fields and a two-line encoding here is easier to read — and to be sure of — than
    * plumbing a `TextMapPropagator` through an sttp request. Any non-fatal failure reading the span context
    * leaves `request` unchanged so tracing faults can never abort an outbound call.
    */
  def withTraceparent[F[_], O, R](
      request: GenericRequest[O, R],
      span: Span[F]
  ): GenericRequest[O, R] =
    try {
      val context = span.context
      if !context.isValid || request.headers.exists(_.is(TraceparentHeader)) then request
      else {
        val flags = if context.isSampled then "01" else "00"
        val value = s"00-${context.traceIdHex}-${context.spanIdHex}-$flags"
        request.header(TraceparentHeader, value)
      }
    } catch {
      case NonFatal(_) => request
    }

  private enum TraceProgress[+A] {
    case NotStarted
    case Started
    case Succeeded(value: A)
    case Failed(error: Throwable)
  }

  /** Runs an outbound client call inside a `SpanKind.Client` span while isolating non-fatal tracing failures.
    *
    * Non-fatal sync and async failures during span acquisition, `spanRes.trace`, `onExit`, or span release
    * are absorbed without aborting the outbound call or masking its response/error; fatal errors propagate.
    * `run` receives `Some(span)` when the span was acquired and `None` when acquisition failed.
    */
  def traceClientCall[F[_]: Async, A](
      tracer: Tracer[F],
      spanName: String
  )(run: Option[Span[F]] => F[A]): F[A] =
    traceClientCall[F, A](tracer, spanName, (_, _) => Async[F].unit)(run)

  /** Runs an outbound client call inside a `SpanKind.Client` span with an isolated `onExit` hook invoked
    * before the span is released.
    */
  def traceClientCall[F[_]: Async, A](
      tracer: Tracer[F],
      spanName: String,
      onExit: (Span[F], Outcome[F, Throwable, A]) => F[Unit]
  )(run: Option[Span[F]] => F[A]): F[A] =
    Async[F].uncancelable { poll =>
      traceClientCallWithPoll[F, A](tracer, spanName, poll, onExit)((maybeSpan, p) =>
        p(Async[F].defer(run(maybeSpan)))
      )
    }

  /** Like [[traceClientCall]] for callers already inside an uncancelable region (such as `Resource.makeFull`)
    * that must control cancellation via an existing [[Poll]].
    */
  def traceClientCallWithPoll[F[_]: Async, A](
      tracer: Tracer[F],
      spanName: String,
      poll: Poll[F]
  )(run: (Option[Span[F]], Poll[F]) => F[A]): F[A] =
    traceClientCallWithPoll[F, A](tracer, spanName, poll, (_, _) => Async[F].unit)(run)

  /** Like [[traceClientCall]] with an `onExit` hook for callers already inside an uncancelable region that
    * must control cancellation via an existing [[Poll]].
    */
  def traceClientCallWithPoll[F[_]: Async, A](
      tracer: Tracer[F],
      spanName: String,
      poll: Poll[F],
      onExit: (Span[F], Outcome[F, Throwable, A]) => F[Unit]
  )(run: (Option[Span[F]], Poll[F]) => F[A]): F[A] =
    Async[F]
      .defer(
        tracer
          .spanBuilder(spanName)
          // `Client`, not the default `Internal`: a trace backend uses the kind to lay a trace out,
          // and a call that leaves the process drawn as an internal step makes the picture wrong.
          .withSpanKind(SpanKind.Client)
          .build
          .resource
          .allocatedCase
      )
      .attempt
      .flatMap {
        case Left(NonFatal(_)) =>
          Async[F].defer(run(None, poll))
        case Left(fatal) =>
          Async[F].raiseError(fatal)
        case Right((spanRes, release)) =>
          def releaseSafely(exitCase: Resource.ExitCase): F[Unit] =
            Async[F].defer(release(exitCase)).recover { case NonFatal(_) => () }

          val resolvedSpan: Either[Throwable, Span[F]] =
            try Right(spanRes.span)
            catch { case NonFatal(err) => Left(err) }

          resolvedSpan match {
            case Left(err) =>
              releaseSafely(Resource.ExitCase.Errored(err)) *> Async[F].defer(run(None, poll))
            case Right(span) =>
              Ref.of[F, TraceProgress[A]](TraceProgress.NotStarted).flatMap { progress =>
                val trackedRun: F[A] =
                  progress.set(TraceProgress.Started) *>
                    Async[F].defer(run(Some(span), poll)).attempt.flatMap {
                      case Right(value) =>
                        progress.set(TraceProgress.Succeeded(value)).as(value)
                      case Left(error) =>
                        progress.set(TraceProgress.Failed(error)) *> Async[F].raiseError(error)
                    }

                val scoped: F[A] =
                  try spanRes.trace(trackedRun)
                  catch { case NonFatal(_) => Async[F].defer(run(Some(span), poll)) }

                val isolated: F[A] = scoped.handleErrorWith {
                  case NonFatal(err) =>
                    progress.get.flatMap {
                      case TraceProgress.NotStarted => Async[F].defer(run(Some(span), poll))
                      case TraceProgress.Succeeded(value) => Async[F].pure(value)
                      case TraceProgress.Failed(primary) => Async[F].raiseError(primary)
                      case TraceProgress.Started => Async[F].raiseError(err)
                    }
                  case fatal =>
                    Async[F].raiseError(fatal)
                }

                isolated.guaranteeCase { exit =>
                  val exitCase = exit match {
                    case Outcome.Succeeded(_) => Resource.ExitCase.Succeeded
                    case Outcome.Errored(error) => Resource.ExitCase.Errored(error)
                    case Outcome.Canceled() => Resource.ExitCase.Canceled
                  }

                  val notifyExit = Async[F]
                    .defer(onExit(span, exit))
                    .recover { case NonFatal(_) => () }

                  notifyExit.guarantee(releaseSafely(exitCase))
                }
              }
          }
      }

  private def classifyExit[F[_]: Async, T](
      exit: Outcome[F, Throwable, Response[T]],
      classify: Either[Throwable, Int] => UpstreamOutcome
  ): F[UpstreamOutcome] = exit match {
    case Outcome.Succeeded(value) => value.map(response => classify(Right(response.code.code)))
    case Outcome.Errored(error) => Async[F].pure(classify(Left(error)))
    case Outcome.Canceled() => Async[F].pure(UpstreamOutcome.Canceled)
  }

  /** How a call ended, from what came back.
    *
    * Exposed so that `libs/http`'s upstream client can report the outcomes only it knows about — a call the
    * circuit breaker refused, or one the bulkhead turned away — under the same labels.
    */
  def outcomeOf(result: Either[Throwable, Int]): UpstreamOutcome =
    result match {
      case Right(status) => UpstreamOutcome.ofStatus(status)
      case Left(error) if isTimeoutCause(error) => UpstreamOutcome.Timeout
      case Left(_) => UpstreamOutcome.Unreachable
    }

  /** Maximum number of `Throwable.getCause` hops walked when classifying nested failures. */
  val MaxCauseDepth: Int = 16

  /** Walks `error` and up to `maxDepth` nested causes with a cycle guard, returning `true` on the first
    * match.
    */
  def hasCause(
      error: Throwable,
      maxDepth: Int = MaxCauseDepth
  )(predicate: Throwable => Boolean): Boolean = {
    @tailrec
    def loop(current: Throwable, remaining: Int): Boolean =
      if predicate(current) then true
      else if remaining <= 0 then false
      else
        Option(current.getCause) match {
          case Some(cause) if cause ne current => loop(cause, remaining - 1)
          case _ => false
        }

    loop(error, math.max(0, maxDepth))
  }

  /** Whether `error`, or anything in its bounded cause chain, represents a transport or deadline timeout. */
  def isTimeoutCause(error: Throwable): Boolean =
    hasCause(error) {
      case _: TimeoutException | _: SocketTimeoutException | _: HttpTimeoutException |
          _: SttpClientException.TimeoutException =>
        true
      case _ => false
    }

  private[observability] def elapsedSeconds(started: FiniteDuration, ended: FiniteDuration): Double =
    math.max(0L, (ended - started).toNanos).toDouble / 1e9

  private val StandardMethods: List[Method] = List(
    Method.GET,
    Method.POST,
    Method.PUT,
    Method.PATCH,
    Method.DELETE,
    Method.HEAD,
    Method.OPTIONS
  )

  private val OutcomeAttributes: Array[Attribute[String]] =
    UpstreamOutcome.values.map(outcome => Attribute(MetricNames.Attr.Outcome, outcome.wire))

  private def metricAttributesByOutcome(
      serviceName: String,
      upstream: String
  ): Array[Attributes] = {
    val serviceAttr = Attribute(MetricNames.Attr.Service, serviceName)
    val upstreamAttr = Attribute(MetricNames.Attr.Upstream, upstream)
    OutcomeAttributes.map(outcomeAttr => Attributes(serviceAttr, upstreamAttr, outcomeAttr))
  }

  private def spanAttributesByOutcome(upstream: String): Array[Attributes] = {
    val upstreamAttr = Attribute(MetricNames.Attr.Upstream, upstream)
    OutcomeAttributes.map(outcomeAttr => Attributes(upstreamAttr, outcomeAttr))
  }

  /** Records one call's duration under its outcome. Callers that never reached the network — a circuit that
    * was open — use this directly, so an open circuit is visible in the same metric as a slow one rather than
    * as an absence of data.
    */
  def record[F[_]](
      histogram: Histogram[F, Double],
      serviceName: String,
      upstream: String,
      outcome: UpstreamOutcome,
      seconds: Double
  ): F[Unit] =
    histogram.record(
      seconds,
      Attribute(MetricNames.Attr.Service, serviceName),
      Attribute(MetricNames.Attr.Upstream, upstream),
      OutcomeAttributes(outcome.ordinal)
    )

  final private class InstrumentedBackend[F[_]: Async](
      delegate: Backend[F],
      tracer: Tracer[F],
      duration: Histogram[F, Double],
      serviceName: String,
      upstream: String,
      classify: Either[Throwable, Int] => UpstreamOutcome
  ) extends DelegateBackend[F, Any](delegate)
      with Backend[F] {

    private val metricAttrsByOutcome: Array[Attributes] =
      metricAttributesByOutcome(serviceName, upstream)

    private val spanAttrsByOutcome: Array[Attributes] =
      spanAttributesByOutcome(upstream)

    private val spanNamesByMethod: Map[Method, String] =
      StandardMethods.iterator.map(method => method -> s"${method.method} $upstream").toMap

    override def send[T](request: GenericRequest[T, Any & Effect[F]]): F[Response[T]] = {
      val name = spanNamesByMethod.getOrElse(request.method, s"${request.method.method} $upstream")

      Async[F].monotonic.flatMap { startedAt =>
        traceClientCall[F, Response[T]](
          tracer = tracer,
          spanName = name,
          onExit = (span, exit) =>
            classifyExit(exit, classify).flatMap(outcome =>
              span.addAttributes(spanAttrsByOutcome(outcome.ordinal))
            )
        ) { maybeSpan =>
          val propagated = maybeSpan.fold(request)(withTraceparent(request, _))
          delegate.send(propagated)
        }.guaranteeCase { exit =>
          for {
            outcome <- classifyExit(exit, classify)
            endedAt <- Async[F].monotonic
            _ <- Async[F]
              .defer(
                duration.record(
                  elapsedSeconds(startedAt, endedAt),
                  metricAttrsByOutcome(outcome.ordinal)
                )
              )
              .recover { case NonFatal(_) => () }
          } yield ()
        }
      }
    }
  }

  /** The W3C Trace Context header. Lowercase, as the specification requires. */
  val TraceparentHeader: String = "traceparent"
}
