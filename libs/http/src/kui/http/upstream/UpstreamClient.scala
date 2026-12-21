package kui.http.upstream

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Locale
import java.util.concurrent.TimeoutException

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.control.NonFatal

import cats.Functor
import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.{Gauge, Meter}
import sttp.attributes.AttributeKey
import sttp.capabilities.{Effect, StreamMaxLengthExceededException}
import sttp.client4.wrappers.DelegateBackend
import sttp.client4.{Backend, GenericRequest, Response}
import sttp.model.Uri

import kui.config.{SafeUrl, UrlPolicy}
import kui.http.ControlTextSanitizer
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{PositiveInt, ServiceId}
import kui.observability.{KuiInterceptors, MetricNames, Telemetry, UpstreamInstrumentation, UpstreamOutcome}

/** Everything KUI needs to know about how to call one other system.
  *
  * @param name
  *   the label used in metrics and in errors, e.g. `schema-registry`. A name, never a URL.
  * @param urls
  *   the addresses of that system, in preference order
  * @param callTimeout
  *   the whole-call budget, including retries. A caller may treat every call as bounded by it.
  * @param maxConcurrent
  *   the bulkhead
  * @param maxRetries
  *   how many extra attempts an idempotent call gets
  * @param failureThreshold
  *   consecutive failures that open the circuit
  * @param resetTimeout
  *   how long the circuit stays open
  * @param failoverGrace
  *   how long an address that refused a connection is set aside
  * @param retryableStatuses
  *   statuses the caller says are safe to repeat. Empty here; Kafka Connect's 409 "rebalance in progress" is
  *   the first entry, and it arrives with Connect support in M7.
  */
final case class UpstreamConfig(
    name: String,
    urls: NonEmptyList[SafeUrl],
    callTimeout: FiniteDuration = 10.seconds,
    maxConcurrent: PositiveInt = PositiveInt.unsafe(32),
    maxRetries: Int = 2,
    failureThreshold: PositiveInt = PositiveInt.unsafe(5),
    resetTimeout: FiniteDuration = 30.seconds,
    failoverGrace: FiniteDuration = 5.seconds,
    retryableStatuses: Set[Int] = Set.empty,
    retryBase: FiniteDuration = 100.milliseconds,
    urlPolicy: UrlPolicy = UrlPolicy.Strict
)

/** A backend that will not let one broken upstream take a KUI process down.
  *
  * This is the mechanical half of the product's central promise: one slow or dead dependency degrades one
  * part of the UI and nothing else. Every call it makes is bounded, every failure it produces is a typed
  * `KuiError`, and a caller may therefore treat an upstream call the way it treats a local one — as something
  * that finishes.
  */
trait UpstreamClient[F[_]] {

  /** Hand this to any Tapir sttp client interpreter. */
  def backend: Backend[F]

  /** Circuit transitions, for the capability registry. */
  def circuitStates: Stream[F, CircuitEvent]

  /** The same transition stream, acquired as a `Resource` whose subscription is already registered before the
    * resource yields, closing startup races where a breaker trips before a background consumer subscribes.
    */
  def subscribedCircuitStates: Resource[F, Stream[F, CircuitEvent]] =
    Resource.pure(circuitStates)

  def currentState: F[CircuitState]

  /** Returns `Some(openedAt)` while this upstream's circuit breaker is actively open (before `resetTimeout`
    * elapses), allowing streaming transports that bypass the finite request wrapper to fail fast without
    * claiming pool slots.
    */
  def openCircuitSince(using F: Functor[F]): F[Option[Instant]] =
    F.as(currentState, None)
}

/** The exception a caller unwraps to get back the typed error.
  *
  * An sttp backend can only fail with a `Throwable`, so the `KuiError` travels inside one. Nothing else in
  * KUI should ever construct this: it exists so that the error crossing the backend boundary is the same
  * value on both sides rather than something reconstructed from a message.
  */
final case class UpstreamFailure(error: KuiError) extends Exception(error.message)

object UpstreamClient {

  /** Builds the client. Order per call, and each layer is there for a different failure:
    *
    *   1. **URL policy** — the selected failover URL must be one this deployment may call. Production
    *      transports must come from [[HttpTls.resource]] with this same policy: that factory enforces the
    *      numeric socket address, which cannot be secured by a separate preflight DNS lookup;
    *   2. **bulkhead** — fail fast rather than let a slow upstream consume every thread;
    *   3. **circuit breaker** — stop calling something that is plainly down, and find out when it is back;
    *   4. **failover and retry** — try the next address when one refuses a connection, and repeat an
    *      idempotent call with full-jitter backoff;
    *   5. **timeout** — around all attempts, inside breaker protection so deadline expiry counts as failure;
    *   6. **instrumentation** — one span and one measurement per call.
    *
    * The nesting is what makes the timeout meaningful: it is outside the retries, so `callTimeout` bounds the
    * *call*, not each attempt. A caller told "at most ten seconds" gets ten seconds, not ten seconds times
    * three.
    */
  def resource[F[_]: Async](
      config: UpstreamConfig,
      underlying: Backend[F],
      telemetry: Telemetry[F],
      serviceName: ServiceId,
      logger: StructuredLogger[F]
  ): Resource[F, UpstreamClient[F]] =
    for {
      breaker <- Resource.eval(
        CircuitBreaker.make[F](config.name, config.failureThreshold, config.resetTimeout)
      )
      bulkhead <- Resource.eval(Bulkhead.make[F](config.name, config.maxConcurrent))
      failover <- Resource.eval(Failover.make[F](config.urls, config.failoverGrace))
      circuitStateGauge <- Resource.eval(safeCircuitStateGauge[F](telemetry, serviceName))
      _ <- Resource.eval(recordCircuitState(circuitStateGauge, config.name, CircuitState.Closed))
      attempts <- Resource.eval(
        UpstreamInstrumentation.measureAttempts[F](underlying, telemetry, serviceName.value, config.name)
      )
      instrumented <- Resource.eval(
        UpstreamInstrumentation.wrap[F](
          new ResilientBackend[F](attempts, config, breaker, bulkhead, failover),
          telemetry,
          serviceName.value,
          config.name,
          result =>
            result match {
              case Left(UpstreamFailure(_: InfrastructureError.Timeout)) => UpstreamOutcome.Timeout
              case Left(UpstreamFailure(_: InfrastructureError.CircuitOpen)) => UpstreamOutcome.CircuitOpen
              case other => UpstreamInstrumentation.outcomeOf(other)
            }
        )
      )
      _ <- logTransitions[F](breaker, config.name, circuitStateGauge, logger)
    } yield new UpstreamClient[F] {
      val backend: Backend[F] = instrumented

      def circuitStates: Stream[F, CircuitEvent] = breaker.events
      override def subscribedCircuitStates: Resource[F, Stream[F, CircuitEvent]] = breaker.subscribed
      def currentState: F[CircuitState] = breaker.state
      override def openCircuitSince(using Functor[F]): F[Option[Instant]] = breaker.openSince
    }

  /** One INFO line per transition, and **no line per failed call**.
    *
    * A dead upstream that logs on every attempt floods the log at exactly the moment an operator needs to
    * read it — this is the flooding footgun the reference implementation has. A transition is rare, is the
    * thing worth knowing, and carries the last error that caused it.
    *
    * ==Subscribed before the client exists==
    *
    * `breaker.subscribed` and not `breaker.events`. The subscription is registered while this `Resource` is
    * being acquired, which is before `resource` yields the client, so there is no window in which a caller
    * can make a request through a breaker nothing is listening to. Running `events` in a background fiber
    * instead left exactly that window open: an upstream that is already down when KUI starts trips its
    * circuit during start-up, the event is published to no subscribers, and the line an operator needs is
    * never written. Nothing looks wrong — the requests fail correctly — the log is simply silent about why.
    */
  private def logTransitions[F[_]: Async](
      breaker: CircuitBreaker[F],
      upstream: String,
      circuitStateGauge: Gauge[F, Long],
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    breaker.subscribed.flatMap(transitions => drainInto(transitions, upstream, circuitStateGauge, logger))

  private def drainInto[F[_]: Async](
      transitions: fs2.Stream[F, CircuitEvent],
      upstream: String,
      circuitStateGauge: Gauge[F, Long],
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    transitions
      .evalMap { event =>
        val state = event.state.toString.toLowerCase(Locale.ROOT)
        recordCircuitState(circuitStateGauge, upstream, event.state) *>
          Async[F]
            .defer(
              logger.info(
                Map(
                  MetricNames.Attr.Upstream -> upstream,
                  MetricNames.Attr.State -> state
                ) ++ event.lastError.map("error.last" -> _)
              )(s"circuit for $upstream is now $state")
            )
            .handleError(_ => ())
      }
      .compile
      .drain
      .background
      .void

  private def safeCircuitStateGauge[F[_]: Async](
      telemetry: Telemetry[F],
      serviceName: ServiceId
  ): F[Gauge[F, Long]] =
    Async[F]
      .defer(
        telemetry
          .meter(s"kui.${KuiInterceptors.contextOf(serviceName.value)}.upstream")
          .flatMap(
            _.gauge[Long](MetricNames.UpstreamCircuitState)
              .withDescription(
                "Whether an upstream's circuit breaker is closed (0), open (1) or half-open (2)"
              )
              .create
          )
      )
      .recoverWith { case NonFatal(_) =>
        Meter.noop[F].gauge[Long](MetricNames.UpstreamCircuitState).create
      }

  private def recordCircuitState[F[_]: Async](
      gauge: Gauge[F, Long],
      upstream: String,
      state: CircuitState
  ): F[Unit] =
    Async[F]
      .defer(gauge.record(state.code, Attribute(MetricNames.Attr.Upstream, upstream)))
      .recover { case NonFatal(_) => () }

  /** Turns whatever went wrong into the `KuiError` the error table in HTTP-003 promises.
    *
    * The upstream's response **body is discarded** (ADR-034): it may carry another system's internal detail
    * or its credentials, and echoing it into a KUI error would put both in a place a user can read.
    */
  def errorFor(config: UpstreamConfig, outcome: Either[Throwable, Int]): Option[KuiError] =
    outcome match {
      case Right(status) if status == 401 || status == 403 =>
        Some(InfrastructureError.AuthFailed(config.name))
      case Right(status) if status >= 400 => Some(InfrastructureError.Upstream(config.name, status))
      case Right(_) => None

      case Left(CircuitOpenException(upstream, since)) =>
        Some(InfrastructureError.CircuitOpen(upstream, since))

      case Left(BulkheadFullException(upstream)) =>
        // A bulkhead rejection is a timeout of zero milliseconds: nothing was waited for, and the
        // caller is being told the same thing a timeout tells it — this did not happen in time.
        Some(InfrastructureError.Timeout(s"$upstream (bulkhead full)", 0))

      case Left(UpstreamFailure(error)) => Some(error)

      case Left(error) if isCapacityExceededCause(error) =>
        Some(InfrastructureError.Timeout(s"${config.name} (transport queue full)", 0))

      case Left(error) if Failover.isTimeoutCause(error) =>
        Some(InfrastructureError.Timeout(config.name, config.callTimeout.toMillis))

      case Left(error) if isResponseLimitCause(error) =>
        Some(responseLimitFailure(config.name))

      case Left(error) =>
        Some(
          InfrastructureError.Unreachable(
            config.name,
            safeFailureCause(error)
          )
        )
    }

  /** A stable transport diagnostic that cannot copy credentials, hosts, or query strings from an exception.
    *
    * Exception messages are controlled by HTTP clients and the operating system and commonly include the
    * address being dialled. Configured addresses may contain sensitive user-info, so only the exception's
    * static class name is retained for logs.
    */
  private[kui] def safeFailureCause(error: Throwable): String =
    Option(error.getClass.getSimpleName).filter(_.nonEmpty).getOrElse("transport failure")

  private[kui] val DefaultMaxUpstreamMessageLength: Int = 1024

  /** Bounds and sanitizes an upstream JSON error message before it enters error envelopes, SSE frames,
    * `/capabilities` reasons, or audit details. Truncates to `maxLength` characters with `"..."` without
    * splitting UTF-16 surrogate pairs, and replaces ISO control characters and U+2028/U+2029.
    */
  private[kui] def sanitizeUpstreamMessage(
      raw: String,
      maxLength: Int = DefaultMaxUpstreamMessageLength
  ): Option[String] =
    ControlTextSanitizer.sanitizeNonBlank(raw, maxLength, replacement = ' ')

  /** Whether `error`, or anything in its first sixteen causes, is a response-size refusal — sttp's stream
    * ceiling or `BoundedResponse`'s own. Shared with every client that bounds a response body itself, so a
    * new kind of refusal is recognised everywhere at once rather than in whichever copy remembered it.
    */
  private[kui] def isResponseLimitCause(error: Throwable): Boolean =
    Failover.hasCause(error) {
      case _: StreamMaxLengthExceededException | _: BoundedResponse.LimitExceeded => true
      case _ => false
    }

  /** Whether `body` encodes to more than `maxBytes` bytes of UTF-8, without encoding it when that is already
    * decided.
    *
    * A UTF-16 code unit encodes to at least one byte and — counting a surrogate pair's four bytes against its
    * two units — at most three, so a body longer than the ceiling is certainly over it and one at most a
    * third of it is certainly under. Only a body between the two pays for the byte-array copy.
    */
  private[kui] def exceedsUtf8ByteLimit(body: String, maxBytes: Long): Boolean = {
    val units = body.length.toLong

    if units > maxBytes then true
    else if units * 3L <= maxBytes then false
    else body.getBytes(StandardCharsets.UTF_8).length.toLong > maxBytes
  }

  /** Request tag marking a request whose URI already targets the full configured endpoint path.
    *
    * Used by [[UpstreamCredentials]] when sending OAuth token requests through an [[UpstreamClient]] whose
    * configured URL is the full token endpoint (e.g. `https://issuer.example/oauth2/token`), and by Tapir
    * clients that build requests against `baseUri` for `RequestDigest` signing. Without this,
    * [[Failover.rebase]] would prepend `baseUri`'s path a second time, doubling `/oauth2/token` into
    * `/oauth2/token/oauth2/token` or `/kui/...` into `/kui/kui/...`.
    */
  val ExactEndpointPathTag: AttributeKey[Boolean] =
    new AttributeKey[Boolean]("kui.upstream.exactEndpointPath")

  /** Marks a request whose URI already includes the configured upstream base path so failover rebasing
    * replaces scheme and authority without prepending the base path a second time.
    */
  def withExactEndpointPath[T](request: sttp.client4.Request[T]): sttp.client4.Request[T] =
    request.attribute(ExactEndpointPathTag, true)

  /** Request tag opting a request into retries (on transient transport errors and configured
    * `retryableStatuses`) even when its HTTP method is not generically idempotent — for example OAuth
    * `client_credentials` token `POST` requests.
    *
    * Untagged `POST`, `PUT`, `PATCH`, and `DELETE` requests continue to follow [[RetryPolicy.shouldRetry]]
    * strictly and are never retried.
    */
  val RepeatableRequestTag: AttributeKey[Boolean] =
    new AttributeKey[Boolean]("kui.upstream.repeatableRequest")

  /** Marks a request as safe to retry under the upstream's retry policy even when its HTTP method is not in
    * [[RetryPolicy.IdempotentMethods]].
    */
  def withRepeatableRequest[T](request: sttp.client4.Request[T]): sttp.client4.Request[T] =
    request.attribute(RepeatableRequestTag, true)

  /** Rebases a request tagged with [[ExactEndpointPathTag]] onto `base` without prepending `base`'s path a
    * second time when `uri` already starts with `base`'s path, while staying compatible with empty-path
    * requests and preserving per-segment encoding metadata and trailing slashes.
    */
  private[upstream] def rebaseExactEndpoint(uri: Uri, base: SafeUrl): Uri =
    Uri.parse(base.value) match {
      case Left(_) => uri
      case Right(baseUri) =>
        val baseSegments = Failover.nonEmptyPathSegments(baseUri)
        val reqSegments = uri.pathSegments.segments
        val finalSegments = exactEndpointSegments(reqSegments, baseSegments)
        uri
          .scheme(baseUri.scheme.getOrElse("http"))
          .host(baseUri.host.getOrElse(""))
          .port(baseUri.port)
          .withPathSegments(finalSegments)
    }

  private def exactEndpointSegments(
      reqSegments: scala.collection.Seq[Uri.Segment],
      baseSegments: scala.collection.Seq[Uri.Segment]
  ): scala.collection.Seq[Uri.Segment] =
    if baseSegments.isEmpty then reqSegments
    else if reqSegments.isEmpty || (reqSegments.sizeIs == 1 && reqSegments.head.v.isEmpty) then baseSegments
    else if Failover.hasSegmentPrefix(reqSegments, baseSegments) then reqSegments
    else baseSegments ++ reqSegments

  /** Whether `error` (or its bounded cause chain) is a transport-layer address policy refusal. */
  private[kui] def isAddressRejectedCause(error: Throwable): Boolean =
    Failover.hasCause(error) {
      case _: HttpTls.AddressRejected => true
      case _ => false
    }

  /** Policy refusals — either from the per-call URL check (`UpstreamFailure`) or from the transport's
    * resolved-address check (`HttpTls.AddressRejected`) — must fail immediately without retry backoff or
    * failover to another address.
    */
  private[upstream] def isPolicyRefusalCause(error: Throwable): Boolean =
    Failover.hasCause(error) {
      case _: UpstreamFailure | _: HttpTls.AddressRejected => true
      case _ => false
    }

  /** Whether `error` (or its bounded cause chain) is a local transport admission refusal due to a full queue.
    */
  private[kui] def isCapacityExceededCause(error: Throwable): Boolean =
    Failover.hasCause(error) {
      case _: HttpTls.CapacityExceeded => true
      case _ => false
    }

  /** Whether `error` (or its bounded cause chain) is a local transport shutdown refusal. */
  private[kui] def isTransportClosedCause(error: Throwable): Boolean =
    Failover.hasCause(error) {
      case _: HttpTls.TransportClosed => true
      case _ => false
    }

  /** Local transport refusals (`HttpTls.CapacityExceeded`, `HttpTls.TransportClosed`) originate in our own
    * client pool or shutdown lifecycle rather than remote upstream unavailability. They must neither retry
    * nor trip the upstream's circuit breaker.
    */
  private[kui] def isTransportRefusalCause(error: Throwable): Boolean =
    isCapacityExceededCause(error) || isTransportClosedCause(error)

  /** Stable classification for a streamed response that crossed its configured byte ceiling.
    *
    * The marker is private and attached only while translating the typed transport failure. Callers can
    * therefore distinguish this case without interpreting user-visible error text, while the long-standing
    * [[UpstreamFailure]] apply/unapply API remains unchanged.
    */
  def isResponseLimitFailure(error: Throwable): Boolean =
    error match {
      case failure: UpstreamFailure => Option(failure.getCause).contains(ResponseLimitMarker)
      case _ => false
    }

  private def responseLimitFailure(upstream: String): KuiError =
    InfrastructureError.Remote(
      ErrorCode.UpstreamUnavailable,
      s"$upstream$ResponseLimitMessageSuffix",
      Nil
    )

  private val ResponseLimitMessageSuffix = " response exceeded its configured size limit"
  private object ResponseLimitMarker extends RuntimeException("response_limit")

  /** From this status upwards the upstream is telling us it is broken, not that we are.
    *
    * The circuit counts these as failures: something that answers `503` to everything is as down as something
    * that refuses connections, and a breaker that only noticed exceptions would never open for it.
    */
  private val ServerErrorFrom: Int = 500

  final private case class PreparsedBase(
      scheme: String,
      host: String,
      port: Option[Int],
      nonEmptySegments: scala.collection.Seq[Uri.Segment]
  ) {
    def rebase(uri: Uri): Uri = {
      val reqSegments = uri.pathSegments.segments
      val finalSegments =
        if nonEmptySegments.isEmpty then reqSegments
        else if reqSegments.isEmpty then nonEmptySegments
        else nonEmptySegments ++ reqSegments
      uri
        .scheme(scheme)
        .host(host)
        .port(port)
        .withPathSegments(finalSegments)
    }

    def rebaseExactEndpoint(uri: Uri): Uri = {
      val finalSegments = exactEndpointSegments(uri.pathSegments.segments, nonEmptySegments)
      uri
        .scheme(scheme)
        .host(host)
        .port(port)
        .withPathSegments(finalSegments)
    }
  }

  private def parseBase(base: SafeUrl): Option[PreparsedBase] =
    Uri.parse(base.value).toOption.map { baseUri =>
      PreparsedBase(
        scheme = baseUri.scheme.getOrElse("http"),
        host = baseUri.host.getOrElse(""),
        port = baseUri.port,
        nonEmptySegments = Failover.nonEmptyPathSegments(baseUri)
      )
    }

  // ---------------------------------------------------------------------------------------------

  final private class ResilientBackend[F[_]: Async](
      delegate: Backend[F],
      config: UpstreamConfig,
      breaker: CircuitBreaker[F],
      bulkhead: Bulkhead[F],
      failover: Failover[F]
  ) extends DelegateBackend[F, Any](delegate)
      with Backend[F] {

    private val preparsedBases: Map[SafeUrl, PreparsedBase] =
      config.urls.toList.flatMap(url => parseBase(url).map(url -> _)).toMap

    override def send[T](request: GenericRequest[T, Any & Effect[F]]): F[Response[T]] = {
      val bounded = attempt(request, 0).timeoutTo(
        config.callTimeout,
        Async[F].raiseError[Response[T]](
          new TimeoutException(s"${config.name} did not answer within ${config.callTimeout}")
        )
      )
      val call = bulkhead.protect(
        breaker
          .protectClassified(bounded)(response => response.code.code < ServerErrorFrom)(error =>
            !isResponseLimitCause(error) &&
              !isPolicyRefusalCause(error) &&
              !isTransportRefusalCause(error)
          )
      )

      call.handleErrorWith(error => Async[F].raiseError(translate(error)))
    }

    private def isRepeatable(request: GenericRequest[?, ?]): Boolean =
      request.attribute(RepeatableRequestTag).contains(true)

    private def isRetryable(
        request: GenericRequest[?, ?],
        outcome: Either[Throwable, Int]
    ): Boolean =
      if RetryPolicy.shouldRetry(request.method, outcome, config.retryableStatuses) then true
      else if isRepeatable(request) then
        outcome match {
          case Left(_) => true
          case Right(status) => config.retryableStatuses.contains(status)
        }
      else false

    /** One attempt over the healthy addresses, then a retry if the outcome allows it. */
    private def attempt[T](request: GenericRequest[T, Any & Effect[F]], retries: Int): F[Response[T]] =
      failover.candidates
        .flatMap(sendToFirstReachable(request, _))
        .attempt
        .flatMap {
          case Right(response) =>
            val outcome = Right(response.code.code)
            if isRetryable(request, outcome) && retries < config.maxRetries then
              waitThen(retries) *> attempt(request, retries + 1)
            else Async[F].pure(response)

          case Left(error) =>
            val retryable = isRetryable(request, Left(error))
            // Circuit, bulkhead, local transport pool/shutdown, and URL/DNS policy refusals are never
            // retried: each exists to stop calls immediately, and retrying around them would either defeat
            // backpressure or stall on pointless backoff sleeps.
            val isRefusal =
              error.isInstanceOf[CircuitOpenException] ||
                error.isInstanceOf[BulkheadFullException] ||
                isPolicyRefusalCause(error) ||
                isTransportRefusalCause(error)

            val isResponseLimit = isResponseLimitCause(error)

            if retryable && !isRefusal && !isResponseLimit && retries < config.maxRetries then
              waitThen(retries) *> attempt(request, retries + 1)
            else Async[F].raiseError(error)
        }

    private def waitThen(retries: Int): F[Unit] =
      Async[F].sleep(RetryPolicy.backoff(retries, config.retryBase))

    /** Tries each address in turn, rotating past the ones that will not connect.
      *
      * Only a connection-level failure on a replay-safe request (or one known not to have transmitted) moves
      * on to the next address. An address that answered `500` is reachable and is answering; asking the next
      * machine the same question would give the same answer and would hide from the operator that the cluster
      * is unwell rather than unreachable. A URL-policy refusal does not fail over either — the next address
      * would be refused for the same reason.
      *
      * When every address refuses a connection the last failure propagates, and `errorFor` turns it into
      * `Unreachable`.
      */
    private def sendToFirstReachable[T](
        request: GenericRequest[T, Any & Effect[F]],
        urls: NonEmptyList[SafeUrl]
    ): F[Response[T]] =
      urls.tail.foldLeft(sendTo(request, urls.head)) { (previous, url) =>
        previous.handleErrorWith {
          case error
              if !isPolicyRefusalCause(error) &&
                !isTransportRefusalCause(error) &&
                Failover.isConnectionFailure(error) &&
                (RetryPolicy.isIdempotent(request.method) ||
                  isRepeatable(request) ||
                  Failover.isBeforeTransmission(error)) =>
            sendTo(request, url)
          case other => Async[F].raiseError(other)
        }
      }

    private def sendTo[T](
        request: GenericRequest[T, Any & Effect[F]],
        url: SafeUrl
    ): F[Response[T]] = {
      val exactEndpoint = request.attribute(ExactEndpointPathTag).contains(true)
      val rebased = preparsedBases.get(url) match {
        case Some(parsed) =>
          if exactEndpoint then parsed.rebaseExactEndpoint(request.uri)
          else parsed.rebase(request.uri)
        case None =>
          if exactEndpoint then rebaseExactEndpoint(request.uri, url)
          else Failover.rebase(request.uri, url)
      }

      SafeUrl.from(rebased.toString, config.urlPolicy) match {
        case Left(_) =>
          // A redirect, or a caller, that would take KUI somewhere it may not go. This is a policy
          // violation and not a transport failure, so it is not retried and not failed over: the
          // next address would be refused for the same reason.
          Async[F].raiseError(
            UpstreamFailure(
              InfrastructureError.Unreachable(config.name, "refused by the URL policy")
            )
          )

        case Right(_) =>
          delegate
            // Redirect handling is above the socket transport. Only explicitly configured failover
            // endpoints may receive credentials; HttpTls independently disables redirects as well.
            .send(request.method(request.method, rebased).followRedirects(false))
            .attempt
            .flatMap {
              case Right(response) => failover.markHealthy(url).as(response)
              case Left(error)
                  if !isPolicyRefusalCause(error) &&
                    !isTransportRefusalCause(error) &&
                    Failover.isConnectionFailure(error) =>
                failover.markFailed(url) *> Async[F].raiseError(error)
              case Left(error) => Async[F].raiseError(error)
            }
      }
    }

    /** Every failure leaves this backend as an [[UpstreamFailure]], so a caller has one thing to match on
      * rather than a mixture of transport exceptions and KUI errors.
      */
    private def translate(error: Throwable): Throwable =
      if isResponseLimitCause(error) then markedResponseLimitFailure(config.name)
      else errorFor(config, Left(error)).fold(error)(UpstreamFailure.apply)

    private def markedResponseLimitFailure(upstream: String): UpstreamFailure = {
      val failure = UpstreamFailure(responseLimitFailure(upstream))
      val _ = failure.initCause(ResponseLimitMarker)
      failure
    }
  }
}
