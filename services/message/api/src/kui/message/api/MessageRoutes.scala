package kui.message.api

import cats.effect.kernel.{Async, Clock, Sync}
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint

import kui.contracts.sse.SseEventName
import kui.http.principal.RbacGuard
import kui.http.sse.{Sse, SseConfig, SseEvent}
import kui.kernel.browse.PollBudget
import kui.kernel.error.{DomainError, FieldError, KuiError}
import kui.message.application.{BrowseEvent, BrowseUseCase}
import kui.message.contract.{BrowseStreamParams, MessageEndpoints}
import kui.message.domain.{BrowseLimits, BrowseRequest, FilterRef}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.PrincipalCodec

/** The browse endpoint, bound to the browse use case.
  *
  * ==Where a failure goes==
  *
  * Two places, and which one is not a detail. A request the domain refuses — a live browse anchored to an
  * offset, an empty partition subset — never opens a stream at all: it is a 400 with the field named, which
  * is what lets the browser underline the control the user got wrong. Everything after that is inside a
  * stream whose status line has already been sent, so it becomes the terminal `error` event carrying the same
  * envelope (ADR-035). A failure the stream raises rather than reports is logged once, with its cause, under
  * the correlation id that event names; the wire gets the fixed envelope and nothing of the cause.
  *
  * ==Cancellation==
  *
  * Nothing here has to arrange it, and that is the point worth writing down. The stream this route returns is
  * the use case's, over the record source's, over a `Resource`-held Kafka consumer. When the browser goes
  * away Tapir cancels the response stream, fs2 runs the finalisers, and the consumer is closed. Adding an
  * idle timeout or a manual abort here would be a second mechanism doing the same job less reliably.
  */
object MessageRoutes {

  /** How much one browse may consume before it stops of its own accord.
    *
    * Deliberately not `PollBudget.Conservative`: this is the product's answer rather than a test's, and it is
    * generous in bytes and time because a filtered scan over a real topic legitimately reads a great deal to
    * match a little. The record ceiling is `BrowseLimits.Default.max`, so the budget can never be the thing
    * that stops a browse the caller's own `limit` would have ended.
    */
  val DefaultBudget: PollBudget = BrowseUseCase.DefaultBudget

  /** The stream's name in `kui.stream.active` and `kui.stream.events`. */
  val StreamName: String = "message.browse"

  /** Default maximum event rate (events/sec) applied to unbounded live-tail SSE streams (`live=true`) when
    * the caller has not configured an explicit [[SseConfig.rateLimit]].
    */
  val DefaultLiveRateLimit: Int = 100

  private[api] def effectiveSse(sse: SseConfig, live: Boolean): SseConfig =
    if live && sse.rateLimit.isEmpty then sse.copy(rateLimit = Some(DefaultLiveRateLimit))
    else sse

  def apply[F[_]: Async](
      browse: BrowseUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      telemetry: Telemetry[F],
      guard: RbacGuard[F],
      limits: BrowseLimits = BrowseLimits.Default,
      budget: PollBudget = DefaultBudget,
      sse: SseConfig = SseConfig.default
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    make[F](browse, principals, rejections, logger, guard, limits, budget)((live, source) =>
      Sse.stream(source, effectiveSse(sse, live), StreamName, telemetry, logger)
    )

  /** Same as [[apply]], reusing pre-allocated [[Sse.Instruments]] across browse connections instead of
    * re-registering OpenTelemetry instruments on every request.
    */
  def apply[F[_]: Async](
      browse: BrowseUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      instruments: Sse.Instruments[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    apply[F](
      browse,
      principals,
      rejections,
      logger,
      instruments,
      guard,
      BrowseLimits.Default,
      DefaultBudget,
      SseConfig.default
    )

  /** Same as [[apply]], reusing pre-allocated [[Sse.Instruments]] with explicit limits, budget and SSE
    * configuration.
    */
  def apply[F[_]: Async](
      browse: BrowseUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      instruments: Sse.Instruments[F],
      guard: RbacGuard[F],
      limits: BrowseLimits,
      budget: PollBudget,
      sse: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    make[F](browse, principals, rejections, logger, guard, limits, budget)((live, source) =>
      Sse.stream(source, effectiveSse(sse, live), StreamName, instruments, logger)
    )

  private def make[F[_]: Async](
      browse: BrowseUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      limits: BrowseLimits,
      budget: PollBudget
  )(wrap: (Boolean, Stream[F, SseEvent]) => Stream[F, SseEvent]): List[ServerEndpoint[Fs2Streams[F], F]] = {
    val secured = MessageApi.Securing[F](principals, rejections, logger, guard)

    List(
      secured.stream(MessageEndpoints.browseStream[F]) { _ => ctx => params =>
        // A cursor is resolved by the use case, not here: verifying its signature needs the cursor key,
        // which is exactly the thing the API layer must not hold.
        resolve(browse, params, limits).flatMap {
          case Left(error) => error.asLeft[Stream[F, Byte]].pure[F]
          case Right(request) =>
            ctx.correlationId
              .fold(Correlation.newRandom[F])(_.pure[F])
              .map { correlationId =>
                // The logging form, so the correlation id the `error` event carries leads to one log entry
                // with the cause in it. The cause still never reaches the wire (ADR-034).
                val source = events(browse, request, budget, correlationId, logger)

                Sse
                  .encode(
                    wrap(request.live, Sse.withErrorEvent(source, correlationId, logger, StreamName))
                  )
                  .asRight[KuiError]
              }
        }
      }
    )
  }

  /** The use case's events as frames, with the one event that needs a clock given one. */
  private def events[F[_]: Async](
      browse: BrowseUseCase[F],
      request: BrowseRequest,
      budget: PollBudget,
      correlationId: kui.kernel.CorrelationId,
      logger: StructuredLogger[F]
  ): Stream[F, SseEvent] =
    browse
      .browse(request, budget)
      .evalMap {
        case BrowseEvent.Failed(error) =>
          logTypedFailure(error, correlationId, logger) *>
            Clock[F].realTimeInstant.map(now => Some(MessageMapping.failed(error, correlationId, now)))
        case other => MessageMapping.event(other).pure[F]
      }
      .unNone

  private def logTypedFailure[F[_]: Async](
      error: KuiError,
      correlationId: kui.kernel.CorrelationId,
      logger: StructuredLogger[F]
  ): F[Unit] = {
    val context = Map(
      "error.code" -> error.code.wire,
      ContextKeys.CorrelationId -> correlationId.value,
      MetricNames.Attr.Stream -> StreamName
    )
    val message =
      s"the $StreamName stream failed with ${error.code.wire} and was ended with an ${SseEventName.Error} event"
    Sync[F]
      .defer {
        if error.code.httpStatus >= 500 then logger.error(context)(message)
        else logger.warn(context)(message)
      }
      .handleError(_ => ())
  }

  /** The query parameters, validated by the domain.
    *
    * The validation is `BrowseRequest.of` and not a check written here, because the page endpoint will need
    * the same rules and two validations of one rule is how they stop agreeing.
    */
  /** The browse this request describes: a continuation, or a start position.
    *
    * The two are refused together rather than resolved by a precedence rule. A caller who sent a cursor *and*
    * a `seekTo` means one of them, and picking one silently means half of those callers get a page from
    * somewhere they did not ask for — with a 200 and a well-formed body, which is the shape of failure nobody
    * notices.
    */
  private def resolve[F[_]: Async](
      browse: BrowseUseCase[F],
      params: BrowseStreamParams,
      limits: BrowseLimits
  ): F[Either[KuiError, BrowseRequest]] =
    params.cursor match {
      case None => requestOf(params, limits).pure[F]
      case Some(_) if params.seek.isDefined || params.live.contains(true) =>
        DomainError
          .InvariantViolation(
            "a cursor already says where to start, so it cannot be combined with seekTo or live",
            List(FieldError.of(MessageEndpoints.CursorParam, "on its own"))
          )
          .asLeft[BrowseRequest]
          .pure[F]
      case Some(cursor) =>
        filterOf(params) match {
          case Left(error) => error.asLeft[BrowseRequest].pure[F]
          case Right(requestedFilter) =>
            browse
              .resume(params.cluster, params.topic, cursor, params.stringFilter, limits, params.filterSource)
              .map {
                case Left(error) => Left(error)
                case Right(resumed) =>
                  requestedFilter match {
                    case Some(requested) if !resumed.filter.exists(_.id == requested.id) =>
                      Left(
                        DomainError.InvariantViolation(
                          "filterId does not match the filter bound to this cursor; start a new browse " +
                            "instead of changing the filter mid-pagination",
                          List(FieldError.of(MessageEndpoints.FilterIdParam, "matching the cursor's filter"))
                        )
                      )
                    case _ => Right(resumed)
                  }
              }
        }
    }

  private def requestOf(
      params: BrowseStreamParams,
      limits: BrowseLimits
  ): Either[KuiError, BrowseRequest] =
    for {
      filter <- filterOf(params)
      request <- BrowseRequest
        .of(
          cluster = params.cluster,
          topic = params.topic,
          // No seek given means "the newest records", which is what a person opening a topic wants to see
          // first. It is decided here rather than in the codec so that the choice is visible to a reader of
          // the endpoint instead of buried in a parser.
          seek = params.seek.getOrElse(kui.kernel.browse.SeekMode.Latest),
          direction = params.direction,
          partitions = params.partitions.map(_.toSortedSet.toSet),
          limit = params.limit,
          isolation = params.isolation,
          keySerde = params.keySerde,
          valueSerde = params.valueSerde,
          stringFilter = params.stringFilter,
          filter = filter,
          live = params.live.getOrElse(false),
          limits = limits
        )
        .leftMap(normalizeWireFields)
    } yield request

  private[api] def normalizeWireFields(error: KuiError): KuiError =
    error match {
      case DomainError.InvariantViolation(rule, fields) =>
        DomainError.InvariantViolation(
          rule,
          fields.map {
            case FieldError(Some("seek"), restrictions) =>
              FieldError(Some(MessageEndpoints.SeekParam), restrictions)
            case FieldError(Some("partitions"), restrictions) =>
              FieldError(Some(MessageEndpoints.PartitionParam), restrictions)
            case other => other
          }
        )
      case other => other
    }

  /** The smart filter this browse names, if it names one.
    *
    * A `filterSource` with no `filterId` is dropped rather than refused, and that is deliberate: the id is
    * the handle, and a source without one is a caller who has not registered their expression yet. A
    * malformed id *is* refused, by `FilterRef.of`, which is what turns `filterId=nonsense` into a 400 naming
    * the parameter instead of a stream that opens a consumer and then fails.
    */
  private def filterOf(params: BrowseStreamParams): Either[KuiError, Option[FilterRef]] =
    params.filterId.traverse(id => FilterRef.of(id, params.filterSource))
}
