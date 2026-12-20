package kui.alerts.api

import java.time.Instant

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import fs2.Stream
import io.circe.syntax.*
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.server.ServerEndpoint

import kui.alerts.application.{AlertChange, AlertStore, AlertUseCases}
import kui.alerts.contract.dto.*
import kui.alerts.contract.{AlertsEndpoints, AlertsStreamEndpoint}
import kui.contracts.sse.SseEventName
import kui.contracts.{ErrorEnvelope, Section}
import kui.http.sse.{Sse, SseConfig, SseEvent}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, CorrelationId}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.Principal

/** The two JSON routes, bound to use cases.
  *
  * ==One rule shapes both, and it is the metrics service's==
  *
  * A request naming a cluster KUI has never heard of **fails** with `404 KUI-CLUSTER-NOT-FOUND`, because the
  * caller followed a link to something that does not exist. Everything else **succeeds**, carrying sections
  * that say what happened. The alerts card sits on a dashboard beside cards that work, and a 4xx would make a
  * feed behaving exactly as designed indistinguishable from a broken one.
  *
  * ==Nothing here decides anything==
  *
  * The permission is `SecuredRoutes`', the read-only refusal and the audit record are `MutationGuard`'s, the
  * "already closed" refusal is the store's, and the choice of section per rule is `AlertsMapping`'s. This
  * module renames fields and turns one instant into a `fetchedAt`.
  */
object AlertsRoutes {

  def apply[F[_]: Async](
      alerts: AlertUseCases[F],
      secured: AlertsApi.Securing[F]
  ): List[ServerEndpoint[Any, F]] =
    List(eventsRoute(alerts, secured), acknowledgeRoute(alerts, secured))

  /** `GET /internal/v1/clusters/{clusterId}/alerts/events`. */
  private def eventsRoute[F[_]: Async](
      alerts: AlertUseCases[F],
      secured: AlertsApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(AlertsEndpoints.events) { principal => (cluster, limit, markRead) =>
      for {
        now <- Clock[F].realTimeInstant
        answer <- alerts.feed(principal, cluster, limit, markRead)
      } yield answer.map(feed => AlertFeedResponse(Section.Ok(AlertsMapping.feed(feed, now), now)))
    }

  /** `POST /internal/v1/clusters/{clusterId}/alerts/events/{eventId}/acknowledgement`.
    *
    * Bodiless, so it is verified in Tapir's *security* stage: an unauthenticated caller is refused before
    * this service parses a byte of what they sent, and `SecuredRoutes.withBody`'s one-stage-later
    * reconstruction is not needed because there are no bytes to reconstruct (ADR-020 Amendment 1).
    */
  private def acknowledgeRoute[F[_]: Async](
      alerts: AlertUseCases[F],
      secured: AlertsApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(AlertsEndpoints.acknowledge) { principal => (_, cluster, rawEventId) =>
      AlertsMapping.eventId(rawEventId) match {
        case Left(invalid) => invalid.asLeft[AcknowledgementDto].pure[F]
        case Right(event) =>
          alerts.acknowledge(principal, cluster, event).map(_.map(AlertsMapping.acknowledged))
      }
    }

  /** `GET /internal/v1/clusters/{clusterId}/alerts/stream`, as a route.
    *
    * It is built separately from [[apply]] because Tapir's `ServerEndpoint` is invariant in its capability
    * parameter once a streaming body is involved, which is the same reason `SecuredRoutes` has a `stream`
    * method beside its `apply`.
    */
  def stream[F[_]: Async](
      store: AlertStore[F],
      secured: AlertsApi.Securing[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, telemetry, logger)
    )((_, cluster) => storeChanges[F](store, cluster).asRight[KuiError].pure[F])

  /** Same as [[stream]], reusing pre-allocated [[Sse.Instruments]] across connections instead of
    * re-registering OpenTelemetry instruments on every incoming SSE request.
    */
  def stream[F[_]: Async](
      store: AlertStore[F],
      secured: AlertsApi.Securing[F],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, instruments, logger)
    )((_, cluster) => storeChanges[F](store, cluster).asRight[KuiError].pure[F])

  /** Use-case-backed overload of [[stream]]: delegates cluster validation and change notifications through
    * [[AlertUseCases.changeStream]] without bypassing the application boundary into [[AlertStore]].
    */
  def stream[F[_]: Async](
      alerts: AlertUseCases[F],
      secured: AlertsApi.Securing[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, telemetry, logger)
    )(alerts.changeStream)

  /** Use-case-backed overload of [[stream]] reusing pre-allocated [[Sse.Instruments]] across connections. */
  def stream[F[_]: Async](
      alerts: AlertUseCases[F],
      secured: AlertsApi.Securing[F],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, instruments, logger)
    )(alerts.changeStream)

  /** Cluster-validating overload of [[stream]]: rejects unknown clusters with `404 KUI-CLUSTER-NOT-FOUND` via
    * [[AlertUseCases.validateCluster]] before opening an SSE subscription against the supplied
    * [[AlertStore]]. Preserved for binary/source compatibility with callers passing custom [[AlertUseCases]]
    * implementations alongside an explicit store.
    */
  def stream[F[_]: Async](
      alerts: AlertUseCases[F],
      store: AlertStore[F],
      secured: AlertsApi.Securing[F],
      telemetry: Telemetry[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, telemetry, logger)
    )((_, cluster) => alerts.validateCluster(cluster).map(_.as(storeChanges[F](store, cluster))))

  /** Cluster-validating overload of [[stream]] reusing pre-allocated [[Sse.Instruments]] across connections.
    * Validates the cluster via [[AlertUseCases.validateCluster]] and opens the SSE subscription against the
    * supplied [[AlertStore]].
    */
  def stream[F[_]: Async](
      alerts: AlertUseCases[F],
      store: AlertStore[F],
      secured: AlertsApi.Securing[F],
      instruments: Sse.Instruments[F],
      logger: StructuredLogger[F],
      config: SseConfig
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    streamEndpoint[F](
      secured,
      logger,
      Sse.stream(_, config, AlertsStreamEndpoint.EventName, instruments, logger)
    )((_, cluster) => alerts.validateCluster(cluster).map(_.as(storeChanges[F](store, cluster))))

  private def streamEndpoint[F[_]: Async](
      secured: AlertsApi.Securing[F],
      logger: StructuredLogger[F],
      wrap: Stream[F, SseEvent] => Stream[F, SseEvent]
  )(
      open: (Principal, ClusterId) => F[Either[KuiError, Stream[F, Either[KuiError, AlertChange]]]]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    List(
      secured.stream(AlertsStreamEndpoint.endpoint[F]) { principal => ctx => cluster =>
        open(principal, cluster).flatMap {
          case Left(error) => error.asLeft[Stream[F, Byte]].pure[F]
          case Right(events) => encodeStream[F](ctx.correlationId, logger, wrap)(events)
        }
      }
    )

  private def encodeStream[F[_]: Async](
      requestCorrelationId: Option[CorrelationId],
      logger: StructuredLogger[F],
      wrap: Stream[F, SseEvent] => Stream[F, SseEvent]
  )(
      events: Stream[F, Either[KuiError, AlertChange]]
  ): F[Either[KuiError, Stream[F, Byte]]] =
    requestCorrelationId
      .fold(Correlation.newRandom[F])(_.pure[F])
      .map { correlationId =>
        // The logging form, under the same stream name as the stream's metrics, so the correlation id the
        // `error` event carries leads to one log entry with the cause in it. The cause still never reaches
        // the wire (ADR-034).
        Sse
          .encode(
            wrap(
              Sse.withErrorEvent(
                renderChangeStream[F](events, correlationId, logStreamError(logger, correlationId, _)),
                correlationId,
                logger,
                AlertsStreamEndpoint.EventName
              )
            )
          )
          .asRight[KuiError]
      }

  private def renderChangeStream[F[_]: Async](
      events: Stream[F, Either[KuiError, AlertChange]],
      correlationId: CorrelationId,
      onError: KuiError => F[Unit]
  ): Stream[F, SseEvent] =
    events
      .evalMap {
        case Right(change) => frame(change.cluster, change.openCount, change.at).pure[F]
        case Left(error) =>
          onError(error) *>
            Clock[F].realTimeInstant.map(now => SseEvent.error(ErrorEnvelope.of(error, correlationId, now)))
      }
      .takeThrough(!_.isTerminal)

  private def storeChanges[F[_]: Async](
      store: AlertStore[F],
      cluster: ClusterId
  ): Stream[F, Either[KuiError, AlertChange]] =
    store.changes
      .filter(_ == cluster)
      .evalMap(changed =>
        for {
          now <- Clock[F].realTimeInstant
          openCount <- store.openCountResult(changed)
        } yield openCount.map(count => AlertChange(changed, count, now))
      )

  /** This cluster's changes, as frames.
    *
    * The store publishes a cluster id whenever its feed moved; the count is read back here rather than
    * carried through the publication, so a subscriber that connects mid-burst gets the count as it *is*
    * rather than as it was at whichever notification it happened to catch.
    *
    * The read is made with the subscriber's own principal and `markRead = None`. Reading a stream is not
    * reading the feed: a bell that cleared itself because its own stream delivered a frame would be a bell
    * that never lit up.
    */
  def changes[F[_]: Async](
      store: AlertStore[F],
      cluster: ClusterId,
      principal: Principal
  ): Stream[F, SseEvent] =
    store.changes
      .filter(_ == cluster)
      .evalMap(changed =>
        for {
          now <- Clock[F].realTimeInstant
          feed <- store.feed(changed, principal, 0, None)
        } yield frame(changed, feed.openCount, now)
      )

  /** [[changes]], with a typed store failure rendered as the error frame it is.
    *
    * A durable store that cannot read its record answers a named [[KuiError]] (`KUI-STORE-ENVELOPE`,
    * `KUI-UPSTREAM-UNAVAILABLE`, ...). That error is sent as one terminal `error` frame carrying its own
    * code, rather than being raised and flattened into `KUI-INTERNAL` by the stream's last-resort handler.
    */
  def changes[F[_]: Async](
      store: AlertStore[F],
      cluster: ClusterId,
      principal: Principal,
      correlationId: CorrelationId
  ): Stream[F, SseEvent] = {
    val _ = principal
    renderChangeStream[F](storeChanges[F](store, cluster), correlationId, _ => Async[F].unit)
  }

  private def logStreamError[F[_]: Async](
      logger: StructuredLogger[F],
      correlationId: CorrelationId,
      error: KuiError
  ): F[Unit] = {
    val context = Map(
      "error.code" -> error.code.wire,
      ContextKeys.CorrelationId -> correlationId.value,
      MetricNames.Attr.Stream -> AlertsStreamEndpoint.EventName
    )
    val message =
      s"the ${AlertsStreamEndpoint.EventName} stream failed with ${error.code.wire} and was ended with an " +
        s"${SseEventName.Error} event"
    Async[F]
      .defer(
        if error.code.httpStatus >= 500 then logger.error(context)(message)
        else logger.warn(context)(message)
      )
      .handleError(_ => ())
  }

  private def frame(cluster: ClusterId, openCount: Int, at: Instant): SseEvent =
    SseEvent.data(AlertsStreamEndpoint.EventName, AlertChangeDto(cluster.value, openCount, at).asJson)
}
