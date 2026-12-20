package kui.gateway.application.capability

import java.util.Locale

import scala.util.control.NonFatal

import cats.Applicative
import cats.effect.kernel.{Async, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.gateway.application.client.ServiceClients
import kui.http.upstream.CircuitEvent
import kui.kernel.ServiceId
import kui.observability.MetricNames

/** Turns every circuit-breaker transition into a capability signal.
  *
  * Without this, an open breaker would be invisible to the user. The breaker's whole purpose is to stop
  * calling a service that is failing, which means the readiness poll stops reaching it too — so the gateway
  * would know perfectly well that a service was unusable and the sidebar would still say it was fine, until
  * the next poll timed out. The feed closes that gap in the moment the breaker trips.
  */
object CircuitFeed {

  def resource[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F]
  ): Resource[F, Unit] =
    run[F](clients, signals, logger = None)

  /** Same as [[resource]], logging any non-fatal failure to apply a transition or read the circuit stream so
    * one transient error never silently kills circuit-breaker capability updates.
    */
  def resource[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F],
      logger: StructuredLogger[F]
  ): Resource[F, Unit] =
    run[F](clients, signals, logger = Some(logger))

  private def run[F[_]: Async](
      clients: ServiceClients[F],
      signals: CapabilitySignals[F],
      logger: Option[StructuredLogger[F]]
  ): Resource[F, Unit] =
    for {
      subscriptions <- clients.all.traverse(client =>
        client.subscribedCircuitStates.map(stream => (client.service, stream))
      )
      isolated = subscriptions.map { case (service, stream) =>
        stream
          .evalMap(event =>
            report(event, signals).recoverWith { case NonFatal(error) =>
              logEventFailure(logger, event, error)
            }
          )
          .handleErrorWith {
            case NonFatal(error) => Stream.exec(logStreamFailure(logger, service, error))
            case fatal => Stream.raiseError[F](fatal)
          }
      }
      _ <- Stream.emits(isolated).parJoinUnbounded.compile.drain.background.void
    } yield ()

  private def logEventFailure[F[_]: Async](
      logger: Option[StructuredLogger[F]],
      event: CircuitEvent,
      error: Throwable
  ): F[Unit] =
    Async[F]
      .defer(
        logger.traverse_(
          _.warn(
            Map(
              MetricNames.Attr.Service -> event.upstream,
              MetricNames.Attr.State -> event.state.toString.toLowerCase(Locale.ROOT)
            ),
            error
          )(s"failed to apply circuit transition for ${event.upstream}")
        )
      )
      .recover { case NonFatal(_) => () }

  private def logStreamFailure[F[_]: Async](
      logger: Option[StructuredLogger[F]],
      service: ServiceId,
      error: Throwable
  ): F[Unit] =
    Async[F]
      .defer(
        logger.traverse_(
          _.warn(
            Map(MetricNames.Attr.Service -> service.value),
            error
          )(s"circuit state feed for ${service.value} terminated with an error")
        )
      )
      .recover { case NonFatal(_) => () }

  /** The breaker names its upstream by the service id, which is how `SttpServiceClient` configures it. An
    * event for a name that is not a service id is dropped rather than guessed at.
    *
    * `ServiceId.from` and not `unsafe`, because `unsafe` validates nothing and `CapabilitySignals.update`
    * creates whatever key it is handed: a breaker configured with a name that is not a service — an OAuth
    * token endpoint, say — would otherwise publish itself to the browser as a capability of its own, in
    * whatever state the breaker was in. W13-A1 measured that this sentence described nothing.
    */
  def report[F[_]: Applicative](event: CircuitEvent, signals: CapabilitySignals[F]): F[Unit] =
    // Service scope: a breaker is about the connection to a service, so its state applies to the
    // service key and every already-known cluster key owned by that service.
    ServiceId
      .from(event.upstream)
      .fold(
        _ => Applicative[F].unit,
        service => signals.updateServiceScope(service)(_.copy(circuit = Some(event.state)))
      )
}
