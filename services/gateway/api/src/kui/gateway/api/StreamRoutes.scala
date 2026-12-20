package kui.gateway.api

import cats.effect.kernel.Async
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.AnyEndpoint
import sttp.tapir.server.ServerEndpoint

import kui.alerts.contract.AlertsStreamEndpoint
import kui.gateway.api.routing.RbacPreCheck
import kui.gateway.application.GatewayServices
import kui.gateway.application.capability.CapabilitySignals
import kui.gateway.application.client.{ServiceClient, ServiceClients}
import kui.kernel.ServiceId
import kui.ksql.contract.KsqlStreamEndpoint
import kui.message.contract.MessageEndpoints

/** Canonical registry of gateway-relayed upstream SSE streams.
  *
  * Relayed streams cannot go through `ContractRouting.derive` because that derivation waits for a complete
  * response value and re-encodes it. Keeping every relayed stream descriptor in one table lets
  * `GatewayWiring` (pool sizing and route mounting), `DocsRoutes` (OpenAPI documentation), and
  * `EndpointAuthorizationSuite` (edge RBAC verification) derive from a single source of truth.
  */
object StreamRoutes {

  /** Descriptor for one service whose SSE stream is relayed by the gateway. */
  trait Descriptor {
    def serviceId: ServiceId
    def internalEndpoint[F[_]]: AnyEndpoint
    def publicEndpoints[F[_]]: List[AnyEndpoint]

    def mount[F[_]: Async](
        client: ServiceClient[F],
        rbac: RbacPreCheck[F]
    ): List[ServerEndpoint[Fs2Streams[F], F]]

    def mount[F[_]: Async](
        client: ServiceClient[F],
        rbac: RbacPreCheck[F],
        signals: CapabilitySignals[F]
    ): List[ServerEndpoint[Fs2Streams[F], F]]
  }

  /** All relayed stream descriptors in canonical mount and OpenAPI documentation order. */
  val all: List[Descriptor] = List(
    new Descriptor {
      val serviceId: ServiceId = GatewayServices.Message
      def internalEndpoint[F[_]]: AnyEndpoint = MessageEndpoints.browseStream[F]
      def publicEndpoints[F[_]]: List[AnyEndpoint] = MessageStreamRoutes.endpoints[F]

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        MessageStreamRoutes[F](client, rbac)

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F],
          signals: CapabilitySignals[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        MessageStreamRoutes[F](client, rbac, signals)
    },
    new Descriptor {
      val serviceId: ServiceId = GatewayServices.Alerts
      def internalEndpoint[F[_]]: AnyEndpoint = AlertsStreamEndpoint.endpoint[F]
      def publicEndpoints[F[_]]: List[AnyEndpoint] = AlertsStreamRoutes.endpoints[F]

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        AlertsStreamRoutes[F](client, rbac)

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F],
          signals: CapabilitySignals[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        AlertsStreamRoutes[F](client, rbac, signals)
    },
    new Descriptor {
      val serviceId: ServiceId = GatewayServices.Ksql
      def internalEndpoint[F[_]]: AnyEndpoint = KsqlStreamEndpoint.endpoint[F]
      def publicEndpoints[F[_]]: List[AnyEndpoint] = KsqlStreamRoutes.endpoints[F]

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        KsqlStreamRoutes[F](client, rbac)

      def mount[F[_]: Async](
          client: ServiceClient[F],
          rbac: RbacPreCheck[F],
          signals: CapabilitySignals[F]
      ): List[ServerEndpoint[Fs2Streams[F], F]] =
        KsqlStreamRoutes[F](client, rbac, signals)
    }
  )

  /** Every downstream service that relays a long-lived SSE stream through the gateway. */
  val serviceIds: Set[ServiceId] = all.map(_.serviceId).toSet

  /** Every public relayed stream endpoint, in canonical table order, for the merged OpenAPI document. */
  def endpoints[F[_]]: List[AnyEndpoint] = all.flatMap(_.publicEndpoints[F])

  /** Every internal relayed stream endpoint paired with its owning service, for RBAC contract checks. */
  def internalEndpoints[F[_]]: List[(ServiceId, AnyEndpoint)] =
    all.map(descriptor => descriptor.serviceId -> descriptor.internalEndpoint[F])

  /** Mounts relayed stream routes for every streaming service present in `clients`. */
  def mountAll[F[_]: Async](
      clients: ServiceClients[F],
      rbac: RbacPreCheck[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    all.flatMap(descriptor => clients.get(descriptor.serviceId).toList.flatMap(descriptor.mount[F](_, rbac)))

  /** Mounts relayed stream routes for every streaming service present in `clients`, reporting
    * missing-terminal stream drops to `signals`.
    */
  def mountAll[F[_]: Async](
      clients: ServiceClients[F],
      rbac: RbacPreCheck[F],
      signals: CapabilitySignals[F]
  ): List[ServerEndpoint[Fs2Streams[F], F]] =
    all.flatMap(descriptor =>
      clients.get(descriptor.serviceId).toList.flatMap(descriptor.mount[F](_, rbac, signals))
    )
}
