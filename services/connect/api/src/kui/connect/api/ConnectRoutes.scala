package kui.connect.api

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import sttp.tapir.Endpoint
import sttp.tapir.server.ServerEndpoint

import kui.connect.application.ConnectUseCases
import kui.connect.contract.ConnectEndpoints
import kui.connect.contract.dto.*
import kui.connect.domain.ConnectorOperation
import kui.contracts.ErrorEnvelope
import kui.http.principal.RbacGuard
import kui.kernel.{ClusterId, ConnectName}
import kui.security.rbac.{Action, Resource}
import kui.security.{Principal, SignedPrincipal}

/** The four routes, bound to use cases.
  *
  * ==One rule shapes the read and the opposite rule shapes the writes==
  *
  * A read naming a cluster KUI has never heard of **fails** with `404 KUI-CLUSTER-NOT-FOUND`, because the
  * caller followed a link to something that does not exist. Everything else about a read **succeeds**,
  * carrying sections that say what happened — a Connect cluster that is down, rebalancing or half-answering
  * is a row on a working screen, and a 4xx would make a worker behaving exactly as designed indistinguishable
  * from a broken KUI.
  *
  * A write is the other way round. A pause that did not happen must not answer 200 with a document saying so:
  * the browser would show a success toast that is true about the response and false about the connector.
  *
  * ==Nothing here decides anything==
  *
  * The permission is `SecuredRoutes`', the read-only refusal and the audit record are `MutationGuard`'s, the
  * classification of a rebalance is `ConnectHttp`'s, and the choice of section per worker is
  * `ConnectMapping`'s. This module validates two path parameters and turns one instant into a `fetchedAt`.
  *
  * ==Visibility (ADR-021)==
  *
  * The read is declared cluster-scoped, because a list filters rather than refuses, so the permission check
  * admits anyone who may reach the cluster. Which Connect clusters each caller then sees is decided here,
  * through `RbacGuard.visibilityFilter` over `CONNECT:VIEW` — the same name the writes are authorized
  * against, so a grant on `analytics` neither restarts nor reads `payments`. A caller who may see none of a
  * cluster's Connect clusters is answered `not_configured`, which is also what a cluster without Kafka
  * Connect answers: a 403, or an empty list, would tell them that something they may not see exists. A
  * deployment without roles takes the filter's fast path and is unaffected.
  */
object ConnectRoutes {

  /** The routes, deriving row-level `CONNECT:VIEW` visibility from `secured`'s own [[RbacGuard]] so that
    * route-level permission checks and list filtering always enforce the same policy (ADR-021).
    */
  def apply[F[_]: Async](
      connect: ConnectUseCases[F],
      secured: ConnectApi.Securing[F]
  ): List[ServerEndpoint[Any, F]] =
    build[F](connect, secured)((principal, cluster) =>
      visibleConnects(secured.visibilityFilter(principal, cluster, Resource.Connect, Action.ConnectView))
    )

  /** The routes, with the connector list narrowed to the Connect clusters the caller may see.
    *
    * @param guard
    *   the same guard `secured` was built with, so that the route-level permission check and the row-level
    *   visibility filter are decided by one policy
    */
  def apply[F[_]: Async](
      connect: ConnectUseCases[F],
      secured: ConnectApi.Securing[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Any, F]] =
    build[F](connect, secured)((principal, cluster) =>
      visibleConnects(guard.visibilityFilter(principal, cluster, Resource.Connect, Action.ConnectView))
    )

  private def build[F[_]: Async](
      connect: ConnectUseCases[F],
      secured: ConnectApi.Securing[F]
  )(visibleFor: (Principal, ClusterId) => ConnectName => Boolean): List[ServerEndpoint[Any, F]] =
    List(
      connectorsRoute(connect, secured, visibleFor),
      operationRoute(ConnectEndpoints.pause, ConnectorOperation.Pause, connect, secured),
      operationRoute(ConnectEndpoints.resume, ConnectorOperation.Resume, connect, secured),
      operationRoute(ConnectEndpoints.restart, ConnectorOperation.Restart, connect, secured)
    )

  /** `GET /internal/v1/clusters/{clusterId}/connect/connectors`.
    *
    * The predicate reaches the use case, which leaves an invisible worker uncalled; the listing is narrowed
    * again here as the backstop for an implementation that ignores it. That second pass is idempotent over an
    * answer that was already filtered, and it means a lossy implementation can cost a worker call but can
    * never hand a hidden worker's connectors to the caller.
    */
  private def connectorsRoute[F[_]: Async](
      connect: ConnectUseCases[F],
      secured: ConnectApi.Securing[F],
      visibleFor: (Principal, ClusterId) => ConnectName => Boolean
  ): ServerEndpoint[Any, F] =
    secured(ConnectEndpoints.connectors) { principal => cluster =>
      val visible = visibleFor(principal, cluster)

      for {
        now <- Clock[F].realTimeInstant
        answer <- connect.connectors(principal, cluster, visible)
      } yield answer.map(listing => ConnectMapping.response(listing.restrictedTo(visible), now))
    }

  /** Whether the caller may see the Connect cluster with this name on `cluster`. */
  private def visibleConnects(byName: String => Boolean): ConnectName => Boolean =
    connect => byName(connect.value)

  /** `POST /internal/v1/clusters/{clusterId}/connect/{connectName}/connectors/{connectorName}/{operation}`.
    *
    * Bodiless, so it is verified in Tapir's *security* stage: an unauthenticated caller is refused before
    * this service parses a byte of what they sent, and `SecuredRoutes.withBody`'s one-stage-later
    * reconstruction is not needed because there are no bytes to reconstruct (ADR-020 Amendment 1).
    *
    * All three are built by one function, so a fourth operation cannot arrive with a subtly different order
    * of validation, refusal and audit — the property `ConnectRoutesSuite` asserts by counting what the worker
    * was asked.
    */
  private def operationRoute[F[_]: Async](
      endpoint: Endpoint[
        SignedPrincipal,
        (String, kui.kernel.ClusterId, String, String),
        ErrorEnvelope,
        ConnectorOperationDto,
        Any
      ],
      operation: ConnectorOperation,
      connect: ConnectUseCases[F],
      secured: ConnectApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(endpoint) { principal => (_, cluster, rawConnect, rawConnector) =>
      val names = for {
        connectName <- ConnectMapping.connectName(rawConnect)
        connectorName <- ConnectMapping.connectorName(rawConnector)
      } yield (connectName, connectorName)

      names match {
        case Left(invalid) => invalid.asLeft[ConnectorOperationDto].pure[F]
        case Right((connectName, connectorName)) =>
          connect
            .operate(principal, cluster, connectName, connectorName, operation)
            .map(_.map(ConnectMapping.accepted))
      }
    }
}
