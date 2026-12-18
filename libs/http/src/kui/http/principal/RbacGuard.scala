package kui.http.principal

import scala.annotation.unused

import cats.Applicative
import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.tapir.AnyEndpoint

import kui.contracts.rbac.{EndpointAuthorization, EndpointDecision}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, KuiError}
import kui.observability.ContextKeys
import kui.security.Principal
import kui.security.rbac.{
  AccessRequest,
  Action,
  ClusterFlags,
  Decision,
  OperationName,
  Rbac,
  RbacPolicy,
  Resource,
  ResourceAccess
}

/** A service's own permission check, run on every route it serves.
  *
  * ==Why a second check==
  *
  * The gateway already refused this call if the caller had no permission for it, and that check is the one
  * that saves the work. This one is the one that is load-bearing. A KUI service listens on its own port, in
  * its own container, and anything that can reach that port and mint a principal the service will verify can
  * call it — the gateway is not a wall, it is a door. ADR-021 says every service re-runs the decision from
  * the signed principal for exactly that reason, and a service that skips it is open to whatever else shares
  * its network.
  *
  * It is not a copy of the gateway's rule. Both call `EndpointDecision.decide` over the same declaration the
  * endpoint carries, so there is one rule with two enforcement points, which is the only arrangement in which
  * they cannot disagree.
  *
  * ==What it can check that the gateway cannot==
  *
  * The cluster's name and the resource's name, from the same path — and, in due course, the names that are
  * only in the request body, which the gateway does not decode. `SecuredRoutes.withBody` has the decoded
  * input in hand and is where that check belongs; it is not implemented here yet, and the endpoints in that
  * position are enumerated by the gateway's `EndpointAuthorizationSuite` rather than left to be discovered.
  *
  * ==Implementing it==
  *
  * Do not, if it can be helped. Only [[authorize]] is abstract, and every other method has a default that
  * exists so that the trait could grow without breaking the implementations that predate it — which makes
  * every default **lossy**, and one of them **fail-open**:
  *
  *   - [[authorizeSegments]] and [[authorizeWithBodySegments]] drop the decoded segments and re-split the
  *     joined path, so a `%2F` inside a path parameter shifts which segment is read as the cluster;
  *   - [[authorizeWithBody]] drops the body-named resources and checks the path alone;
  *   - [[authorizeResources]] answers `Right(())` without checking anything;
  *   - [[visibilityFilter]] shows everything.
  *
  * [[SecuredRoutes]] only ever calls the segment-aware methods, so a guard that overrides [[authorize]] alone
  * is consulted through the lossy defaults on every request. Build a guard with [[RbacGuard.fromPolicy]] when
  * the cluster flags are fixed, or with [[RbacGuard.live]] when they come from a snapshot that changes at
  * runtime; both override every method.
  */
trait RbacGuard[F[_]] {

  /** @param requestPath
    *   the request's path as it arrived, `/internal/v1/clusters/local/topics/orders`
    */
  def authorize(
      principal: Principal,
      endpoint: AnyEndpoint,
      requestPath: String
  ): F[Either[KuiError, Unit]]

  /** Segment-aware counterpart to [[authorize]].
    *
    * Passing decoded path segments directly prevents `%2F`-encoded `/` characters inside a path parameter
    * from shifting segment alignment when [[EndpointAuthorization.pathValue]] aligns segments from the right.
    *
    * Defaults to [[authorize]] for compatibility with custom implementations. The default is **lossy**: it
    * ignores `requestSegments` and lets the implementation re-split the decoded `requestPath`, which is the
    * misalignment this method exists to prevent. [[RbacGuard.fromPolicy]] and [[RbacGuard.live]] override it
    * to pass `requestSegments` through unchanged.
    */
  def authorizeSegments(
      principal: Principal,
      endpoint: AnyEndpoint,
      requestPath: String,
      @unused requestSegments: List[String]
  ): F[Either[KuiError, Unit]] =
    authorize(principal, endpoint, requestPath)

  /** Authorizes an endpoint carrying [[kui.contracts.rbac.NameSource.RequestBody]] requirements against the
    * concrete resource names decoded from its request body.
    *
    * Defaults to [[authorize]] for compatibility with custom implementations. The default is **lossy**: it
    * ignores `bodyResources`, so the names in the body are never checked. [[RbacGuard.fromPolicy]] and
    * [[RbacGuard.live]] override it to enforce exact pattern matching via
    * [[EndpointDecision.decideWithBody]].
    */
  def authorizeWithBody(
      principal: Principal,
      endpoint: AnyEndpoint,
      requestPath: String,
      @unused bodyResources: Map[String, List[String]]
  ): F[Either[KuiError, Unit]] =
    authorize(principal, endpoint, requestPath)

  /** Segment-aware counterpart to [[authorizeWithBody]].
    *
    * Defaults to [[authorizeWithBody]] for compatibility with custom implementations. The default is
    * **lossy** twice over: it ignores `requestSegments`, and [[authorizeWithBody]]'s own default then ignores
    * `bodyResources`. [[RbacGuard.fromPolicy]] and [[RbacGuard.live]] override it to pass both through.
    */
  def authorizeWithBodySegments(
      principal: Principal,
      endpoint: AnyEndpoint,
      requestPath: String,
      @unused requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): F[Either[KuiError, Unit]] =
    authorizeWithBody(principal, endpoint, requestPath, bodyResources)

  /** Authorizes an explicit list of resource accesses on `cluster`, used by endpoints whose target resources
    * are carried inside a decoded request body rather than path parameters (for example multi-topic track).
    *
    * Defaults to `Right(())` for compatibility with custom implementations. The default **fails open**: a
    * guard that does not override it allows every access it is asked about. [[RbacGuard.fromPolicy]] and
    * [[RbacGuard.live]] override it to evaluate `Rbac.decide` and refuse unauthorized accesses uniformly with
    * 403.
    */
  def authorizeResources(
      @unused principal: Principal,
      @unused cluster: ClusterId,
      @unused operation: String,
      @unused resources: List[ResourceAccess]
  )(using Applicative[F]): F[Either[KuiError, Unit]] =
    ().asRight[KuiError].pure[F]

  /** Returns a per-resource visibility predicate for list/index endpoints on `cluster`.
    *
    * List endpoints filter rather than refusing with 403 (ADR-021): a denial would leak the existence of
    * unauthorized resources. Defaults to `_ => true` for compatibility with custom implementations, which
    * **shows everything**; [[RbacGuard.fromPolicy]] and [[RbacGuard.live]] override it to evaluate
    * `Rbac.decide` against each named resource.
    */
  def visibilityFilter(
      @unused principal: Principal,
      @unused cluster: ClusterId,
      @unused resource: Resource,
      @unused action: Action
  ): String => Boolean =
    _ => true
}

object RbacGuard {

  /** The path parameter every cluster-scoped endpoint names its cluster with.
    *
    * A service reads the cluster off the path by parameter name rather than by position, because unlike the
    * gateway it is not restricted to erased `AnyEndpoint`s in a list — and a name survives a path being
    * re-arranged, which a position does not.
    */
  val ClusterIdParam: String = "clusterId"

  /** Allows everything. For a suite that is testing something else, and for a composition root that has not
    * been given a policy yet — the guard is then the gateway's alone, which is a weaker deployment and should
    * not be the default anywhere it can be avoided.
    */
  def allowAll[F[_]: Applicative]: RbacGuard[F] =
    new RbacGuard[F] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): F[Either[KuiError, Unit]] = ().asRight[KuiError].pure[F]
    }

  /** The real guard: this deployment's roles, and what it knows about each cluster.
    *
    * @param flagsFor
    *   whether a cluster is read-only. A service knows this from its own configuration, so the refusal does
    *   not depend on the gateway having been asked first
    */
  def fromPolicy[F[_]: Sync](
      policy: RbacPolicy,
      flagsFor: ClusterId => ClusterFlags,
      logger: StructuredLogger[F]
  ): RbacGuard[F] =
    new RbacGuard[F] {

      private val refusal: KuiError =
        ApplicationError.Forbidden("You do not have permission to do that")

      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): F[Either[KuiError, Unit]] =
        authorizeSegments(principal, endpoint, requestPath, pathSegments(requestPath))

      override def authorizeSegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String]
      ): F[Either[KuiError, Unit]] = {
        val cluster = clusterFromPath(endpoint, requestSegments)
        val flags = cluster.fold(ClusterFlags.Writable)(flagsFor)

        evaluate(
          principal,
          requestPath,
          cluster,
          EndpointDecision.decide(policy, principal, flags, endpoint, cluster, requestSegments)
        )
      }

      override def authorizeWithBody(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] =
        authorizeWithBodySegments(principal, endpoint, requestPath, pathSegments(requestPath), bodyResources)

      override def authorizeWithBodySegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String],
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] = {
        val cluster = clusterFromPath(endpoint, requestSegments)
        val flags = cluster.fold(ClusterFlags.Writable)(flagsFor)

        evaluate(
          principal,
          requestPath,
          cluster,
          EndpointDecision.decideWithBody(
            policy,
            principal,
            flags,
            endpoint,
            cluster,
            requestSegments,
            bodyResources
          )
        )
      }

      override def authorizeResources(
          principal: Principal,
          cluster: ClusterId,
          operation: String,
          resources: List[ResourceAccess]
      )(using F: Applicative[F]): F[Either[KuiError, Unit]] = {
        val flags = flagsFor(cluster)
        val request = AccessRequest(Some(cluster), resources, OperationName(operation))

        Rbac.decide(policy, principal, flags, request) match {
          case Decision.Allowed => F.pure(().asRight[KuiError])

          case Decision.Denied(reason) =>
            logger
              .warn(
                Map(
                  ContextKeys.UserId -> PrincipalVerification.hashedUserId(principal),
                  "operation" -> sanitizeForLog(operation),
                  "cluster" -> cluster.value,
                  "reason" -> sanitizeForLog(reason.describe)
                )
              )("a request was refused by this service's own permission check")
              .as(refusal.asLeft[Unit])
        }
      }

      override def visibilityFilter(
          principal: Principal,
          cluster: ClusterId,
          resource: Resource,
          action: Action
      ): String => Boolean =
        if !policy.enabled then _ => true
        else {
          val flags = flagsFor(cluster)
          val operation = OperationName(s"list:${resource.wire}")
          name =>
            Rbac
              .decide(
                policy,
                principal,
                flags,
                AccessRequest(
                  Some(cluster),
                  List(ResourceAccess.named(resource, name, action)),
                  operation
                )
              )
              .isAllowed
        }

      private def pathSegments(requestPath: String): List[String] =
        requestPath.split('/').iterator.filter(_.nonEmpty).toList

      private def clusterFromPath(endpoint: AnyEndpoint, segments: List[String]): Option[ClusterId] =
        EndpointAuthorization
          .pathValue(endpoint, ClusterIdParam, segments)
          .flatMap(ClusterId.from(_).toOption)

      private def sanitizeForLog(value: String): String =
        if value.forall(c => c >= 0x20 && c != 0x7f) then value
        else
          value.flatMap {
            case '\r' => "\\r"
            case '\n' => "\\n"
            case '\t' => "\\t"
            case c if c < 0x20 || c == 0x7f => "?"
            case c => c.toString
          }

      private def evaluate(
          principal: Principal,
          requestPath: String,
          cluster: Option[ClusterId],
          outcome: Either[String, Decision]
      ): F[Either[KuiError, Unit]] =
        outcome match {
          case Right(Decision.Allowed) => ().asRight[KuiError].pure[F]

          case Right(Decision.Denied(reason)) =>
            logger
              .warn(
                Map(
                  ContextKeys.UserId -> PrincipalVerification.hashedUserId(principal),
                  "path" -> sanitizeForLog(requestPath),
                  "cluster" -> cluster.fold("-")(_.value),
                  "reason" -> sanitizeForLog(reason.describe)
                )
              )("a request was refused by this service's own permission check")
              .as(refusal.asLeft[Unit])

          case Left(problem) =>
            logger
              .error(Map("path" -> sanitizeForLog(requestPath)))(
                s"$problem; the request was refused because it could not be authorized"
              )
              .as(refusal.asLeft[Unit])
        }
    }

  /** [[fromPolicy]], over cluster flags that are read again for every decision.
    *
    * For a composition root whose clusters change while it runs — profiles resolved from the config store,
    * say — so a cluster made read-only a minute ago is refused writes now, not after a restart. Every
    * effectful method reads `currentFlags` once and forwards to [[fromPolicy]] over that snapshot with its
    * own arguments unchanged: the decoded segments, the body-named resources and the `Applicative` all reach
    * the real check. This is the point of the combinator. A hand-written decorator that forwards only
    * [[RbacGuard.authorize]] leaves every other method on the trait's lossy defaults, and since
    * [[SecuredRoutes]] calls the segment-aware methods, that guard re-splits a joined, decoded path — so a
    * request for `consumer-groups/team%2Fapp` on `prod` is decided for cluster `consumer-groups` and group
    * `app`.
    *
    * [[RbacGuard.visibilityFilter]] is synchronous, so it cannot read `currentFlags`; it decides as though
    * every cluster were writable. That is exact for the `VIEW` actions list endpoints filter by, which the
    * read-only gate never refuses. For an altering action it can show an item on a read-only cluster, but
    * only as a hint: the mutation itself still goes through the effectful checks above, which read the
    * current flags and refuse it.
    *
    * @param currentFlags
    *   the flags of every cluster as they are now, evaluated once per decision
    */
  def live[F[_]: Sync](
      policy: RbacPolicy,
      currentFlags: F[ClusterId => ClusterFlags],
      logger: StructuredLogger[F]
  ): RbacGuard[F] =
    new RbacGuard[F] {

      private val current: F[RbacGuard[F]] =
        currentFlags.map(flagsFor => fromPolicy[F](policy, flagsFor, logger))

      private val flagIndependent: RbacGuard[F] =
        fromPolicy[F](policy, _ => ClusterFlags.Writable, logger)

      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): F[Either[KuiError, Unit]] =
        current.flatMap(_.authorize(principal, endpoint, requestPath))

      override def authorizeSegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String]
      ): F[Either[KuiError, Unit]] =
        current.flatMap(_.authorizeSegments(principal, endpoint, requestPath, requestSegments))

      override def authorizeWithBody(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] =
        current.flatMap(_.authorizeWithBody(principal, endpoint, requestPath, bodyResources))

      override def authorizeWithBodySegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String],
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] =
        current.flatMap(
          _.authorizeWithBodySegments(principal, endpoint, requestPath, requestSegments, bodyResources)
        )

      override def authorizeResources(
          principal: Principal,
          cluster: ClusterId,
          operation: String,
          resources: List[ResourceAccess]
      )(using F: Applicative[F]): F[Either[KuiError, Unit]] =
        current.flatMap(_.authorizeResources(principal, cluster, operation, resources)(using F))

      override def visibilityFilter(
          principal: Principal,
          cluster: ClusterId,
          resource: Resource,
          action: Action
      ): String => Boolean =
        flagIndependent.visibilityFilter(principal, cluster, resource, action)
    }
}
