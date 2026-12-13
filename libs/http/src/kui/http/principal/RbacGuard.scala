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
    * Defaults to [[authorize]] for compatibility with custom implementations; [[RbacGuard.fromPolicy]]
    * overrides this to pass `requestSegments` directly without re-splitting `requestPath` on `/`.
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
    * Defaults to [[authorize]] for compatibility with custom implementations; [[RbacGuard.fromPolicy]]
    * overrides this to enforce exact pattern matching via [[EndpointDecision.decideWithBody]].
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
    * Defaults to [[authorizeWithBody]] for compatibility with custom implementations;
    * [[RbacGuard.fromPolicy]] overrides this to pass `requestSegments` directly without re-splitting
    * `requestPath` on `/`.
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
    * Defaults to `Right(())` for compatibility with custom implementations; [[RbacGuard.fromPolicy]]
    * overrides this to evaluate `Rbac.decide` and refuse unauthorized accesses uniformly with 403.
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
    * unauthorized resources. Defaults to `_ => true` for compatibility with custom implementations;
    * [[RbacGuard.fromPolicy]] overrides this to evaluate `Rbac.decide` against each named resource.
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
}
