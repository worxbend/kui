package kui.cluster.api

import cats.Applicative
import cats.syntax.all.*
import sttp.tapir.AnyEndpoint

import kui.contracts.rbac.EndpointAuthorization
import kui.http.principal.RbacGuard
import kui.kernel.ClusterId
import kui.kernel.error.KuiError
import kui.security.rbac.{Action, Resource, ResourceAccess}
import kui.security.{Principal, PrincipalKind}

/** Lets another KUI process read the cluster profiles it needs, whatever the deployment's roles say.
  *
  * ==Why==
  *
  * `HttpClusterProfiles` is how the consumer, metrics and alerts services learn which clusters exist and how
  * to reach them. It calls as a [[PrincipalKind.System]] principal with no roles, because it is KUI calling
  * itself and no human is behind it. Under enterprise RBAC with no default role, the ordinary guard refuses a
  * principal with no roles every cluster — so every one of those services silently saw zero clusters, and
  * reported itself healthy while doing so.
  *
  * ==Why this is safe==
  *
  * A `System` principal cannot be obtained from outside: the gateway only ever forwards the `Session` or
  * `Anonymous` principal of the caller it authenticated, and a service verifies every principal's signature,
  * audience and request digest before this runs. And the admission is as narrow as it can be:
  *
  *   - only `System` principals — `Session`, `Bearer` and `Anonymous` callers get the full guard;
  *   - only the two read-only profile-distribution endpoints, named by their declared operation — never a
  *     mutating, administrative or browser-facing route, which still go to the wrapped guard unchanged.
  */
private[api] object SystemProfileAccess {

  /** The declared operations of the profile-distribution endpoints a `System` principal may read. */
  val Operations: Set[String] = Set("cluster.profile", "cluster.stream")

  /** Whether this principal is KUI itself reading a profile-distribution endpoint. */
  def admits(principal: Principal, endpoint: AnyEndpoint): Boolean =
    principal.kind == PrincipalKind.System &&
      EndpointAuthorization.of(endpoint).exists(declared => Operations.contains(declared.operation))

  /** `guard`, except that it admits [[admits]] callers without consulting the deployment's roles. */
  def admitting[F[_]: Applicative](guard: RbacGuard[F]): RbacGuard[F] =
    new RbacGuard[F] {

      private val allowed: F[Either[KuiError, Unit]] = ().asRight[KuiError].pure[F]

      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): F[Either[KuiError, Unit]] =
        if admits(principal, endpoint) then allowed else guard.authorize(principal, endpoint, requestPath)

      override def authorizeSegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String]
      ): F[Either[KuiError, Unit]] =
        if admits(principal, endpoint) then allowed
        else guard.authorizeSegments(principal, endpoint, requestPath, requestSegments)

      // Neither endpoint carries a body; these delegate untouched so that wrapping never weakens a body check.
      override def authorizeWithBody(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] =
        guard.authorizeWithBody(principal, endpoint, requestPath, bodyResources)

      override def authorizeWithBodySegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String],
          bodyResources: Map[String, List[String]]
      ): F[Either[KuiError, Unit]] =
        guard.authorizeWithBodySegments(principal, endpoint, requestPath, requestSegments, bodyResources)

      override def authorizeResources(
          principal: Principal,
          cluster: ClusterId,
          operation: String,
          resources: List[ResourceAccess]
      )(using F: Applicative[F]): F[Either[KuiError, Unit]] =
        guard.authorizeResources(principal, cluster, operation, resources)(using F)

      override def visibilityFilter(
          principal: Principal,
          cluster: ClusterId,
          resource: Resource,
          action: Action
      ): String => Boolean =
        guard.visibilityFilter(principal, cluster, resource, action)
    }
}
