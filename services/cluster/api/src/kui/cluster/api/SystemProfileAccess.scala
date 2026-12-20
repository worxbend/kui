package kui.cluster.api

import cats.Applicative
import sttp.tapir.AnyEndpoint

import kui.contracts.rbac.EndpointAuthorization
import kui.http.principal.RbacGuard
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
  *   - only the three read-only profile-distribution endpoints (`cluster.list`, `cluster.profile`, and
  *     `cluster.stream`), named by their declared operation — never a mutating, administrative or
  *     single-cluster browser route, which still go to the wrapped guard unchanged.
  */
private[api] object SystemProfileAccess {

  /** The declared operations of the profile-distribution endpoints a `System` principal may read. */
  val Operations: Set[String] = Set("cluster.list", "cluster.profile", "cluster.stream")

  /** Whether this principal is KUI itself reading a profile-distribution endpoint. */
  def admits(principal: Principal, endpoint: AnyEndpoint): Boolean =
    principal.kind == PrincipalKind.System &&
      EndpointAuthorization.of(endpoint).exists(declared => Operations.contains(declared.operation))

  /** `guard`, except that it admits [[admits]] callers without consulting the deployment's roles, while
    * forwarding every other method — including segment-aware, body-named, resource-list, and visibility
    * checks — via [[RbacGuard.allowWhen]].
    */
  def admitting[F[_]: Applicative](guard: RbacGuard[F]): RbacGuard[F] =
    RbacGuard.allowWhen[F](guard)(admits)
}
