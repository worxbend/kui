package kui.contracts.rbac

import sttp.tapir.AnyEndpoint

import kui.kernel.ClusterId
import kui.security.Principal
import kui.security.rbac.{ClusterFlags, Decision, Rbac, RbacPolicy}

/** May this principal call this endpoint? — the whole question, in one pure function.
  *
  * ==Why it is here and not at each enforcement point==
  *
  * Three places have to answer it and they must never disagree: the gateway, before the call leaves the edge;
  * the service, because a service that trusts its caller is open to anyone who can reach it directly; and the
  * browser, so a control the server would refuse is never drawn as a button. This file compiles for the JVM
  * and for Scala.js and all three call [[decide]].
  *
  * ==What the browser's copy is worth==
  *
  * Nothing, as a security measure, and that is fine — its job is to hide a control, not to protect anything.
  * The two server-side calls are the enforcement, and the second one is not redundant with the first.
  */
object EndpointDecision {

  /** The verdict, together with what could not be answered.
    *
    * `Left` means the question could not be formed at all — the endpoint carries no declaration, or names its
    * resource with a path parameter that this request's path does not have. It is deliberately not folded
    * into `Denied`: a denial is a fact about the caller and belongs in the audit trail as one, while this is
    * a fact about the code, belongs in the log at error level, and should wake somebody. Both refuse the
    * request; only one of them is a bug.
    *
    * Requirements named [[NameSource.RequestBody]] are resolved by [[EndpointAuthorization]] into coarse
    * [[kui.security.rbac.ResourceAccess.anyNamed]] accesses so that `Rbac.decide` enforces the cluster gate,
    * read-only gate, and coarse resource gate (including connector parent fallback) in a single pass.
    */
  def decide(
      policy: RbacPolicy,
      principal: Principal,
      flags: ClusterFlags,
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, Decision] =
    decide(policy, principal, flags, EndpointAuthorization.compile(endpoint), cluster, requestSegments)

  /** Precompiled overload of [[decide]] avoiding per-request Tapir `EndpointInput` AST traversal. */
  def decide(
      policy: RbacPolicy,
      principal: Principal,
      flags: ClusterFlags,
      compiled: EndpointAuthorization.Compiled,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, Decision] =
    EndpointAuthorization.resolveForDecision(compiled, cluster, requestSegments).map { resolved =>
      Rbac.decide(policy, principal, effectiveFlags(resolved.declared, flags), resolved.request)
    }

  /** The exact verdict for an endpoint whose [[NameSource.RequestBody]] fields have been extracted by the
    * owning service.
    *
    * Unlike [[decide]] — which checks `RequestBody` requirements coarsely via
    * [[kui.security.rbac.ResourceAccess.anyNamed]] — this resolves every declared `RequestBody` field against
    * `bodyResources` and enforces full pattern matching in `Rbac.decide`, failing closed (`Left`) if any
    * declared body field is missing or empty.
    */
  def decideWithBody(
      policy: RbacPolicy,
      principal: Principal,
      flags: ClusterFlags,
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, Decision] =
    decideWithBody(
      policy,
      principal,
      flags,
      EndpointAuthorization.compile(endpoint),
      cluster,
      requestSegments,
      bodyResources
    )

  /** Precompiled overload of [[decideWithBody]] avoiding per-request Tapir `EndpointInput` AST traversal. */
  def decideWithBody(
      policy: RbacPolicy,
      principal: Principal,
      flags: ClusterFlags,
      compiled: EndpointAuthorization.Compiled,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, Decision] =
    EndpointAuthorization
      .resolveForDecisionWithBody(compiled, cluster, requestSegments, bodyResources)
      .map { resolved =>
        Rbac.decide(policy, principal, effectiveFlags(resolved.declared, flags), resolved.request)
      }

  /** What is true of the cluster a decision is taken on: nothing at all for a global declaration. */
  private def effectiveFlags(declared: EndpointAuthorization, flags: ClusterFlags): ClusterFlags =
    if declared.global then ClusterFlags.Writable else flags
}
