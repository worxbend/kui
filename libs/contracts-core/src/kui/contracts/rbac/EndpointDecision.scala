package kui.contracts.rbac

import scala.annotation.tailrec

import sttp.tapir.AnyEndpoint

import kui.kernel.ClusterId
import kui.security.Principal
import kui.security.rbac.{ClusterFlags, Decision, DenialReason, Permission, Rbac, RbacPolicy, ResourceAccess}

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
    */
  def decide(
      policy: RbacPolicy,
      principal: Principal,
      flags: ClusterFlags,
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, Decision] =
    EndpointAuthorization.resolveForDecision(endpoint, cluster, requestSegments).map { resolved =>
      val declared = resolved.declared.requirements
      // A global declaration is about KUI itself: no cluster, and so no cluster or read-only gate, whatever
      // the path happens to name. `resolveForDecision` has already dropped the cluster from the request.
      val scope = resolved.request.cluster
      val scopeFlags = effectiveFlags(resolved.declared, flags)

      if !policy.enabled then readOnlyGate(scopeFlags, scope, declared).getOrElse(Decision.Allowed)
      else
        clusterGate(policy, principal, scope)
          .orElse(readOnlyGate(scopeFlags, scope, declared))
          .getOrElse {
            val granted = Rbac.effectivePermissions(policy, principal, scope)
            resourceGate(granted, resolved.request.resources)
              .orElse(bodyNamedGate(granted, declared))
              .getOrElse(Decision.Allowed)
          }
    }

  /** The exact verdict for an endpoint whose [[NameSource.RequestBody]] fields have been extracted by the
    * owning service.
    *
    * Unlike [[decide]] — which runs the gateway's coarse [[bodyNamedGate]] — this resolves every declared
    * `RequestBody` field against `bodyResources` and enforces full pattern matching in `Rbac.decide`, failing
    * closed (`Left`) if any declared body field is missing or empty.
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
    EndpointAuthorization
      .accessRequestWithBody(endpoint, cluster, requestSegments, bodyResources)
      .map { request =>
        val scopeFlags =
          EndpointAuthorization.of(endpoint).fold(flags)(declared => effectiveFlags(declared, flags))
        Rbac.decide(policy, principal, scopeFlags, request)
      }

  /** What is true of the cluster a decision is taken on: nothing at all for a global declaration. */
  private def effectiveFlags(declared: EndpointAuthorization, flags: ClusterFlags): ClusterFlags =
    if declared.global then ClusterFlags.Writable else flags

  private def clusterGate(
      policy: RbacPolicy,
      principal: Principal,
      cluster: Option[ClusterId]
  ): Option[Decision.Denied] = cluster.flatMap { id =>
    val covered = policy.defaultRole.isDefined || policy.held(principal.roles).exists(_.clusters.contains(id))
    Option.when(!covered)(Decision.Denied(DenialReason.NoClusterAccess(id)))
  }

  private def readOnlyGate(
      flags: ClusterFlags,
      cluster: Option[ClusterId],
      requirements: List[ResourceRequirement]
  ): Option[Decision.Denied] =
    if !flags.readOnly then None
    else
      cluster.flatMap { id =>
        val altering = requirements.flatMap(_.actions).filter(_.isAlter).toSet
        Option.when(altering.nonEmpty)(Decision.Denied(DenialReason.ReadOnlyCluster(id, altering)))
      }

  private def resourceGate(
      granted: List[Permission],
      resources: List[ResourceAccess]
  ): Option[Decision.Denied] =
    resources.iterator.map(checkResource(granted, _)).collectFirst { case Some(denied) => denied }

  @tailrec
  private def checkResource(granted: List[Permission], access: ResourceAccess): Option[Decision.Denied] = {
    val held = granted
      .filter(_.covers(access.resource, access.name))
      .flatMap(_.actions)
      .toSet

    val missing = access.actions.diff(held)

    if missing.isEmpty then None
    else
      access.fallback match {
        case Some(parent) => checkResource(granted, parent)
        case None =>
          Some(Decision.Denied(DenialReason.MissingActions(access.resource, access.name, missing)))
      }
  }

  /** The coarse half of the check for a resource whose name is only in the request body.
    *
    * [[decide]] above has already applied the cluster gate, the combined read-only gate across both path- and
    * body-named requirements, and [[resourceGate]] over every requirement whose name this side of the hop can
    * see. What remains is each requirement named [[NameSource.RequestBody]] — a topic create names its topic
    * in the body — where this asserts that **the principal holds each required action on *some* pattern of
    * that resource**: somebody with no topic permissions at all cannot reach the create endpoint; somebody
    * whose grant is `payments\..*` can, and if they then ask to create `orders` the service refuses them with
    * the name in hand.
    *
    * This is stated as a deliberate weakening rather than hidden as an implementation detail, because a
    * reader has to be able to see where the exact check lives. The alternative — the gateway decoding every
    * service's request bodies to authorize them — would put a copy of eleven services' DTOs in the one module
    * that is supposed to know none of them.
    */
  private def bodyNamedGate(
      granted: List[Permission],
      requirements: List[ResourceRequirement]
  ): Option[Decision.Denied] =
    requirements.iterator
      .collect { case requirement @ ResourceRequirement(_, NameSource.RequestBody(_), _) =>
        checkBodyNamed(granted, requirement)
      }
      .collectFirst { case Some(denied) => denied }

  private def checkBodyNamed(
      granted: List[Permission],
      requirement: ResourceRequirement
  ): Option[Decision.Denied] = {
    val missing = requirement.actions.filterNot(action =>
      granted.exists(permission =>
        permission.resource == requirement.resource &&
          permission.value.isDefined &&
          permission.actions.contains(action)
      )
    )
    Option.when(missing.nonEmpty)(
      Decision.Denied(DenialReason.MissingActions(requirement.resource, None, missing))
    )
  }
}
