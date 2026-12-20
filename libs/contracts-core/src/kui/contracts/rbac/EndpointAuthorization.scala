package kui.contracts.rbac

import scala.annotation.tailrec

import cats.syntax.all.*
import sttp.tapir.{AnyEndpoint, AttributeKey, EndpointIO, EndpointInput}

import kui.kernel.ClusterId
import kui.security.rbac.{AccessRequest, Action, OperationName, Resource, ResourceAccess}

/** Where the name of the thing being accessed comes from.
  *
  * A permission is granted over a *pattern* — `payments\..*` — so a decision needs the name of the topic, the
  * group or the subject the call is about. That name is almost always already in the endpoint's path, and
  * saying which path parameter holds it is enough for anyone to recover it from a request without decoding
  * the endpoint's erased input types.
  */
enum NameSource {

  /** The resource has no name: the audit trail, ksqlDB, the ACL list, a cluster's own configuration. */
  case Unnamed

  /** The name is the value of this path parameter, spelled exactly as the endpoint declared it. */
  case PathParam(param: String)

  /** A connector addressed by two path parameters — its parent Connect cluster and its own connector name —
    * resolved as `"<connect>/<connector>"` with parent fallback to `Resource.Connect` via
    * [[ResourceAccess.connector]].
    */
  case ConnectorPath(connectParam: String, connectorParam: String)

  /** The name is fixed by the endpoint itself, whatever the request says. */
  case Fixed(value: String)

  /** The name is in the request body — the topic a create names, the destination a resend copies into — and
    * so is not visible at the edge.
    *
    * The gateway does not decode a service's request bodies; it proxies them, and `ContractRouting` works
    * over endpoints whose input types Tapir has erased. So a requirement named this way is **not** checked
    * against a pattern at the gateway. The cluster gate and the read-only gate still apply, which is what
    * stops an unauthorized caller reaching the service at all, and the owning service — which has the decoded
    * body in hand — must run the exact check itself.
    *
    * It is spelled out as its own case rather than left as `Unnamed` because the two mean opposite things: an
    * unnamed resource is one that genuinely has no name, and treating a body-named topic as unnamed would
    * make `Permission.covers` refuse every create in any deployment with RBAC on. Naming the gap is also what
    * lets `EndpointAuthorizationSuite` list exactly which endpoints depend on their service for the second
    * half of their check.
    *
    * @param field
    *   the body field the name is in, for the reader and for the service's own check
    */
  case RequestBody(field: String)
}

object NameSource {
  given CanEqual[NameSource, NameSource] = CanEqual.derived
}

/** One thing an endpoint needs permission for. */
final case class ResourceRequirement(resource: Resource, name: NameSource, actions: Set[Action])

object ResourceRequirement {

  def named(resource: Resource, param: String, actions: Action*): ResourceRequirement =
    ResourceRequirement(resource, NameSource.PathParam(param), actions.toSet)

  /** A connector inside a named Connect cluster, with parent fallback to `Resource.Connect`. */
  def connector(connectParam: String, connectorParam: String, actions: Action*): ResourceRequirement =
    ResourceRequirement(
      Resource.Connector,
      NameSource.ConnectorPath(connectParam, connectorParam),
      actions.toSet
    )

  def unnamed(resource: Resource, actions: Action*): ResourceRequirement =
    ResourceRequirement(resource, NameSource.Unnamed, actions.toSet)

  /** A resource whose name only the owning service can see. See [[NameSource.RequestBody]]. */
  def inBody(resource: Resource, field: String, actions: Action*): ResourceRequirement =
    ResourceRequirement(resource, NameSource.RequestBody(field), actions.toSet)

  given CanEqual[ResourceRequirement, ResourceRequirement] = CanEqual.derived
}

/** What an endpoint declares it needs permission for, attached to the endpoint itself.
  *
  * ==Why this lives on the endpoint and not in a table==
  *
  * The gateway must refuse a call before it leaves the edge, and the service behind it must refuse the same
  * call again, because a service that trusts its caller is a service that is open to anyone who reaches it
  * directly. Two enforcement points need the same rule. A lookup table on either side would be a second
  * spelling of that rule, and the one thing this project has learned the hard way is that a rule written
  * twice is a rule that disagrees with itself — usually in the direction of allowing something.
  *
  * So the rule is written once, by the team that owns the contract, on the endpoint. The gateway reads it off
  * the published `AnyEndpoint` it is already proxying; the service reads it off the very same value when it
  * binds its route. Neither can drift, because there is nothing to drift from.
  *
  * ==Why it is a declaration and not a function==
  *
  * A `Principal => Boolean` on the endpoint would be more flexible and could not be inspected. This shape can
  * be enumerated: `EndpointAuthorizationSuite` in each contract module walks every endpoint the service
  * publishes and fails if one carries no declaration. An endpoint added next year without a permission is a
  * build failure rather than a hole nobody notices, which is exactly the treatment `KuiEndpoint.MutationKey`
  * already gets for mutations.
  *
  * @param operation
  *   the stable operation name for the audit record and the log line. It matches the endpoint's own
  *   `.name(...)` so that "who was refused what" and "which route" are one string, not two
  * @param requirements
  *   every resource the call touches. All of them must be permitted: an operation that reads one topic and
  *   writes another is refused unless both are allowed, and it is refused before either happens
  * @param global
  *   the call is about KUI itself rather than about the Kafka cluster its path may happen to name — the
  *   cluster administration screen's writes are the case. A global declaration is decided with no cluster: no
  *   cluster gate (a role need not list a cluster id that does not exist yet), no read-only gate (an operator
  *   must be able to edit, or un-set `readOnly` on, a read-only cluster's *registration*), and the
  *   permissions of every role the principal holds. See [[EndpointAuthorization.global]]
  */
final case class EndpointAuthorization(
    operation: String,
    requirements: List[ResourceRequirement],
    global: Boolean = false
)

object EndpointAuthorization {

  /** The attribute an endpoint carries its authorization declaration in. */
  val Key: AttributeKey[EndpointAuthorization] = AttributeKey[EndpointAuthorization]

  /** A declaration that needs nothing beyond access to the cluster in the path.
    *
    * This is what a *list* endpoint declares, and it is a real declaration rather than an absent one.
    * Kafbat's rule, kept by ADR-021, is that a list filters rather than refuses: an operator who may see
    * three of a hundred topics wants to see three topics, not a 403 — and a 403 would leak that the other
    * ninety-seven exist. So the endpoint is reachable by anyone who may reach the cluster, and `Rbac.visible`
    * removes the rows they may not see, inside the service that has the rows.
    */
  def clusterScoped(operation: String): EndpointAuthorization = EndpointAuthorization(operation, List.empty)

  /** A declaration over one resource, which is what almost every endpoint needs. */
  def one(operation: String, requirement: ResourceRequirement): EndpointAuthorization =
    EndpointAuthorization(operation, List(requirement))

  /** A declaration about KUI's own configuration, decided without a cluster even when the path names one.
    *
    * `PUT /clusters/{clusterId}` names a cluster in its path, but what it changes is KUI's list of clusters —
    * `ApplicationConfig`. Deciding it *on* that cluster would refuse a global administrator the creation of
    * any cluster their role did not already list by id, and would refuse every edit of a read-only cluster's
    * registration, including the one that makes it writable again.
    */
  def global(operation: String, requirements: ResourceRequirement*): EndpointAuthorization =
    EndpointAuthorization(operation, requirements.toList, global = true)

  /** The cluster a decision about this declaration is taken on: none at all for a global one. */
  def effectiveCluster(declared: EndpointAuthorization, cluster: Option[ClusterId]): Option[ClusterId] =
    if declared.global then None else cluster

  /** What this endpoint declared, if anything. */
  def of(endpoint: AnyEndpoint): Option[EndpointAuthorization] = endpoint.attribute(Key)

  /** One path slot of an endpoint: a literal segment, or a captured parameter. */
  private enum Slot {
    case Fixed(segment: String)
    case Capture(param: Option[String])
  }

  /** The endpoint's path, slot by slot, in the order a URL spells them.
    *
    * Both a fixed segment and a captured parameter consume exactly one segment of the request path, so the
    * position of a parameter in this list is its position in the request — which is the only fact needed to
    * read its value back out of a concrete request.
    */
  private def slots(input: EndpointInput[?]): Vector[Slot] = {
    val acc = Vector.newBuilder[Slot]

    @tailrec
    def collectSlots(worklist: List[EndpointInput[?]]): Vector[Slot] =
      worklist match {
        case Nil => acc.result()
        case head :: tail =>
          head match {
            case EndpointInput.Pair(left, right, _, _) => collectSlots(left :: right :: tail)
            case EndpointIO.Pair(left, right, _, _) => collectSlots(left :: right :: tail)
            case EndpointInput.MappedPair(wrapped, _) => collectSlots(wrapped :: tail)
            case EndpointIO.MappedPair(wrapped, _) => collectSlots(wrapped :: tail)
            case EndpointInput.FixedPath(segment, _, _) =>
              val _ = acc.addOne(Slot.Fixed(segment))
              collectSlots(tail)
            case EndpointInput.PathCapture(name, _, _) =>
              val _ = acc.addOne(Slot.Capture(name))
              collectSlots(tail)
            case _ => collectSlots(tail)
          }
      }

    collectSlots(List(input))
  }

  /** How many path segments this endpoint's own path is made of. */
  def pathLength(endpoint: AnyEndpoint): Int = slots(endpoint.input).length

  /** The names of every path parameter this endpoint declares. */
  def pathParameters(endpoint: AnyEndpoint): Set[String] =
    slots(endpoint.input).collect { case Slot.Capture(Some(name)) => name }.toSet

  /** The value of one of the endpoint's path parameters, read out of a concrete request's path.
    *
    * The request's segments are aligned with the endpoint's **from the end**, not from the start. A gateway
    * request arrives under `/api/v1/...` where the endpoint says `/internal/v1/...`, and a deployment served
    * under a base path — the Compose stack serves KUI under `/kui` — carries segments in front of even that.
    * Counting from the end is immune to both, because nothing is ever appended after an endpoint's declared
    * path.
    *
    * Every aligned fixed segment declared on the endpoint must match the corresponding segment in the request
    * (with index 0 `"internal"` also matching `"api"` for gateway prefix rewriting). Returns `None` when the
    * endpoint has no such parameter, the request is shorter than the endpoint's own path, or any aligned
    * fixed segment disagrees. A caller must treat that as a refusal, never as "no name required": a decision
    * taken over the wrong name, or over none, is the one outcome worse than a wrong refusal.
    */
  def pathValue(endpoint: AnyEndpoint, param: String, requestSegments: List[String]): Option[String] =
    pathValueFrom(slots(endpoint.input), param, requestSegments)

  private def normalizeSegments(requestSegments: List[String]): List[String] =
    if requestSegments.exists(_.isEmpty) then requestSegments.filter(_.nonEmpty) else requestSegments

  private def fixedSegmentsMatch(declared: Vector[Slot], aligned: List[String]): Boolean = {
    @tailrec
    def loop(index: Int, remaining: List[String]): Boolean =
      if index >= declared.length then remaining.isEmpty
      else
        remaining match {
          case Nil => false
          case actual :: tail =>
            val matches = declared(index) match {
              case Slot.Fixed(expected) =>
                actual == expected || (index == 0 && expected == "internal" && actual == "api")
              case Slot.Capture(_) => true
            }
            matches && loop(index + 1, tail)
        }

    loop(0, aligned)
  }

  private def pathValueFrom(
      declared: Vector[Slot],
      param: String,
      requestSegments: List[String]
  ): Option[String] = {
    val index = declared.indexWhere {
      case Slot.Capture(Some(name)) => name == param
      case _ => false
    }

    if index < 0 then None
    else {
      val normalized = normalizeSegments(requestSegments)
      val segLen = normalized.length
      if segLen < declared.length then None
      else {
        val aligned = normalized.drop(segLen - declared.length)
        if fixedSegmentsMatch(declared, aligned) then aligned.drop(index).headOption
        else None
      }
    }
  }

  final private[rbac] case class ResolvedAuthorization(
      declared: EndpointAuthorization,
      request: AccessRequest
  )

  private def validateRequirement(
      endpoint: AnyEndpoint,
      requirement: ResourceRequirement
  ): Either[String, Unit] = {
    val endpointName = endpoint.info.name.getOrElse(endpoint.showShort)
    if requirement.actions.isEmpty then
      Left(
        s"$endpointName declares a ${requirement.resource.wire} requirement with no actions, " +
          "which cannot be authorized"
      )
    else {
      val mismatched = requirement.actions.filter(_.resource != requirement.resource)
      if mismatched.nonEmpty then {
        val names = mismatched.toList.map(a => s"${a.resource.wire}:${a.wire}").sorted.mkString(", ")
        Left(
          s"$endpointName declares actions ($names) that do not belong to ${requirement.resource.wire}"
        )
      } else Right(())
    }
  }

  private def buildRequest(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId]
  )(
      resolve: ResourceRequirement => Either[String, List[ResourceAccess]]
  ): Either[String, ResolvedAuthorization] =
    of(endpoint) match {
      case None =>
        Left(
          s"${endpoint.info.name.getOrElse(endpoint.showShort)} declares no authorization requirement, " +
            "so no permission check can be run for it"
        )

      case Some(declared) =>
        declared.requirements
          .traverse(requirement =>
            validateRequirement(endpoint, requirement).flatMap(_ => resolve(requirement))
          )
          .map(resources =>
            ResolvedAuthorization(
              declared,
              AccessRequest(
                effectiveCluster(declared, cluster),
                resources.flatten,
                OperationName(declared.operation)
              )
            )
          )
    }

  private[rbac] def resolveForDecision(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, ResolvedAuthorization] = {
    lazy val declared = slots(endpoint.input)
    val normalized = normalizeSegments(requestSegments)
    buildRequest(endpoint, cluster)(requirement =>
      access(endpoint, declared, requirement, normalized).map(List(_))
    )
  }

  private[rbac] def resolveForDecisionWithBody(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, ResolvedAuthorization] = {
    lazy val declared = slots(endpoint.input)
    val normalized = normalizeSegments(requestSegments)
    buildRequest(endpoint, cluster)(requirement =>
      accessWithBody(endpoint, declared, requirement, normalized, bodyResources)
    )
  }

  /** The authorization question this request asks, ready for `Rbac.decide`.
    *
    * `Left` carries the reason it could not be built, and every one of those reasons is a refusal rather than
    * a pass: an endpoint that declared nothing, or a name that is not in the path where the declaration said
    * it would be. Both mean the same thing operationally — this call cannot be authorized — and answering
    * "allowed" because the question could not be formed is how authorization bypasses happen.
    */
  def accessRequest(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, AccessRequest] =
    resolveForDecision(endpoint, cluster, requestSegments).map(_.request)

  /** The complete authorization question when the owning service has already decoded body-named resources.
    *
    * Every [[NameSource.RequestBody]] requirement must be present and non-empty in `bodyResources`; an absent
    * or empty entry returns `Left` so callers fail closed instead of dropping the check.
    */
  def accessRequestWithBody(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, AccessRequest] =
    resolveForDecisionWithBody(endpoint, cluster, requestSegments, bodyResources).map(_.request)

  private def parseConnectorName(value: String): Option[(String, String)] = {
    val slash = value.indexOf('/')
    if slash <= 0 || slash >= value.length - 1 || value.indexOf('/', slash + 1) >= 0 then None
    else {
      val connect = value.substring(0, slash)
      val connector = value.substring(slash + 1)
      Option.when(connect.trim.nonEmpty && connector.trim.nonEmpty)((connect, connector))
    }
  }

  private def accessWithBody(
      endpoint: AnyEndpoint,
      declared: => Vector[Slot],
      requirement: ResourceRequirement,
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, List[ResourceAccess]] =
    requirement.name match {
      case NameSource.RequestBody(field) =>
        val endpointName = endpoint.info.name.getOrElse(endpoint.showShort)
        bodyResources.get(field) match {
          case Some(names) if names.nonEmpty =>
            if names.exists(_.trim.isEmpty) then
              Left(
                s"$endpointName names its resource with the body " +
                  s"field '$field', which contained a blank resource name"
              )
            else if requirement.resource == Resource.Connector then
              names.traverse { value =>
                parseConnectorName(value) match {
                  case Some((connect, connector)) =>
                    Right(ResourceAccess.connector(connect, connector, requirement.actions.toSeq*))
                  case None =>
                    Left(
                      s"$endpointName names its connector with the body field '$field', " +
                        "which must have '<connect>/<connector>' form"
                    )
                }
              }
            else
              Right(
                names.map(value =>
                  ResourceAccess(requirement.resource, Some(value), requirement.actions, None)
                )
              )
          case _ =>
            Left(
              s"$endpointName names its resource with the body " +
                s"field '$field', which was not supplied for authorization"
            )
        }

      case _ =>
        access(endpoint, declared, requirement, requestSegments).map(List(_))
    }

  private def access(
      endpoint: AnyEndpoint,
      declared: => Vector[Slot],
      requirement: ResourceRequirement,
      requestSegments: List[String]
  ): Either[String, ResourceAccess] =
    requirement.name match {
      case NameSource.Unnamed =>
        Right(ResourceAccess(requirement.resource, None, requirement.actions, None))

      case NameSource.Fixed(value) =>
        val endpointName = endpoint.info.name.getOrElse(endpoint.showShort)
        if value.trim.isEmpty then
          Left(s"$endpointName declares a blank fixed name for ${requirement.resource.wire}")
        else if requirement.resource == Resource.Connector then
          parseConnectorName(value) match {
            case Some((connect, connector)) =>
              Right(ResourceAccess.connector(connect, connector, requirement.actions.toSeq*))
            case None =>
              Left(
                s"$endpointName declares fixed connector '$value', " +
                  "which must have '<connect>/<connector>' form"
              )
          }
        else Right(ResourceAccess(requirement.resource, Some(value), requirement.actions, None))

      // The gateway has no decoded body, so emit a coarse any-named access. That keeps the cluster gate,
      // the read-only gate (preserving altering actions) and the coarse resource gate inside one `Rbac`
      // engine while leaving exact name matching to the owning service.
      case NameSource.RequestBody(_) =>
        Right(ResourceAccess.anyNamed(requirement.resource, requirement.actions.toSeq*))

      case NameSource.PathParam(param) =>
        pathValueFrom(declared, param, requestSegments) match {
          case Some(value) =>
            Right(ResourceAccess(requirement.resource, Some(value), requirement.actions, None))
          case None =>
            Left(
              s"${endpoint.info.name.getOrElse(endpoint.showShort)} names its resource with the path " +
                s"parameter '$param', which this request's path does not carry"
            )
        }

      case NameSource.ConnectorPath(connectParam, connectorParam) =>
        if requirement.resource != Resource.Connector then
          Left(
            s"${endpoint.info.name.getOrElse(endpoint.showShort)} uses ConnectorPath " +
              s"for non-connector resource ${requirement.resource.wire}"
          )
        else {
          val slots = declared
          (
            pathValueFrom(slots, connectParam, requestSegments),
            pathValueFrom(slots, connectorParam, requestSegments)
          ) match {
            case (Some(connect), Some(connector)) =>
              Right(ResourceAccess.connector(connect, connector, requirement.actions.toSeq*))
            case (None, _) =>
              Left(
                s"${endpoint.info.name.getOrElse(endpoint.showShort)} names its connect cluster with the " +
                  s"path parameter '$connectParam', which this request's path does not carry"
              )
            case (_, None) =>
              Left(
                s"${endpoint.info.name.getOrElse(endpoint.showShort)} names its connector with the path " +
                  s"parameter '$connectorParam', which this request's path does not carry"
              )
          }
        }
    }

  given CanEqual[EndpointAuthorization, EndpointAuthorization] = CanEqual.derived
}
