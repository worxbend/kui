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

  final private case class ExtractedSlots(slots: Vector[Slot], hasWildcardPath: Boolean)

  final private case class ParamIndexResult(indices: Map[String, Int], duplicates: Set[String])

  /** A precompiled path and authorization template for a single Tapir endpoint.
    *
    * Walking the Tapir `EndpointInput` AST once per endpoint eliminates repeated per-request traversals in
    * both the gateway (`ContractRouting` / `PolicyRbacPreCheck`) and service guards (`RbacGuard`), while
    * preserving a single source of truth for right-aligned fixed-segment matching and the gateway's
    * `"internal"` <-> `"api"` leading segment rule.
    */
  final class Compiled private[EndpointAuthorization] (
      val endpointLabel: String,
      val authorization: Option[EndpointAuthorization],
      private val declaredSlots: Vector[Slot],
      private val paramIndices: Map[String, Int],
      private val hasWildcardPath: Boolean,
      private[rbac] val validatedDeclaration: Either[String, EndpointAuthorization],
      private[EndpointAuthorization] val cacheAlignedPath: Boolean
  ) {

    /** How many path segments this endpoint's own path is made of. */
    val pathLength: Int = declaredSlots.length

    /** The names of every path parameter this endpoint declares. */
    val pathParameters: Set[String] = paramIndices.keySet

    /** Whether this endpoint declares a path capture with name `param`. */
    def hasParameter(param: String): Boolean = paramIndices.contains(param)

    /** Whether this endpoint's authorization declaration is global (decided without a cluster). */
    def isGlobal: Boolean = authorization.exists(_.global)

    /** The operation name used in audit and denial logs. */
    val operationName: String = authorization.map(_.operation).getOrElse(endpointLabel)

    /** Whether the leading path slots are fixed segments matching `segments` in order. */
    def hasFixedPrefix(segments: List[String]): Boolean = {
      @tailrec
      def loop(index: Int, remaining: List[String]): Boolean =
        remaining match {
          case Nil => true
          case expected :: tail =>
            if index >= declaredSlots.length then false
            else
              declaredSlots(index) match {
                case Slot.Fixed(actual) if actual == expected => loop(index + 1, tail)
                case _ => false
              }
        }

      loop(0, segments)
    }

    /** The captured parameter name at slot `index`, if that slot is a named capture. */
    def parameterAt(index: Int): Option[String] =
      if index < 0 || index >= declaredSlots.length then None
      else
        declaredSlots(index) match {
          case Slot.Capture(name) => name
          case Slot.Fixed(_) => None
        }

    /** Renders the endpoint's path template by substituting each captured parameter with `substitute`,
      * returning `None` when the endpoint declares no path slots.
      */
    def renderPath(substitute: Option[String] => String): Option[String] =
      if declaredSlots.isEmpty then None
      else
        Some(
          declaredSlots
            .map {
              case Slot.Fixed(segment) => segment
              case Slot.Capture(name) => substitute(name)
            }
            .mkString("/", "/", "")
        )

    /** Reads the value of one declared path parameter out of `requestSegments`, right-aligned against the
      * compiled slots and validating every aligned fixed segment (including index 0 `"internal"` matching
      * `"api"`).
      */
    def pathValue(param: String, requestSegments: List[String]): Option[String] =
      if hasWildcardPath then None
      else
        paramIndices.get(param) match {
          case None => None
          case Some(targetIndex) =>
            val normalized = normalizeSegments(requestSegments)
            val segLen = normalized.length
            if segLen < pathLength then None
            else extractAlignedAt(normalized.drop(segLen - pathLength), targetIndex)
        }

    private def extractAlignedAt(aligned: List[String], targetIndex: Int): Option[String] = {
      @tailrec
      def loop(index: Int, remaining: List[String], captured: Option[String]): Option[String] =
        if index >= pathLength then if remaining.isEmpty then captured else None
        else
          remaining match {
            case Nil => None
            case actual :: tail =>
              val matches = declaredSlots(index) match {
                case Slot.Fixed(expected) =>
                  actual == expected || (index == 0 && expected == "internal" && actual == "api")
                case Slot.Capture(_) => true
              }
              if !matches then None
              else {
                val nextCaptured = if index == targetIndex then Some(actual) else captured
                loop(index + 1, tail, nextCaptured)
              }
          }

      loop(0, aligned, None)
    }

    private[rbac] def align(requestSegments: List[String]): Option[Vector[String]] =
      if hasWildcardPath then None
      else alignSegments(declaredSlots, normalizeSegments(requestSegments))

    private[rbac] def captureFromAligned(aligned: Vector[String], param: String): Option[String] =
      paramIndices.get(param).flatMap(aligned.lift)

    /** The authorization question this request asks, ready for `Rbac.decide`. */
    def accessRequest(
        cluster: Option[ClusterId],
        requestSegments: List[String]
    ): Either[String, AccessRequest] =
      resolveForDecision(this, cluster, requestSegments).map(_.request)

    /** The complete authorization question when body-named resources have already been decoded. */
    def accessRequestWithBody(
        cluster: Option[ClusterId],
        requestSegments: List[String],
        bodyResources: Map[String, List[String]]
    ): Either[String, AccessRequest] =
      resolveForDecisionWithBody(this, cluster, requestSegments, bodyResources).map(_.request)
  }

  /** Compiles an endpoint's path slots and authorization declaration once for reuse across requests. */
  def compile(endpoint: AnyEndpoint): Compiled = {
    val label = endpointLabel(endpoint)
    val extracted = extractSlots(endpoint)
    val declared = extracted.slots
    val hasWildcardPath = extracted.hasWildcardPath
    val paramResult = declared.zipWithIndex.foldLeft(ParamIndexResult(Map.empty, Set.empty)) {
      case (acc, (Slot.Capture(Some(name)), idx)) =>
        if acc.duplicates.contains(name) then acc
        else if acc.indices.contains(name) then ParamIndexResult(acc.indices - name, acc.duplicates + name)
        else ParamIndexResult(acc.indices.updated(name, idx), acc.duplicates)
      case (acc, _) => acc
    }
    val indices = paramResult.indices
    val duplicateParams = paramResult.duplicates
    val auth = of(endpoint)
    val validated =
      if hasWildcardPath then
        Left(
          s"$label declares a wildcard paths capture, " +
            "which cannot be safely aligned for authorization"
        )
      else if duplicateParams.nonEmpty then
        Left(
          s"$label declares duplicate path parameters (${duplicateParams.toList.sorted.mkString(", ")}), " +
            "which makes path-based authorization ambiguous"
        )
      else
        auth match {
          case None =>
            Left(
              s"$label declares no authorization requirement, " +
                "so no permission check can be run for it"
            )
          case Some(declaration) =>
            declaration.requirements
              .traverse_(validateRequirement(label, _))
              .as(declaration)
        }
    val pathCaptureCount = auth.fold(0) { declaration =>
      declaration.requirements.foldLeft(0) { (count, req) =>
        req.name match {
          case NameSource.PathParam(_) => count + 1
          case NameSource.ConnectorPath(_, _) => count + 2
          case NameSource.Unnamed | NameSource.Fixed(_) | NameSource.RequestBody(_) => count
        }
      }
    }
    new Compiled(
      label,
      auth,
      declared,
      indices,
      hasWildcardPath,
      validated,
      cacheAlignedPath = pathCaptureCount > 1
    )
  }

  /** The endpoint's path, slot by slot, in the order a URL spells them, following Tapir's concatenation of
    * `securityInput` ahead of `input`.
    *
    * Both a fixed segment and a captured parameter consume exactly one segment of the request path, so the
    * position of a parameter in this list is its position in the request — which is the only fact needed to
    * read its value back out of a concrete request. Empty `FixedPath` segments are ignored (matching
    * `normalizeSegments`), `Auth` wrappers are unwrapped, and wildcard `PathsCapture` inputs are flagged so
    * callers fail closed instead of shifting right-aligned captures.
    */
  private def extractSlots(endpoint: AnyEndpoint): ExtractedSlots = {
    val acc = Vector.newBuilder[Slot]

    @tailrec
    def collectSlots(worklist: List[EndpointInput[?]], hasWildcard: Boolean): ExtractedSlots =
      worklist match {
        case Nil => ExtractedSlots(acc.result(), hasWildcard)
        case head :: tail =>
          head match {
            case EndpointInput.Pair(left, right, _, _) =>
              collectSlots(left :: right :: tail, hasWildcard)
            case EndpointIO.Pair(left, right, _, _) =>
              collectSlots(left :: right :: tail, hasWildcard)
            case EndpointInput.MappedPair(wrapped, _) =>
              collectSlots(wrapped :: tail, hasWildcard)
            case EndpointIO.MappedPair(wrapped, _) =>
              collectSlots(wrapped :: tail, hasWildcard)
            case EndpointInput.Auth(wrapped, _, _, _) =>
              collectSlots(wrapped :: tail, hasWildcard)
            case EndpointInput.FixedPath(segment, _, _) =>
              if segment.nonEmpty then {
                val _ = acc.addOne(Slot.Fixed(segment))
              }
              collectSlots(tail, hasWildcard)
            case EndpointInput.PathCapture(name, _, _) =>
              val _ = acc.addOne(Slot.Capture(name))
              collectSlots(tail, hasWildcard)
            case _: EndpointInput.PathsCapture[?] =>
              collectSlots(tail, hasWildcard = true)
            case _ =>
              collectSlots(tail, hasWildcard)
          }
      }

    collectSlots(List(endpoint.securityInput, endpoint.input), hasWildcard = false)
  }

  /** How many path segments this endpoint's own path is made of. */
  def pathLength(endpoint: AnyEndpoint): Int = extractSlots(endpoint).slots.length

  /** The names of every path parameter this endpoint declares. */
  def pathParameters(endpoint: AnyEndpoint): Set[String] = compile(endpoint).pathParameters

  private def endpointLabel(endpoint: AnyEndpoint): String =
    endpoint.info.name.getOrElse(endpoint.showShort)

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
    compile(endpoint).pathValue(param, requestSegments)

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

  private def alignSegments(declared: Vector[Slot], normalized: List[String]): Option[Vector[String]] = {
    val segLen = normalized.length
    if segLen < declared.length then None
    else {
      val aligned = normalized.drop(segLen - declared.length)
      Option.when(fixedSegmentsMatch(declared, aligned))(aligned.toVector)
    }
  }

  final private class PathContext(compiled: Compiled, requestSegments: List[String]) {
    private lazy val aligned: Option[Vector[String]] = compiled.align(requestSegments)

    def capture(param: String): Option[String] =
      if !compiled.cacheAlignedPath then compiled.pathValue(param, requestSegments)
      else aligned.flatMap(compiled.captureFromAligned(_, param))
  }

  final private[rbac] case class ResolvedAuthorization(
      declared: EndpointAuthorization,
      request: AccessRequest
  )

  private def validateRequirement(
      endpointName: String,
      requirement: ResourceRequirement
  ): Either[String, Unit] =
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

  private def buildRequest(
      compiled: Compiled,
      cluster: Option[ClusterId]
  )(
      resolve: ResourceRequirement => Either[String, List[ResourceAccess]]
  ): Either[String, ResolvedAuthorization] =
    compiled.validatedDeclaration.flatMap { declared =>
      declared.requirements
        .traverse(resolve)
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
  ): Either[String, ResolvedAuthorization] =
    resolveForDecision(compile(endpoint), cluster, requestSegments)

  private[rbac] def resolveForDecision(
      compiled: Compiled,
      cluster: Option[ClusterId],
      requestSegments: List[String]
  ): Either[String, ResolvedAuthorization] =
    compiled.validatedDeclaration.flatMap { declared =>
      val resolved: Either[String, List[ResourceAccess]] =
        if declared.requirements.isEmpty then Right(Nil)
        else {
          val path = new PathContext(compiled, requestSegments)
          declared.requirements.traverse(access(compiled.endpointLabel, path, _))
        }
      resolved.map(resources =>
        ResolvedAuthorization(
          declared,
          AccessRequest(
            effectiveCluster(declared, cluster),
            resources,
            OperationName(declared.operation)
          )
        )
      )
    }

  private[rbac] def resolveForDecisionWithBody(
      endpoint: AnyEndpoint,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, ResolvedAuthorization] =
    resolveForDecisionWithBody(compile(endpoint), cluster, requestSegments, bodyResources)

  private[rbac] def resolveForDecisionWithBody(
      compiled: Compiled,
      cluster: Option[ClusterId],
      requestSegments: List[String],
      bodyResources: Map[String, List[String]]
  ): Either[String, ResolvedAuthorization] = {
    val path = new PathContext(compiled, requestSegments)
    buildRequest(compiled, cluster)(requirement =>
      accessWithBody(compiled.endpointLabel, path, requirement, bodyResources)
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

  private def namedResourceAccess(
      requirement: ResourceRequirement,
      value: String,
      malformedConnectorError: => String
  ): Either[String, ResourceAccess] =
    if requirement.resource == Resource.Connector then
      ResourceAccess.parseConnectorName(value) match {
        case Some((connect, connector)) =>
          Right(ResourceAccess.connectorSet(connect, connector, requirement.actions))
        case None =>
          Left(malformedConnectorError)
      }
    else Right(ResourceAccess(requirement.resource, Some(value), requirement.actions, None))

  private def accessWithBody(
      endpointName: String,
      path: PathContext,
      requirement: ResourceRequirement,
      bodyResources: Map[String, List[String]]
  ): Either[String, List[ResourceAccess]] =
    requirement.name match {
      case NameSource.RequestBody(field) =>
        bodyResources.get(field) match {
          case Some(names) if names.nonEmpty =>
            if names.exists(_.trim.isEmpty) then
              Left(
                s"$endpointName names its resource with the body " +
                  s"field '$field', which contained a blank resource name"
              )
            else
              names.traverse(value =>
                namedResourceAccess(
                  requirement,
                  value,
                  s"$endpointName names its connector with the body field '$field', " +
                    "which must have '<connect>/<connector>' form"
                )
              )
          case _ =>
            Left(
              s"$endpointName names its resource with the body " +
                s"field '$field', which was not supplied for authorization"
            )
        }

      case _ =>
        access(endpointName, path, requirement).map(List(_))
    }

  private def access(
      endpointName: String,
      path: PathContext,
      requirement: ResourceRequirement
  ): Either[String, ResourceAccess] =
    requirement.name match {
      case NameSource.Unnamed =>
        // `SchemaModifyGlobalCompatibility` is the sole cluster-global action on a named resource
        // (`Resource.Schema.isNamed == true`). Real RBAC configs require a `value` pattern on `SCHEMA`
        // permissions (and `Rbac.UnrestrictedGrants` attaches `Some(ResourcePattern.Everything)`), so
        // attach an `anyNamed` fallback while keeping strict `Permission.covers` for every other resource.
        val fallback =
          if requirement.resource == Resource.Schema &&
            requirement.actions == Set(Action.SchemaModifyGlobalCompatibility)
          then Some(ResourceAccess.anyNamedSet(requirement.resource, requirement.actions))
          else None
        Right(ResourceAccess(requirement.resource, None, requirement.actions, fallback))

      case NameSource.Fixed(value) =>
        if value.trim.isEmpty then
          Left(s"$endpointName declares a blank fixed name for ${requirement.resource.wire}")
        else
          namedResourceAccess(
            requirement,
            value,
            s"$endpointName declares fixed connector '$value', " +
              "which must have '<connect>/<connector>' form"
          )

      // The gateway has no decoded body, so emit a coarse any-named access. That keeps the cluster gate,
      // the read-only gate (preserving altering actions) and the coarse resource gate inside one `Rbac`
      // engine while leaving exact name matching to the owning service.
      case NameSource.RequestBody(_) =>
        Right(ResourceAccess.anyNamedSet(requirement.resource, requirement.actions))

      case NameSource.PathParam(param) =>
        path.capture(param) match {
          case Some(value) if value.trim.isEmpty =>
            Left(
              s"$endpointName names its resource with the path " +
                s"parameter '$param', which contained a blank resource name"
            )
          case Some(value) =>
            namedResourceAccess(
              requirement,
              value,
              s"$endpointName names its connector with the path parameter '$param', " +
                "which must have '<connect>/<connector>' form"
            )
          case None =>
            Left(
              s"$endpointName names its resource with the path " +
                s"parameter '$param', which this request's path does not carry"
            )
        }

      case NameSource.ConnectorPath(connectParam, connectorParam) =>
        if requirement.resource != Resource.Connector then
          Left(
            s"$endpointName uses ConnectorPath " +
              s"for non-connector resource ${requirement.resource.wire}"
          )
        else
          (path.capture(connectParam), path.capture(connectorParam)) match {
            case (Some(connect), _) if connect.trim.isEmpty =>
              Left(
                s"$endpointName names its connect cluster with the path " +
                  s"parameter '$connectParam', which contained a blank connect name"
              )
            case (_, Some(connector)) if connector.trim.isEmpty =>
              Left(
                s"$endpointName names its connector with the path " +
                  s"parameter '$connectorParam', which contained a blank connector name"
              )
            case (Some(connect), _) if connect.contains('/') =>
              Left(
                s"$endpointName names its connect cluster with the path " +
                  s"parameter '$connectParam', which contained a '/' separator"
              )
            case (_, Some(connector)) if connector.contains('/') =>
              Left(
                s"$endpointName names its connector with the path " +
                  s"parameter '$connectorParam', which contained a '/' separator"
              )
            case (Some(connect), Some(connector)) =>
              Right(ResourceAccess.connectorSet(connect, connector, requirement.actions))
            case (None, _) =>
              Left(
                s"$endpointName names its connect cluster with the " +
                  s"path parameter '$connectParam', which this request's path does not carry"
              )
            case (_, None) =>
              Left(
                s"$endpointName names its connector with the path " +
                  s"parameter '$connectorParam', which this request's path does not carry"
              )
          }
    }

  given CanEqual[EndpointAuthorization, EndpointAuthorization] = CanEqual.derived
}
