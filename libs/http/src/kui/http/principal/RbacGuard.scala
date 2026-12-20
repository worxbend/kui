package kui.http.principal

import java.util.concurrent.ConcurrentHashMap

import scala.annotation.{tailrec, unused}
import scala.compiletime.asMatchable

import cats.effect.kernel.Sync
import cats.syntax.all.*
import cats.{Applicative, Functor}
import org.typelevel.log4cats.StructuredLogger
import sttp.tapir.{AnyEndpoint, EndpointIO, EndpointInput}

import kui.contracts.rbac.{EndpointAuthorization, EndpointDecision}
import kui.kernel.ClusterId
import kui.kernel.error.{ApplicationError, KuiError}
import kui.observability.ContextKeys
import kui.observability.audit.LoggingAuditSink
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
  * The cluster's name and the resource's name, from the same path — and the names that are only in the
  * request body, which the gateway does not decode. `SecuredRoutes.withBodyAuthorized` extracts those
  * body-named resources from the decoded input and delegates to [[authorizeWithBodySegments]], while
  * endpoints with dynamic body-carried resource lists call [[authorizeResources]].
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
    * **shows everything**; [[RbacGuard.fromPolicy]] and [[RbacGuard.live]] override it to compile the
    * predicate once via [[Rbac.visibilityPredicate]].
    */
  def visibilityFilter(
      @unused principal: Principal,
      @unused cluster: ClusterId,
      @unused resource: Resource,
      @unused action: Action
  ): String => Boolean =
    _ => true

  /** Silently checks whether `principal` may see `cluster` through `endpoint` when filtering lists or change
    * streams (ADR-021).
    *
    * Unlike [[authorize]], a policy denial is an expected filtering outcome and MUST NOT emit refusal `WARN`
    * audit logs. Misdeclared endpoints still fail closed and log at `ERROR`.
    *
    * Defaults to [[authorize]] for compatibility with custom implementations; [[RbacGuard.fromPolicy]] and
    * [[RbacGuard.live]] override it to run [[EndpointDecision.decide]] without refusal `WARN` logs.
    */
  def isClusterVisible(
      principal: Principal,
      endpoint: AnyEndpoint,
      cluster: ClusterId
  )(using Functor[F]): F[Boolean] =
    authorize(principal, endpoint, RbacGuard.clusterRequestPath(endpoint, cluster)).map(_.isRight)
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

      override def isClusterVisible(
          principal: Principal,
          endpoint: AnyEndpoint,
          cluster: ClusterId
      )(using @unused functor: Functor[F]): F[Boolean] =
        true.pure[F]
    }

  /** Base class for [[RbacGuard]] decorators that forwards every trait method to `underlying` by
    * construction, preventing accidental fallback to the trait's lossy or fail-open defaults when a decorator
    * overrides only a subset of methods.
    */
  abstract class Forwarding[F[_]](protected val underlying: RbacGuard[F]) extends RbacGuard[F] {

    override def authorize(
        principal: Principal,
        endpoint: AnyEndpoint,
        requestPath: String
    ): F[Either[KuiError, Unit]] =
      underlying.authorize(principal, endpoint, requestPath)

    override def authorizeSegments(
        principal: Principal,
        endpoint: AnyEndpoint,
        requestPath: String,
        requestSegments: List[String]
    ): F[Either[KuiError, Unit]] =
      underlying.authorizeSegments(principal, endpoint, requestPath, requestSegments)

    override def authorizeWithBody(
        principal: Principal,
        endpoint: AnyEndpoint,
        requestPath: String,
        bodyResources: Map[String, List[String]]
    ): F[Either[KuiError, Unit]] =
      underlying.authorizeWithBody(principal, endpoint, requestPath, bodyResources)

    override def authorizeWithBodySegments(
        principal: Principal,
        endpoint: AnyEndpoint,
        requestPath: String,
        requestSegments: List[String],
        bodyResources: Map[String, List[String]]
    ): F[Either[KuiError, Unit]] =
      underlying.authorizeWithBodySegments(principal, endpoint, requestPath, requestSegments, bodyResources)

    override def authorizeResources(
        principal: Principal,
        cluster: ClusterId,
        operation: String,
        resources: List[ResourceAccess]
    )(using F: Applicative[F]): F[Either[KuiError, Unit]] =
      underlying.authorizeResources(principal, cluster, operation, resources)(using F)

    override def visibilityFilter(
        principal: Principal,
        cluster: ClusterId,
        resource: Resource,
        action: Action
    ): String => Boolean =
      underlying.visibilityFilter(principal, cluster, resource, action)

    override def isClusterVisible(
        principal: Principal,
        endpoint: AnyEndpoint,
        cluster: ClusterId
    )(using F: Functor[F]): F[Boolean] =
      underlying.isClusterVisible(principal, endpoint, cluster)(using F)
  }

  /** Wraps `guard` so that non-body endpoint checks matching `predicate` are admitted immediately, while all
    * other calls — including body-named checks, dynamic resource checks, and visibility filters — forward
    * unchanged to `guard` via [[Forwarding]].
    */
  def allowWhen[F[_]: Applicative](
      guard: RbacGuard[F]
  )(predicate: (Principal, AnyEndpoint) => Boolean): RbacGuard[F] =
    new Forwarding[F](guard) {
      private val allowed: F[Either[KuiError, Unit]] = ().asRight[KuiError].pure[F]
      private val visible: F[Boolean] = true.pure[F]

      override def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): F[Either[KuiError, Unit]] =
        if predicate(principal, endpoint) then allowed
        else super.authorize(principal, endpoint, requestPath)

      override def authorizeSegments(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String,
          requestSegments: List[String]
      ): F[Either[KuiError, Unit]] =
        if predicate(principal, endpoint) then allowed
        else super.authorizeSegments(principal, endpoint, requestPath, requestSegments)

      override def isClusterVisible(
          principal: Principal,
          endpoint: AnyEndpoint,
          cluster: ClusterId
      )(using F: Functor[F]): F[Boolean] =
        if predicate(principal, endpoint) then visible
        else super.isClusterVisible(principal, endpoint, cluster)(using F)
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
    new PolicyGuard[F](policy, Sync[F].pure(flagsFor), flagsFor, logger)

  /** [[fromPolicy]], over cluster flags that are read again for every decision.
    *
    * For a composition root whose clusters change while it runs — profiles resolved from the config store,
    * say — so a cluster made read-only a minute ago is refused writes now, not after a restart. Every
    * effectful method reads `currentFlags` once and evaluates against that snapshot directly, without
    * allocating a new guard per request, keeping decoded segments, body-named resources and the `Applicative`
    * intact.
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
    new PolicyGuard[F](policy, currentFlags, _ => ClusterFlags.Writable, logger)

  final private class PolicyGuard[F[_]: Sync](
      policy: RbacPolicy,
      currentFlags: F[ClusterId => ClusterFlags],
      staticFlags: ClusterId => ClusterFlags,
      logger: StructuredLogger[F]
  ) extends RbacGuard[F] {

    private val refusal: KuiError =
      ApplicationError.Forbidden("You do not have permission to do that")

    private val clusterLookupCache = new ConcurrentHashMap[EndpointRef, ClusterLookupEntry]()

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
    ): F[Either[KuiError, Unit]] =
      resolveCluster(endpoint, requestSegments) match {
        case Left(problem) =>
          evaluate(principal, requestPath, None, Left(problem))

        case Right(cluster) =>
          currentFlags.flatMap { flagsFor =>
            val flags = cluster.fold(ClusterFlags.Writable)(flagsFor)
            evaluate(
              principal,
              requestPath,
              cluster,
              EndpointDecision.decide(policy, principal, flags, endpoint, cluster, requestSegments)
            )
          }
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
    ): F[Either[KuiError, Unit]] =
      resolveCluster(endpoint, requestSegments) match {
        case Left(problem) =>
          evaluate(principal, requestPath, None, Left(problem))

        case Right(cluster) =>
          currentFlags.flatMap { flagsFor =>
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
      }

    override def authorizeResources(
        principal: Principal,
        cluster: ClusterId,
        operation: String,
        resources: List[ResourceAccess]
    )(using F: Applicative[F]): F[Either[KuiError, Unit]] =
      currentFlags.flatMap { flagsFor =>
        val flags = flagsFor(cluster)
        val request = AccessRequest(Some(cluster), resources, OperationName(operation))

        Rbac.decide(policy, principal, flags, request) match {
          case Decision.Allowed => F.pure(().asRight[KuiError])

          case Decision.Denied(reason) =>
            logger
              .warn(
                Map(
                  ContextKeys.UserId -> PrincipalVerification.hashedUserId(principal),
                  "operation" -> LoggingAuditSink.sanitize(operation),
                  "cluster" -> cluster.value,
                  "reason" -> LoggingAuditSink.sanitize(reason.describe)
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
      else Rbac.visibilityPredicate(policy, principal, staticFlags(cluster), Some(cluster), resource, action)

    override def isClusterVisible(
        principal: Principal,
        endpoint: AnyEndpoint,
        cluster: ClusterId
    )(using @unused functor: Functor[F]): F[Boolean] =
      currentFlags.flatMap { flagsFor =>
        EndpointDecision.decide(
          policy,
          principal,
          flagsFor(cluster),
          endpoint,
          Some(cluster),
          requestSegments = Nil
        ) match {
          case Right(Decision.Allowed) => true.pure[F]
          case Right(Decision.Denied(_)) => false.pure[F]
          case Left(problem) =>
            logger
              .error(Map(ContextKeys.ClusterId -> cluster.value))(
                s"$problem; cluster visibility was refused because it could not be authorized"
              )
              .as(false)
        }
      }

    private def pathSegments(requestPath: String): List[String] =
      requestPath.split('/').iterator.filter(_.nonEmpty).toList

    private def resolveCluster(
        endpoint: AnyEndpoint,
        segments: List[String]
    ): Either[String, Option[ClusterId]] =
      if EndpointAuthorization.of(endpoint).exists(_.global) then NoClusterResult
      else
        clusterLookup(endpoint) match {
          case ClusterLookup.NoCluster => NoClusterResult
          case param: ClusterLookup.ClusterParam =>
            param.extract(segments) match {
              case None => param.missingError
              case Some(raw) =>
                ClusterId.from(raw) match {
                  case Right(id) => Right(Some(id))
                  case Left(_) => param.invalidError
                }
            }
        }

    private def clusterLookup(endpoint: AnyEndpoint): ClusterLookup = {
      val ref = new EndpointRef(endpoint)
      clusterLookupCache.getOrDefault(ref, ClusterLookupEntry.Uncached) match {
        case cached: ClusterLookup => cached
        case ClusterLookupEntry.Uncached =>
          val computed = computeClusterLookup(endpoint)
          if clusterLookupCache.size() < MaxCachedEndpoints then {
            val _ = clusterLookupCache.putIfAbsent(ref, computed)
          }
          computed
      }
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
                "path" -> LoggingAuditSink.sanitize(requestPath),
                "cluster" -> cluster.fold("-")(_.value),
                "reason" -> LoggingAuditSink.sanitize(reason.describe)
              )
            )("a request was refused by this service's own permission check")
            .as(refusal.asLeft[Unit])

        case Left(problem) =>
          logger
            .error(Map("path" -> LoggingAuditSink.sanitize(requestPath)))(
              s"$problem; the request was refused because it could not be authorized"
            )
            .as(refusal.asLeft[Unit])
      }
  }

  private val MaxCachedEndpoints: Int = 1024
  private val NoClusterResult: Either[String, Option[ClusterId]] = Right(None)

  final private class EndpointRef(val endpoint: AnyEndpoint) {
    override def hashCode(): Int = System.identityHashCode(endpoint)

    override def equals(other: Any): Boolean =
      other.asMatchable match {
        case that: EndpointRef => endpoint eq that.endpoint
        case _ => false
      }
  }

  private enum PathSlot {
    case Fixed(segment: String)
    case Capture(param: Option[String])
  }

  sealed private trait ClusterLookupEntry

  private object ClusterLookupEntry {
    case object Uncached extends ClusterLookupEntry
  }

  sealed private trait ClusterLookup extends ClusterLookupEntry

  private object ClusterLookup {
    case object NoCluster extends ClusterLookup

    final case class ClusterParam(
        slotCount: Int,
        clusterIndex: Int,
        fixedSegments: Array[Option[String]],
        missingError: Either[String, Option[ClusterId]],
        invalidError: Either[String, Option[ClusterId]]
    ) extends ClusterLookup {

      def extract(requestSegments: List[String]): Option[String] = {
        val normalized =
          if requestSegments.exists(_.isEmpty) then requestSegments.filter(_.nonEmpty)
          else requestSegments
        val segLen = normalized.length
        if segLen < slotCount then None
        else {
          val aligned = normalized.drop(segLen - slotCount)

          @tailrec
          def loop(index: Int, remaining: List[String], captured: Option[String]): Option[String] =
            if index >= slotCount then if remaining.isEmpty then captured else None
            else
              remaining match {
                case Nil => None
                case actual :: tail =>
                  val matches = fixedSegments(index) match {
                    case Some(expected) =>
                      actual == expected || (index == 0 && expected == "internal" && actual == "api")
                    case None => true
                  }
                  if !matches then None
                  else {
                    val nextCaptured = if index == clusterIndex then Some(actual) else captured
                    loop(index + 1, tail, nextCaptured)
                  }
              }

          loop(0, aligned, None)
        }
      }
    }
  }

  private def clusterRequestPath(endpoint: AnyEndpoint, cluster: ClusterId): String = {
    val segments = extractPathSlots(endpoint.input).map {
      case PathSlot.Fixed(segment) => segment
      case PathSlot.Capture(Some(name)) if name == ClusterIdParam => cluster.value
      case PathSlot.Capture(_) => "_"
    }
    if segments.isEmpty then s"/internal/v1/clusters/${cluster.value}"
    else segments.mkString("/", "/", "")
  }

  private def computeClusterLookup(endpoint: AnyEndpoint): ClusterLookup = {
    val declared = extractPathSlots(endpoint.input)
    val clusterIndex = declared.indexWhere {
      case PathSlot.Capture(Some(name)) => name == ClusterIdParam
      case _ => false
    }

    if clusterIndex < 0 then ClusterLookup.NoCluster
    else {
      val endpointName = endpoint.info.name.getOrElse(endpoint.showShort)
      val fixedSegments = Array.tabulate[Option[String]](declared.length) { i =>
        declared(i) match {
          case PathSlot.Fixed(segment) => Some(segment)
          case PathSlot.Capture(_) => None
        }
      }
      ClusterLookup.ClusterParam(
        slotCount = declared.length,
        clusterIndex = clusterIndex,
        fixedSegments = fixedSegments,
        missingError = Left(
          s"$endpointName names its cluster with the path parameter '$ClusterIdParam', " +
            "which this request's path does not carry"
        ),
        invalidError = Left(s"$endpointName received an invalid '$ClusterIdParam' path parameter")
      )
    }
  }

  private def extractPathSlots(input: EndpointInput[?]): Vector[PathSlot] = {
    val acc = Vector.newBuilder[PathSlot]

    @tailrec
    def collectSlots(worklist: List[EndpointInput[?]]): Vector[PathSlot] =
      worklist match {
        case Nil => acc.result()
        case head :: tail =>
          head match {
            case EndpointInput.Pair(left, right, _, _) => collectSlots(left :: right :: tail)
            case EndpointIO.Pair(left, right, _, _) => collectSlots(left :: right :: tail)
            case EndpointInput.MappedPair(wrapped, _) => collectSlots(wrapped :: tail)
            case EndpointIO.MappedPair(wrapped, _) => collectSlots(wrapped :: tail)
            case EndpointInput.FixedPath(segment, _, _) =>
              val _ = acc.addOne(PathSlot.Fixed(segment))
              collectSlots(tail)
            case EndpointInput.PathCapture(name, _, _) =>
              val _ = acc.addOne(PathSlot.Capture(name))
              collectSlots(tail)
            case _ => collectSlots(tail)
          }
      }

    collectSlots(List(input))
  }
}
