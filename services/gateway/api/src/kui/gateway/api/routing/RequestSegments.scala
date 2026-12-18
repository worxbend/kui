package kui.gateway.api.routing

import sttp.tapir.model.ServerRequest

/** The path segments of a request, exactly as the router matched them.
  *
  * ==Why this is one function and not `request.uri.path` at each call site==
  *
  * Tapir routes on `ServerRequest.pathSegments`, and the Netty interpreter drops the empty segments a double
  * or trailing slash produces: `DELETE /api/v1//clusters/prod/topics/payments` and `GET /api/v1/clusters/
  * prod/topics/secret/configs/` both match their endpoints as though the stray slash were not there.
  * `request.uri.path` keeps those empty segments, so a security decision read off it is a decision about a
  * *different* path from the one that was routed:
  *
  *   - a `""` in front of `clusters` hides the cluster from [[ClusterScope.of]], which then reports
  *     `Scope.None` — so the request is checked as if it named no cluster at all, skipping the cluster gate
  *     and the read-only flag while the route still acts on `prod`;
  *   - a trailing `""` shifts every right-aligned path capture `EndpointAuthorization.pathValue` reads by
  *     one, so a topic-pattern check is asked about `configs` instead of `secret`.
  *
  * Reading the router's own segments makes the permission check and the route agree by construction. The
  * empty segments are filtered once more here rather than trusted to every interpreter: a stub or a future
  * backend that keeps them must not be able to reopen the gap, and `libs/http`'s `RbacGuard` applies the same
  * rule on the service side.
  */
object RequestSegments {

  /** The non-empty, decoded path segments the router matched this request on, base path included. */
  def of(request: ServerRequest): List[String] = normalize(request.pathSegments)

  /** The same rule over segments that have already been split, for callers that hold them already. */
  def normalize(segments: List[String]): List[String] =
    if segments.exists(_.isEmpty) then segments.filter(_.nonEmpty) else segments
}
