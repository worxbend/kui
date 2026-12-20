package kui.consumer.api

import scala.annotation.unused

import cats.effect.kernel.Async
import cats.syntax.all.*
import sttp.tapir.server.ServerEndpoint

import kui.consumer.application.*
import kui.consumer.contract.dto.*
import kui.consumer.contract.{ConsumerEndpoints, GroupListParams}
import kui.http.principal.RbacGuard
import kui.kernel.{ClusterId, SortOrder}
import kui.security.Principal
import kui.security.rbac.{Action, Resource}

/** The four read endpoints, bound to use cases.
  *
  * One rule shapes every route in this file, and it is the same one the topic explorer settled on:
  *
  *   - a request that names something KUI has never heard of **fails**: an unknown cluster id is
  *     `404 KUI-CLUSTER-NOT-FOUND`;
  *   - a request that names something real which could not be read **succeeds**, with the answer carrying the
  *     reason it is thin — `stale`, an `incomplete` note, a `null` lag.
  *
  * An unknown *group* is deliberately in neither category. Describing a group that does not exist answers
  * with a fabricated dead group (`GroupAdmin.describeGroups`), so `detail` answers 200 with an empty group in
  * state `DEAD` and a stale bookmark lands on an empty page rather than an error. Where existence really
  * matters — the mutations in [[ConsumerMutationRoutes]] — it is confirmed by listing instead.
  *
  * ==This layer never computes a number==
  *
  * The page arrives from `GroupListUseCase` already filtered, searched, sorted and cut; the lag totals arrive
  * from `LagMath`. Nothing here slices, sorts, counts or subtracts. `ConsumerMapping` renames fields and that
  * is all it does.
  *
  * ==Visibility (ADR-021)==
  *
  * The three routes that answer with many groups — the list, the lag poll and a topic's consumers — are
  * declared cluster-scoped, so the permission check lets anyone who may reach the cluster in, and the rows
  * the caller may not see are removed here, through `RbacGuard.visibilityFilter` over `CONSUMER_GROUP:VIEW`.
  * A 403 would tell the caller that a group they may not see exists; so would a row, a lag update, a page
  * total or a state count. The list's totals are recounted inside `GroupListUseCase` over the visible groups
  * only; the poll and the topic tab carry no totals, so their rows are filtered here, where the response is
  * already in hand. A deployment without roles takes the filter's fast path and is unaffected.
  */
object ConsumerRoutes {

  /** The routes, deriving row-level `CONSUMER_GROUP:VIEW` visibility from `secured`'s own [[RbacGuard]] so
    * that route-level permission checks and multi-group row filtering always enforce the same policy
    * (ADR-021).
    */
  def apply[F[_]: Async](
      list: GroupListUseCase[F],
      detail: GroupDetailUseCase[F],
      lag: LagPollUseCase[F],
      forTopic: GroupsForTopicUseCase[F],
      @unused snapshots: GroupSnapshots[F],
      secured: ConsumerApi.Securing[F]
  ): List[ServerEndpoint[Any, F]] =
    build[F](list, detail, lag, forTopic, secured)((principal, cluster) =>
      secured.visibilityFilter(principal, cluster, Resource.ConsumerGroup, Action.ConsumerGroupView)
    )

  /** The routes, with the rows of every multi-group answer filtered to what the caller may see.
    *
    * @param guard
    *   the same guard `secured` was built with, so that the route-level permission check and the row-level
    *   visibility filter are decided by one policy
    */
  def apply[F[_]: Async](
      list: GroupListUseCase[F],
      detail: GroupDetailUseCase[F],
      lag: LagPollUseCase[F],
      forTopic: GroupsForTopicUseCase[F],
      @unused snapshots: GroupSnapshots[F],
      secured: ConsumerApi.Securing[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Any, F]] =
    build[F](list, detail, lag, forTopic, secured)((principal, cluster) =>
      guard.visibilityFilter(principal, cluster, Resource.ConsumerGroup, Action.ConsumerGroupView)
    )

  private def build[F[_]: Async](
      list: GroupListUseCase[F],
      detail: GroupDetailUseCase[F],
      lag: LagPollUseCase[F],
      forTopic: GroupsForTopicUseCase[F],
      secured: ConsumerApi.Securing[F]
  )(visibleFor: (Principal, ClusterId) => String => Boolean): List[ServerEndpoint[Any, F]] =
    // `lagPoll` before `groupDetail`, for the reason `ConsumerEndpoints.all` records at length: both match
    // `/consumer-groups/lag`, and the detail route answers it with a fabricated dead group rather than an
    // error, so getting this order wrong produces a well-formed 200 and a lag column that silently stops.
    List(
      listGroups(list, secured, visibleFor),
      lagPoll(lag, secured, visibleFor),
      groupDetail(detail, secured),
      topicConsumers(forTopic, secured, visibleFor)
    )

  /** One page of a cluster's consumer groups, cut out of the 30-second snapshot.
    *
    * Served from the snapshot rather than from a live describe because describing four thousand groups on the
    * request path would make this the slowest screen in KUI and would hammer the coordinators once per page
    * view. A group whose lag could not be computed reports `null`, never `0`.
    */
  private def listGroups[F[_]: Async](
      list: GroupListUseCase[F],
      secured: ConsumerApi.Securing[F],
      visibleFor: (Principal, ClusterId) => String => Boolean
  ): ServerEndpoint[Any, F] =
    secured(ConsumerEndpoints.list) { principal => (cluster, params) =>
      val visible = visibleFor(principal, cluster)

      list
        .list(cluster, queryOf(params), visible)
        .map(_.map { view =>
          // The use case has already cut the page from the visible groups and counted only those. The
          // row filter here is the backstop for an implementation that ignores the predicate: it can
          // over-count, but it cannot hand a hidden group to the caller.
          val page = view.page.copy(items = view.page.items.filter(row => visible(row.groupId.value)))

          // The freshness travels with the rows rather than being dropped here. Before it did, a cluster
          // that had stopped answering was a bare 200 carrying the lag figures of the last successful
          // scrape, and the browser had no way to tell that from a caught-up cluster.
          GroupsResponse(
            groups = ConsumerSections.of(view.freshness, ConsumerMapping.page(page)),
            incompleteCoordinators = view.incompleteCoordinators
          )
        })
    }

  /** One group, whole. A deep link has to work without fetching the list first. */
  private def groupDetail[F[_]: Async](
      detail: GroupDetailUseCase[F],
      secured: ConsumerApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(ConsumerEndpoints.detail) { _ => (cluster, group) =>
      detail.detail(cluster, group).map(_.map(ConsumerMapping.detail))
    }

  /** What changed since a token.
    *
    * An absent, unparseable, foreign or expired token is answered with a full payload and a fresh token,
    * never with an error: a client that has been asleep must be able to resynchronise without special-casing
    * an error code, and a polling hint is not worth a failure mode. That decision lives in the use case; this
    * route only carries `full` across so the browser knows whether to merge the rows or replace them.
    */
  private def lagPoll[F[_]: Async](
      lag: LagPollUseCase[F],
      secured: ConsumerApi.Securing[F],
      visibleFor: (Principal, ClusterId) => String => Boolean
  ): ServerEndpoint[Any, F] =
    secured(ConsumerEndpoints.lag) { principal => (cluster, groups, since) =>
      val visible = visibleFor(principal, cluster)

      // Filtered after the poll rather than by narrowing `groups` before it: an empty set means "every
      // group" to the use case, so a request naming only hidden groups would be widened to the whole
      // cluster by an intersection. Filtering the answer covers both an explicit set and the empty one,
      // and leaves the token and the polling hint — which name no group — untouched.
      lag
        .poll(cluster, groups, since)
        .map(
          _.map(view =>
            LagDeltaDto(
              changed =
                view.changed.filter(update => visible(update.groupId.value)).map(ConsumerMapping.lagUpdate),
              gone = view.gone.filter(group => visible(group.value)),
              token = LagToken.value(view.token),
              nextPollMs = view.nextPollMs,
              full = view.full
            )
          )
        )
    }

  /** Every consumer group that reads one topic — the topic page's Consumers tab.
    *
    * The gateway calls this while assembling the topic overview; the browser never does, which is what keeps
    * `ui-topics` free of any knowledge of this service (DEVPLAN §10 D13).
    *
    * A topic nobody consumes is an empty list of rows and a 200, not a 404: "no consumer groups" is a common
    * and healthy answer.
    */
  private def topicConsumers[F[_]: Async](
      forTopic: GroupsForTopicUseCase[F],
      secured: ConsumerApi.Securing[F],
      visibleFor: (Principal, ClusterId) => String => Boolean
  ): ServerEndpoint[Any, F] =
    secured(ConsumerEndpoints.forTopic) { principal => (cluster, topic) =>
      val visible = visibleFor(principal, cluster)

      // Seeing the topic is what lets the caller in; seeing each group that reads it is a separate
      // permission, so the rows and their subscriptions are both narrowed to the groups the caller may see.
      forTopic
        .forTopic(cluster, topic)
        .map(_.flatMap { view =>
          view.freshness match {
            case SnapshotFreshness.Unavailable(reason) =>
              Left(reason)
            case SnapshotFreshness.Fresh(_) | SnapshotFreshness.Stale(_, _) =>
              Right(
                ConsumerMapping.topicConsumers(
                  view.copy(
                    groups = view.groups.filter(row => visible(row.groupId.value)),
                    subscriptions = view.subscriptions.filter((group, _) => visible(group.value))
                  )
                )
              )
          }
        })
    }

  /** The wire query as the use case's, which is where the two `GroupSortField` enums meet.
    *
    * `pageSize` is carried across unbounded on purpose: `GroupQuery.normalise` clamps it and says what it
    * changed. Refusing an oversized page here with a 400 would make every caller write the clamping the
    * server can do once.
    */
  private def queryOf(params: GroupListParams): GroupQuery =
    GroupQuery(
      states = params.states,
      search = params.q,
      sort = ConsumerMapping.sortField(params.sort),
      descending = params.direction == SortOrder.Desc,
      page = params.page,
      pageSize = params.pageSize
    )
}
