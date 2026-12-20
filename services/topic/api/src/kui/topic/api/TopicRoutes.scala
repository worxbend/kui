package kui.topic.api

import java.time.Instant

import cats.effect.kernel.{Async, Clock}
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.metrics.Counter
import sttp.tapir.extractFromRequest
import sttp.tapir.server.ServerEndpoint

import kui.cache.Snapshot
import kui.contracts.Section
import kui.http.principal.RbacGuard
import kui.kernel.error.{ApplicationError, FieldError, KuiError}
import kui.kernel.{ClusterId, TopicName}
import kui.security.PrincipalCodec
import kui.security.rbac.{Action, Resource}
import kui.topic.application.*
import kui.topic.contract.dto.*
import kui.topic.contract.{TopicEndpoints, TopicListParams, TopicQueryCodecs}
import kui.topic.domain.{TopicError, TopicSnapshot, TopicStatistics}

/** The seven endpoints, bound to use cases.
  *
  * One rule shapes every route in this file, and it is the milestone's central promise written as code:
  *
  *   - a request that names something KUI has never heard of **fails**: an unknown cluster id is
  *     `404 KUI-CLUSTER-NOT-FOUND` and an unknown topic is `404 KUI-TOPIC-NOT-FOUND`;
  *   - a request that names something real which could not be read **succeeds**: 200, with the section that
  *     needed a broker marked `stale` or `unavailable` and carrying the reason.
  *
  * A cluster being down is a fact about one section of one answer, never a failure of the answer. The
  * alternative — a 5xx — would take the whole topic page down because a broker is slow, and would leave the
  * browser with nothing to render and nothing to say about why.
  *
  * ==This layer never builds a page==
  *
  * `Page` arrives from `ListTopics` already filtered, sorted and cut, and `TopicMapping.page` renames its
  * fields. Nothing here slices, sorts or counts. That is not style: the reference product this one is
  * modelled on computes its page count before applying its internal-topic filter, so the count disagrees with
  * the rows whenever the filter removes anything, and the only fix that stays fixed is for the arithmetic to
  * happen once.
  *
  * Nothing here decides an HTTP status either. `ErrorEnvelope.statusOf` is the single code-to-status table in
  * KUI and `TopicApi.Securing` is the only place it is consulted.
  */
object TopicRoutes {

  def apply[F[_]: Async](
      snapshots: TopicSnapshots[F],
      detail: TopicDetailUseCase[F],
      config: TopicConfigUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F]
  ): List[ServerEndpoint[Any, F]] =
    apply[F](snapshots, detail, config, principals, rejections, logger, guard, TopicListDefaults.Default)

  def apply[F[_]: Async](
      snapshots: TopicSnapshots[F],
      detail: TopicDetailUseCase[F],
      config: TopicConfigUseCase[F],
      principals: PrincipalCodec[F],
      rejections: Counter[F, Long],
      logger: StructuredLogger[F],
      guard: RbacGuard[F],
      listDefaults: TopicListDefaults
  ): List[ServerEndpoint[Any, F]] = {
    val secured = TopicApi.Securing[F](principals, rejections, logger, guard)

    // The order is the router's order, and two of these depend on it: `/topics/statistics` and
    // `/topics/names` are fixed segments where `getTopic` expects `{topicName}`, so they have to be tried
    // first or both are served as the detail page of a topic with that name. `TopicEndpoints.all` declares
    // the same order for the gateway's proxy routes, which are derived from that list in order.
    List(
      listTopics(snapshots, secured, guard, listDefaults),
      topicStatistics(snapshots, secured, guard),
      topicNames(snapshots, secured, guard),
      getTopic(detail, secured),
      topicConfig(config, secured),
      topicPartitions(detail, secured),
      refresh(snapshots, secured)
    )
  }

  /** One page of a cluster's topics, cut out of the snapshot.
    *
    * It never fails for a configured cluster. A cluster that has never been scraped answers `unavailable`,
    * **not** an empty page: an empty list from a cluster that has ten thousand topics is a lie that looks
    * like data, and it is the exact failure M1's dashboard produced.
    *
    * `incompleteTopics` is reported from whatever snapshot is being shown, including a stale one, because it
    * describes the rows on the screen rather than the health of the scrape.
    */
  private def listTopics[F[_]: Async](
      snapshots: TopicSnapshots[F],
      secured: TopicApi.Securing[F],
      guard: RbacGuard[F],
      listDefaults: TopicListDefaults
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.listTopics.in(extractFromRequest(_.uri.paramsMap))) {
      principal => (cluster, params, queryParams) =>
        val effectiveMode =
          if queryParams.contains(TopicQueryCodecs.ModeParam) then params.mode
          else listDefaults.defaultSearchMode
        val effectivePageSize =
          if queryParams.contains(TopicQueryCodecs.PageSizeParam) then params.page.pageSize
          else listDefaults.effectiveDefaultPageSize

        if effectivePageSize.value > listDefaults.maxPageSize.value then {
          val max = listDefaults.maxPageSize.value
          val invalid: KuiError = ApplicationError.Invalid(
            s"${TopicQueryCodecs.PageSizeParam} must be between 1 and $max, got ${effectivePageSize.value}",
            List(
              FieldError(
                Some(TopicQueryCodecs.PageSizeParam),
                List(s"must be between 1 and $max")
              )
            )
          )
          invalid.asLeft[TopicsResponse].pure[F]
        } else {
          val effectiveParams = params.copy(
            mode = effectiveMode,
            page = params.page.copy(pageSize = effectivePageSize)
          )
          withSnapshot(snapshots, cluster) { snapshot =>
            Clock[F].realTimeInstant.map { now =>
              val isVisible = guard.visibilityFilter(principal, cluster, Resource.Topic, Action.TopicView)
              val visible: TopicName => Boolean = name => isVisible(name.value)
              val query = queryOf(effectiveParams, visible)
              val section =
                TopicSections.of(snapshot, now)(topics => TopicMapping.page(ListTopics(topics, query)))

              TopicsResponse(
                section,
                incompleteTopics = snapshot.value.map(_.incomplete.keys.count(visible)).getOrElse(0)
              )
            }
          }
        }
    }

  /** The cluster-wide totals above the list.
    *
    * Folded from the whole snapshot and never from the page the list is showing. `SCREENS-V4.md` §4.6 makes
    * that the load-bearing fact of the screen: `TOTAL TOPICS` reads 128 while the filtered table shows three,
    * and a total computed from the rows would track the search box instead.
    *
    * "Whole" means every topic the caller may see, through the same `visibilityFilter` the list and the names
    * index apply. The totals ignore the search box but never the caller's role: a count, a partition total or
    * a byte total that included topics a restricted caller cannot list would tell them those topics exist,
    * which is what the list filtering instead of refusing is there to prevent (ADR-021). A deployment with no
    * roles takes the filter's fast path and sees the whole cluster, as before.
    *
    * It reuses the list's snapshot, so the statistics region costs no admin call and cannot disagree with the
    * table under it about how many topics there are.
    */
  private def topicStatistics[F[_]: Async](
      snapshots: TopicSnapshots[F],
      secured: TopicApi.Securing[F],
      guard: RbacGuard[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.topicStatistics) { principal => cluster =>
      withSnapshot(snapshots, cluster) { snapshot =>
        Clock[F].realTimeInstant.map { now =>
          val isVisible = guard.visibilityFilter(principal, cluster, Resource.Topic, Action.TopicView)
          val visible: TopicName => Boolean = name => isVisible(name.value)
          TopicStatisticsResponse(
            TopicSections.of(snapshot, now)(topics =>
              TopicMapping.statistics(TopicStatistics.of(topics, visible))
            )
          )
        }
      }
    }

  /** Every topic name, for the drawer's tree.
    *
    * The same snapshot again, and the same reason: the tree and the list must not be able to disagree about
    * which topics exist. It sends names only — the tree folds them into prefix groups in the browser, so
    * every figure on a row here would be a figure nothing reads.
    */
  private def topicNames[F[_]: Async](
      snapshots: TopicSnapshots[F],
      secured: TopicApi.Securing[F],
      guard: RbacGuard[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.topicNames) { principal => cluster =>
      withSnapshot(snapshots, cluster) { snapshot =>
        Clock[F].realTimeInstant.map { now =>
          val isVisible = guard.visibilityFilter(principal, cluster, Resource.Topic, Action.TopicView)
          TopicNamesResponse(
            TopicSections.of(snapshot, now)(_.names.iterator.filter(name => isVisible(name.value)).toList)
          )
        }
      }
    }

  /** One topic, with the head of its partition table. */
  private def getTopic[F[_]: Async](
      detail: TopicDetailUseCase[F],
      secured: TopicApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.getTopic) { _ => (cluster, topic) =>
      detailOf(detail, cluster, topic)(TopicDetailResponse(_, partitionsTruncated = false)) { (fresh, now) =>
        // The cap and its flag are decided together, by the mapping, so that they cannot disagree.
        val detailed = TopicMapping.detail(fresh.get)
        TopicDetailResponse(
          TopicSections.ofFresh(fresh, now)(_ => detailed._1),
          partitionsTruncated = detailed._2
        )
      }
    }

  /** Every partition of one topic — the whole table, which is what the detail document's cap sends a caller
    * here for.
    */
  private def topicPartitions[F[_]: Async](
      detail: TopicDetailUseCase[F],
      secured: TopicApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.topicPartitions) { _ => (cluster, topic) =>
      detailOf(detail, cluster, topic)(PartitionsResponse(_)) { (fresh, now) =>
        val section = fresh match {
          // `TopicSnapshot` never caches partition rows; when a live read falls back to a snapshot row for a
          // topic with partitions, returning `Section.Stale(Nil, ...)` would fabricate an empty partition
          // table. Report the partition section unavailable with the fallback cause instead.
          case snapshot @ Fresh.FromSnapshot(value, _, reason)
              if value.partitions.isEmpty && value.summary.partitionCount > 0 =>
            Section.Unavailable(TopicSections.fallbackReason(snapshot), reason, Some(now))
          case other =>
            TopicSections.ofFresh(other, now)(TopicMapping.partitions)
        }
        PartitionsResponse(section)
      }
    }

  /** The Settings tab.
    *
    * A caller who may see the topic but not its configuration gets a 200 with a `not_permitted` view, not a
    * 403. A 403 would take the partitions they *are* entitled to see down with the tab they are not.
    */
  private def topicConfig[F[_]: Async](
      config: TopicConfigUseCase[F],
      secured: TopicApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.topicConfig) { _ => (cluster, topic) =>
      for {
        answer <- config.config(cluster, topic)
        now <- Clock[F].realTimeInstant
      } yield answer match {
        case Right(view) =>
          TopicConfigResponse(Section.Ok(TopicMapping.configView(view), now)).asRight[KuiError]
        case Left(unreachable: TopicError.Unreachable) =>
          TopicConfigResponse(unavailableSection(unreachable, now)).asRight[KuiError]
        case Left(
              definitive @ (
                _: TopicError.NotFound | _: TopicError.ClusterNotFound | _: TopicError.Forbidden |
                _: TopicError.AlreadyExists | _: TopicError.Rejected
              )
            ) =>
          TopicErrors.toKui(definitive).asLeft[TopicConfigResponse]
      }
    }

  /** Asks for this cluster's topics to be read now, and answers immediately.
    *
    * 202, and it does not await the scrape. A refresh that blocked would take the admin client's timeout on
    * exactly the cluster a user pressed the button about — the one that is already not answering — and would
    * hold a request open for a minute to tell them what they already knew.
    */
  private def refresh[F[_]: Async](
      snapshots: TopicSnapshots[F],
      secured: TopicApi.Securing[F]
  ): ServerEndpoint[Any, F] =
    secured(TopicEndpoints.refresh) { _ => cluster =>
      for {
        started <- snapshots.requestRefresh(cluster)
        now <- Clock[F].realTimeInstant
      } yield
        if started then RefreshAcceptedDto(cluster, now).asRight[KuiError]
        else TopicErrors.toKui(TopicError.ClusterNotFound(cluster)).asLeft[RefreshAcceptedDto]
    }

  // -----------------------------------------------------------------------------------------------

  /** The wire query as the use case's, which is where the two `TopicSortField` enums meet. */
  private def queryOf(params: TopicListParams, visible: TopicName => Boolean): TopicListQuery =
    TopicListQuery(
      q = params.q,
      mode = params.mode,
      showInternal = params.showInternal,
      sort = params.sort.map(TopicMapping.sort),
      page = params.page,
      // Applied before paging so page totals never leak unauthorized topics.
      visible = visible
    )

  /** Runs `body` against a configured cluster's snapshot, or answers 404.
    *
    * An unknown cluster is a 404 and never an empty list. "This cluster has no topics" and "KUI has never
    * heard of this cluster" are different statements, and the first one is alarming.
    */
  private def withSnapshot[F[_]: Async, A](
      snapshots: TopicSnapshots[F],
      cluster: ClusterId
  )(body: Snapshot[TopicSnapshot] => F[A]): F[Either[KuiError, A]] =
    snapshots.of(cluster).flatMap {
      case None =>
        TopicErrors.toKui(TopicError.ClusterNotFound(cluster)).asLeft[A].pure[F]
      case Some(cell) =>
        cell.get.flatMap(body).map(_.asRight[KuiError])
    }

  private def unavailableSection(error: TopicError.Unreachable, now: Instant): Section[Nothing] = {
    val kui = TopicErrors.toKui(error)
    Section.Unavailable(TopicSections.reasonOf(kui), kui.message, Some(now))
  }

  /** The shared shape of the per-topic detail reads: resolve, read, stamp. */
  private def detailOf[F[_]: Async, A](
      detail: TopicDetailUseCase[F],
      cluster: ClusterId,
      topic: TopicName
  )(
      onUnavailable: Section[Nothing] => A
  )(render: (Fresh[kui.topic.domain.TopicDetail], Instant) => A): F[Either[KuiError, A]] =
    for {
      answer <- detail.detail(cluster, topic)
      now <- Clock[F].realTimeInstant
    } yield answer match {
      case Right(fresh) => render(fresh, now).asRight[KuiError]
      case Left(unreachable: TopicError.Unreachable) =>
        onUnavailable(unavailableSection(unreachable, now)).asRight[KuiError]
      case Left(
            definitive @ (
              _: TopicError.NotFound | _: TopicError.ClusterNotFound | _: TopicError.Forbidden |
              _: TopicError.AlreadyExists | _: TopicError.Rejected
            )
          ) =>
        TopicErrors.toKui(definitive).asLeft[A]
    }
}
