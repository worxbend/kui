package kui.gateway.application.search

import scala.annotation.unused

import cats.Parallel
import cats.effect.kernel.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*

import kui.cluster.contract.ClusterEndpoints
import kui.gateway.application.GatewayServices
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.contract.SearchQuery
import kui.gateway.contract.dto.{SearchAnswerDto, SearchResultsDto}
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, CorrelationId, ServiceId}
import kui.security.Principal

/** One kind of thing a search can find, on one cluster, from the service that owns it.
  *
  * The port is here and its three implementations are not, and the reason is a module edge rather than a
  * preference: this layer sees the cluster, topic and consumer contracts, and the schema service's contract
  * reaches only as far as `services/gateway/api`. Three sources in one place beats two in this layer and one
  * in another, so all three live beside the route (`kui.gateway.api.search`) and the fold names only this
  * trait — which is the seam that makes the fold testable with a counting fake anyway.
  *
  * A source fills the one field of [[SearchResultsDto]] it owns and leaves the other two empty. It never
  * throws: a failure is a `Left`, because the fold has to be able to tell a service that answered nothing
  * from one that could not be asked, and an exception would collapse both into a 500.
  */
trait SearchSource[F[_]] {

  /** Which service this source calls, for the `partial` list. */
  def service: ServiceId

  def find(
      cluster: ClusterId,
      query: SearchQuery,
      context: CallContext
  ): F[Either[KuiError, SearchResultsDto]]
}

/** Cross-entity search: one query, every configured cluster, three services, one document.
  *
  * ==It never fails because a service did not answer==
  *
  * The only failure this endpoint has is a malformed query, which the contract's own validators refuse before
  * any of this runs. Everything else is an answer: a service that is not routed, one that is down and one
  * that refused the caller all contribute their id to `partial` and nothing to the results, and the other two
  * services still return theirs. A search that 500s because one of three upstreams was missing would take the
  * whole field away over a deployment choice — and on the distributed stack, which routes no schema service
  * at all, it would take it away permanently.
  *
  * ==A deployment with no clusters names nobody in `partial`, and that is a decision==
  *
  * With no clusters configured the cluster list is read, the fan-out has nothing to fan over, and the answer
  * is three empty lists beside an empty `partial`. ADR-049 §2 defines `partial` as the services the gateway
  * **could not ask**, in four enumerated ways, and this is none of them: the topic, consumer and schema
  * services are all routed and all perfectly askable, there is simply nothing to ask them about. Naming them
  * would put a sentence in front of a user — "Topics, Consumer groups, Schema Registry could not be asked" —
  * that is not true, and a field whose entries are sometimes true and sometimes protective is a field nobody
  * can act on.
  *
  * What it costs is real and is stated rather than hidden: this answer is indistinguishable, in the document,
  * from a search that matched nothing, so the browser renders "Nothing matches" on a deployment that has no
  * clusters at all. The remedy is not a fifth cause here. The browser already knows how many clusters exist —
  * it draws its cluster selector from that same list — so the sentence belongs on the shell's empty state,
  * where it can say what is actually wrong and offer the page that fixes it.
  *
  * ==The fan-out is bounded by clusters times services==
  *
  * One request per service per cluster and no more. Each of the three list endpoints already matches on its
  * own side — the consumer and schema services take a `q`, and `topics/names` answers the whole name index in
  * one unpaged call, which is what that endpoint was built for — so nothing here asks about a result it has
  * just been told about. A search that cost a request per topic would be the slowest thing in the product and
  * would be issued on every keystroke.
  */
trait SearchUseCase[F[_]] {
  def search(query: SearchQuery, principal: Principal, correlationId: CorrelationId): F[SearchAnswerDto]
}

object SearchUseCase {

  /** The services a search folds over, in the order the answer's three lists appear.
    *
    * The list is the whole definition of what `partial` can name: a service in it that this deployment has no
    * client for is reported as unaskable rather than silently contributing an empty list, and the composition
    * root builds its sources by walking this list, so what is searched and what can be reported missing
    * cannot drift apart.
    */
  val TopicService: ServiceId = GatewayServices.Topic
  val ConsumerService: ServiceId = GatewayServices.Consumer
  val SchemaService: ServiceId = GatewayServices.Schema

  val Services: List[ServiceId] = List(TopicService, ConsumerService, SchemaService)

  /** Maximum number of upstream search calls kept in flight concurrently per search request. */
  val MaxFanOutConcurrency: Int = 8

  /** @param clusters
    *   the cluster service's client. Required rather than optional, exactly as the dashboard's aggregation
    *   requires it: without it the gateway does not know which clusters exist, so there is nothing to search
    *   and the composition root serves no route at all rather than an endpoint that answers an empty document
    *   to every query.
    * @param sources
    *   one per service this deployment can actually ask. A service in [[Services]] with no source here is
    *   what `partial` reports.
    */
  def of[F[_]](
      clusters: ServiceClient[F],
      sources: List[SearchSource[F]]
  )(using async: Async[F], @unused parallel: Parallel[F]): SearchUseCase[F] = new Impl[F](clusters, sources)

  final private class Impl[F[_]: Async](
      clusters: ServiceClient[F],
      sources: List[SearchSource[F]]
  ) extends SearchUseCase[F] {

    /** Every covered service this deployment holds no client for. Computed once: it is a property of the
      * wiring and cannot change between requests.
      */
    private val unrouted: List[ServiceId] =
      Services.filterNot(service => sources.exists(_.service == service))

    def search(
        query: SearchQuery,
        principal: Principal,
        correlationId: CorrelationId
    ): F[SearchAnswerDto] =
      clusters.call(ClusterEndpoints.listClusters, ())(CallContext(principal, correlationId, None)).flatMap {
        // The cluster list is what says which clusters exist, so losing it is not one missing category —
        // it is every service unasked. Reporting all four in `partial` is the honest answer; reporting an
        // empty result set with an empty `partial` would tell the browser the product holds nothing.
        case Left(_) =>
          Async[F].pure(SearchAnswerDto(SearchResultsDto.Empty, partialOf(clusters.service :: Services)))

        case Right(response) => fanOut(response.items.map(_.id), query, principal, correlationId)
      }

    /** One call per cluster per source, bounded to [[MaxFanOutConcurrency]] in flight at once.
      *
      * Bounded `parTraverseN` avoids both serialising across dead clusters (M1 risk R-8) and unbounded
      * fan-out bursts that saturate upstream bulkheads and HTTP connection pools on multi-cluster
      * deployments.
      */
    private def fanOut(
        ids: List[ClusterId],
        query: SearchQuery,
        principal: Principal,
        correlationId: CorrelationId
    ): F[SearchAnswerDto] = {
      val targets = for {
        cluster <- ids
        source <- sources
      } yield (cluster, source)

      targets
        .parTraverseN(MaxFanOutConcurrency) { case (cluster, source) =>
          source
            .find(cluster, query, CallContext(principal, correlationId, Some(cluster)))
            .map(source.service -> _)
        }
        .map { outcomes =>
          val failed = outcomes.collect { case (service, Left(_)) => service }
          val succeeded = outcomes.collect { case (_, Right(results)) => results }
          val bounded = SearchResultsDto(
            topics = takeBounded(succeeded.map(_.topics), query.limit),
            groups = takeBounded(succeeded.map(_.groups), query.limit),
            subjects = takeBounded(succeeded.map(_.subjects), query.limit)
          )

          SearchAnswerDto(bounded, partialOf(unrouted ++ failed))
        }
    }

    /** Collects up to `limit` hits across ordered category chunks without quadratic `List ++ List` copying.
      */
    private def takeBounded[A](chunks: List[List[A]], limit: Int): List[A] =
      if limit <= 0 then Nil
      else {
        val builder = List.newBuilder[A]

        @annotation.tailrec
        def loop(current: List[A], rest: List[List[A]], remaining: Int): List[A] =
          if remaining <= 0 then builder.result()
          else
            current match {
              case head :: tail =>
                val _ = builder.addOne(head)
                loop(tail, rest, remaining - 1)
              case Nil =>
                rest match {
                  case next :: more => loop(next, more, remaining)
                  case Nil => builder.result()
                }
            }

        loop(Nil, chunks, limit)
      }

    /** The `partial` list: distinct and sorted, so two identical requests produce identical bytes.
      *
      * One cluster's failure is enough to name the service. A service that answered for four clusters and
      * timed out on the fifth has given an incomplete answer, and saying so is the point of the field.
      */
    private def partialOf(services: List[ServiceId]): List[ServiceId] =
      services.distinct.sortBy(_.value)
  }
}
