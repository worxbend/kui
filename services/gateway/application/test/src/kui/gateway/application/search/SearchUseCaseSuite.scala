package kui.gateway.application.search

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.cluster.contract.dto.ClustersResponse
import kui.contracts.cluster.{ClusterRowDto, ClusterSecurityDto}
import kui.contracts.{ErrorEnvelope, Section}
import kui.gateway.application.GatewayServices
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.contract.SearchQuery
import kui.gateway.contract.dto.{GroupHitDto, SearchAnswerDto, SearchResultsDto, SubjectHitDto, TopicHitDto}
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.{ApplicationError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, CorrelationId, GroupId, ServiceId, Subject, TopicName}
import kui.security.{Principal, SignedPrincipal}

/** Unit tests for [[SearchUseCase]]. */
final class SearchUseCaseSuite extends CatsEffectSuite {

  private val observedAt = Instant.parse("2026-09-03T10:11:12Z")
  private val principal = Principal.Anonymous
  private val correlationId = CorrelationId.unsafe("22222222-2222-4222-8222-222222222222")
  private val eu = ClusterId.unsafe("prod-eu")
  private val us = ClusterId.unsafe("prod-us")
  private val ap = ClusterId.unsafe("prod-ap")

  private def clusterRow(id: ClusterId): ClusterRowDto = ClusterRowDto(
    id = id,
    name = id.value,
    readOnly = false,
    bootstrapServers = s"${id.value}.example.com:9092",
    security = ClusterSecurityDto("PLAINTEXT", None, false, false),
    summary = Section.NotConfigured
  )

  private def clusterClient(answer: Either[KuiError, List[ClusterId]]): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = GatewayServices.Cluster
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        IO.pure(answer.map(ids => ClustersResponse(ids.map(clusterRow), observedAt).asInstanceOf[O]))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException)

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  private def source(
      id: ServiceId
  )(f: (ClusterId, SearchQuery, CallContext) => IO[Either[KuiError, SearchResultsDto]]): SearchSource[IO] =
    new SearchSource[IO] {
      val service: ServiceId = id
      def find(
          cluster: ClusterId,
          query: SearchQuery,
          context: CallContext
      ): IO[Either[KuiError, SearchResultsDto]] =
        f(cluster, query, context)
    }

  test("search aggregates results across clusters in cluster order and forwards CallContext") {
    val program = for {
      contexts <- Ref.of[IO, List[(ServiceId, CallContext)]](Nil)
      topicSource = source(SearchUseCase.TopicService) { (cluster, _, ctx) =>
        contexts
          .update(_ :+ (SearchUseCase.TopicService, ctx))
          .as(
            Right(
              SearchResultsDto(
                List(TopicHitDto(cluster, TopicName.unsafe(s"${cluster.value}-orders"))),
                Nil,
                Nil
              )
            )
          )
      }
      groupSource = source(SearchUseCase.ConsumerService) { (cluster, _, ctx) =>
        contexts
          .update(_ :+ (SearchUseCase.ConsumerService, ctx))
          .as(
            Right(
              SearchResultsDto(Nil, List(GroupHitDto(cluster, GroupId.unsafe(s"${cluster.value}-grp"))), Nil)
            )
          )
      }
      schemaSource = source(SearchUseCase.SchemaService) { (cluster, _, ctx) =>
        contexts
          .update(_ :+ (SearchUseCase.SchemaService, ctx))
          .as(
            Right(
              SearchResultsDto(
                Nil,
                Nil,
                List(SubjectHitDto(cluster, Subject.unsafe(s"${cluster.value}-val")))
              )
            )
          )
      }
      useCase = SearchUseCase.of[IO](
        clusterClient(Right(List(eu, us))),
        List(topicSource, groupSource, schemaSource)
      )
      answer <- useCase.search(SearchQuery("orders", 10), principal, correlationId)
      recorded <- contexts.get
    } yield (answer, recorded)

    TestControl.executeEmbed(program).map { case (answer, recorded) =>
      assertEquals(answer.partial, Nil)
      assertEquals(answer.results.topics.map(_.cluster), List(eu, us))
      assertEquals(answer.results.groups.map(_.cluster), List(eu, us))
      assertEquals(answer.results.subjects.map(_.cluster), List(eu, us))
      assertEquals(recorded.size, 6)
      assert(recorded.forall { case (_, ctx) =>
        ctx.principal == principal && ctx.correlationId == correlationId && ctx.cluster.isDefined
      })
    }
  }

  test("search bounds parallel fan-out to MaxFanOutConcurrency under TestControl") {
    val clusters = (1 to 10).toList.map(n => ClusterId.unsafe(f"cluster-$n%02d"))
    val callDelay = 40.millis

    def metered(id: ServiceId, tracker: Ref[IO, (Int, Int)], count: Ref[IO, Int]): SearchSource[IO] =
      source(id) { (_, _, _) =>
        Resource
          .make(
            count.update(_ + 1) *>
              tracker.update { case (live, peak) => (live + 1, math.max(peak, live + 1)) }
          )(_ => tracker.update { case (live, peak) => (live - 1, peak) })
          .use(_ => IO.sleep(callDelay).as(Right(SearchResultsDto.Empty)))
      }

    val program = for {
      tracker <- Ref.of[IO, (Int, Int)]((0, 0))
      count <- Ref.of[IO, Int](0)
      useCase = SearchUseCase.of[IO](
        clusterClient(Right(clusters)),
        List(
          metered(SearchUseCase.TopicService, tracker, count),
          metered(SearchUseCase.ConsumerService, tracker, count),
          metered(SearchUseCase.SchemaService, tracker, count)
        )
      )
      before <- IO.monotonic
      answer <- useCase.search(SearchQuery("orders", 10), principal, correlationId)
      after <- IO.monotonic
      peak <- tracker.get.map(_._2)
      total <- count.get
    } yield (answer, peak, total, after - before)

    TestControl.executeEmbed(program).map { case (answer, peak, total, elapsed) =>
      assertEquals(answer.partial, Nil)
      assertEquals(total, 30)
      assertEquals(peak, SearchUseCase.MaxFanOutConcurrency)
      // 30 calls at concurrency 8 => ceil(30 / 8) = 4 waves of 40ms = 160ms.
      assertEquals(elapsed, 160.millis)
    }
  }

  test("takeBounded handles limit <= 0, empty chunks, exact chunk edges, and independent category caps") {
    val topicSource = source(SearchUseCase.TopicService) { (cluster, _, _) =>
      val hits = cluster match {
        case c if c == eu => Nil
        case c if c == us => List("t1", "t2").map(n => TopicHitDto(c, TopicName.unsafe(n)))
        case c => List("t3", "t4", "t5").map(n => TopicHitDto(c, TopicName.unsafe(n)))
      }
      IO.pure(Right(SearchResultsDto(hits, Nil, Nil)))
    }
    val groupSource = source(SearchUseCase.ConsumerService) { (cluster, _, _) =>
      val hits = List("g1", "g2").map(n => GroupHitDto(cluster, GroupId.unsafe(s"${cluster.value}-$n")))
      IO.pure(Right(SearchResultsDto(Nil, hits, Nil)))
    }
    val schemaSource = source(SearchUseCase.SchemaService) { (cluster, _, _) =>
      val hits =
        if cluster == ap then List(SubjectHitDto(cluster, Subject.unsafe("only-subject")))
        else Nil
      IO.pure(Right(SearchResultsDto(Nil, Nil, hits)))
    }

    val useCase = SearchUseCase.of[IO](
      clusterClient(Right(List(eu, us, ap))),
      List(topicSource, groupSource, schemaSource)
    )

    for {
      zero <- useCase.search(SearchQuery("q", 0), principal, correlationId)
      negative <- useCase.search(SearchQuery("q", -3), principal, correlationId)
      exactTwo <- useCase.search(SearchQuery("q", 2), principal, correlationId)
      crossChunk <- useCase.search(SearchQuery("q", 3), principal, correlationId)
      unbounded <- useCase.search(SearchQuery("q", 20), principal, correlationId)
    } yield {
      assertEquals(zero, SearchAnswerDto(SearchResultsDto.Empty, Nil))
      assertEquals(negative, SearchAnswerDto(SearchResultsDto.Empty, Nil))

      assertEquals(exactTwo.results.topics.map(_.name.value), List("t1", "t2"))
      assertEquals(exactTwo.results.groups.map(_.groupId.value), List("prod-eu-g1", "prod-eu-g2"))
      assertEquals(exactTwo.results.subjects.map(_.subject.value), List("only-subject"))

      assertEquals(crossChunk.results.topics.map(_.name.value), List("t1", "t2", "t3"))
      assertEquals(
        crossChunk.results.groups.map(_.groupId.value),
        List("prod-eu-g1", "prod-eu-g2", "prod-us-g1")
      )
      assertEquals(crossChunk.results.subjects.map(_.subject.value), List("only-subject"))

      assertEquals(unbounded.results.topics.map(_.name.value), List("t1", "t2", "t3", "t4", "t5"))
      assertEquals(unbounded.results.groups.size, 6)
      assertEquals(unbounded.results.subjects.size, 1)
    }
  }

  test("cluster list failure names cluster and all three search services in partial without calling sources") {
    for {
      called <- Ref.of[IO, Int](0)
      countingSource = (id: ServiceId) =>
        source(id)((_, _, _) => called.update(_ + 1).as(Right(SearchResultsDto.Empty)))
      useCase = SearchUseCase.of[IO](
        clusterClient(Left(InfrastructureError.Unreachable("cluster", "down"))),
        SearchUseCase.Services.map(countingSource)
      )
      answer <- useCase.search(SearchQuery("orders", 10), principal, correlationId)
      invocations <- called.get
    } yield {
      assertEquals(answer.results, SearchResultsDto.Empty)
      assertEquals(answer.partial.map(_.value), List("cluster", "consumer", "schema", "topic"))
      assertEquals(invocations, 0)
    }
  }

  test("empty cluster list reports only unrouted services in partial and leaves routed ones out") {
    val allRouted = SearchUseCase.of[IO](
      clusterClient(Right(Nil)),
      SearchUseCase.Services.map(id => source(id)((_, _, _) => IO.pure(Right(SearchResultsDto.Empty))))
    )
    val withoutSchema = SearchUseCase.of[IO](
      clusterClient(Right(Nil)),
      List(SearchUseCase.TopicService, SearchUseCase.ConsumerService)
        .map(id => source(id)((_, _, _) => IO.pure(Right(SearchResultsDto.Empty))))
    )

    for {
      full <- allRouted.search(SearchQuery("orders", 10), principal, correlationId)
      partial <- withoutSchema.search(SearchQuery("orders", 10), principal, correlationId)
    } yield {
      assertEquals(full, SearchAnswerDto(SearchResultsDto.Empty, Nil))
      assertEquals(partial, SearchAnswerDto(SearchResultsDto.Empty, List(SearchUseCase.SchemaService)))
    }
  }

  test("partial failures deduplicate and sort failed and unrouted services while preserving surviving hits") {
    val flakyTopics = source(SearchUseCase.TopicService) { (cluster, _, _) =>
      if cluster == eu then
        IO.pure(Right(SearchResultsDto(List(TopicHitDto(eu, TopicName.unsafe("orders"))), Nil, Nil)))
      else IO.pure(Left(InfrastructureError.Timeout("topic", 500L)))
    }
    val forbiddenGroups = source(SearchUseCase.ConsumerService) { (_, _, _) =>
      IO.pure(Left(ApplicationError.Forbidden("CONSUMER:VIEW denied")))
    }
    // SchemaService is omitted (unrouted).
    val useCase = SearchUseCase.of[IO](
      clusterClient(Right(List(eu, us, ap))),
      List(flakyTopics, forbiddenGroups)
    )

    useCase.search(SearchQuery("orders", 10), principal, correlationId).map { answer =>
      assertEquals(answer.results.topics, List(TopicHitDto(eu, TopicName.unsafe("orders"))))
      assertEquals(answer.results.groups, Nil)
      assertEquals(answer.results.subjects, Nil)
      assertEquals(answer.partial.map(_.value), List("consumer", "schema", "topic"))
    }
  }
}
