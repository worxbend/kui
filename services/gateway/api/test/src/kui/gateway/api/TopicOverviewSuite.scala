package kui.gateway.api

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import io.circe.Json
import io.circe.parser.{decode, parse}
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{CapabilityKey, ReasonCode}
import kui.gateway.api.routing.PolicyRbacPreCheck
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.application.topic.{ConsumerGroupsSource, TopicOverviewUseCase}
import kui.gateway.contract.TopicOverviewEndpoints
import kui.gateway.contract.dto.TopicOverviewDto
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, ServiceId, TopicName}
import kui.observability.Telemetry
import kui.security.SignedPrincipal
import kui.security.rbac.{
  Action,
  ClusterFlags,
  DefaultRole,
  RbacPolicy,
  Resource as RbacResource,
  ResourcePattern
}
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.contract.dto.TopicDetailResponse
import kui.topic.contract.{GoldenDocuments, TopicEndpoints}

/** The topic page's aggregation, over a stub topic service.
  *
  * Three claims are on trial here and each is one the page depends on. That a section whose service this
  * deployment does not have is *hidden* rather than shown as an error; that a service that could not answer
  * costs its own section and never the request; and that adding a section in M4 is a registration rather than
  * a rewrite of this file.
  *
  * The topic section's content is the topic service's own committed golden document, read from that module
  * rather than retyped here, so the aggregation is exercised against what the service really sends.
  */
final class TopicOverviewSuite extends CatsEffectSuite {

  private val topic = ServiceId.unsafe("topic")

  private def detailResponse: TopicDetailResponse =
    parse(GoldenDocuments.topicDetailResponse)
      .flatMap(_.as[TopicDetailResponse])
      .fold(failure => fail(s"the topic service's golden detail document must decode: $failure"), identity)

  private def stubClient(answer: Either[KuiError, TopicDetailResponse]): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = topic
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        IO.pure(answer.map(_.asInstanceOf[O]))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  private def signals: Resource[IO, CapabilitySignals[IO]] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        Telemetry.noop[IO],
        logger
      )
      built <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(topic)))
    } yield built

  private def overviewOf(
      answer: Either[KuiError, TopicDetailResponse],
      sources: Map[String, TopicOverviewUseCase.SectionSource[IO]] = Map.empty
  ): Resource[IO, (TopicOverviewUseCase[IO], CapabilitySignals[IO])] =
    signals.flatMap(signal =>
      TopicOverviewUseCase
        .resource[IO](stubClient(answer), signal, Telemetry.noop[IO], sources)
        .map(_ -> signal)
    )

  private def ask(
      answer: Either[KuiError, TopicDetailResponse],
      sources: Map[String, TopicOverviewUseCase.SectionSource[IO]] = Map.empty
  ): IO[Either[KuiError, TopicOverviewDto]] =
    overviewOf(answer, sources).use { case (useCase, _) =>
      useCase.overview(
        ClusterId.unsafe("prod-eu"),
        TopicName.unsafe("orders"),
        kui.security.Principal.Anonymous,
        kui.kernel.CorrelationId.unsafe("11111111-1111-1111-1111-111111111111")
      )
    }

  private def statuses(result: Either[KuiError, TopicOverviewDto]): Map[String, String] =
    result.fold(
      error => fail(s"the aggregation should have answered: ${error.message}"),
      TopicOverviewDto.statuses
    )

  test("theTopicSectionIsOkWhenTheTopicServiceAnswers") {
    ask(Right(detailResponse)).map { result =>
      assertEquals(statuses(result).get("topic"), Some("ok"))
      assertEquals(
        result.toOption.flatMap(_.topic.toOption).map(_.row.name),
        Some(TopicName.unsafe("orders"))
      )
    }
  }

  test("everySectionWhoseServiceIsAbsentIsNotConfigured") {
    // The four of them, by name. `unavailable` here would put four permanent red panels on every topic
    // page of every M2 installation, and an operator shown four errors that never change stops reading
    // errors (DEVPLAN §10 D10 correcting the roadmap's wording, ADR-032).
    ask(Right(detailResponse)).map { result =>
      assertEquals(
        statuses(result).removed("topic"),
        Map(
          "consumerGroups" -> "not_configured",
          "connectors" -> "not_configured",
          "acls" -> "not_configured",
          "schemas" -> "not_configured"
        )
      )
    }
  }

  test("aFailingTopicServiceGivesAnUnavailableSectionAndStillA200") {
    // The aggregation never fails on a transport error. The page renders its header from the URL and an
    // error region in place of the body; the four placeholder sections are untouched.
    val unreachable = InfrastructureError.Unreachable("kui-topic", "connection refused")

    ask(Left(unreachable)).map { result =>
      assert(result.isRight, result.toString)
      assertEquals(statuses(result).get("topic"), Some("unavailable"))
      assertEquals(statuses(result).get("consumerGroups"), Some("not_configured"))
    }
  }

  test("a transport failure is reported to the capability signals, never swallowed") {
    // An aggregation that hid the failure would leave the sidebar green while the page in front of the
    // user showed an outage, and nothing on the screen would explain the difference.
    val unreachable = InfrastructureError.Unreachable("kui-topic", "connection refused")

    overviewOf(Left(unreachable)).use { case (useCase, signal) =>
      for {
        _ <- useCase.overview(
          ClusterId.unsafe("prod-eu"),
          TopicName.unsafe("orders"),
          kui.security.Principal.Anonymous,
          kui.kernel.CorrelationId.unsafe("11111111-1111-1111-1111-111111111111")
        )
        inputs <- signal.inputs(CapabilityKey(topic, None))
      } yield assert(
        inputs.readiness.exists {
          case ReadinessSignal.NotReady(_, _, _) => true
          case _ => false
        },
        inputs.readiness.toString
      )
    }
  }

  test("aStaleTopicSectionSurvivesAsStale") {
    // The gateway passes the topic service's own section through rather than re-deciding it: only the
    // topic service knows when its snapshot was taken and why it could not be renewed.
    val response = detailResponse.copy(
      topic = kui.contracts.Section.Stale(
        detailResponse.topic.toOption.getOrElse(fail("the golden detail must carry data")),
        java.time.Instant.parse("2026-09-03T10:11:12Z"),
        kui.contracts.capability.ReasonCode.UpstreamTimeout
      )
    )

    ask(Right(response)).map(result => assertEquals(statuses(result).get("topic"), Some("stale")))
  }

  test("anUnknownTopicIsA404FromTheAggregationNotAnEmptySection") {
    // A topic that does not exist is a different fact from a service that could not answer, and collapsing
    // them would make the page show an empty topic instead of "no such topic".
    val missing = ApplicationError.NotFound("topic", "nope", ErrorCode.TopicNotFound)

    ask(Left(missing)).map { result =>
      assertEquals(result.left.toOption.map(_.code), Some(ErrorCode.TopicNotFound))
      assertEquals(ErrorEnvelope.statusOf(missing), 404)
    }
  }

  test("a caller who may not see the topic gets the refusal, not a hidden section") {
    val forbidden = ApplicationError.Forbidden("TOPIC:VIEW is required")

    ask(Left(forbidden)).map(result => assert(result.isLeft, result.toString))
  }

  test("addingASectionIsAMapEntry") {
    // KU-013's extension point, proven rather than promised: M4's Consumers tab is this, plus the client
    // it calls. No other change to the use case, and no change to this file when it happens.
    val groups = List(Json.obj("groupId" -> Json.fromString("orders-consumer")))

    val source = new TopicOverviewUseCase.SectionSource[IO] {
      def fetch(
          cluster: ClusterId,
          topic: TopicName,
          context: CallContext
      ): IO[Either[KuiError, List[Json]]] =
        IO.pure(Right(groups))
    }

    ask(Right(detailResponse), Map(TopicOverviewDto.ConsumerGroupsSection -> source)).map { result =>
      assertEquals(statuses(result).get("consumerGroups"), Some("ok"))
      assertEquals(result.toOption.flatMap(_.consumerGroups.toOption), Some(groups))
      // And nothing else moved.
      assertEquals(statuses(result).get("connectors"), Some("not_configured"))
      assertEquals(statuses(result).get("topic"), Some("ok"))
    }
  }

  test("a registered section that fails costs only its own section") {
    val source = new TopicOverviewUseCase.SectionSource[IO] {
      def fetch(
          cluster: ClusterId,
          topic: TopicName,
          context: CallContext
      ): IO[Either[KuiError, List[Json]]] =
        IO.pure(Left(InfrastructureError.Unreachable("kui-consumer", "connection refused")))
    }

    ask(Right(detailResponse), Map(TopicOverviewDto.ConsumerGroupsSection -> source)).map { result =>
      assertEquals(statuses(result).get("consumerGroups"), Some("unavailable"))
      assertEquals(statuses(result).get("topic"), Some("ok"))
    }
  }

  test("secondary sections preserve Forbidden, NotConfigured, and CircuitOpen since timestamp") {
    val openedAt = java.time.Instant.parse("2026-09-03T09:00:00Z")

    def failingSource(error: KuiError): TopicOverviewUseCase.SectionSource[IO] =
      new TopicOverviewUseCase.SectionSource[IO] {
        def fetch(
            cluster: ClusterId,
            topic: TopicName,
            context: CallContext
        ): IO[Either[KuiError, List[Json]]] = IO.pure(Left(error))
      }

    val sources = Map(
      TopicOverviewDto.ConsumerGroupsSection -> failingSource(ApplicationError.Forbidden("denied")),
      TopicOverviewDto.ConnectorsSection -> failingSource(
        ApplicationError.Remote(ErrorCode.Forbidden, "connect forbidden", Nil)
      ),
      TopicOverviewDto.AclsSection -> failingSource(
        ApplicationError.Remote(ErrorCode.Unsupported, "acls unsupported", Nil)
      ),
      TopicOverviewDto.SchemasSection -> failingSource(InfrastructureError.CircuitOpen("schema", openedAt))
    )

    for {
      secondary <- ask(Right(detailResponse), sources)
      circuit <- ask(Left(InfrastructureError.CircuitOpen("topic", openedAt)))
    } yield {
      val doc = secondary.fold(err => fail(err.message), identity)
      assertEquals(doc.consumerGroups, kui.contracts.Section.Forbidden)
      assertEquals(doc.connectors, kui.contracts.Section.Forbidden)
      assertEquals(doc.acls, kui.contracts.Section.NotConfigured)
      doc.schemas match {
        case kui.contracts.Section.Unavailable(reason, _, since) =>
          assertEquals(reason, ReasonCode.CircuitOpen)
          assertEquals(since, Some(openedAt))
        case other => fail(s"expected schemas Unavailable(CircuitOpen, _, Some($openedAt)), got $other")
      }

      val topicCircuit = circuit.fold(err => fail(err.message), identity)
      topicCircuit.topic match {
        case kui.contracts.Section.Unavailable(reason, _, since) =>
          assertEquals(reason, ReasonCode.CircuitOpen)
          assertEquals(since, Some(openedAt))
        case other => fail(s"expected topic Unavailable(CircuitOpen, _, Some($openedAt)), got $other")
      }
    }
  }

  test("fillable says what this build can actually fill, read from what is wired") {
    // A hard-coded set would be a set that drifts from the sources actually registered.
    assertEquals(
      TopicOverviewUseCase.fillable[IO](Map.empty, hasTopicClient = true),
      Set(TopicOverviewDto.TopicSection)
    )
    assertEquals(TopicOverviewUseCase.fillable[IO](Map.empty, hasTopicClient = false), Set.empty[String])
  }

  test("theOverviewPathIsTheTopicPathPlusOverview") {
    // The gateway's contract is cross-compiled and cannot import the topic service's, so it spells these
    // four segments out. This is the only module that sees both, and this is the comparison that keeps the
    // two spellings from drifting into a 404 nobody notices until a page is blank.
    assertEquals(TopicOverviewEndpoints.ClustersSegment, TopicEndpoints.ClustersSegment)
    assertEquals(TopicOverviewEndpoints.TopicsSegment, TopicEndpoints.TopicsSegment)
    assertEquals(TopicOverviewEndpoints.ClusterIdParam, TopicEndpoints.ClusterIdParam)
    assertEquals(TopicOverviewEndpoints.TopicNameParam, TopicEndpoints.TopicNameParam)

    assertEquals(
      TopicOverviewEndpoints.overview.showPathTemplate().takeWhile(_ != '?'),
      "/api/v1/clusters/{clusterId}/topics/{topicName}/overview"
    )
  }

  test("the overview endpoint claims no path a proxied topic route already claims") {
    // Two routes for one address is invisible in a route list. `/overview` is a suffix no topic endpoint
    // has, and this is the assertion that keeps it that way.
    val proxied =
      TopicEndpoints.all.map(_.showPathTemplate().takeWhile(_ != '?').replace("/internal/v1", "/api/v1"))

    assert(
      !proxied.contains(TopicOverviewEndpoints.overview.showPathTemplate().takeWhile(_ != '?')),
      proxied.toString
    )
  }

  test("secondary section sources report transport failures to capability signals") {
    val consumer = ServiceId.unsafe("consumer")
    val unreachable = InfrastructureError.Timeout("consumer", 3000L)
    val failingConsumers = new ServiceClient[IO] {
      val service: ServiceId = consumer
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.pure(Left(unreachable))
      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

    val consumerSource = ConsumerGroupsSource[IO](failingConsumers)

    overviewOf(Right(detailResponse), Map(TopicOverviewDto.ConsumerGroupsSection -> consumerSource)).use {
      case (useCase, signal) =>
        for {
          result <- useCase.overview(
            ClusterId.unsafe("prod-eu"),
            TopicName.unsafe("orders"),
            kui.security.Principal.Anonymous,
            kui.kernel.CorrelationId.unsafe("11111111-1111-1111-1111-111111111111")
          )
          consumerInputs <- signal.inputs(CapabilityKey(consumer, None))
        } yield {
          assertEquals(statuses(result).get("consumerGroups"), Some("unavailable"))
          assertEquals(statuses(result).get("topic"), Some("ok"))
          assert(
            consumerInputs.readiness.exists {
              case ReadinessSignal.NotReady(ReasonCode.UpstreamTimeout, _, _) => true
              case _ => false
            },
            s"secondary source timeout was not reported to capability signals: ${consumerInputs.readiness}"
          )
        }
    }
  }

  test("registered secondary section sources are fetched in parallel") {
    def delayedSource(value: String): TopicOverviewUseCase.SectionSource[IO] =
      new TopicOverviewUseCase.SectionSource[IO] {
        def fetch(
            cluster: ClusterId,
            topic: TopicName,
            context: CallContext
        ): IO[Either[KuiError, List[Json]]] =
          IO.sleep(1.second).as(Right(List(Json.fromString(value))))
      }

    val sources = Map(
      TopicOverviewDto.ConsumerGroupsSection -> delayedSource("g"),
      TopicOverviewDto.ConnectorsSection -> delayedSource("c"),
      TopicOverviewDto.AclsSection -> delayedSource("a"),
      TopicOverviewDto.SchemasSection -> delayedSource("s")
    )

    val program =
      for {
        started <- IO.monotonic
        result <- ask(Right(detailResponse), sources)
        ended <- IO.monotonic
      } yield (result, ended - started)

    TestControl.executeEmbed(program).map { case (result, elapsed) =>
      assertEquals(statuses(result).get("consumerGroups"), Some("ok"))
      assertEquals(statuses(result).get("connectors"), Some("ok"))
      assertEquals(statuses(result).get("acls"), Some("ok"))
      assertEquals(statuses(result).get("schemas"), Some("ok"))
      assertEquals(elapsed, 1.second, s"four 1s sources ran sequentially instead of in parallel: $elapsed")
    }
  }

  test("TopicOverviewRoutes enforces edge RBAC before upstream fan-out, even when topic upstream is down") {
    val path = "/api/v1/clusters/prod-eu/topics/orders/overview"
    val paymentsPattern = ResourcePattern.compile("payments\\..*").fold(problem => fail(problem), identity)
    val ordersPattern = ResourcePattern.compile("orders").fold(problem => fail(problem), identity)
    val deniedPolicy = RbacPolicy(
      Nil,
      Some(
        DefaultRole(
          List(
            RbacPolicy.permission(
              RbacResource.Topic,
              Some(paymentsPattern),
              Set(Action.TopicView)
            )
          )
        )
      )
    )
    val allowedPolicy = RbacPolicy(
      Nil,
      Some(
        DefaultRole(
          List(
            RbacPolicy.permission(
              RbacResource.Topic,
              Some(ordersPattern),
              Set(Action.TopicView)
            )
          )
        )
      )
    )

    val groupsPayload = List(Json.obj("groupId" -> Json.fromString("orders-group")))

    def runWith(
        policy: RbacPolicy,
        topicAnswer: Either[KuiError, TopicDetailResponse]
    ): IO[(Int, String, Int, Int)] =
      for {
        logger <- FakeStructuredLogger[IO]
        topicCalls <- Ref.of[IO, Int](0)
        groupCalls <- Ref.of[IO, Int](0)
        countingTopic = new ServiceClient[IO] {
          val service: ServiceId = topic
          def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
          def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] =
            topicCalls.update(_ + 1).as(topicAnswer.map(_.asInstanceOf[O]))
          def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
          def stream[I](
              endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
              input: I
          )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
        }
        countingGroups = new TopicOverviewUseCase.SectionSource[IO] {
          def fetch(
              cluster: ClusterId,
              topicName: TopicName,
              context: CallContext
          ): IO[Either[KuiError, List[Json]]] =
            groupCalls.update(_ + 1).as(Right(groupsPayload))
        }
        rbac = new PolicyRbacPreCheck[IO](policy, _ => IO.pure(ClusterFlags.Writable), logger)
        response <- (for {
          signal <- signals
          useCase <- TopicOverviewUseCase.resource[IO](
            countingTopic,
            signal,
            Telemetry.noop[IO],
            Map(TopicOverviewDto.ConsumerGroupsSection -> countingGroups)
          )
          server <- GatewayTestServer.resource(extraRoutes = TopicOverviewRoutes[IO](useCase, rbac))
        } yield server).use(_.get(path))
        tCount <- topicCalls.get
        gCount <- groupCalls.get
      } yield (response.code.code, response.body, tCount, gCount)

    for {
      // Denied when topic upstream is healthy -> 403, zero calls to topic or consumer groups.
      deniedHealthy <- runWith(deniedPolicy, Right(detailResponse))
      // Denied during a topic-service outage -> STILL 403, never leaks consumerGroups in a 200 OK.
      deniedOutage <- runWith(
        deniedPolicy,
        Left(InfrastructureError.Unreachable("topic", "connection refused"))
      )
      // Authorized caller -> 200 OK with topic + consumerGroups.
      allowed <- runWith(allowedPolicy, Right(detailResponse))
    } yield {
      assertEquals(deniedHealthy._1, 403, deniedHealthy._2)
      assertEquals(
        decode[ErrorEnvelope](deniedHealthy._2).map(_.code),
        Right("KUI-FORBIDDEN")
      )
      assertEquals(deniedHealthy._3, 0, "denied caller must not call topic upstream")
      assertEquals(deniedHealthy._4, 0, "denied caller must not call consumer groups upstream")

      assertEquals(deniedOutage._1, 403, deniedOutage._2)
      assertEquals(
        decode[ErrorEnvelope](deniedOutage._2).map(_.code),
        Right("KUI-FORBIDDEN")
      )
      assertEquals(deniedOutage._3, 0, "denied caller must not call topic upstream during outage")
      assertEquals(deniedOutage._4, 0, "denied caller must not leak consumerGroups during topic outage")

      assertEquals(allowed._1, 200, allowed._2)
      val doc = decode[TopicOverviewDto](allowed._2).fold(err => fail(err.getMessage), identity)
      assertEquals(TopicOverviewDto.statuses(doc).get("topic"), Some("ok"))
      assertEquals(TopicOverviewDto.statuses(doc).get("consumerGroups"), Some("ok"))
      assertEquals(allowed._3, 1)
      assertEquals(allowed._4, 1)
    }
  }
}
