package kui.gateway.application.topic

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import fs2.Stream
import io.circe.Json
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{KuiTestFailingCounterMeter, Meter}
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.contracts.capability.{CapabilityKey, CapabilityState, ReasonCode}
import kui.contracts.consumer.{GroupSummaryDto, TopicConsumerRowDto, TopicConsumersDto}
import kui.contracts.topic.{TopicDetailDto, TopicRowDto}
import kui.contracts.{ErrorEnvelope, Section}
import kui.gateway.application.GatewayServices
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.contract.dto.TopicOverviewDto
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.group.{GroupProtocol, GroupState}
import kui.kernel.{ClusterId, CorrelationId, GroupId, ServiceId, TopicName}
import kui.observability.Telemetry
import kui.security.{Principal, SignedPrincipal}
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.contract.dto.TopicDetailResponse

/** Unit tests for [[TopicOverviewUseCase]] and [[ConsumerGroupsSource]]. */
final class TopicOverviewUseCaseSuite extends CatsEffectSuite {

  private val cluster = ClusterId.unsafe("prod-eu")
  private val topicName = TopicName.unsafe("orders.v1")
  private val principal = Principal.Anonymous
  private val correlationId = CorrelationId.unsafe("11111111-1111-4111-8111-111111111111")
  private val observedAt = Instant.parse("2026-09-03T10:11:12Z")
  private val topicService = GatewayServices.Topic
  private val consumerService = GatewayServices.Consumer

  private val sampleDetail: TopicDetailDto = TopicDetailDto(
    row = TopicRowDto(
      name = topicName,
      internal = false,
      partitionCount = 6,
      replicationFactor = Some(3),
      outOfSyncReplicas = 0,
      offlinePartitions = 0,
      messageCount = Some(120L),
      sizeBytes = Some(4096L)
    ),
    partitions = Nil,
    cleanupPolicy = Some("delete"),
    segmentCount = Some(2)
  )

  private val okResponse: TopicDetailResponse =
    TopicDetailResponse(Section.Ok(sampleDetail, observedAt), partitionsTruncated = false)

  private val sampleConsumerRow: TopicConsumerRowDto = TopicConsumerRowDto(
    group = GroupSummaryDto(
      groupId = GroupId.unsafe("orders-consumer"),
      state = GroupState.Stable,
      protocol = GroupProtocol.Consumer,
      isSimple = false,
      members = 2,
      topics = 1,
      partitions = 6,
      coordinatorId = Some(1),
      coordinatorHost = Some("broker-1"),
      coordinatorPort = Some(9092),
      totalLag = Some(12L),
      pace = None,
      excludedPartitions = 0,
      incomplete = None
    ),
    topicLag = Some(12L),
    partitions = 6,
    dormant = false
  )

  private def stubClient[R](
      id: ServiceId,
      answer: IO[Either[KuiError, R]],
      recorded: Option[Ref[IO, List[(Any, CallContext)]]] = None
  ): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = id
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        recorded.fold(IO.unit)(_.update(_ :+ (input, ctx))) *> answer.map(_.map(_.asInstanceOf[O]))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        IO.raiseError(new UnsupportedOperationException)

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  private def sourceOf(
      result: IO[Either[KuiError, List[Json]]],
      backingService: Option[ServiceId] = None
  ): TopicOverviewUseCase.SectionSource[IO] =
    new TopicOverviewUseCase.SectionSource[IO] {
      override def service: Option[ServiceId] = backingService
      def fetch(
          cluster: ClusterId,
          topic: TopicName,
          context: CallContext
      ): IO[Either[KuiError, List[Json]]] =
        result
    }

  private def fixture(
      topicAnswer: IO[Either[KuiError, TopicDetailResponse]] = IO.pure(Right(okResponse)),
      sources: Map[String, TopicOverviewUseCase.SectionSource[IO]] = Map.empty,
      services: List[ServiceId] = List(topicService, consumerService)
  ): Resource[IO, (TopicOverviewUseCase[IO], CapabilityRegistry[IO], CapabilitySignals[IO])] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        Telemetry.noop[IO],
        logger
      )
      signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, services))
      _ <- Resource.eval(
        services.foldLeft(IO.unit)((acc, id) =>
          acc *> signals.updateService(id)(_.copy(readiness = Some(ReadinessSignal.Ready)))
        )
      )
      useCase <- TopicOverviewUseCase.resource[IO](
        stubClient(topicService, topicAnswer),
        signals,
        Telemetry.noop[IO],
        sources
      )
    } yield (useCase, registry, signals)

  test("fillable reflects registered sources and whether a topic client is wired") {
    val groupSource = sourceOf(IO.pure(Right(Nil)))
    val sources = Map(TopicOverviewDto.ConsumerGroupsSection -> groupSource)

    assertEquals(
      TopicOverviewUseCase.fillable(Map.empty[String, TopicOverviewUseCase.SectionSource[IO]], true),
      Set("topic")
    )
    assertEquals(
      TopicOverviewUseCase.fillable(Map.empty[String, TopicOverviewUseCase.SectionSource[IO]], false),
      Set.empty[String]
    )
    assertEquals(
      TopicOverviewUseCase.fillable(sources, hasTopicClient = true),
      Set("topic", "consumerGroups")
    )
    assertEquals(TopicOverviewUseCase.fillable(sources, hasTopicClient = false), Set("consumerGroups"))
  }

  test("reasonOf classifies infrastructure and application errors via CapabilitySignals") {
    assertEquals(
      TopicOverviewUseCase.reasonOf(InfrastructureError.Timeout("topic", 500L)),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      TopicOverviewUseCase.reasonOf(InfrastructureError.Unreachable("topic", "refused")),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      TopicOverviewUseCase.reasonOf(InfrastructureError.AuthFailed("topic")),
      ReasonCode.UpstreamAuth
    )
    assertEquals(
      TopicOverviewUseCase.reasonOf(InfrastructureError.CircuitOpen("topic", observedAt)),
      ReasonCode.CircuitOpen
    )
  }

  test("overview fetches all four secondary sections in parallel and adapts schemas list to a JSON array") {
    val delay = 50.millis
    val sources = Map(
      TopicOverviewDto.ConsumerGroupsSection -> sourceOf(
        IO.sleep(delay).as(Right(List(Json.obj("group" -> Json.fromString("g1")))))
      ),
      TopicOverviewDto.ConnectorsSection -> sourceOf(
        IO.sleep(delay).as(Right(List(Json.obj("connector" -> Json.fromString("c1")))))
      ),
      TopicOverviewDto.AclsSection -> sourceOf(
        IO.sleep(delay).as(Right(List(Json.obj("principal" -> Json.fromString("User:alice")))))
      ),
      TopicOverviewDto.SchemasSection -> sourceOf(
        IO.sleep(delay)
          .as(
            Right(
              List(
                Json.obj("subject" -> Json.fromString("orders-key")),
                Json.obj("subject" -> Json.fromString("orders-value"))
              )
            )
          )
      )
    )

    val program = fixture(sources = sources).use { case (useCase, _, _) =>
      for {
        before <- IO.monotonic
        outcome <- useCase.overview(cluster, topicName, principal, correlationId)
        after <- IO.monotonic
      } yield (outcome, after - before)
    }

    TestControl.executeEmbed(program).map { case (outcome, elapsed) =>
      assertEquals(elapsed, delay, "all four secondary sources must execute concurrently via par4")
      val dto = outcome.fold(err => fail(s"expected overview document, got $err"), identity)
      assertEquals(dto.topic, Section.Ok(sampleDetail, observedAt))
      assertEquals(
        dto.consumerGroups.toOption,
        Some(List(Json.obj("group" -> Json.fromString("g1"))))
      )
      assertEquals(
        dto.connectors.toOption,
        Some(List(Json.obj("connector" -> Json.fromString("c1"))))
      )
      assertEquals(
        dto.acls.toOption,
        Some(List(Json.obj("principal" -> Json.fromString("User:alice"))))
      )
      assertEquals(
        dto.schemas.toOption,
        Some(
          Json.arr(
            Json.obj("subject" -> Json.fromString("orders-key")),
            Json.obj("subject" -> Json.fromString("orders-value"))
          )
        )
      )
    }
  }

  test("overview returns Left for ApplicationError and DomainError without dimming topic capability") {
    val errors: List[KuiError] = List(
      ApplicationError.NotFound("topic", topicName.value, ErrorCode.TopicNotFound),
      ApplicationError.Forbidden("TOPIC:VIEW denied"),
      DomainError.InvariantViolation("invalid topic state")
    )

    val program =
      errors.foldLeft(IO.pure(List.empty[(KuiError, Either[KuiError, TopicOverviewDto], CapabilityState)])) {
        (accIO, expected) =>
          for {
            acc <- accIO
            res <- fixture(topicAnswer = IO.pure(Left(expected))).use { case (useCase, registry, _) =>
              for {
                answer <- useCase.overview(cluster, topicName, principal, correlationId)
                _ <- IO.sleep(10.millis)
                state <- registry.state(CapabilityKey(topicService, None))
              } yield (expected, answer, state)
            }
          } yield acc :+ res
      }

    TestControl.executeEmbed(program).map { results =>
      results.foreach { case (expected, answer, state) =>
        assertEquals(answer, Left(expected))
        assertEquals(state, CapabilityState.Available)
      }
    }
  }

  test("overview turns topic InfrastructureError into Unavailable section and dims topic capability") {
    val remoteUnknown = InfrastructureError.Remote(ErrorCode.Internal, "upstream 500", Nil)
    val timeout = InfrastructureError.Timeout("topic", 1500L)

    val program = for {
      r1 <- fixture(topicAnswer = IO.pure(Left(remoteUnknown))).use { case (useCase, registry, _) =>
        for {
          answer <- useCase.overview(cluster, topicName, principal, correlationId)
          _ <- IO.sleep(10.millis)
          state <- registry.state(CapabilityKey(topicService, None))
        } yield (answer, state)
      }
      r2 <- fixture(topicAnswer = IO.pure(Left(timeout))).use { case (useCase, registry, _) =>
        for {
          answer <- useCase.overview(cluster, topicName, principal, correlationId)
          _ <- IO.sleep(10.millis)
          state <- registry.state(CapabilityKey(topicService, None))
        } yield (answer, state)
      }
    } yield (r1, r2)

    TestControl.executeEmbed(program).map { case ((ans1, state1), (ans2, state2)) =>
      val dto1 = ans1.fold(err => fail(s"expected Right, got $err"), identity)
      dto1.topic match {
        case Section.Unavailable(reason, message, _) =>
          assertEquals(reason, ReasonCode.UpstreamUnavailable)
          assertEquals(message, "upstream 500")
        case other => fail(s"expected Unavailable(UpstreamUnavailable), got $other")
      }
      assert(state1.isInstanceOf[CapabilityState.Unavailable], s"expected topic dimmed, got $state1")

      val dto2 = ans2.fold(err => fail(s"expected Right, got $err"), identity)
      dto2.topic match {
        case Section.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
        case other => fail(s"expected Unavailable(UpstreamTimeout), got $other")
      }
      state2 match {
        case CapabilityState.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
        case other => fail(s"expected topic dimmed with UpstreamTimeout, got $other")
      }
    }
  }

  test(
    "secondary source failures isolate to their own section, adapt schemas states, and dim only transport errors"
  ) {
    val schemaService = GatewayServices.Schema

    val program = for {
      // Case 1: consumer transport failure dims consumer capability; schemas Forbidden does not dim schema.
      case1 <- fixture(
        sources = Map(
          TopicOverviewDto.ConsumerGroupsSection -> sourceOf(
            IO.pure(Left(InfrastructureError.Unreachable("consumer", "connection refused"))),
            backingService = Some(consumerService)
          ),
          TopicOverviewDto.SchemasSection -> sourceOf(
            IO.pure(Left(ApplicationError.Forbidden("SCHEMA:VIEW denied"))),
            backingService = Some(schemaService)
          ),
          TopicOverviewDto.ConnectorsSection -> sourceOf(
            IO.pure(Left(InfrastructureError.Timeout("connect", 900L))),
            backingService = None
          )
        ),
        services = List(topicService, consumerService, schemaService)
      ).use { case (useCase, registry, _) =>
        for {
          answer <- useCase.overview(cluster, topicName, principal, correlationId)
          _ <- IO.sleep(10.millis)
          topicState <- registry.state(CapabilityKey(topicService, None))
          consumerState <- registry.state(CapabilityKey(consumerService, None))
          schemaState <- registry.state(CapabilityKey(schemaService, None))
        } yield (answer, topicState, consumerState, schemaState)
      }
      // Case 2: schemas Unavailable and schemas NotConfigured (Unsupported) adaptation via asOne.
      case2Unavailable <- fixture(
        sources = Map(
          TopicOverviewDto.SchemasSection -> sourceOf(
            IO.pure(Left(InfrastructureError.Timeout("schema", 700L))),
            backingService = Some(schemaService)
          )
        ),
        services = List(topicService, schemaService)
      ).use { case (useCase, registry, _) =>
        for {
          answer <- useCase.overview(cluster, topicName, principal, correlationId)
          _ <- IO.sleep(10.millis)
          schemaState <- registry.state(CapabilityKey(schemaService, None))
        } yield (answer, schemaState)
      }
      case3NotConfigured <- fixture(
        sources = Map(
          TopicOverviewDto.SchemasSection -> sourceOf(
            IO.pure(Left(ApplicationError.Remote(ErrorCode.Unsupported, "no schema registry", Nil))),
            backingService = Some(schemaService)
          )
        ),
        services = List(topicService, schemaService)
      ).use { case (useCase, _, _) =>
        useCase.overview(cluster, topicName, principal, correlationId)
      }
    } yield (case1, case2Unavailable, case3NotConfigured)

    TestControl.executeEmbed(program).map {
      case ((ans1, topicState, consumerState, schemaState), (ans2, schemaDimmed), ans3) =>
        val dto1 = ans1.fold(err => fail(s"expected Right, got $err"), identity)
        assertEquals(dto1.topic.status, "ok")
        assertEquals(dto1.consumerGroups.status, "unavailable")
        assertEquals(dto1.connectors.status, "unavailable")
        assertEquals(dto1.acls, Section.NotConfigured)
        assertEquals(dto1.schemas, Section.Forbidden)
        assertEquals(topicState, CapabilityState.Available)
        assertEquals(schemaState, CapabilityState.Available)
        consumerState match {
          case CapabilityState.Unavailable(reason, _, _) =>
            assertEquals(reason, ReasonCode.UpstreamUnavailable)
          case other => fail(s"expected consumer dimmed as UpstreamUnavailable, got $other")
        }

        val dto2 = ans2.fold(err => fail(s"expected Right, got $err"), identity)
        dto2.schemas match {
          case Section.Unavailable(reason, _, _) => assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected schemas Unavailable(UpstreamTimeout), got $other")
        }
        schemaDimmed match {
          case CapabilityState.Unavailable(reason, _, _) =>
            assertEquals(reason, ReasonCode.UpstreamTimeout)
          case other => fail(s"expected schema dimmed as UpstreamTimeout, got $other")
        }

        val dto3 = ans3.fold(err => fail(s"expected Right, got $err"), identity)
        assertEquals(dto3.schemas, Section.NotConfigured)
    }
  }

  test("ConsumerGroupsSource wires consumerGroups section, forwards CallContext, and dims on failure") {
    val program = for {
      recorded <- Ref.of[IO, List[(Any, CallContext)]](Nil)
      okConsumerClient = stubClient(
        consumerService,
        IO.pure(Right(TopicConsumersDto(List(sampleConsumerRow)))),
        recorded = Some(recorded)
      )
      emptySources = ConsumerGroupsSource.sources[IO](None)
      wiredSources = ConsumerGroupsSource.sources[IO](Some(okConsumerClient))
      okOutcome <- fixture(sources = wiredSources).use { case (useCase, _, _) =>
        useCase.overview(cluster, topicName, principal, correlationId)
      }
      calls <- recorded.get

      failingConsumerClient = stubClient[TopicConsumersDto](
        consumerService,
        IO.pure(Left(InfrastructureError.Unreachable("consumer", "down")))
      )
      failOutcome <- fixture(sources = ConsumerGroupsSource.sources[IO](Some(failingConsumerClient))).use {
        case (useCase, registry, _) =>
          for {
            answer <- useCase.overview(cluster, topicName, principal, correlationId)
            _ <- IO.sleep(10.millis)
            state <- registry.state(CapabilityKey(consumerService, None))
          } yield (answer, state)
      }
    } yield (emptySources, wiredSources, okOutcome, calls, failOutcome)

    TestControl.executeEmbed(program).map {
      case (emptySources, wiredSources, okOutcome, calls, (failAnswer, consumerState)) =>
        assertEquals(emptySources, Map.empty[String, TopicOverviewUseCase.SectionSource[IO]])
        assertEquals(wiredSources.keySet, Set(TopicOverviewDto.ConsumerGroupsSection))
        assertEquals(
          wiredSources.get(TopicOverviewDto.ConsumerGroupsSection).flatMap(_.service),
          Some(consumerService)
        )

        val dto = okOutcome.fold(err => fail(s"expected Right, got $err"), identity)
        val rows = dto.consumerGroups.toOption.getOrElse(fail("expected Ok consumerGroups section"))
        assertEquals(rows.size, 1)
        assertEquals(rows.head.as[TopicConsumerRowDto], Right(sampleConsumerRow))
        assertEquals(
          calls,
          List(((cluster, topicName), CallContext(principal, correlationId, Some(cluster))))
        )

        val failDto = failAnswer.fold(err => fail(s"expected Right on secondary failure, got $err"), identity)
        assertEquals(failDto.topic.status, "ok")
        assertEquals(failDto.consumerGroups.status, "unavailable")
        consumerState match {
          case CapabilityState.Unavailable(reason, _, _) =>
            assertEquals(reason, ReasonCode.UpstreamUnavailable)
          case other => fail(s"expected consumer dimmed on transport failure, got $other")
        }
    }
  }

  test("wrapped topic and consumer clients report each transport failure to CapabilitySignals exactly once") {
    import kui.contracts.capability.{CapabilityChange, CapabilityEntry}
    import kui.gateway.application.client.CapabilityReportingServiceClient

    def countingRegistry(reports: Ref[IO, List[CapabilityKey]]): CapabilityRegistry[IO] =
      new CapabilityRegistry[IO] {
        def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
        def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
        def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.Available)
        def changes: Stream[IO, CapabilityChange] = Stream.empty
        def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
        def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
          reports.update(_ :+ key)
        def probeNow(service: ServiceId): IO[Unit] = IO.unit
        def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
      }

    val program = for {
      reports <- Ref.of[IO, List[CapabilityKey]](Nil)
      registry = countingRegistry(reports)
      signals <- CapabilitySignals.make[IO](
        RegistryConfig.Default,
        registry,
        List(topicService, consumerService)
      )
      _ <- reports.set(Nil)

      failingTopics = CapabilityReportingServiceClient.wrap[IO](
        stubClient[TopicDetailResponse](
          topicService,
          IO.pure(Left(InfrastructureError.Timeout("topic", 1000L)))
        ),
        signals
      )
      failingConsumers = CapabilityReportingServiceClient.wrap[IO](
        stubClient[TopicConsumersDto](
          consumerService,
          IO.pure(Left(InfrastructureError.Unreachable("consumer", "down")))
        ),
        signals
      )
      consumerSources = ConsumerGroupsSource.sources[IO](Some(failingConsumers))
      isReporting = consumerSources
        .get(TopicOverviewDto.ConsumerGroupsSection)
        .exists(_.isReportingTo(signals))

      _ <- TopicOverviewUseCase
        .resource[IO](failingTopics, signals, Telemetry.noop[IO], consumerSources)
        .use(_.overview(cluster, topicName, principal, correlationId))
      seen <- reports.get
    } yield (isReporting, seen)

    TestControl.executeEmbed(program).map { case (isReporting, seen) =>
      assert(isReporting, "ConsumerGroupsSource must report isReportingTo == true for wrapped client")
      assertEquals(seen.count(_ == CapabilityKey(topicService, None)), 1)
      assertEquals(seen.count(_ == CapabilityKey(consumerService, None)), 1)
    }
  }

  test("overview still returns Right(TopicOverviewDto) and counts sibling sections when counter.inc fails") {
    val program = for {
      recordedSections <- Ref.of[IO, List[String]](Nil)
      failingMeter = KuiTestFailingCounterMeter { attrs =>
        val section = attrs.collectFirst {
          case attr if attr.key.name == "section" => attr.value.toString
        }
        section match {
          case Some(TopicOverviewDto.TopicSection) =>
            IO.raiseError(new RuntimeException("otel counter F-failure"))
          case Some(TopicOverviewDto.ConsumerGroupsSection) =>
            throw new IllegalStateException("otel counter synchronous throw")
          case Some(other) => recordedSections.update(_ :+ other)
          case None => IO.unit
        }
      }
      failingTelemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] = IO.pure(failingMeter)
      }
      outcome <- (for {
        logger <- Resource.eval(FakeStructuredLogger[IO])
        registry <- CapabilityRegistry.resource[IO](
          RegistryConfig.Default.copy(debounce = 1.millisecond),
          Telemetry.noop[IO],
          logger
        )
        signals <- Resource.eval(
          CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(topicService))
        )
        useCase <- TopicOverviewUseCase.resource[IO](
          stubClient(topicService, IO.pure(Right(okResponse))),
          signals,
          failingTelemetry
        )
      } yield useCase).use(_.overview(cluster, topicName, principal, correlationId))
      counted <- recordedSections.get
    } yield (outcome, counted)

    TestControl.executeEmbed(program).map { case (outcome, counted) =>
      val dto = outcome.fold(err => fail(s"expected Right(TopicOverviewDto), got $err"), identity)
      assertEquals(dto.topic, Section.Ok(sampleDetail, observedAt))
      assertEquals(
        counted.toSet,
        Set(
          TopicOverviewDto.ConnectorsSection,
          TopicOverviewDto.AclsSection,
          TopicOverviewDto.SchemasSection
        )
      )
    }
  }

  test(
    "failing or throwing capability registry never aborts TopicOverviewUseCase or cancels sibling par4 sections"
  ) {
    import kui.contracts.capability.{CapabilityChange, CapabilityEntry}

    def runCase(reportFail: () => IO[Unit]) =
      for {
        shouldFail <- Ref.of[IO, Boolean](false)
        failingRegistry = new CapabilityRegistry[IO] {
          def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
          def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
          def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.Available)
          def changes: Stream[IO, CapabilityChange] = Stream.empty
          def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
          def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
            shouldFail.get.flatMap {
              case true => reportFail()
              case false => IO.unit
            }
          def probeNow(service: ServiceId): IO[Unit] = IO.unit
          def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
        }
        signals <- CapabilitySignals.make[IO](
          RegistryConfig.Default,
          failingRegistry,
          List(topicService, consumerService)
        )
        _ <- shouldFail.set(true)
        sources = Map(
          TopicOverviewDto.ConsumerGroupsSection -> sourceOf(
            IO.pure(Left(InfrastructureError.Unreachable("consumer", "down"))),
            backingService = Some(consumerService)
          ),
          TopicOverviewDto.ConnectorsSection -> sourceOf(
            IO.sleep(20.millis).as(Right(List(Json.obj("connector" -> Json.fromString("c1")))))
          )
        )
        outcome <- TopicOverviewUseCase
          .resource[IO](
            stubClient[TopicDetailResponse](
              topicService,
              IO.pure(Left(InfrastructureError.Timeout("topic", 1000L)))
            ),
            signals,
            Telemetry.noop[IO],
            sources
          )
          .use(_.overview(cluster, topicName, principal, correlationId))
      } yield outcome

    val program = for {
      asyncRes <- runCase(() => IO.raiseError(new RuntimeException("registry F-failure")))
      syncRes <- runCase(() => throw new IllegalStateException("registry sync throw"))
    } yield (asyncRes, syncRes)

    TestControl.executeEmbed(program).map { case (asyncRes, syncRes) =>
      List("async" -> asyncRes, "sync" -> syncRes).foreach { case (label, outcome) =>
        val dto = outcome.fold(err => fail(s"$label expected Right, got $err"), identity)
        assertEquals(dto.topic.status, "unavailable", label)
        assertEquals(dto.consumerGroups.status, "unavailable", label)
        assertEquals(
          dto.connectors.toOption,
          Some(List(Json.obj("connector" -> Json.fromString("c1")))),
          label
        )
      }
    }
  }
}
