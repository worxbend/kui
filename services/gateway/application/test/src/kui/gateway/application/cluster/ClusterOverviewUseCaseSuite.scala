package kui.gateway.application.cluster

import java.time.Instant

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Stream
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{Endpoint, PublicEndpoint}

import kui.cluster.contract.dto.ClustersResponse
import kui.config.UpstreamServiceConfig
import kui.consumer.contract.dto.GroupsResponse
import kui.contracts.capability.{CapabilityKey, CapabilityState, DegradedReason, ReasonCode}
import kui.contracts.cluster.{ClusterRowDto, ClusterSecurityDto, ClusterSummaryDto}
import kui.contracts.consumer.GroupSummaryDto
import kui.contracts.paging.{PageDto, PageInfo}
import kui.contracts.topic.TopicRowDto
import kui.contracts.{ErrorEnvelope, Section}
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessSignal,
  RegistryConfig
}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.group.{GroupProtocol, GroupState}
import kui.kernel.{ClusterId, CorrelationId, GroupId, RoleName, ServiceId, TopicName, UserName}
import kui.observability.Telemetry
import kui.security.rbac.{Action, RbacPolicy, Resource as RbacResource, Role}
import kui.security.{Principal, PrincipalKind, SignedPrincipal}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}
import kui.topic.contract.TopicQueryCodecs
import kui.topic.contract.dto.TopicsResponse

/** The milestone's headline promise, asserted where it is decided.
  *
  * Three configured clusters with one unreachable must give two populated rows and one marked unavailable
  * with a reason — and the row that failed must still carry enough to be a link, because "remains clickable"
  * is a property of the payload before it is a property of any screen.
  */
final class ClusterOverviewUseCaseSuite extends CatsEffectSuite {

  private val clusterService = ServiceId.unsafe("cluster")
  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val caller = Principal.Anonymous
  private val correlationId = CorrelationId.unsafe("3b1fa9c2e4d54f0b")

  private def row(id: String, summary: Section[ClusterSummaryDto]): ClusterRowDto =
    ClusterRowDto(
      id = ClusterId.unsafe(id),
      name = s"cluster $id",
      readOnly = false,
      bootstrapServers = s"$id.example.com:9092",
      security = ClusterSecurityDto("PLAINTEXT", None, false, false),
      summary = summary
    )

  private val healthy: Section[ClusterSummaryDto] = Section.Ok(
    ClusterSummaryDto(None, None, None, ClusterSummaryDto.KRaft, 3, None, None, None, None, Nil, at),
    at
  )

  private val unreachable: Section[ClusterSummaryDto] =
    Section.Unavailable(ReasonCode.UpstreamUnavailable, "connection refused", Some(at))

  private val threeClusters =
    ClustersResponse(List(row("prod-eu", healthy), row("staging", healthy), row("dead", unreachable)), at)

  /** A client that answers from a script, optionally after a delay. */
  private def client(
      answer: Either[KuiError, ClustersResponse],
      after: FiniteDuration = Duration.Zero
  ): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = clusterService
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] =
        IO.sleep(after).as(answer.map(_.asInstanceOf[O]))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  /** A client that answers one endpoint with one canned value, whatever the input.
    *
    * Enough for the two dashboard extras, which each call exactly one endpoint on their service.
    */
  private def answering[R](id: ServiceId, answer: Either[KuiError, R]): ServiceClient[IO] =
    new ServiceClient[IO] {
      val service: ServiceId = id
      def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

      def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.pure(answer.map(_.asInstanceOf[O]))

      def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
          ctx: CallContext
      ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

      def stream[I](
          endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
          input: I
      )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
    }

  private def using[A](
      service: ServiceClient[IO],
      topics: Option[ServiceClient[IO]] = None,
      groups: Option[ServiceClient[IO]] = None,
      rbac: RbacPolicy = RbacPolicy.Disabled
  )(body: (ClusterOverviewUseCase[IO], CapabilityRegistry[IO]) => IO[A]): IO[A] =
    usingWithSignals(service, topics, groups, rbac)((overview, registry, _) => body(overview, registry))

  private def usingWithSignals[A](
      service: ServiceClient[IO],
      topics: Option[ServiceClient[IO]] = None,
      groups: Option[ServiceClient[IO]] = None,
      rbac: RbacPolicy = RbacPolicy.Disabled
  )(body: (ClusterOverviewUseCase[IO], CapabilityRegistry[IO], CapabilitySignals[IO]) => IO[A]): IO[A] = {
    val allServices =
      (List(clusterService) ++ topics.map(_.service).toList ++ groups.map(_.service).toList).distinct
    (for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](RegistryConfig.Default, Telemetry.noop[IO], logger)
      signals <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, allServices))
      overview <- ClusterOverviewUseCase
        .resource[IO](service, registry, signals, logger, topics = topics, groups = groups, rbac = rbac)
    } yield (overview, registry, signals)).use(body.tupled)
  }

  private def topicPage(rows: (String, Int)*): TopicsResponse =
    TopicsResponse(
      Section.Ok(
        PageDto(
          rows.toList.map((name, partitions) =>
            TopicRowDto(TopicName.unsafe(name), false, partitions, Some(1), 0, 0, None, None)
          ),
          PageInfo(1, 500, Some(rows.size.toLong), None)
        ),
        at
      ),
      incompleteTopics = 0
    )

  private def groupPage(rows: (GroupState, Option[Long])*): GroupsResponse =
    GroupsResponse(
      Section.Ok(
        PageDto(
          rows.toList.zipWithIndex.map { case ((state, lag), index) =>
            GroupSummaryDto(
              groupId = GroupId.unsafe(s"group-$index"),
              state = state,
              protocol = GroupProtocol.Consumer,
              isSimple = false,
              members = 1,
              topics = 1,
              partitions = 1,
              coordinatorId = Some(1),
              coordinatorHost = None,
              coordinatorPort = None,
              totalLag = lag,
              pace = None,
              excludedPartitions = 0,
              incomplete = None
            )
          },
          PageInfo(1, 200, Some(rows.size.toLong), None)
        ),
        at
      ),
      incompleteCoordinators = 0
    )

  // -----------------------------------------------------------------------------------------------

  test("threeClustersOneUnreachableGivesTwoOkSectionsAndOneUnavailable") {
    using(client(Right(threeClusters))) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val rows = dto.clusters.toOption.getOrElse(fail(s"the outer section failed: ${dto.clusters}"))

        assertEquals(dto.clusters.status, "ok")
        assertEquals(rows.map(_.cluster.summary.status), List("ok", "ok", "unavailable"))

        // "Remains clickable" is a property of the payload: the failing row still carries everything a
        // link and a table cell need.
        val dead = rows.last.cluster
        assertEquals(dead.id.value, "dead")
        assertEquals(dead.name, "cluster dead")
        assertEquals(dead.bootstrapServers, "dead.example.com:9092")
      }
    }
  }

  test("theResponseIsBoundedByTheConfiguredTimeoutNotByTheDeadCluster") {
    // The R-8 assertion, and it is written against the *configured* value rather than a literal, so that
    // changing the default cannot silently invalidate the bound. The stub takes exactly as long as the
    // upstream budget allows and then fails, which is what a dead cluster service looks like from here; the
    // aggregation must add nothing of its own on top of it.
    val budget = UpstreamServiceConfig.DefaultTimeout
    val slow = client(Left(InfrastructureError.Timeout("cluster", budget.toMillis)), after = budget)

    val program = using(slow) { (overview, _) =>
      overview.overview(caller, correlationId).flatMap(dto => IO.monotonic.map((dto, _)))
    }

    TestControl.executeEmbed(program).map { (dto, elapsed) =>
      assertEquals(elapsed, budget)
      assertEquals(dto.clusters.status, "unavailable")
    }
  }

  test("aFailedCallServesTheLastKnownRowsAsStaleWithTheirOriginalFetchedAt") {
    // ADR-043 §2's cached fallback. The timestamp is the one the rows were fetched at, not now: a stale
    // marker whose time is the current time tells a user nothing about how old the data is.
    Ref.of[IO, Either[KuiError, ClustersResponse]](Right(threeClusters)).flatMap { script =>
      val scripted = new ServiceClient[IO] {
        val service: ServiceId = clusterService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = script.get.map(_.map(_.asInstanceOf[O]))

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

      using(scripted) { (overview, _) =>
        for {
          first <- overview.overview(caller, correlationId)
          _ <- script.set(Left(InfrastructureError.Unreachable("cluster", "connection refused")))
          second <- overview.overview(caller, correlationId)
        } yield {
          val fetchedAt = first.clusters match {
            case Section.Ok(_, when) => when
            case other => fail(s"the first call should have succeeded: $other")
          }

          second.clusters match {
            case Section.Stale(rows, when, reason) =>
              assertEquals(rows.map(_.cluster.id.value), List("prod-eu", "staging", "dead"))
              assertEquals(when, fetchedAt)
              assertEquals(reason, ReasonCode.UpstreamUnavailable)
            case other => fail(s"a failed call with a cache must be stale: $other")
          }
        }
      }
    }
  }

  test("aFailedCallWithNoCacheIsAnUnavailableOuterSectionAndAnEmptyList") {
    using(client(Left(InfrastructureError.Unreachable("cluster", "connection refused")))) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        assertEquals(dto.clusters.status, "unavailable")
        assertEquals(dto.clusters.toOption, None)
        dto.clusters match {
          case Section.Unavailable(reason, message, _) =>
            assertEquals(reason, ReasonCode.UpstreamUnavailable)
            assert(message.contains("cluster"), message)
          case other => fail(s"expected an unavailable section: $other")
        }
      }
    }
  }

  test("theOverviewNeverFails, whatever the upstream answered") {
    // Every failure shape the client can produce, through the same path. A dashboard that raises because one
    // of its inputs failed is the outage the section shape exists to prevent.
    val failures: List[KuiError] = List(
      InfrastructureError.Unreachable("cluster", "refused"),
      InfrastructureError.Timeout("cluster", 1000L),
      InfrastructureError.CircuitOpen("cluster", at),
      InfrastructureError.AuthFailed("cluster"),
      ApplicationError.NotFound("cluster", "x", ErrorCode.ClusterNotFound),
      ApplicationError.Forbidden("no"),
      ApplicationError.Invalid("bad", Nil)
    )

    failures.traverse_ { failure =>
      using(client(Left(failure)))((overview, _) =>
        overview.overview(caller, correlationId).map(dto => assertEquals(dto.clusters.toOption, None))
      )
    }
  }

  test("anInfrastructureFailureIsReportedToTheCapabilitySignals") {
    // An aggregation that swallowed the failure would leave the sidebar green while the page in front of
    // the user showed an outage, with nothing on screen explaining the difference.
    val clusterKey = CapabilityKey(clusterService, None)
    val program = usingWithSignals(client(Left(InfrastructureError.Unreachable("cluster", "refused")))) {
      (overview, registry, signals) =>
        for {
          _ <- signals.updateService(clusterService)(_.copy(readiness = Some(ReadinessSignal.Ready)))
          baseline <- registry.state(clusterKey)
          _ <- overview.overview(caller, correlationId)
          _ <- IO.sleep(RegistryConfig.Default.debounce + 50.millis)
          state <- registry.state(clusterKey)
          inputs <- signals.inputs(clusterKey)
        } yield (baseline, state, inputs)
    }

    TestControl.executeEmbed(program).map { case (baseline, state, inputs) =>
      assertEquals(baseline, CapabilityState.Available)
      state match {
        case CapabilityState.Unavailable(reason, _, _) =>
          assertEquals(reason, ReasonCode.UpstreamUnavailable)
        case other =>
          fail(s"an unreachable cluster service must be visible in the registry, but the state is $other")
      }
      assert(
        inputs.readiness.exists {
          case ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, _, _) => true
          case _ => false
        },
        s"expected NotReady(UpstreamUnavailable) readiness signal, got ${inputs.readiness}"
      )
    }
  }

  test("anApplicationFailureIsNotReported") {
    // ADR-039 §6, the other direction: a business failure says something about the request, not about the
    // service, and reporting it would let anyone dim a feature for everyone else.
    val clusterKey = CapabilityKey(clusterService, None)
    val program = usingWithSignals(client(Left(ApplicationError.Forbidden("no")))) {
      (overview, registry, signals) =>
        for {
          _ <- signals.updateService(clusterService)(_.copy(readiness = Some(ReadinessSignal.Ready)))
          baseline <- registry.state(clusterKey)
          _ <- overview.overview(caller, correlationId)
          _ <- IO.sleep(RegistryConfig.Default.debounce + 50.millis)
          state <- registry.state(clusterKey)
          inputs <- signals.inputs(clusterKey)
        } yield (baseline, state, inputs)
    }

    TestControl.executeEmbed(program).map { case (baseline, state, inputs) =>
      assertEquals(baseline, CapabilityState.Available)
      assertEquals(
        state,
        CapabilityState.Available,
        s"a business failure must not dim a capability, but the state is $state"
      )
      assertEquals(inputs.readiness, Some(ReadinessSignal.Ready))
    }
  }

  test("aClusterThatIsUnreachableDoesNotChangeTheServiceCapability") {
    // Decision D4, asserted on the response a user actually sees: one dead Kafka cluster must not dim the
    // cluster feature for the other two.
    val clusterKey = CapabilityKey(clusterService, None)
    val program = usingWithSignals(client(Right(threeClusters))) { (overview, registry, signals) =>
      for {
        _ <- signals.updateService(clusterService)(_.copy(readiness = Some(ReadinessSignal.Ready)))
        baseline <- registry.state(clusterKey)
        dto <- overview.overview(caller, correlationId)
        _ <- IO.sleep(RegistryConfig.Default.debounce + 50.millis)
        state <- registry.state(clusterKey)
        inputs <- signals.inputs(clusterKey)
      } yield (baseline, dto, state, inputs)
    }

    TestControl.executeEmbed(program).map { case (baseline, dto, state, inputs) =>
      assertEquals(baseline, CapabilityState.Available)
      assertEquals(dto.clusters.status, "ok")
      assertEquals(
        state,
        CapabilityState.Available,
        s"one unreachable cluster must not dim the service capability, but the state is $state"
      )
      assertEquals(inputs.readiness, Some(ReadinessSignal.Ready))
    }
  }

  test("aRowWithNoRegistryEntryIsNeverMissingAStatus") {
    // "Not asked yet" and "not deployed" mean different things to whoever is looking, and a row with no
    // status at all forces the browser to invent one.
    using(client(Right(threeClusters))) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val rows = dto.clusters.toOption.getOrElse(Nil)

        assertEquals(rows.map(_.capability.status), List("available", "available", "degraded"))
      }
    }
  }

  test("capabilityStateIsMergedPerRow") {
    val degraded = CapabilityState.Degraded(
      DegradedReason(ReasonCode.UpstreamTimeout, "slow", Some(30000L), Some(1200L))
    )

    using(client(Right(threeClusters))) { (overview, registry) =>
      for {
        _ <- registry.report(CapabilityKey(clusterService, Some(ClusterId.unsafe("prod-eu"))), degraded)
        dto <- overview.overview(caller, correlationId)
        rows = dto.clusters.toOption.getOrElse(Nil)
      } yield assertEquals(rows.map(_.capability.status), List("degraded", "available", "degraded"))
    }
  }

  test("theGatewayDoesNotInventARowForAClusterOnlyTheRegistryKnows") {
    // The list is the cluster service's answer; the registry only decorates it. A gateway that added rows
    // of its own would be holding cluster state, which is the one thing it must not do.
    using(client(Right(threeClusters))) { (overview, registry) =>
      for {
        _ <- registry.report(
          CapabilityKey(clusterService, Some(ClusterId.unsafe("ghost"))),
          CapabilityState.Available
        )
        dto <- overview.overview(caller, correlationId)
      } yield assertEquals(
        dto.clusters.toOption.getOrElse(Nil).map(_.cluster.id.value),
        List("prod-eu", "staging", "dead")
      )
    }
  }

  // --- The dashboard's two extra sections -----------------------------------------------------

  test("withNoTopicOrConsumerClientBothSectionsSayThisDeploymentHasNoSuchThing") {
    // `not_configured` and never `unavailable`: a deployment that never deployed a consumer service must
    // not be shown a permanent error on its first screen (ADR-032).
    using(client(Right(threeClusters))) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val rows = dto.clusters.toOption.getOrElse(fail("the outer section failed"))
        assertEquals(rows.map(_.topics.status).distinct, List("not_configured"))
        assertEquals(rows.map(_.consumerGroups.status).distinct, List("not_configured"))
      }
    }
  }

  test("topicAndPartitionTotalsAreSummedFromTheTopicServicesOwnPage") {
    using(
      client(Right(threeClusters)),
      topics = Some(answering(ServiceId.unsafe("topic"), Right(topicPage("orders.v1" -> 6, "a" -> 3))))
    ) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val totals = dto.clusters.toOption.toList.flatten.head.topics.toOption
          .getOrElse(fail("the topic section failed"))
        assertEquals(totals.topicCount, 2L)
        assertEquals(totals.partitionCount, Some(9))
        // Ordered by size, so the bars the screen draws are the biggest topics and not the first ones.
        assertEquals(totals.largest.map(_.name.value), List("orders.v1", "a"))
      }
    }
  }

  test("aDeadConsumerServiceCostsItsOwnSectionAndNothingElse") {
    // The dashboard's whole argument, asserted on the document: the topic totals and the cluster summaries
    // must survive a consumer service that is not answering, and the consumer section must carry the
    // reason rather than a zero.
    using(
      client(Right(threeClusters)),
      topics = Some(answering(ServiceId.unsafe("topic"), Right(topicPage("orders.v1" -> 6)))),
      groups = Some(
        answering[GroupsResponse](
          ServiceId.unsafe("consumer"),
          Left(InfrastructureError.Unreachable("consumer", "connection refused"))
        )
      )
    ) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val rows = dto.clusters.toOption.getOrElse(fail("the outer section failed"))
        assertEquals(dto.clusters.status, "ok")
        assertEquals(rows.map(_.cluster.summary.status), List("ok", "ok", "unavailable"))
        assertEquals(rows.map(_.topics.status).distinct, List("ok"))
        assertEquals(rows.map(_.consumerGroups.status).distinct, List("unavailable"))
        assertEquals(
          rows.head.consumerGroups match {
            case Section.Unavailable(_, message, _) => message
            case other => fail(s"expected an unavailable consumer section, got $other")
          },
          "consumer could not be reached"
        )
      }
    }
  }

  test("aGroupWithNoLagLeavesTheTotalAbsentRatherThanCountingItAsZero") {
    // The worst possible lie on this screen. Kafka reports no lag for a partition whose group never
    // committed and for one whose leader is unreachable; a total that treated those as zero would say a
    // cluster is keeping up at the exact moment it is not.
    using(
      client(Right(threeClusters)),
      groups = Some(
        answering(
          ServiceId.unsafe("consumer"),
          Right(groupPage(GroupState.Stable -> Some(9L), GroupState.Empty -> None))
        )
      )
    ) { (overview, _) =>
      overview.overview(caller, correlationId).map { dto =>
        val totals = dto.clusters.toOption.toList.flatten.head.consumerGroups.toOption
          .getOrElse(fail("the consumer section failed"))
        assertEquals(totals.groupCount, 2L)
        assertEquals(totals.totalLag, None)
        assertEquals(totals.groupsWithoutLag, 1)
        assertEquals(
          totals.byState.map(entry => entry.state.wire -> entry.count),
          List("STABLE" -> 1, "EMPTY" -> 1)
        )
      }
    }
  }

  // --- Secondary transport-failure signal reporting (ADR-039 §6) -------------------------------

  test("secondary topic and consumer transport failures are reported to capability signals") {
    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")

    usingWithSignals(
      client(Right(threeClusters)),
      topics = Some(
        answering[TopicsResponse](topicService, Left(InfrastructureError.Timeout("topic", 5000L)))
      ),
      groups = Some(
        answering[GroupsResponse](
          consumerService,
          Left(InfrastructureError.Unreachable("consumer", "connection refused"))
        )
      )
    ) { (overview, _, signals) =>
      for {
        _ <- overview.overview(caller, correlationId)
        topicInputs <- signals.inputs(CapabilityKey(topicService, None))
        consumerInputs <- signals.inputs(CapabilityKey(consumerService, None))
      } yield {
        assert(
          topicInputs.readiness.exists {
            case ReadinessSignal.NotReady(ReasonCode.UpstreamTimeout, _, _) => true
            case _ => false
          },
          s"topic transport timeout was not reported to signals: ${topicInputs.readiness}"
        )
        assert(
          consumerInputs.readiness.exists {
            case ReadinessSignal.NotReady(ReasonCode.UpstreamUnavailable, _, _) => true
            case _ => false
          },
          s"consumer transport failure was not reported to signals: ${consumerInputs.readiness}"
        )
      }
    }
  }

  test("secondary application errors do not dim topic or consumer capability signals") {
    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")

    usingWithSignals(
      client(Right(threeClusters)),
      topics = Some(answering[TopicsResponse](topicService, Left(ApplicationError.Forbidden("no")))),
      groups = Some(answering[GroupsResponse](consumerService, Left(ApplicationError.Forbidden("no"))))
    ) { (overview, _, signals) =>
      for {
        dto <- overview.overview(caller, correlationId)
        topicInputs <- signals.inputs(CapabilityKey(topicService, None))
        consumerInputs <- signals.inputs(CapabilityKey(consumerService, None))
      } yield {
        val rows = dto.clusters.toOption.getOrElse(fail("outer section should be ok"))
        assertEquals(rows.map(_.topics).distinct, List(Section.Forbidden))
        assertEquals(rows.map(_.consumerGroups).distinct, List(Section.Forbidden))
        assertEquals(topicInputs.readiness, Some(ReadinessSignal.Unknown))
        assertEquals(consumerInputs.readiness, Some(ReadinessSignal.Unknown))
      }
    }
  }

  test(
    "secondary sections preserve Forbidden, NotConfigured, CircuitOpen since, and Remote timeout reasons"
  ) {
    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")
    val openedAt = Instant.parse("2026-09-03T09:00:00Z")

    for {
      _ <- using(
        client(Right(threeClusters)),
        topics = Some(
          answering[TopicsResponse](
            topicService,
            Left(ApplicationError.Remote(ErrorCode.Forbidden, "TOPIC:VIEW denied", Nil))
          )
        ),
        groups = Some(
          answering[GroupsResponse](
            consumerService,
            Left(ApplicationError.Remote(ErrorCode.Unsupported, "consumer groups disabled", Nil))
          )
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rows = dto.clusters.toOption.getOrElse(fail("outer section should be ok"))
          assertEquals(rows.map(_.topics).distinct, List(Section.Forbidden))
          assertEquals(rows.map(_.consumerGroups).distinct, List(Section.NotConfigured))
        }
      }
      _ <- using(
        client(Left(InfrastructureError.CircuitOpen("cluster", openedAt)))
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          dto.clusters match {
            case Section.Unavailable(reason, _, since) =>
              assertEquals(reason, ReasonCode.CircuitOpen)
              assertEquals(since, Some(openedAt))
            case other => fail(s"expected Unavailable(CircuitOpen, _, Some($openedAt)), got $other")
          }
        }
      }
      _ <- using(
        client(Right(threeClusters)),
        topics = Some(
          answering[TopicsResponse](
            topicService,
            Left(InfrastructureError.CircuitOpen("topic", openedAt))
          )
        ),
        groups = Some(
          answering[GroupsResponse](
            consumerService,
            Left(InfrastructureError.Remote(ErrorCode.Timeout, "consumer timed out", Nil))
          )
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rows = dto.clusters.toOption.getOrElse(fail("outer section should be ok"))
          rows.head.topics match {
            case Section.Unavailable(reason, _, since) =>
              assertEquals(reason, ReasonCode.CircuitOpen)
              assertEquals(since, Some(openedAt))
            case other => fail(s"expected topic Unavailable(CircuitOpen, _, Some($openedAt)), got $other")
          }
          rows.head.consumerGroups match {
            case Section.Unavailable(reason, _, _) =>
              assertEquals(reason, ReasonCode.UpstreamTimeout)
            case other => fail(s"expected consumer Unavailable(UpstreamTimeout), got $other")
          }
        }
      }
    } yield ()
  }

  // --- Multi-principal fallback cache isolation & Forbidden handling ---------------------------

  test("a forbidden response returns Section.Forbidden directly even when cached rows exist") {
    val admin = Principal(UserName.unsafe("admin"), Set(RoleName.unsafe("admins")), PrincipalKind.Session)

    Ref.of[IO, Either[KuiError, ClustersResponse]](Right(threeClusters)).flatMap { script =>
      val scripted = new ServiceClient[IO] {
        val service: ServiceId = clusterService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = script.get.map(_.map(_.asInstanceOf[O]))

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

      usingWithSignals(scripted) { (overview, _, signals) =>
        for {
          _ <- overview.overview(admin, correlationId)
          _ <- script.set(Left(ApplicationError.Forbidden("denied")))
          denied <- overview.overview(admin, correlationId)
          inputs <- signals.inputs(CapabilityKey(clusterService, None))
        } yield {
          assertEquals(denied.clusters, Section.Forbidden)
          assertEquals(inputs.readiness, Some(ReadinessSignal.Unknown))
        }
      }
    }
  }

  test("stale fallback cache is isolated per principal and role scope under outages") {
    val adminRole = RoleName.unsafe("admins")
    val stagingRole = RoleName.unsafe("staging-viewers")
    val admin = Principal(UserName.unsafe("alice"), Set(adminRole), PrincipalKind.Session)
    val restricted = Principal(UserName.unsafe("bob"), Set(stagingRole), PrincipalKind.Session)
    val unauthorized = Principal(UserName.unsafe("carol"), Set.empty, PrincipalKind.Session)
    val demotedAdmin = Principal(UserName.unsafe("alice"), Set(stagingRole), PrincipalKind.Session)

    val policy = RbacPolicy(
      roles = List(
        Role(
          name = adminRole,
          clusters = Set(ClusterId.unsafe("prod-eu"), ClusterId.unsafe("staging"), ClusterId.unsafe("dead")),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(RbacResource.Topic, None, Set(Action.TopicView)))
        ),
        Role(
          name = stagingRole,
          clusters = Set(ClusterId.unsafe("staging")),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(RbacResource.Topic, None, Set(Action.TopicView)))
        )
      ),
      defaultRole = None
    )

    Ref.of[IO, Boolean](false).flatMap { failing =>
      val scripted = new ServiceClient[IO] {
        val service: ServiceId = clusterService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          failing.get.map {
            case true => Left(InfrastructureError.Unreachable("cluster", "down"))
            case false =>
              val visible =
                if ctx.principal.roles.contains(adminRole) then threeClusters.items
                else if ctx.principal.roles.contains(stagingRole) then
                  threeClusters.items.filter(_.id.value == "staging")
                else Nil
              Right(ClustersResponse(visible, at).asInstanceOf[O])
          }

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

      using(scripted, rbac = policy) { (overview, _) =>
        for {
          _ <- overview.overview(admin, correlationId)
          // A lower-privilege caller must not overwrite or evict the admin's cached rows.
          _ <- overview.overview(restricted, correlationId)
          _ <- failing.set(true)
          adminStale <- overview.overview(admin, correlationId)
          restrictedStale <- overview.overview(restricted, correlationId)
          unseenOutage <- overview.overview(unauthorized, correlationId)
          demotedOutage <- overview.overview(demotedAdmin, correlationId)
        } yield {
          assertEquals(
            adminStale.clusters.toOption.map(_.map(_.cluster.id.value)),
            Some(List("prod-eu", "staging", "dead"))
          )
          assertEquals(adminStale.clusters.status, "stale")

          assertEquals(
            restrictedStale.clusters.toOption.map(_.map(_.cluster.id.value)),
            Some(List("staging"))
          )
          assertEquals(restrictedStale.clusters.status, "stale")

          // Never leaks admin's cached rows to an unauthorized principal.
          assertEquals(unseenOutage.clusters.status, "unavailable")
          assertEquals(unseenOutage.clusters.toOption, None)

          // Same username with reduced roles does not inherit the old admin cache slot.
          assertEquals(demotedOutage.clusters.status, "unavailable")
          assertEquals(demotedOutage.clusters.toOption, None)
        }
      }
    }
  }

  test("overview bounds concurrent per-cluster topic and consumer fan-out to MaxFanOutConcurrency") {
    val manyClusters =
      ClustersResponse((1 to 24).toList.map(n => row(f"cluster-$n%02d", healthy)), at)
    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")

    def metered[R](id: ServiceId, answer: R, tracker: Ref[IO, (Int, Int)]): ServiceClient[IO] =
      new ServiceClient[IO] {
        val service: ServiceId = id
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          Resource
            .make(tracker.update((live, peak) => (live + 1, math.max(peak, live + 1))))(_ =>
              tracker.update((live, peak) => (live - 1, peak))
            )
            .use(_ => IO.sleep(50.millis).as(Right(answer.asInstanceOf[O])))

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

    val program = for {
      topicTracker <- Ref.of[IO, (Int, Int)]((0, 0))
      groupTracker <- Ref.of[IO, (Int, Int)]((0, 0))
      dto <- using(
        client(Right(manyClusters)),
        topics = Some(metered(topicService, topicPage("orders.v1" -> 3), topicTracker)),
        groups = Some(metered(consumerService, groupPage(GroupState.Stable -> Some(0L)), groupTracker))
      )((overview, _) => overview.overview(caller, correlationId))
      topicPeak <- topicTracker.get.map(_._2)
      groupPeak <- groupTracker.get.map(_._2)
    } yield (dto, topicPeak, groupPeak)

    TestControl.executeEmbed(program).map { case (dto, topicPeak, groupPeak) =>
      val rows = dto.clusters.toOption.getOrElse(fail("outer section should be ok"))
      assertEquals(rows.map(_.cluster.id.value), (1 to 24).toList.map(n => f"cluster-$n%02d"))
      assert(
        topicPeak > 1 && topicPeak <= ClusterOverviewUseCase.MaxFanOutConcurrency,
        s"topic fan-out peak $topicPeak must be bounded by ${ClusterOverviewUseCase.MaxFanOutConcurrency}"
      )
      assert(
        groupPeak > 1 && groupPeak <= ClusterOverviewUseCase.MaxFanOutConcurrency,
        s"consumer fan-out peak $groupPeak must be bounded by ${ClusterOverviewUseCase.MaxFanOutConcurrency}"
      )
    }
  }

  test("fallback cache evicts the least recently updated principal once MaxCachedScopes is exceeded") {
    val max = ClusterOverviewUseCase.MaxCachedScopes
    def principalOf(index: Int): Principal =
      Principal(UserName.unsafe(s"user-$index"), Set.empty, PrincipalKind.Session)

    Ref.of[IO, Boolean](false).flatMap { failing =>
      val scripted = new ServiceClient[IO] {
        val service: ServiceId = clusterService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          failing.get.map {
            case true => Left(InfrastructureError.Unreachable("cluster", "down"))
            case false => Right(ClustersResponse(List(row("prod-eu", healthy)), at).asInstanceOf[O])
          }

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }

      using(scripted) { (overview, _) =>
        for {
          // Fill all MaxCachedScopes slots with user-1 .. user-max.
          _ <- (1 to max).toList.traverse_(i => overview.overview(principalOf(i), correlationId))
          // Touch user-1 again so user-2 becomes the least-recently-updated principal.
          _ <- overview.overview(principalOf(1), correlationId)
          // Inserting user-(max + 1) must evict user-2 while preserving user-1 and user-(max + 1).
          _ <- overview.overview(principalOf(max + 1), correlationId)
          _ <- failing.set(true)
          firstStale <- overview.overview(principalOf(1), correlationId)
          evicted <- overview.overview(principalOf(2), correlationId)
          newestStale <- overview.overview(principalOf(max + 1), correlationId)
        } yield {
          assertEquals(firstStale.clusters.status, "stale")
          assertEquals(evicted.clusters.status, "unavailable")
          assertEquals(newestStale.clusters.status, "stale")
        }
      }
    }
  }

  test(
    "inner Stale, Unavailable, Forbidden, and NotConfigured topic and consumer sections preserve timestamps and reasons"
  ) {
    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")
    val staleTopicsAt = Instant.parse("2026-09-03T08:30:00Z")
    val staleGroupsAt = Instant.parse("2026-09-03T08:45:00Z")
    val downSince = Instant.parse("2026-09-03T09:15:00Z")

    val sampleTopicPage = topicPage("orders.v1" -> 6, "payments" -> 3).topics.toOption
      .getOrElse(fail("topic page must be ok"))
    val sampleGroupPage =
      groupPage(GroupState.Stable -> Some(12L), GroupState.Empty -> Some(0L)).groups.toOption
        .getOrElse(fail("group page must be ok"))

    val singleCluster = ClustersResponse(List(row("prod-eu", healthy)), at)

    for {
      _ <- using(
        client(Right(singleCluster)),
        topics = Some(
          answering(
            topicService,
            Right(
              TopicsResponse(
                Section.Stale(sampleTopicPage, staleTopicsAt, ReasonCode.UpstreamTimeout),
                incompleteTopics = 0
              )
            )
          )
        ),
        groups = Some(
          answering(
            consumerService,
            Right(
              GroupsResponse(
                Section.Stale(sampleGroupPage, staleGroupsAt, ReasonCode.UpstreamUnavailable),
                incompleteCoordinators = 0
              )
            )
          )
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rowDto = dto.clusters.toOption.toList.flatten.head
          rowDto.topics match {
            case Section.Stale(totals, when, reason) =>
              assertEquals(when, staleTopicsAt)
              assertEquals(reason, ReasonCode.UpstreamTimeout)
              assertEquals(totals.topicCount, 2L)
              assertEquals(totals.partitionCount, Some(9))
            case other => fail(s"expected Stale topic totals, got $other")
          }
          rowDto.consumerGroups match {
            case Section.Stale(totals, when, reason) =>
              assertEquals(when, staleGroupsAt)
              assertEquals(reason, ReasonCode.UpstreamUnavailable)
              assertEquals(totals.groupCount, 2L)
              assertEquals(totals.totalLag, Some(12L))
            case other => fail(s"expected Stale group totals, got $other")
          }
        }
      }
      _ <- using(
        client(Right(singleCluster)),
        topics = Some(
          answering(
            topicService,
            Right(
              TopicsResponse(
                Section.Unavailable(ReasonCode.CircuitOpen, "topic breaker open", Some(downSince)),
                incompleteTopics = 0
              )
            )
          )
        ),
        groups = Some(
          answering(
            consumerService,
            Right(
              GroupsResponse(
                Section.Unavailable(ReasonCode.UpstreamTimeout, "consumer scrape timed out", Some(downSince)),
                incompleteCoordinators = 0
              )
            )
          )
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rowDto = dto.clusters.toOption.toList.flatten.head
          assertEquals(
            rowDto.topics,
            Section.Unavailable(ReasonCode.CircuitOpen, "topic breaker open", Some(downSince))
          )
          assertEquals(
            rowDto.consumerGroups,
            Section.Unavailable(ReasonCode.UpstreamTimeout, "consumer scrape timed out", Some(downSince))
          )
        }
      }
      _ <- using(
        client(Right(singleCluster)),
        topics = Some(
          answering(topicService, Right(TopicsResponse(Section.Forbidden, incompleteTopics = 0)))
        ),
        groups = Some(
          answering(consumerService, Right(GroupsResponse(Section.Forbidden, incompleteCoordinators = 0)))
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rowDto = dto.clusters.toOption.toList.flatten.head
          assertEquals(rowDto.topics, Section.Forbidden)
          assertEquals(rowDto.consumerGroups, Section.Forbidden)
        }
      }
      _ <- using(
        client(Right(singleCluster)),
        topics = Some(
          answering(topicService, Right(TopicsResponse(Section.NotConfigured, incompleteTopics = 0)))
        ),
        groups = Some(
          answering(consumerService, Right(GroupsResponse(Section.NotConfigured, incompleteCoordinators = 0)))
        )
      ) { (overview, _) =>
        overview.overview(caller, correlationId).map { dto =>
          val rowDto = dto.clusters.toOption.toList.flatten.head
          assertEquals(rowDto.topics, Section.NotConfigured)
          assertEquals(rowDto.consumerGroups, Section.NotConfigured)
        }
      }
    } yield ()
  }

  test("wrapped clients report each transport failure to CapabilitySignals exactly once") {
    import kui.contracts.capability.{CapabilityChange, CapabilityEntry}
    import kui.gateway.application.client.CapabilityReportingServiceClient

    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")
    val singleCluster = ClustersResponse(List(row("prod-eu", healthy)), at)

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
      logger <- FakeStructuredLogger[IO]
      registry = countingRegistry(reports)
      signals <- CapabilitySignals.make[IO](
        RegistryConfig.Default,
        registry,
        List(clusterService, topicService, consumerService)
      )
      // Reset initial Starting reports from CapabilitySignals.make.
      _ <- reports.set(Nil)

      // 1. Failing cluster list through wrapped client -> exactly 1 report for cluster.
      failingClusters = CapabilityReportingServiceClient.wrap[IO](
        client(Left(InfrastructureError.Unreachable("cluster", "refused"))),
        signals
      )
      _ <- ClusterOverviewUseCase
        .resource[IO](failingClusters, registry, signals, logger)
        .use(_.overview(caller, correlationId))
      clusterReports <- reports.getAndSet(Nil)

      // 2. Healthy cluster list + failing wrapped topic and consumer clients -> 1 report each.
      okClusters = CapabilityReportingServiceClient.wrap[IO](client(Right(singleCluster)), signals)
      failingTopics = CapabilityReportingServiceClient.wrap[IO](
        answering[TopicsResponse](topicService, Left(InfrastructureError.Timeout("topic", 1000L))),
        signals
      )
      failingGroups = CapabilityReportingServiceClient.wrap[IO](
        answering[GroupsResponse](consumerService, Left(InfrastructureError.Unreachable("consumer", "down"))),
        signals
      )
      _ <- ClusterOverviewUseCase
        .resource[IO](
          okClusters,
          registry,
          signals,
          logger,
          topics = Some(failingTopics),
          groups = Some(failingGroups)
        )
        .use(_.overview(caller, correlationId))
      secondaryReports <- reports.get
    } yield (clusterReports, secondaryReports)

    TestControl.executeEmbed(program).map { case (clusterReports, secondaryReports) =>
      assertEquals(clusterReports, List(CapabilityKey(clusterService, None)))
      assertEquals(secondaryReports.count(_ == CapabilityKey(topicService, None)), 1)
      assertEquals(secondaryReports.count(_ == CapabilityKey(consumerService, None)), 1)
    }
  }

  test("topicTotals retries once without pageSize when topic service enforces maxPageSize < TopicSample") {
    val topicService = ServiceId.unsafe("topic")
    val singleCluster = ClustersResponse(List(row("prod-eu", healthy)), at)
    val pageSizeRejection: KuiError = ApplicationError.Remote(
      ErrorCode.Validation,
      "pageSize must be between 1 and 50, got 500",
      List(FieldError(Some(TopicQueryCodecs.PageSizeParam), List("must be between 1 and 50")))
    )
    val otherValidation: KuiError = ApplicationError.Remote(
      ErrorCode.Validation,
      "bad query",
      List(FieldError(Some(TopicQueryCodecs.QParam), List("too long")))
    )
    val cappedPage = TopicsResponse(
      Section.Ok(
        PageDto(
          List(
            TopicRowDto(TopicName.unsafe("orders.v1"), false, 6, Some(1), 0, 0, None, None),
            TopicRowDto(TopicName.unsafe("payments"), false, 3, Some(1), 0, 0, None, None)
          ),
          PageInfo(1, 25, Some(2L), None)
        ),
        at
      ),
      incompleteTopics = 0
    )

    val program = for {
      // 1. Rejects explicit pageSize=500 (presentQueryKeys = None), succeeds when pageSize is omitted.
      retryCalls <- Ref.of[IO, List[Option[Set[String]]]](Nil)
      cappedClient = new ServiceClient[IO] {
        val service: ServiceId = topicService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          retryCalls.update(_ :+ ctx.presentQueryKeys).as {
            ctx.presentQueryKeys match {
              case Some(keys) if !keys.contains(TopicQueryCodecs.PageSizeParam) =>
                Right(cappedPage.asInstanceOf[O])
              case _ => Left(pageSizeRejection)
            }
          }
        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }
      okOutcome <- usingWithSignals(client(Right(singleCluster)), topics = Some(cappedClient)) {
        (overview, _, signals) =>
          for {
            dto <- overview.overview(caller, correlationId)
            inputs <- signals.inputs(CapabilityKey(topicService, None))
          } yield (dto, inputs)
      }
      seenRetryKeys <- retryCalls.get

      // 2. Non-pageSize validation errors are NOT retried.
      nonPageSizeCalls <- Ref.of[IO, Int](0)
      otherValidationClient = new ServiceClient[IO] {
        val service: ServiceId = topicService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          nonPageSizeCalls.update(_ + 1).as(Left(otherValidation))
        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }
      otherOutcome <- using(client(Right(singleCluster)), topics = Some(otherValidationClient)) {
        (overview, _) => overview.overview(caller, correlationId)
      }
      otherCallCount <- nonPageSizeCalls.get

      // 3. Persistent pageSize validation error retries at most once (no loop).
      alwaysRejectCalls <- Ref.of[IO, Int](0)
      alwaysRejectClient = new ServiceClient[IO] {
        val service: ServiceId = topicService
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          alwaysRejectCalls.update(_ + 1).as(Left(pageSizeRejection))
        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }
      alwaysRejectOutcome <- using(client(Right(singleCluster)), topics = Some(alwaysRejectClient)) {
        (overview, _) => overview.overview(caller, correlationId)
      }
      alwaysRejectCount <- alwaysRejectCalls.get
    } yield (
      okOutcome._1,
      okOutcome._2,
      seenRetryKeys,
      otherOutcome,
      otherCallCount,
      alwaysRejectOutcome,
      alwaysRejectCount
    )

    TestControl.executeEmbed(program).map {
      case (dto, inputs, seenRetryKeys, otherDto, otherCallCount, alwaysRejectDto, alwaysRejectCount) =>
        assertEquals(
          seenRetryKeys,
          List(None, Some(Set(TopicQueryCodecs.ShowInternalParam, TopicQueryCodecs.PageParam)))
        )
        val totals = dto.clusters.toOption.toList.flatten.head.topics.toOption
          .getOrElse(fail(s"expected Ok topic totals after fallback retry, got ${dto.clusters}"))
        assertEquals(totals.topicCount, 2L)
        assertEquals(totals.partitionCount, Some(9))
        assertEquals(inputs.readiness, Some(ReadinessSignal.Unknown))

        assertEquals(otherCallCount, 1)
        assertEquals(otherDto.clusters.toOption.toList.flatten.head.topics.status, "unavailable")

        assertEquals(alwaysRejectCount, 2)
        assertEquals(alwaysRejectDto.clusters.toOption.toList.flatten.head.topics.status, "unavailable")
    }
  }

  test(
    "failing or throwing logger and capability registry never break stale cache or cancel parallel fan-out"
  ) {
    import kui.contracts.capability.{CapabilityChange, CapabilityEntry}

    val topicService = ServiceId.unsafe("topic")
    val consumerService = ServiceId.unsafe("consumer")
    val syncLoggerBoom = new IllegalStateException("sync logger failed")
    val throwingLogger = new StructuredLogger[IO] {
      def trace(message: => String): IO[Unit] = throw syncLoggerBoom
      def debug(message: => String): IO[Unit] = throw syncLoggerBoom
      def info(message: => String): IO[Unit] = throw syncLoggerBoom
      def warn(message: => String): IO[Unit] = throw syncLoggerBoom
      def error(message: => String): IO[Unit] = throw syncLoggerBoom
      def trace(t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def debug(t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def info(t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def warn(t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def error(t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncLoggerBoom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncLoggerBoom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncLoggerBoom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncLoggerBoom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncLoggerBoom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncLoggerBoom
    }

    def runCase(logger: StructuredLogger[IO], reportFail: () => IO[Unit]) =
      for {
        shouldFailReport <- Ref.of[IO, Boolean](false)
        failingRegistry = new CapabilityRegistry[IO] {
          def snapshot: IO[Map[CapabilityKey, CapabilityState]] = IO.pure(Map.empty)
          def entries: IO[List[CapabilityEntry]] = IO.pure(Nil)
          def state(key: CapabilityKey): IO[CapabilityState] = IO.pure(CapabilityState.Available)
          def changes: Stream[IO, CapabilityChange] = Stream.empty
          def subscribe: Resource[IO, Stream[IO, CapabilityChange]] = Resource.pure(Stream.empty)
          def report(key: CapabilityKey, state: CapabilityState, name: Option[String]): IO[Unit] =
            shouldFailReport.get.flatMap {
              case true => reportFail()
              case false => IO.unit
            }
          def probeNow(service: ServiceId): IO[Unit] = IO.unit
          def attachProbe(probe: ServiceId => IO[Unit]): IO[Unit] = IO.unit
        }
        signals <- CapabilitySignals.make[IO](
          RegistryConfig.Default,
          failingRegistry,
          List(clusterService, topicService, consumerService)
        )
        _ <- shouldFailReport.set(true)

        clusterScript <- Ref.of[IO, Either[KuiError, ClustersResponse]](Right(threeClusters))
        clusterClient = new ServiceClient[IO] {
          val service: ServiceId = clusterService
          def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
          def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] = clusterScript.get.map(_.map(_.asInstanceOf[O]))
          def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
          def stream[I](
              endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
              input: I
          )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
        }
        // Topics fails with transport error (triggers signals.reportTransportFailure inside `both`),
        // while groups succeeds after a short sleep so any uncaught exception would cancel the sibling.
        failingTopics = answering[TopicsResponse](
          topicService,
          Left(InfrastructureError.Timeout("topic", 1000L))
        )
        delayedGroups = new ServiceClient[IO] {
          val service: ServiceId = consumerService
          def circuitStates: Stream[IO, CircuitEvent] = Stream.empty
          def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] =
            IO.sleep(20.millis).as(Right(groupPage(GroupState.Stable -> Some(5L)).asInstanceOf[O]))
          def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
              ctx: CallContext
          ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)
          def stream[I](
              endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
              input: I
          )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
        }

        result <- ClusterOverviewUseCase
          .resource[IO](
            clusterClient,
            failingRegistry,
            signals,
            logger,
            topics = Some(failingTopics),
            groups = Some(delayedGroups)
          )
          .use { overview =>
            for {
              first <- overview.overview(caller, correlationId)
              _ <- clusterScript.set(Left(InfrastructureError.Unreachable("cluster", "down")))
              stale <- overview.overview(caller, correlationId)
            } yield (first, stale)
          }
      } yield result

    val program = for {
      asyncCase <- runCase(
        new FailingStructuredLogger[IO](new RuntimeException("async warn failed")),
        () => IO.raiseError(new RuntimeException("registry F-failure"))
      )
      syncCase <- runCase(
        throwingLogger,
        () => throw new IllegalStateException("registry sync throw")
      )
    } yield (asyncCase, syncCase)

    TestControl.executeEmbed(program).map { case ((firstAsync, staleAsync), (firstSync, staleSync)) =>
      List("async" -> (firstAsync, staleAsync), "sync" -> (firstSync, staleSync)).foreach {
        case (label, (first, stale)) =>
          val firstRows = first.clusters.toOption.getOrElse(fail(s"$label first should be ok"))
          assertEquals(firstRows.size, 3, label)
          assertEquals(firstRows.map(_.topics.status).distinct, List("unavailable"), label)
          assertEquals(firstRows.map(_.consumerGroups.status).distinct, List("ok"), label)

          assertEquals(stale.clusters.status, "stale", label)
          val staleRows = stale.clusters.toOption.getOrElse(fail(s"$label stale should have rows"))
          assertEquals(staleRows.size, 3, label)
          assertEquals(staleRows.map(_.consumerGroups.status).distinct, List("ok"), label)
      }
    }
  }
}
