package kui.consumer.api

import cats.effect.IO
import io.circe.parser.parse
import sttp.client4.*
import sttp.model.StatusCode

import kui.consumer.application.{LagUpdate, SnapshotFreshness}
import kui.kernel.GroupId
import kui.kernel.error.InfrastructureError
import kui.kernel.group.GroupState
import kui.testkit.KuiIOSuite

/** The order the router tries this service's routes in, asserted through the router rather than by reading
  * the list.
  *
  * ==Why this suite exists==
  *
  * `GET /clusters/{c}/consumer-groups/lag` and `GET /clusters/{c}/consumer-groups/{groupId}` match the same
  * URL. Whichever is registered first claims it. That would be an ordinary routing footnote except for one
  * property of Kafka: describing a group that does not exist does not fail. `Admin.describeConsumerGroups`
  * answers with a *fabricated* group in state `DEAD`, and the detail route is deliberately built to pass that
  * through, because a stale bookmark should land on an empty page rather than an error.
  *
  * Put those two together and the wrong order produces the worst kind of defect: a well-formed `200`, a body
  * that decodes, no error anywhere, and a lag column on the consumers screen that silently stops updating
  * because every poll is answered with the detail of a group called "lag". Nothing in the layers below can
  * see it — the use cases are both correct, and each one's own suite passes.
  *
  * So the assertion is not "the list is in this order". It is: the lag URL reaches the lag use case, and the
  * detail use case is never asked about a group named `lag`.
  */
final class ConsumerRoutesSuite extends KuiIOSuite {

  import ConsumerTestServer.*

  private def get(server: ConsumerTestServer, requestPath: String): IO[Response[Either[String, String]]] =
    token(requestPath).flatMap(principal =>
      basicRequest
        .get(uri"${uri(requestPath)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, principal.value)
        .send(server.backend)
    )

  test("theLagUrlReachesTheLagUseCaseAndNotTheDetailOne") {
    val update =
      LagUpdate(Group, totalLag = Some(9L), pace = None, state = GroupState.Stable, memberCount = 1)

    resource(lag = List(update)).use { (server, stubs) =>
      for {
        response <- get(server, path("/consumer-groups/lag"))
        asked <- stubs.detail.asked.get
        body = response.body.getOrElse(fail(s"the lag poll failed: ${response.body}"))
        json = parse(body).getOrElse(fail(s"the lag poll did not answer JSON: $body"))
      } yield {
        assertEquals(response.code, StatusCode.Ok)

        // The shape of a lag delta, which a group detail does not have. `token` is the marker: the
        // detail document has no field by that name, so a body carrying one came from the lag route.
        assert(
          json.hcursor.downField("token").succeeded,
          clue = s"expected a lag delta with a resync token, got $body"
        )
        assertEquals(
          json.hcursor.downField("changed").downArray.get[String]("groupId").toOption,
          Some(Group.value)
        )

        // The load-bearing half. Reaching the detail route at all means the route order regressed.
        assertEquals(
          asked,
          List.empty[GroupId],
          clue = "the detail use case was asked about a group; the lag route no longer claims /lag"
        )
      }
    }
  }

  test("aGroupWhoseIdIsLiterallyLagIsStillUnreachableAndThatIsTheAcceptedCost") {
    // Stated rather than left implicit: a real group called `lag` cannot be opened through this API,
    // because its URL is the poll endpoint's. That is the trade the ordering makes, and it is the right
    // way round — a lag column that silently stops is invisible, and a group that will not open is not.
    resource().use { (server, stubs) =>
      for {
        _ <- get(server, path("/consumer-groups/lag"))
        asked <- stubs.detail.asked.get
      } yield assertEquals(asked, List.empty[GroupId])
    }
  }

  test("anOrdinaryGroupIdStillReachesTheDetailRoute") {
    // The other half of the same fact: the ordering must not have swallowed every detail request.
    resource().use { (server, stubs) =>
      for {
        response <- get(server, path(s"/consumer-groups/${Group.value}"))
        asked <- stubs.detail.asked.get
      } yield {
        assertEquals(response.code, StatusCode.Ok)
        assertEquals(asked, List(Group))
      }
    }
  }

  test("anUnknownClusterIs404AndNotAnEmptyPage") {
    resource().use { (server, _) =>
      val requestPath = "/internal/v1/clusters/nowhere/consumer-groups"
      for {
        principal <- token(requestPath)
        response <- basicRequest
          .get(uri"${uri(requestPath)}")
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, principal.value)
          .send(server.backend)
      } yield {
        assertEquals(response.code, StatusCode.NotFound)
        assert(
          response.body.swap.getOrElse("").contains("KUI-CLUSTER-NOT-FOUND"),
          clue = s"expected the cluster-not-found envelope, got ${response.body}"
        )
      }
    }
  }

  test("aListReadFromADeadClusterIsMarkedStaleOnTheWire") {
    // The defect this replaces: the list answered a bare 200 carrying the rows of the last successful
    // scrape, so a browser had no way to know that the lag figures in front of an operator had stopped
    // moving because the broker was gone rather than because the consumers had caught up. Lag is the
    // worst field in the product to freeze silently — a number that stops changing reads as health.
    val broker = InfrastructureError.Unreachable("kafka", "connection refused")

    resource(
      groups = List(summary(Group, lag = Some(9L))),
      freshness = SnapshotFreshness.Stale(At, broker)
    ).use { (server, _) =>
      for {
        response <- get(server, path("/consumer-groups"))
        body = response.body.getOrElse(fail(s"the list failed: ${response.body}"))
        json = parse(body).getOrElse(fail(s"the list did not answer JSON: $body"))
        groups = json.hcursor.downField("groups")
      } yield {
        assertEquals(response.code, StatusCode.Ok)
        assertEquals(
          groups.get[String]("status").toOption,
          Some("stale"),
          clue = s"the rows are from before the broker died and must say so, got $body"
        )
        assertEquals(groups.get[String]("reason").toOption, Some("UPSTREAM_UNAVAILABLE"))
        assertEquals(groups.get[String]("fetchedAt").toOption, Some("2026-09-04T09:00:00.000Z"))

        // The rows are still there. A stale section that dropped its data would be a blank table,
        // which is a different lie from the one being fixed.
        assertEquals(
          groups.downField("data").downField("items").downArray.get[String]("groupId").toOption,
          Some(Group.value)
        )
      }
    }
  }

  test("aListReadFromAHealthyClusterIsMarkedFreshOnTheWire") {
    // The control. Without it, "always stale" would pass the assertion above.
    resource(groups = List(summary(Group, lag = Some(9L)))).use { (server, _) =>
      for {
        response <- get(server, path("/consumer-groups"))
        body = response.body.getOrElse(fail(s"the list failed: ${response.body}"))
        json = parse(body).getOrElse(fail(s"the list did not answer JSON: $body"))
      } yield assertEquals(json.hcursor.downField("groups").get[String]("status").toOption, Some("ok"))
    }
  }

  test("aRequestWithNoPrincipalIsRefusedBeforeAnyUseCaseRuns") {
    resource().use { (server, stubs) =>
      for {
        response <- basicRequest
          .get(uri"${uri(path(s"/consumer-groups/${Group.value}"))}")
          .send(server.backend)
        asked <- stubs.detail.asked.get
      } yield {
        assertEquals(response.code, StatusCode.Unauthorized)
        assertEquals(asked, List.empty[GroupId], clue = "the use case ran for an unauthenticated request")
      }
    }
  }

  test("topicConsumersRendersAtomicSubscriptionsFromUseCaseWithoutReadingGroupSnapshots") {
    val sub = kui.consumer.domain.TopicSubscription(
      topic = Topic,
      partitions = List(
        kui.consumer.domain.PartitionState(
          partition = kui.kernel.PartitionId.unsafe(0),
          committed = Some(kui.kernel.Offset.unsafe(90L)),
          begin = Some(kui.kernel.Offset.unsafe(0L)),
          end = Some(kui.kernel.Offset.unsafe(100L)),
          memberId = Some("m-1"),
          host = Some("10.0.0.1"),
          lag = kui.consumer.domain.PartitionLag(Some(10L), Set.empty)
        ),
        kui.consumer.domain.PartitionState(
          partition = kui.kernel.PartitionId.unsafe(1),
          committed = Some(kui.kernel.Offset.unsafe(50L)),
          begin = Some(kui.kernel.Offset.unsafe(0L)),
          end = Some(kui.kernel.Offset.unsafe(65L)),
          memberId = Some("m-1"),
          host = Some("10.0.0.1"),
          lag = kui.consumer.domain.PartitionLag(Some(15L), Set.empty)
        )
      )
    )
    val view = kui.consumer.application.TopicConsumersView(
      topic = Topic,
      groups = List(summary(Group, lag = Some(999L))),
      freshness = Fresh,
      computedAt = At,
      subscriptions = Map(Group -> sub)
    )
    // A snapshots instance that fails if touched proves the route never performs a second snapshot read.
    val explodingSnapshots = new kui.consumer.application.GroupSnapshots[IO] {
      def of(cluster: kui.kernel.ClusterId) =
        IO.raiseError(new AssertionError("ConsumerRoutes.topicConsumers must not read GroupSnapshots"))
      def all = IO.pure(Nil)
      def previousOf(cluster: kui.kernel.ClusterId) = IO.pure(None)
      def requestRefresh(cluster: kui.kernel.ClusterId) = IO.pure(false)
      def invalidate(cluster: kui.kernel.ClusterId, reason: String) = IO.unit
    }

    resource(forTopic = view, snapshots = explodingSnapshots).use { (server, _) =>
      for {
        response <- get(server, path(s"/topics/${Topic.value}/consumer-groups"))
        body = response.body.getOrElse(fail(s"topicConsumers failed: ${response.body}"))
        json = parse(body).getOrElse(fail(s"topicConsumers did not return JSON: $body"))
        first = json.hcursor.downField("rows").downArray
      } yield {
        assertEquals(response.code, StatusCode.Ok)
        assertEquals(first.get[Long]("topicLag").toOption, Some(25L))
        assertEquals(first.get[Int]("partitions").toOption, Some(2))
      }
    }
  }

  test("guard-less ConsumerRoutes overload enforces CONSUMER_GROUP:VIEW visibility from SecuredRoutes") {
    import cats.effect.kernel.Ref
    import org.typelevel.otel4s.metrics.MeterProvider
    import sttp.client4.impl.cats.implicits.*
    import sttp.client4.testing.BackendStub
    import sttp.tapir.server.stub4.TapirStubInterpreter

    import kui.consumer.application.{GroupListUseCase, GroupSnapshot, TopicConsumersView}
    import kui.consumer.domain.TopicSubscription
    import kui.http.principal.{PrincipalVerification, RbacGuard}
    import kui.kernel.RoleName
    import kui.observability.Telemetry
    import kui.security.rbac.*
    import kui.testkit.fakes.FakeStructuredLogger

    val reader = RoleName.unsafe("reader")
    val hiddenGroup = GroupId.unsafe("payroll-nightly")
    val policy = RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.ConsumerGroup,
              Some(ResourcePattern.compile("order-.*").getOrElse(fail("invalid regex"))),
              Set(Action.ConsumerGroupView)
            ),
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile(".*").getOrElse(fail("invalid regex"))),
              Set(Action.TopicView)
            )
          )
        )
      ),
      defaultRole = None
    )
    val held = GroupSnapshot(
      version = 1L,
      summaries = Vector(summary(Group, lag = Some(9L)), summary(hiddenGroup, lag = Some(5_000L))),
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = At
    )
    val sub = TopicSubscription(topic = Topic, partitions = Nil)
    val topicView = TopicConsumersView(
      topic = Topic,
      groups = List(summary(Group, lag = Some(9L)), summary(hiddenGroup, lag = Some(5_000L))),
      freshness = Fresh,
      computedAt = At,
      subscriptions = Map(Group -> sub, hiddenGroup -> sub)
    )
    val lagUpdates = List(
      LagUpdate(Group, totalLag = Some(9L), pace = None, state = GroupState.Stable, memberCount = 1),
      LagUpdate(hiddenGroup, totalLag = Some(5_000L), pace = None, state = GroupState.Stable, memberCount = 1)
    )

    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.consumer")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- ConsumerApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      asked <- Ref.of[IO, List[GroupId]](Nil)
      snapshots = new StubSnapshots(held)
      guard = RbacGuard.fromPolicy[IO](policy, _ => ClusterFlags.Writable, logger)
      secured = ConsumerApi.Securing[IO](codec, rejections, logger, guard)
      // Built through the 6-arg overload without passing `guard` a second time.
      routes = ConsumerRoutes[IO](
        GroupListUseCase.make[IO](snapshots),
        new StubDetail(detailView(Group), asked),
        new StubLag(lagView(lagUpdates, gone = List(Group, hiddenGroup))),
        new StubForTopic(topicView),
        snapshots,
        secured
      )
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      listPath = path("/consumer-groups")
      lagPath = path("/consumer-groups/lag")
      topicPath = path(s"/topics/${Topic.value}/consumer-groups")
      listToken <- token(listPath, roles = Set(reader))
      lagToken <- token(lagPath, roles = Set(reader))
      topicToken <- token(topicPath, roles = Set(reader))
      listResp <- basicRequest
        .get(uri"${uri(listPath)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, listToken.value)
        .response(asStringAlways)
        .send(backend)
      lagResp <- basicRequest
        .get(uri"${uri(lagPath)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, lagToken.value)
        .response(asStringAlways)
        .send(backend)
      topicResp <- basicRequest
        .get(uri"${uri(topicPath)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, topicToken.value)
        .response(asStringAlways)
        .send(backend)
    } yield {
      assertEquals(listResp.code, StatusCode.Ok, listResp.body)
      assert(listResp.body.contains(Group.value), listResp.body)
      assert(!listResp.body.contains(hiddenGroup.value), s"hidden group leaked in list: ${listResp.body}")

      assertEquals(lagResp.code, StatusCode.Ok, lagResp.body)
      assert(lagResp.body.contains(Group.value), lagResp.body)
      assert(!lagResp.body.contains(hiddenGroup.value), s"hidden group leaked in lag: ${lagResp.body}")

      assertEquals(topicResp.code, StatusCode.Ok, topicResp.body)
      assert(topicResp.body.contains(Group.value), topicResp.body)
      assert(!topicResp.body.contains(hiddenGroup.value), s"hidden group leaked in topic: ${topicResp.body}")
    }
  }

  test("topicConsumers returns typed error envelope when snapshot freshness is Unavailable") {
    val brokerDown = InfrastructureError.Unreachable("kafka", "connection refused")
    val unavailableView = kui.consumer.application.TopicConsumersView(
      topic = Topic,
      groups = Nil,
      freshness = SnapshotFreshness.Unavailable(brokerDown),
      computedAt = At
    )

    resource(forTopic = unavailableView).use { (server, _) =>
      for {
        response <- get(server, path(s"/topics/${Topic.value}/consumer-groups"))
        rawBody = response.body.swap.getOrElse(fail(s"expected error response, got ${response.body}"))
        json = parse(rawBody).getOrElse(fail(s"error body was not JSON: $rawBody"))
      } yield {
        assertEquals(response.code, StatusCode.ServiceUnavailable)
        assertEquals(json.hcursor.get[String]("code"), Right("KUI-UPSTREAM-UNAVAILABLE"))
      }
    }
  }

  test("topicConsumers preserves 200 OK for Fresh empty rows and Stale cached rows") {
    val brokerDown = InfrastructureError.Unreachable("kafka", "connection refused")
    val freshEmpty = kui.consumer.application.TopicConsumersView(
      topic = Topic,
      groups = Nil,
      freshness = Fresh,
      computedAt = At
    )
    val staleCached = kui.consumer.application.TopicConsumersView(
      topic = Topic,
      groups = List(summary(Group, lag = Some(42L))),
      freshness = SnapshotFreshness.Stale(At, brokerDown),
      computedAt = At
    )

    for {
      freshRes <- resource(forTopic = freshEmpty).use { (server, _) =>
        get(server, path(s"/topics/${Topic.value}/consumer-groups"))
      }
      staleRes <- resource(forTopic = staleCached).use { (server, _) =>
        get(server, path(s"/topics/${Topic.value}/consumer-groups"))
      }
    } yield {
      assertEquals(freshRes.code, StatusCode.Ok)
      val freshJson = parse(freshRes.body.getOrElse(fail(s"fresh failed: ${freshRes.body}")))
        .getOrElse(fail("invalid JSON"))
      assertEquals(freshJson.hcursor.downField("rows").as[List[io.circe.Json]], Right(Nil))

      assertEquals(staleRes.code, StatusCode.Ok)
      val staleJson = parse(staleRes.body.getOrElse(fail(s"stale failed: ${staleRes.body}")))
        .getOrElse(fail("invalid JSON"))
      assertEquals(
        staleJson.hcursor.downField("rows").downArray.downField("group").get[String]("groupId"),
        Right(Group.value)
      )
    }
  }

  test(
    "invalid direction, group, and topic parameters blame their wire parameter names in 400 KUI-VALIDATION"
  ) {
    resource().use { (server, _) =>
      for {
        badDirection <- get(server, path("/consumer-groups?sort=lag&direction=UP"))
        badGroup <- get(server, path("/consumer-groups/lag?group="))
        badTopic <- get(server, path("/topics/../consumer-groups"))
      } yield {
        val dirJson = parse(badDirection.body.swap.getOrElse(fail(s"expected 400, got ${badDirection.body}")))
          .getOrElse(fail("direction error was not JSON"))
        assertEquals(badDirection.code, StatusCode.BadRequest)
        assertEquals(dirJson.hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(
          dirJson.hcursor.downField("details").downArray.get[String]("field"),
          Right("direction")
        )
        assertEquals(
          dirJson.hcursor.downField("details").downArray.get[List[String]]("restrictions"),
          Right(List("direction must be 'asc' or 'desc', got 'UP'"))
        )

        val groupJson = parse(badGroup.body.swap.getOrElse(fail(s"expected 400, got ${badGroup.body}")))
          .getOrElse(fail("group error was not JSON"))
        assertEquals(badGroup.code, StatusCode.BadRequest)
        assertEquals(groupJson.hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(
          groupJson.hcursor.downField("details").downArray.get[String]("field"),
          Right("group")
        )

        val topicJson = parse(badTopic.body.swap.getOrElse(fail(s"expected 400, got ${badTopic.body}")))
          .getOrElse(fail("topic error was not JSON"))
        assertEquals(badTopic.code, StatusCode.BadRequest)
        assertEquals(topicJson.hcursor.get[String]("code"), Right("KUI-VALIDATION"))
        assertEquals(
          topicJson.hcursor.downField("details").downArray.get[String]("field"),
          Right("topic")
        )
      }
    }
  }
}
