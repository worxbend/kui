package kui.consumer.api

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import io.circe.Json
import io.circe.parser.parse
import sttp.client4.*

import kui.consumer.application.{
  GroupListUseCase,
  GroupSnapshot,
  LagPollUseCase,
  LagUpdate,
  TopicConsumersView
}
import kui.consumer.domain.TopicSubscription
import kui.kernel.group.GroupState
import kui.kernel.{GroupId, RoleName}
import kui.security.rbac.*
import kui.testkit.KuiIOSuite

/** The consumer service refusing on its own account.
  *
  * ==Why this suite exists at all==
  *
  * The gateway already checks permissions, on the same declaration this service reads, so it is fair to ask
  * what a second check buys. The answer is the case every request below constructs: a call that never went
  * through the gateway. A KUI service listens on its own port and trusts a signed principal; anything on the
  * same network that can reach that port and hold a signing key can call it. If the only check lived at the
  * edge, the consumer service would be open to whatever else runs beside it — which is precisely what ADR-021
  * says must not be true of any service.
  *
  * So every request here goes straight to this service's own routes, with a valid principal and no gateway
  * anywhere. That is the shape of the attack the second check exists for, and it is the only shape in which
  * the second check can be observed at all.
  */
final class ServiceRbacGuardSuite extends KuiIOSuite {

  import ConsumerTestServer.*

  private val reader: RoleName = RoleName.unsafe("reader")

  /** A policy granting `reader` the named actions over groups matching `pattern`, on this cluster only. */
  private def policy(pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.ConsumerGroup,
              Some(ResourcePattern.compile(pattern).getOrElse(fail(s"'$pattern' does not compile"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  /** [[policy]] plus `TOPIC:VIEW` on every topic — what a topic's Consumers tab needs to be reachable at all,
    * so that what is left to decide is which of the groups reading it the caller may see.
    */
  private def withTopicView(base: RbacPolicy): RbacPolicy =
    base.copy(roles =
      base.roles.map(role =>
        role.copy(permissions =
          role.permissions :+ RbacPolicy.permission(
            Resource.Topic,
            Some(ResourcePattern.compile(".*").getOrElse(fail("'.*' does not compile"))),
            Set(Action.TopicView)
          )
        )
      )
    )

  private def get(
      server: ConsumerTestServer,
      at: String,
      roles: Set[RoleName]
  ): IO[Response[Either[String, String]]] =
    token(at, roles = roles).flatMap(principal =>
      basicRequest
        .get(uri"${uri(at)}")
        .header(kui.contracts.KuiEndpoint.PrincipalHeader, principal.value)
        .send(server.backend)
    )

  test("a group the caller's pattern does not match is refused by the service itself") {
    resource(rbac = policy("order-.*", Action.ConsumerGroupView)).use { (server, _) =>
      get(server, path("/consumer-groups/payroll-nightly"), Set(reader)).map { response =>
        val body = response.body.fold(identity, identity)
        assertEquals(response.code.code, 403, body)
        assert(body.contains("KUI-FORBIDDEN"), body)
        // The refusal says nothing about which pattern was checked; a caller learns that they may not,
        // not what the rule is.
        assert(!body.contains("order-"), s"the refusal leaked the pattern: $body")
      }
    }
  }

  test("a group the caller's pattern does match is served") {
    resource(rbac = policy("order-.*", Action.ConsumerGroupView)).use { (server, _) =>
      get(server, path(s"/consumer-groups/${Group.value}"), Set(reader)).map { response =>
        assertEquals(response.code.code, 200, response.body.fold(identity, identity))
      }
    }
  }

  test("a valid principal holding no role at all is refused, however it reached this port") {
    resource(rbac = policy("order-.*", Action.ConsumerGroupView)).use { (server, _) =>
      get(server, path(s"/consumer-groups/${Group.value}"), Set.empty).map { response =>
        assertEquals(response.code.code, 403, response.body.fold(identity, identity))
      }
    }
  }

  // ------------------------------------------------------------------------------- visibility (ADR-021)

  /** The group the `order-.*` role does not cover, and which the direct GET above already refuses. */
  private val PayrollNightly: GroupId = GroupId.unsafe("payroll-nightly")
  private val OrderAudit: GroupId = GroupId.unsafe("order-audit")

  /** Two groups the role covers and one it does not, each in a different state, so a state count that
    * included the hidden one would show a state the caller's rows do not have.
    */
  private val held: GroupSnapshot =
    GroupSnapshot(
      version = 1L,
      summaries = Vector(
        summary(Group, lag = Some(9L)),
        summary(OrderAudit, lag = Some(1L)).copy(state = GroupState.Empty, memberCount = 0),
        summary(PayrollNightly, lag = Some(5_000L)).copy(state = GroupState.PreparingRebalance)
      ),
      groups = Map.empty,
      paceSamples = Map.empty,
      incompleteCoordinators = 0,
      takenAt = At
    )

  private def json(response: Response[Either[String, String]]): Json = {
    val body = response.body.fold(identity, identity)
    assertEquals(response.code.code, 200, body)
    parse(body).fold(failure => fail(s"the response is not JSON: ${failure.message}"), identity)
  }

  private def strings(json: Json, path: String*)(field: Json => Option[Json]): List[String] =
    path
      .foldLeft(Option(json))((current, key) => current.flatMap(_.hcursor.downField(key).focus))
      .flatMap(_.asArray)
      .map(_.toList.flatMap(row => field(row).flatMap(_.asString)))
      .getOrElse(fail(s"no array at ${path.mkString(".")} in $json"))

  test("a list endpoint is reachable by anyone who may reach the cluster, and filters instead of refusing") {
    // ADR-021's rule: a 403 on a list would tell a caller that groups they may not see exist — and so would
    // a row, or a page total that counted it.
    val snapshots = new StubSnapshots(held)
    resource(
      rbac = policy("order-.*", Action.ConsumerGroupView),
      snapshots = snapshots,
      list = Some(GroupListUseCase.make[IO](snapshots))
    ).use { (server, _) =>
      for {
        listed <- get(server, path("/consumer-groups"), Set(reader))
        // Searching for it by name must not find it either: global search reads this list.
        searched <- get(server, path("/consumer-groups?q=payroll"), Set(reader))
      } yield {
        val page = json(listed)
        assertEquals(
          strings(page, "groups", "data", "items")(_.hcursor.downField("groupId").focus),
          List(OrderAudit.value, Group.value)
        )
        assertEquals(
          page.hcursor.downField("groups").downField("data").downField("page").get[Long]("totalItems"),
          Right(2L)
        )
        assert(!page.noSpaces.contains(PayrollNightly.value), s"a hidden group leaked into the list: $page")

        val found = json(searched)
        assertEquals(strings(found, "groups", "data", "items")(_.hcursor.downField("groupId").focus), Nil)
        assertEquals(
          found.hcursor.downField("groups").downField("data").downField("page").get[Long]("totalItems"),
          Right(0L)
        )
      }
    }
  }

  test("a list with no roles configured still holds every group") {
    val snapshots = new StubSnapshots(held)
    resource(snapshots = snapshots, list = Some(GroupListUseCase.make[IO](snapshots))).use { (server, _) =>
      get(server, path("/consumer-groups"), Set.empty).map { response =>
        val page = json(response)
        assertEquals(
          strings(page, "groups", "data", "items")(_.hcursor.downField("groupId").focus),
          List(OrderAudit.value, Group.value, PayrollNightly.value)
        )
        assertEquals(
          page.hcursor.downField("groups").downField("data").downField("page").get[Long]("totalItems"),
          Right(3L)
        )
      }
    }
  }

  test("a list implementation that ignores the predicate still cannot hand a hidden row to the caller") {
    // The route's backstop. A `GroupListUseCase` that predates the visibility overload shows everything;
    // the route drops the hidden rows from whatever page it is given.
    resource(
      groups = List(summary(Group, lag = Some(9L)), summary(PayrollNightly, lag = Some(1L))),
      rbac = policy("order-.*", Action.ConsumerGroupView)
    ).use { (server, _) =>
      get(server, path("/consumer-groups"), Set(reader)).map { response =>
        val page = json(response)
        assertEquals(
          strings(page, "groups", "data", "items")(_.hcursor.downField("groupId").focus),
          List(Group.value)
        )
      }
    }
  }

  test("the lag poll neither updates nor retires a group the caller may not see") {
    def update(group: GroupId): LagUpdate =
      LagUpdate(group, totalLag = Some(1L), pace = None, state = GroupState.Stable, memberCount = 1)

    resource(
      lag = List(update(Group), update(PayrollNightly)),
      gone = List(OrderAudit, PayrollNightly),
      rbac = policy("order-.*", Action.ConsumerGroupView)
    ).use { (server, _) =>
      get(server, path("/consumer-groups/lag"), Set(reader)).map { response =>
        val delta = json(response)
        assertEquals(strings(delta, "changed")(_.hcursor.downField("groupId").focus), List(Group.value))
        assertEquals(strings(delta, "gone")(Some(_)), List(OrderAudit.value))
        assert(delta.hcursor.downField("token").succeeded, s"the poll lost its token: $delta")
        assert(!delta.noSpaces.contains(PayrollNightly.value), s"a hidden group leaked into the poll: $delta")
      }
    }
  }

  test("a lag poll naming only hidden groups learns nothing, and is not widened to the whole cluster") {
    // Run through the real use case, whose empty group set means "every group": narrowing the request to
    // the visible groups before polling would turn this request into a poll of the entire cluster.
    val snapshots = new StubSnapshots(held)
    val poll = LagPollUseCase.make[IO](snapshots, 30.seconds, IO.pure(None))

    resource(
      rbac = policy("order-.*", Action.ConsumerGroupView),
      snapshots = snapshots,
      lagPoll = Some(poll)
    ).use { (server, _) =>
      for {
        named <- get(server, path(s"/consumer-groups/lag?group=${PayrollNightly.value}"), Set(reader))
        everything <- get(server, path("/consumer-groups/lag"), Set(reader))
      } yield {
        val delta = json(named)
        assertEquals(strings(delta, "changed")(_.hcursor.downField("groupId").focus), Nil)
        assertEquals(strings(delta, "gone")(Some(_)), Nil)
        assert(delta.hcursor.downField("token").succeeded, s"the poll lost its token: $delta")

        assertEquals(
          strings(json(everything), "changed")(_.hcursor.downField("groupId").focus),
          List(OrderAudit.value, Group.value)
        )
      }
    }
  }

  test("a topic's consumers are only the groups the caller may see") {
    def subscription: TopicSubscription = TopicSubscription(topic = Topic, partitions = Nil)

    val view = TopicConsumersView(
      topic = Topic,
      groups = List(summary(Group, lag = Some(9L)), summary(PayrollNightly, lag = Some(5_000L))),
      freshness = Fresh,
      computedAt = At,
      subscriptions = Map(Group -> subscription, PayrollNightly -> subscription)
    )

    resource(forTopic = view, rbac = withTopicView(policy("order-.*", Action.ConsumerGroupView))).use {
      (server, _) =>
        get(server, path(s"/topics/${Topic.value}/consumer-groups"), Set(reader)).map { response =>
          val rows = json(response)
          assertEquals(
            strings(rows, "rows")(_.hcursor.downField("group").downField("groupId").focus),
            List(Group.value)
          )
          assert(!rows.noSpaces.contains(PayrollNightly.value), s"a hidden group leaked into the tab: $rows")
        }
    }
  }

  test("the lag poll and a topic's consumers are unfiltered with no roles configured") {
    val update =
      LagUpdate(PayrollNightly, totalLag = Some(1L), pace = None, state = GroupState.Stable, memberCount = 1)
    val view = TopicConsumersView(Topic, List(summary(PayrollNightly, lag = Some(1L))), Fresh, At)

    resource(lag = List(update), gone = List(OrderAudit), forTopic = view).use { (server, _) =>
      for {
        polled <- get(server, path("/consumer-groups/lag"), Set.empty)
        consumers <- get(server, path(s"/topics/${Topic.value}/consumer-groups"), Set.empty)
      } yield {
        val delta = json(polled)
        assertEquals(
          strings(delta, "changed")(_.hcursor.downField("groupId").focus),
          List(PayrollNightly.value)
        )
        assertEquals(strings(delta, "gone")(Some(_)), List(OrderAudit.value))
        assertEquals(
          strings(json(consumers), "rows")(_.hcursor.downField("group").downField("groupId").focus),
          List(PayrollNightly.value)
        )
      }
    }
  }

  test("a deployment with no roles configured is unaffected") {
    resource().use { (server, _) =>
      get(server, path(s"/consumer-groups/${Group.value}"), Set.empty).map { response =>
        assertEquals(response.code.code, 200, response.body.fold(identity, identity))
      }
    }
  }
}
