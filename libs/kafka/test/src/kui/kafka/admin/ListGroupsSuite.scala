package kui.kafka.admin

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import org.apache.kafka.clients.admin.{
  Admin,
  GroupListing as KafkaGroupListing,
  ListGroupsOptions,
  ListGroupsResult
}
import org.apache.kafka.common.errors.{
  CoordinatorNotAvailableException,
  InvalidRequestException,
  UnsupportedVersionException
}
import org.apache.kafka.common.{GroupState as KafkaGroupState, GroupType, KafkaFuture}

import kui.kernel.cluster.{
  AdminTuning,
  BootstrapServers,
  ClientProperties,
  ClusterConnection,
  ClusterSecurity
}
import kui.kernel.error.ErrorCode
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FailingStructuredLogger

/** What `listGroups` does with what a cluster actually sends back.
  *
  * The interesting cases are all failure-shaped and none of them needs a broker: a coordinator that did not
  * answer, every coordinator failing, a broker too old for the state filter, and a share group that must not
  * appear in a consumer-group list. Arranging those on a live cluster means breaking one; arranging them here
  * means constructing a `ListGroupsResult`.
  */
final class ListGroupsSuite extends KuiIOSuite {

  private val connection: ClusterConnection = ClusterConnection(
    id = ClusterId.unsafe("prod"),
    bootstrapServers = BootstrapServers.unsafe("broker:9092"),
    security = ClusterSecurity.Plaintext,
    overrides = ClientProperties.empty,
    admin = AdminTuning.default
  )

  private def listing(id: String, state: KafkaGroupState, groupType: GroupType): KafkaGroupListing =
    new KafkaGroupListing(id, java.util.Optional.of(groupType), "consumer", java.util.Optional.of(state))

  /** `ListGroupsResult` partitions one collection into listings and failures, which is exactly the shape a
    * cluster with one unreachable coordinator produces.
    */
  private def result(entries: List[AnyRef]): ListGroupsResult = {
    // The constructor is package-private in kafka-clients: the client builds these, applications only read
    // them. Reaching it reflectively is confined to this one line, and it is what lets the partial-listing
    // and total-failure branches be tested at all without breaking a broker.
    val constructor = classOf[ListGroupsResult].getDeclaredConstructors.head
    constructor.setAccessible(true)
    constructor
      .newInstance(KafkaFuture.completedFuture(entries.asJava))
      .asInstanceOf[ListGroupsResult]
  }

  private def admin(entries: List[AnyRef]) =
    StubAdmin { case "listGroups" => result(entries) }

  private def capturingAdmin(
      seenOptions: ConcurrentLinkedQueue[Set[KafkaGroupState]],
      onCall: ListGroupsOptions => ListGroupsResult
  ): Admin =
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[Admin]),
        new InvocationHandler {
          def invoke(proxy: Any, method: Method, args: Array[AnyRef] | Null): AnyRef =
            if method.getName == "listGroups" then {
              val options = args match {
                case nonNull: Array[AnyRef] if nonNull.nonEmpty => nonNull(0).asInstanceOf[ListGroupsOptions]
                case _ => new ListGroupsOptions()
              }
              seenOptions.add(options.groupStates().asScala.toSet)
              onCall(options)
            } else throw new AssertionError(s"this test's Admin does not answer ${method.getName}")
        }
      )
      .asInstanceOf[Admin]

  private def port(entries: List[AnyRef]) =
    KafkaGroupAdmin[IO](StubAdmin.pool(admin(entries)))

  private val stable = listing("orders", KafkaGroupState.STABLE, GroupType.CLASSIC)
  private val empty = listing("audit", KafkaGroupState.EMPTY, GroupType.CONSUMER)
  private val share = listing("share-thing", KafkaGroupState.STABLE, GroupType.SHARE)

  test("it lists the consumer groups and drops the share groups, counting them") {
    port(List(stable, empty, share)).listGroups(connection, Set.empty).map {
      case Right(listed) =>
        assertEquals(listed.groups.map(_.groupId.value), List("audit", "orders"))
        assertEquals(listed.nonConsumerGroups, 1)
        assert(listed.isComplete)
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("every listed id is a valid GroupId, and the legacy empty id is dropped, not fatal") {
    // `groupListing` used to wrap the broker's id with `GroupId.unsafe`. An id the kernel refuses then
    // reached the wire, the gateway's decoder rejected the whole response, and the consumer capability
    // went dark for every user because of one row.
    val long = listing("team.orders." + "x" * 288, KafkaGroupState.STABLE, GroupType.CONSUMER)
    val legacy = listing("", KafkaGroupState.EMPTY, GroupType.CLASSIC)

    port(List(stable, legacy, long)).listGroups(connection, Set.empty).map {
      case Right(listed) =>
        assertEquals(listed.groups.map(_.groupId.value), List("orders", "team.orders." + "x" * 288))
        listed.groups.foreach { group =>
          assert(GroupId.from(group.groupId.value).isRight, s"an unvalidated id was listed: ${group.groupId}")
        }
        assertEquals(listed.nonConsumerGroups, 0, "the empty id is a consumer group, not a share group")
        assert(listed.isComplete)
      case Left(error) => fail(s"one unaddressable id failed the whole listing: $error")
    }
  }

  test("a listing whose only group has the legacy empty id is an empty page, not a failure") {
    val legacy = listing("", KafkaGroupState.EMPTY, GroupType.CLASSIC)

    port(List(legacy)).listGroups(connection, Set.empty).map {
      case Right(listed) =>
        assertEquals(listed.groups, Nil)
        assert(listed.isComplete)
      case Left(error) => fail(s"expected an empty listing, got $error")
    }
  }

  test("an empty state set means every state") {
    port(List(stable, empty)).listGroups(connection, Set.empty).map {
      case Right(listed) => assertEquals(listed.groups.size, 2)
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("the in-memory filter narrows the result to the states asked for") {
    port(List(stable, empty)).listGroups(connection, Set(GroupState.Empty)).map {
      case Right(listed) => assertEquals(listed.groups.map(_.groupId.value), List("audit"))
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("a group whose state the broker did not report survives a state filter") {
    val silent = new KafkaGroupListing(
      "mystery",
      java.util.Optional.of(GroupType.CLASSIC),
      "consumer",
      java.util.Optional.empty()
    )

    port(List(stable, silent)).listGroups(connection, Set(GroupState.Empty)).map {
      case Right(listed) =>
        assertEquals(listed.groups.map(_.groupId.value), List("mystery"))
        assertEquals(listed.groups.head.state, GroupState.Unknown)
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("a broker that refuses the state filter is answered by filtering in memory instead") {
    for {
      pool <- StubAdmin.failingOnce(
        new UnsupportedVersionException("no state filter"),
        admin(List(stable, empty))
      )
      answer <- KafkaGroupAdmin[IO](pool).listGroups(connection, Set(GroupState.Empty))
    } yield answer match {
      case Right(listed) => assertEquals(listed.groups.map(_.groupId.value), List("audit"))
      case Left(error) => fail(s"expected the downgraded listing, got $error")
    }
  }

  test("one coordinator that did not answer is a skip, not a failure") {
    val entries = List[AnyRef](stable, new CoordinatorNotAvailableException("broker 3 is moving"))

    port(entries).listGroups(connection, Set.empty).map {
      case Right(listed) =>
        assertEquals(listed.groups.map(_.groupId.value), List("orders"))
        assertEquals(listed.coordinatorFailures.size, 1)
        assert(!listed.isComplete)
      case Left(error) => fail(s"expected a partial listing, got $error")
    }
  }

  test("every coordinator failing is a Left, because that is not an empty cluster") {
    val entries = List[AnyRef](new CoordinatorNotAvailableException("everything is moving"))

    port(entries).listGroups(connection, Set.empty).map {
      case Right(listed) => fail(s"expected a failure, got ${listed.groups.size} groups")
      case Left(error) => assertEquals(error.code, ErrorCode.UpstreamUnavailable)
    }
  }

  test("filtering by Set(GroupState.Unknown) omits broker state filter and filters in memory") {
    val unknown = listing("mystery", KafkaGroupState.UNKNOWN, GroupType.CLASSIC)
    val seen = new ConcurrentLinkedQueue[Set[KafkaGroupState]]()
    val stub = capturingAdmin(seen, _ => result(List(stable, empty, unknown)))

    KafkaGroupAdmin[IO](StubAdmin.pool(stub)).listGroups(connection, Set(GroupState.Unknown)).map {
      case Right(listed) =>
        assertEquals(seen.asScala.toList, List(Set.empty[KafkaGroupState]))
        assertEquals(listed.groups.map(_.groupId.value), List("mystery"))
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("filtering by Set(GroupState.Empty) includes KafkaGroupState.UNKNOWN in broker options") {
    val unknown = listing("mystery", KafkaGroupState.UNKNOWN, GroupType.CLASSIC)
    val seen = new ConcurrentLinkedQueue[Set[KafkaGroupState]]()
    val stub = capturingAdmin(
      seen,
      options => {
        val requested = options.groupStates().asScala.toSet
        val matched = List(stable, empty, unknown).filter(g =>
          requested.isEmpty || g.groupState.map(requested.contains).orElse(false)
        )
        result(matched)
      }
    )

    KafkaGroupAdmin[IO](StubAdmin.pool(stub)).listGroups(connection, Set(GroupState.Empty)).map {
      case Right(listed) =>
        assertEquals(
          seen.asScala.toList,
          List(Set(KafkaGroupState.EMPTY, KafkaGroupState.UNKNOWN))
        )
        assertEquals(listed.groups.map(_.groupId.value), List("audit", "mystery"))
      case Left(error) => fail(s"expected a listing, got $error")
    }
  }

  test("filtering by Set(GroupState.Stable, GroupState.Unknown) omits broker state filter") {
    val unknown = listing("mystery", KafkaGroupState.UNKNOWN, GroupType.CLASSIC)
    val seen = new ConcurrentLinkedQueue[Set[KafkaGroupState]]()
    val stub = capturingAdmin(seen, _ => result(List(stable, empty, unknown)))

    KafkaGroupAdmin[IO](StubAdmin.pool(stub))
      .listGroups(connection, Set(GroupState.Stable, GroupState.Unknown))
      .map {
        case Right(listed) =>
          assertEquals(seen.asScala.toList, List(Set.empty[KafkaGroupState]))
          assertEquals(listed.groups.map(_.groupId.value), List("mystery", "orders"))
        case Left(error) => fail(s"expected a listing, got $error")
      }
  }

  test("a broker rejecting UNKNOWN in groupStates cleanly downgrades to unfiltered in-memory filtering") {
    val unknown = listing("mystery", KafkaGroupState.UNKNOWN, GroupType.CLASSIC)
    val seen = new ConcurrentLinkedQueue[Set[KafkaGroupState]]()
    val stub = capturingAdmin(
      seen,
      options => {
        val requested = options.groupStates().asScala.toSet
        if requested.contains(KafkaGroupState.UNKNOWN) then
          result(List(new InvalidRequestException("UNKNOWN is not a valid group state filter")))
        else result(List(stable, empty, unknown))
      }
    )

    KafkaGroupAdmin[IO](StubAdmin.pool(stub)).listGroups(connection, Set(GroupState.Empty)).map {
      case Right(listed) =>
        assertEquals(
          seen.asScala.toList,
          List(Set(KafkaGroupState.EMPTY, KafkaGroupState.UNKNOWN), Set.empty[KafkaGroupState])
        )
        assertEquals(listed.groups.map(_.groupId.value), List("audit", "mystery"))
      case Left(error) => fail(s"expected downgraded listing, got $error")
    }
  }

  test("single-pass listing handles mixed consumer, non-consumer, legacy empty, and state-filtered groups") {
    val zeta = listing("zeta", KafkaGroupState.STABLE, GroupType.CONSUMER)
    val alpha = listing("alpha", KafkaGroupState.STABLE, GroupType.CLASSIC)
    val legacy = listing("", KafkaGroupState.STABLE, GroupType.CLASSIC)
    val share1 = listing("share-a", KafkaGroupState.STABLE, GroupType.SHARE)
    val share2 = listing("share-b", KafkaGroupState.EMPTY, GroupType.SHARE)

    port(List(zeta, share1, legacy, empty, alpha, share2))
      .listGroups(connection, Set(GroupState.Stable))
      .map {
        case Right(listed) =>
          assertEquals(listed.groups.map(_.groupId.value), List("alpha", "zeta"))
          assertEquals(listed.nonConsumerGroups, 2)
          assert(listed.isComplete)
        case Left(error) => fail(s"expected a listing, got $error")
      }
  }

  test("listGroups survives a failing logger on both normal and filter-downgrade paths") {
    val failingLog = new FailingStructuredLogger[IO](new IllegalStateException("appender down"))

    for {
      normal <- KafkaGroupAdmin[IO](StubAdmin.pool(admin(List(stable, empty))), Some(failingLog))
        .listGroups(connection, Set.empty)
      downgradePool <- StubAdmin.failingOnce(
        new UnsupportedVersionException("no state filter"),
        admin(List(stable, empty))
      )
      downgraded <- KafkaGroupAdmin[IO](downgradePool, Some(failingLog))
        .listGroups(connection, Set(GroupState.Empty))
    } yield {
      assertEquals(normal.map(_.groups.map(_.groupId.value)), Right(List("audit", "orders")))
      assertEquals(downgraded.map(_.groups.map(_.groupId.value)), Right(List("audit")))
    }
  }
}
