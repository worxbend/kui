package kui.contracts.rbac

import munit.FunSuite
import sttp.tapir.*

import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind}

/** The shared half of authorization: an endpoint's declaration, and the decision taken from it.
  *
  * Everything here is pure, which is the point — the gateway, every service and the browser reach the same
  * verdicts because they call these two functions, so the cases that matter are worth pinning down once,
  * here, rather than three times over HTTP.
  */
final class EndpointDecisionSuite extends FunSuite {

  private val cluster = ClusterId.unsafe("local")

  private val readTopic: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
    KuiEndpoint.internal.get
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" / path[String]("topicName"))
      .name("topic.get")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "topic.get",
          ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicView)
        )
      )

  private val createTopic: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
    KuiEndpoint.internal.post
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .name("topic.create")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "topic.create",
          ResourceRequirement.inBody(Resource.Topic, "name", Action.TopicCreate)
        )
      )

  private val undeclared: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
    KuiEndpoint.internal.get.in("internal" / "v1" / "clusters").name("cluster.list")

  private def principal(roles: String*): Principal =
    Principal(UserName.unsafe("ada"), roles.map(RoleName.unsafe).toSet, PrincipalKind.Session)

  private def policyGranting(pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("reader"),
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              actions.head.resource,
              Some(ResourcePattern.compile(pattern).getOrElse(fail(s"'$pattern' does not compile"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  // -- reading the resource's name out of a request -----------------------------------------------

  test("a path parameter is read from the end of the request, so the gateway's prefix does not matter") {
    // The endpoint says /internal/v1/...; the gateway serves the same call under /api/v1/...
    val fromGateway = List("api", "v1", "clusters", "local", "topics", "payments.orders")
    val fromService = List("internal", "v1", "clusters", "local", "topics", "payments.orders")

    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "topicName", fromGateway),
      Some("payments.orders")
    )
    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "topicName", fromService),
      Some("payments.orders")
    )
  }

  test("a base path in front of the public prefix does not shift the parameter either") {
    val behindABasePath = List("kui", "api", "v1", "clusters", "local", "topics", "payments.orders")

    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "topicName", behindABasePath),
      Some("payments.orders")
    )
  }

  test("a request shorter than the endpoint's own path yields no name, and never a wrong one") {
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", List("topics")), None)
  }

  test("a short request that would still index into something yields no name rather than the wrong one") {
    // The alignment is from the end, so a request one segment short slides every parameter left by one.
    // `readTopic` declares six slots and this request carries five; aligning them anyway would read the
    // topic name out of the slot the *cluster* id is in and authorize a call about `local` against a
    // pattern for a topic. `None` is the only safe answer, and the caller treats it as a refusal.
    val short = List("v1", "clusters", "local", "topics", "orders")

    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", short), None)
    assertEquals(EndpointAuthorization.pathValue(readTopic, "clusterId", short), None)
  }

  // -- the decision -------------------------------------------------------------------------------

  test("an endpoint with no declaration cannot be authorized, and says so rather than allowing") {
    val outcome = EndpointDecision.decide(
      RbacPolicy.Disabled,
      Principal.Anonymous,
      ClusterFlags.Writable,
      undeclared,
      Some(cluster),
      List("api", "v1", "clusters")
    )

    assert(outcome.isLeft, s"an undeclared endpoint must not be decidable, got $outcome")
  }

  test("the name the decision is taken over is the one in the path, not any other topic") {
    val policy = policyGranting("payments\\..*", Action.TopicView)

    def verdict(topic: String): Decision =
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          readTopic,
          Some(cluster),
          List("api", "v1", "clusters", "local", "topics", topic)
        )
        .getOrElse(fail("the request is decidable"))

    assertEquals(verdict("payments.orders"), Decision.Allowed)
    assertEquals(
      verdict("secrets"),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("secrets"), Set(Action.TopicView)))
    )
  }

  test("a principal with no role for the cluster is refused before the resource is considered") {
    val policy = policyGranting("payments\\..*", Action.TopicView)

    val outcome = EndpointDecision.decide(
      policy,
      principal("someone-else"),
      ClusterFlags.Writable,
      readTopic,
      Some(cluster),
      List("api", "v1", "clusters", "local", "topics", "payments.orders")
    )

    assertEquals(outcome, Right(Decision.Denied(DenialReason.NoClusterAccess(cluster))))
  }

  // -- the resource whose name is only in the body ------------------------------------------------

  test("a body-named create is allowed when the caller may create some topic") {
    val policy = policyGranting("payments\\..*", Action.TopicCreate)

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        createTopic,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics")
      ),
      Right(Decision.Allowed)
    )
  }

  test("a body-named create is refused when the caller may create no topic at all") {
    val policy = policyGranting("payments\\..*", Action.TopicView)

    val outcome = EndpointDecision.decide(
      policy,
      principal("reader"),
      ClusterFlags.Writable,
      createTopic,
      Some(cluster),
      List("api", "v1", "clusters", "local", "topics")
    )

    assertEquals(
      outcome,
      Right(Decision.Denied(DenialReason.MissingActions(Resource.Topic, None, Set(Action.TopicCreate))))
    )
  }

  test("a read-only cluster refuses a body-named create even with every permission and no RBAC") {
    val outcome = EndpointDecision.decide(
      RbacPolicy.Disabled,
      Principal.Anonymous,
      ClusterFlags(readOnly = true),
      createTopic,
      Some(cluster),
      List("api", "v1", "clusters", "local", "topics")
    )

    assertEquals(
      outcome,
      Right(Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicCreate))))
    )
  }

  test("a read-only cluster still serves a read") {
    assertEquals(
      EndpointDecision.decide(
        RbacPolicy.Disabled,
        Principal.Anonymous,
        ClusterFlags(readOnly = true),
        readTopic,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics", "payments.orders")
      ),
      Right(Decision.Allowed)
    )
  }

  test("a list endpoint declares cluster scope, which is a declaration and not an absence") {
    val list =
      undeclared.attribute(EndpointAuthorization.Key, EndpointAuthorization.clusterScoped("topic.list"))

    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        list,
        Some(cluster),
        List("api", "v1", "clusters")
      ),
      Right(Decision.Allowed)
    )
  }

  // -- exact body-named resource decisions --------------------------------------------------------

  test("decideWithBody enforces exact pattern matching on RequestBody resource names") {
    val policy = policyGranting("payments\\..*", Action.TopicCreate)
    val segments = List("internal", "v1", "clusters", "local", "topics")

    assertEquals(
      EndpointDecision.decideWithBody(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        createTopic,
        Some(cluster),
        segments,
        Map("name" -> List("payments.orders"))
      ),
      Right(Decision.Allowed)
    )

    assertEquals(
      EndpointDecision.decideWithBody(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        createTopic,
        Some(cluster),
        segments,
        Map("name" -> List("secrets.orders"))
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.Topic, Some("secrets.orders"), Set(Action.TopicCreate))
        )
      )
    )
  }

  test("decideWithBody fails closed when a declared RequestBody field is missing or empty") {
    val policy = policyGranting("payments\\..*", Action.TopicCreate)
    val segments = List("internal", "v1", "clusters", "local", "topics")

    val missing = EndpointDecision.decideWithBody(
      policy,
      principal("reader"),
      ClusterFlags.Writable,
      createTopic,
      Some(cluster),
      segments,
      Map.empty
    )
    val empty = EndpointDecision.decideWithBody(
      policy,
      principal("reader"),
      ClusterFlags.Writable,
      createTopic,
      Some(cluster),
      segments,
      Map("name" -> Nil)
    )

    assert(missing.isLeft, s"missing body field must fail closed, got $missing")
    assert(empty.isLeft, s"empty body field must fail closed, got $empty")
  }

  test("decideWithBody refuses altering body-named resources on a read-only cluster even with RBAC off") {
    val outcome = EndpointDecision.decideWithBody(
      RbacPolicy.Disabled,
      Principal.Anonymous,
      ClusterFlags(readOnly = true),
      createTopic,
      Some(cluster),
      List("internal", "v1", "clusters", "local", "topics"),
      Map("name" -> List("payments.orders"))
    )

    assertEquals(
      outcome,
      Right(Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicCreate))))
    )
  }

  test("a mixed path read + body alter endpoint returns ReadOnlyCluster before MissingActions") {
    val resend: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" /
            path[String]("topicName") / "messages" / "resend"
        )
        .name("message.resend")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization(
            "message.resend",
            List(
              ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicMessagesRead),
              ResourceRequirement.inBody(Resource.Topic, "targetTopic", Action.TopicMessagesProduce)
            )
          )
        )

    // The principal holds a role on the cluster, but does NOT have TopicMessagesRead on `secrets`.
    val policy = policyGranting("payments\\..*", Action.TopicMessagesRead)
    val segments = List("api", "v1", "clusters", "local", "topics", "secrets", "messages", "resend")

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags(readOnly = true),
        resend,
        Some(cluster),
        segments
      ),
      Right(Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicMessagesProduce))))
    )

    // Cluster gate still runs before the read-only gate when RBAC is enabled.
    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("outsider"),
        ClusterFlags(readOnly = true),
        resend,
        Some(cluster),
        segments
      ),
      Right(Decision.Denied(DenialReason.NoClusterAccess(cluster)))
    )
  }

  test("a mixed path alter + body alter endpoint reports the union of altering actions on read-only") {
    val move: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" /
            path[String]("topicName") / "move"
        )
        .name("topic.move")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization(
            "topic.move",
            List(
              ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicDelete),
              ResourceRequirement.inBody(Resource.Topic, "targetTopic", Action.TopicCreate)
            )
          )
        )

    val policy = policyGranting("payments\\..*", Action.TopicView)
    val segments = List("api", "v1", "clusters", "local", "topics", "secrets", "move")

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags(readOnly = true),
        move,
        Some(cluster),
        segments
      ),
      Right(
        Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicDelete, Action.TopicCreate)))
      )
    )
  }

  test("bodyNamedGate reports only the genuinely missing subset of actions") {
    val createAndEdit: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
        .name("topic.createAndEdit")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.createAndEdit",
            ResourceRequirement.inBody(Resource.Topic, "name", Action.TopicCreate, Action.TopicEdit)
          )
        )

    val policy = policyGranting("payments\\..*", Action.TopicCreate)
    val segments = List("api", "v1", "clusters", "local", "topics")

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        createAndEdit,
        Some(cluster),
        segments
      ),
      Right(Decision.Denied(DenialReason.MissingActions(Resource.Topic, None, Set(Action.TopicEdit))))
    )
  }

  test("mixed path and body endpoint enforces path resource gate before bodyNamedGate") {
    val resend: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" /
            path[String]("topicName") / "messages" / "resend"
        )
        .name("message.resend")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization(
            "message.resend",
            List(
              ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicMessagesRead),
              ResourceRequirement.inBody(Resource.Topic, "toTopic", Action.TopicMessagesProduce)
            )
          )
        )

    val policy = policyGranting("payments\\..*", Action.TopicMessagesRead)

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        resend,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics", "secrets", "messages", "resend")
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.Topic, Some("secrets"), Set(Action.TopicMessagesRead))
        )
      )
    )

    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        resend,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics", "payments.orders", "messages", "resend")
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.Topic, None, Set(Action.TopicMessagesProduce))
        )
      )
    )
  }

  test("KuiEndpoint note helpers distinguish plan, write, and destructive operations") {
    assertEquals(
      KuiEndpoint.planNote("topic.delete"),
      "Part of the topic.delete flow. This call changes nothing. "
    )
    assertEquals(
      KuiEndpoint.writeNote("topic.create"),
      "Mutation (topic.create). This call changes state. "
    )
    assertEquals(
      KuiEndpoint.destructiveNote("topic.delete"),
      "Mutation (topic.delete). This call changes the cluster and cannot be undone. "
    )
    assertEquals(
      KuiEndpoint.mutationNote("topic.delete", destructive = false),
      KuiEndpoint.planNote("topic.delete")
    )
    assertEquals(
      KuiEndpoint.mutationNote("topic.delete", destructive = true),
      KuiEndpoint.destructiveNote("topic.delete")
    )
  }

  // -- global declarations: about KUI itself, whatever cluster the path names ------------------------

  private val editRegistration: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
    KuiEndpoint.internal.put
      .in("internal" / "v1" / "clusters" / path[String]("clusterId"))
      .name("cluster.put")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.global(
          "cluster.put",
          ResourceRequirement.unnamed(Resource.ApplicationConfig, Action.ApplicationConfigEdit)
        )
      )

  private val brandNew = ClusterId.unsafe("brand-new")
  private val brandNewSegments = List("api", "v1", "clusters", "brand-new")

  /** A global administrator whose role lists one cluster, not the one being registered. */
  private val globalAdmins: RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("admins"),
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit))
          )
        )
      ),
      defaultRole = None
    )

  test("the global factory marks the declaration global and keeps every requirement") {
    val declared = EndpointAuthorization.of(editRegistration).getOrElse(fail("declared"))

    assert(declared.global)
    assertEquals(declared.requirements.size, 1)
    assert(!EndpointAuthorization.one("x", declared.requirements.head).global)
    assertEquals(EndpointAuthorization.effectiveCluster(declared, Some(brandNew)), None)
  }

  test("a global declaration is decided with no cluster, so no role need list a cluster that is new") {
    assertEquals(
      EndpointDecision.decide(
        globalAdmins,
        principal("admins"),
        ClusterFlags.Writable,
        editRegistration,
        Some(brandNew),
        brandNewSegments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointAuthorization.accessRequest(editRegistration, Some(brandNew), brandNewSegments).map(_.cluster),
      Right(None)
    )
  }

  test("a global declaration ignores the read-only flag of the cluster its path names") {
    List(globalAdmins -> principal("admins"), RbacPolicy.Disabled -> Principal.Anonymous).foreach {
      (policy, caller) =>
        assertEquals(
          EndpointDecision.decide(
            policy,
            caller,
            ClusterFlags(readOnly = true),
            editRegistration,
            Some(cluster),
            List("api", "v1", "clusters", "local")
          ),
          Right(Decision.Allowed)
        )
        assertEquals(
          EndpointDecision.decideWithBody(
            policy,
            caller,
            ClusterFlags(readOnly = true),
            editRegistration,
            Some(cluster),
            List("api", "v1", "clusters", "local"),
            Map.empty
          ),
          Right(Decision.Allowed)
        )
    }
  }

  test("a global declaration still refuses a caller who lacks the permission") {
    assertEquals(
      EndpointDecision.decide(
        globalAdmins,
        principal("someone-else"),
        ClusterFlags.Writable,
        editRegistration,
        Some(brandNew),
        brandNewSegments
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit))
        )
      )
    )
  }

  // -- accessRequest preserves RequestBody altering actions for Rbac.decide -------------------------

  test("accessRequest preserves RequestBody altering actions so Rbac.decide enforces readOnlyGate") {
    val request = EndpointAuthorization
      .accessRequest(
        createTopic,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics")
      )
      .getOrElse(fail("accessRequest should succeed for createTopic"))

    assertEquals(
      Rbac.decide(RbacPolicy.Disabled, Principal.Anonymous, ClusterFlags(readOnly = true), request),
      Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicCreate)))
    )
    assertEquals(
      Rbac.decide(
        policyGranting("payments\\..*", Action.TopicCreate),
        principal("reader"),
        ClusterFlags(readOnly = true),
        request
      ),
      Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.TopicCreate)))
    )
    assertEquals(
      Rbac.decide(
        policyGranting("payments\\..*", Action.TopicCreate),
        principal("reader"),
        ClusterFlags.Writable,
        request
      ),
      Decision.Allowed
    )
    assertEquals(
      Rbac.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        request
      ),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, None, Set(Action.TopicCreate)))
    )
  }

  test("a body-named Connector requirement falls back to parent Connect grants via onParentConnect") {
    val createConnector: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "connectors")
        .name("connector.create")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.create",
            ResourceRequirement.inBody(Resource.Connector, "name", Action.ConnectorCreate)
          )
        )

    val parentConnectPolicy = policyGranting("payments", Action.ConnectCreate)
    val segments = List("api", "v1", "clusters", "local", "connectors")

    assertEquals(
      EndpointDecision.decide(
        parentConnectPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        createConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
  }

  // -- ConnectorPath composite seam with parent Connect fallback ------------------------------------

  private val operateConnector: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
    KuiEndpoint.internal.post
      .in(
        "internal" / "v1" / "clusters" / path[String]("clusterId") / "connect" /
          path[String]("connectName") / "connectors" / path[String]("connectorName") / "restart"
      )
      .name("connect.connector.restart")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "connect.connector.restart",
          ResourceRequirement.connector("connectName", "connectorName", Action.ConnectorOperate)
        )
      )

  test("ConnectorPath accepts CONNECTOR grants matching <connect>/<connector> and parent CONNECT grants") {
    val segments =
      List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "orders-sink", "restart")
    val connectorGrant = policyGranting("payments/orders-sink", Action.ConnectorOperate)
    val otherConnectorGrant = policyGranting("payments/other-sink", Action.ConnectorOperate)
    val parentConnectGrant = policyGranting("payments", Action.ConnectOperate)
    val otherConnectGrant = policyGranting("analytics", Action.ConnectOperate)

    assertEquals(
      EndpointDecision.decide(
        connectorGrant,
        principal("reader"),
        ClusterFlags.Writable,
        operateConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decide(
        parentConnectGrant,
        principal("reader"),
        ClusterFlags.Writable,
        operateConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assert(
      EndpointDecision
        .decide(
          otherConnectorGrant,
          principal("reader"),
          ClusterFlags.Writable,
          operateConnector,
          Some(cluster),
          segments
        )
        .exists(!_.isAllowed)
    )
    assert(
      EndpointDecision
        .decide(
          otherConnectGrant,
          principal("reader"),
          ClusterFlags.Writable,
          operateConnector,
          Some(cluster),
          segments
        )
        .exists(!_.isAllowed)
    )
  }

  test("ConnectorPath fails closed when either path parameter is missing from endpoint or request") {
    val missingConnectParam: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "connectors" / path[String](
            "connectorName"
          )
        )
        .name("connector.bad1")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.bad1",
            ResourceRequirement.connector("connectName", "connectorName", Action.ConnectorOperate)
          )
        )

    val missingConnectorParam: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "connect" / path[String]("connectName")
        )
        .name("connector.bad2")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.bad2",
            ResourceRequirement.connector("connectName", "connectorName", Action.ConnectorOperate)
          )
        )

    assert(
      EndpointAuthorization
        .accessRequest(
          missingConnectParam,
          Some(cluster),
          List("api", "v1", "clusters", "local", "connectors", "orders-sink")
        )
        .isLeft
    )
    assert(
      EndpointAuthorization
        .accessRequest(
          missingConnectorParam,
          Some(cluster),
          List("api", "v1", "clusters", "local", "connect", "payments")
        )
        .isLeft
    )
    assert(
      EndpointAuthorization
        .accessRequest(operateConnector, Some(cluster), List("payments", "orders-sink"))
        .isLeft
    )
  }

  test("deep paths with interleaved non-path inputs and MappedPair resolve all captures in order") {
    val deepPrefix = (1 to 40).foldLeft(KuiEndpoint.internal.get.in("internal")) { (ep, i) =>
      ep.in(s"seg-$i")
    }
    val mappedPairInput =
      (path[String]("firstParam") / "mid" / path[String]("secondParam")).mapTo[(String, String)]
    val deepEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      deepPrefix
        .in(query[Option[String]]("filter"))
        .in(header[Option[String]]("X-Trace"))
        .in(mappedPairInput)
        .in("tail")
        .name("deep.multi")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization(
            "deep.multi",
            List(
              ResourceRequirement.named(Resource.Topic, "firstParam", Action.TopicView),
              ResourceRequirement.named(Resource.Topic, "secondParam", Action.TopicEdit)
            )
          )
        )

    assertEquals(EndpointAuthorization.pathLength(deepEndpoint), 45)
    val segments =
      List("kui", "api") ++
        (1 to 40).toList.map(i => s"seg-$i") ++
        List("orders-in", "mid", "orders-out", "tail")

    assertEquals(EndpointAuthorization.pathValue(deepEndpoint, "firstParam", segments), Some("orders-in"))
    assertEquals(EndpointAuthorization.pathValue(deepEndpoint, "secondParam", segments), Some("orders-out"))
    assertEquals(EndpointAuthorization.pathValue(deepEndpoint, "nonExistent", segments), None)

    val req = EndpointAuthorization
      .accessRequest(deepEndpoint, Some(cluster), segments)
      .getOrElse(fail("expected resolved access request"))
    assertEquals(
      req.resources,
      List(
        ResourceAccess.named(Resource.Topic, "orders-in", Action.TopicView),
        ResourceAccess.named(Resource.Topic, "orders-out", Action.TopicEdit)
      )
    )
  }

  test("trailing and duplicate slashes do not shift right-aligned RBAC path captures") {
    val withTrailingAndDuplicates =
      List("api", "v1", "", "clusters", "local", "", "topics", "secrets", "")
    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "topicName", withTrailingAndDuplicates),
      Some("secrets")
    )
    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "clusterId", withTrailingAndDuplicates),
      Some("local")
    )

    val policy = policyGranting("payments\\..*", Action.TopicView)
    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        readTopic,
        Some(cluster),
        withTrailingAndDuplicates
      ),
      Right(
        Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("secrets"), Set(Action.TopicView)))
      )
    )

    val allowedWithSlashes =
      List("", "api", "v1", "", "clusters", "local", "topics", "payments.orders", "", "")
    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        readTopic,
        Some(cluster),
        allowedWithSlashes
      ),
      Right(Decision.Allowed)
    )

    // Padding a short path with empty segments must still fail closed rather than meeting pathLength.
    val shortPadded = List("v1", "clusters", "local", "topics", "orders", "", "")
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", shortPadded), None)
    assert(
      EndpointDecision
        .decide(policy, principal("reader"), ClusterFlags.Writable, readTopic, Some(cluster), shortPadded)
        .isLeft
    )
  }

  test("decideWithBody fails closed on empty or whitespace-only resource names even under wildcard grants") {
    val wildcardPolicy = policyGranting(".*", Action.TopicCreate)
    val segments = List("internal", "v1", "clusters", "local", "topics")

    List(List(""), List("   "), List("\t\n"), List("payments.orders", "  ")).foreach { badNames =>
      val outcome = EndpointDecision.decideWithBody(
        wildcardPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        createTopic,
        Some(cluster),
        segments,
        Map("name" -> badNames)
      )
      assert(outcome.isLeft, s"expected blank body names $badNames to fail closed, got $outcome")
    }
  }

  test("decideWithBody for Connector attaches parent Connect fallback and rejects malformed names") {
    val createConnector: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "connectors")
        .name("connector.create")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.create",
            ResourceRequirement.inBody(Resource.Connector, "name", Action.ConnectorCreate)
          )
        )

    val segments = List("internal", "v1", "clusters", "local", "connectors")
    val parentConnectGrant = policyGranting("payments", Action.ConnectCreate)
    val otherConnectGrant = policyGranting("analytics", Action.ConnectCreate)
    val exactConnectorGrant = policyGranting("payments/orders-sink", Action.ConnectorCreate)

    assertEquals(
      EndpointDecision.decideWithBody(
        parentConnectGrant,
        principal("reader"),
        ClusterFlags.Writable,
        createConnector,
        Some(cluster),
        segments,
        Map("name" -> List("payments/orders-sink"))
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decideWithBody(
        exactConnectorGrant,
        principal("reader"),
        ClusterFlags.Writable,
        createConnector,
        Some(cluster),
        segments,
        Map("name" -> List("payments/orders-sink"))
      ),
      Right(Decision.Allowed)
    )
    assert(
      EndpointDecision
        .decideWithBody(
          otherConnectGrant,
          principal("reader"),
          ClusterFlags.Writable,
          createConnector,
          Some(cluster),
          segments,
          Map("name" -> List("payments/orders-sink"))
        )
        .exists(!_.isAllowed)
    )

    List("orders-sink", "/orders-sink", "payments/", " /orders-sink", "payments/ ", "payments/a/b").foreach {
      malformed =>
        val outcome = EndpointDecision.decideWithBody(
          parentConnectGrant,
          principal("reader"),
          ClusterFlags.Writable,
          createConnector,
          Some(cluster),
          segments,
          Map("name" -> List(malformed))
        )
        assert(outcome.isLeft, s"expected malformed connector '$malformed' to fail closed, got $outcome")
    }
  }

  test("ConnectorPath combines split Connector and Connect grants and reports Connector on denial") {
    val editAndOperateConnector: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "connect" /
            path[String]("connectName") / "connectors" / path[String]("connectorName") / "reconcile"
        )
        .name("connect.connector.reconcile")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connect.connector.reconcile",
            ResourceRequirement.connector(
              "connectName",
              "connectorName",
              Action.ConnectorEdit,
              Action.ConnectorOperate
            )
          )
        )

    val segments =
      List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "orders-sink", "reconcile")
    val splitPolicy = RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("reader"),
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Connector,
              Some(ResourcePattern.compile("payments/orders-sink").getOrElse(fail("invalid pattern"))),
              Set(Action.ConnectorEdit)
            ),
            RbacPolicy.permission(
              Resource.Connect,
              Some(ResourcePattern.compile("payments").getOrElse(fail("invalid pattern"))),
              Set(Action.ConnectOperate)
            )
          )
        )
      ),
      defaultRole = None
    )

    assertEquals(
      EndpointDecision.decide(
        splitPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        editAndOperateConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )

    val otherConnectSegments =
      List("api", "v1", "clusters", "local", "connect", "analytics", "connectors", "orders-sink", "restart")
    assertEquals(
      EndpointDecision.decide(
        splitPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        operateConnector,
        Some(cluster),
        otherConnectSegments
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(
            Resource.Connector,
            Some("analytics/orders-sink"),
            Set(Action.ConnectorOperate)
          )
        )
      )
    )
  }

  test("pathParameters enumerates every named path capture declared on an endpoint") {
    assertEquals(EndpointAuthorization.pathParameters(readTopic), Set("clusterId", "topicName"))
    assertEquals(
      EndpointAuthorization.pathParameters(operateConnector),
      Set("clusterId", "connectName", "connectorName")
    )
    assertEquals(EndpointAuthorization.pathParameters(undeclared), Set.empty[String])
  }

  test("pathValue and decide fail closed when fixed segments do not match shifted or split paths") {
    val policy = policyGranting("configs|orders|payments\\..*", Action.TopicView)

    // Shifted sub-resource path: right-aligning without checking Slot.Fixed would misread
    // "configs" as topicName and "topics" as clusterId.
    val shiftedSubPath =
      List("api", "v1", "clusters", "local", "topics", "payments.orders", "configs")
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", shiftedSubPath), None)
    assertEquals(EndpointAuthorization.pathValue(readTopic, "clusterId", shiftedSubPath), None)
    assert(
      EndpointDecision
        .decide(policy, principal("reader"), ClusterFlags.Writable, readTopic, Some(cluster), shiftedSubPath)
        .isLeft
    )

    // Extra %2F-split segment: right-aligning would misread "orders" as topicName.
    val extraSplitSegment =
      List("internal", "v1", "clusters", "local", "topics", "secrets", "orders")
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", extraSplitSegment), None)
    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          readTopic,
          Some(cluster),
          extraSplitSegment
        )
        .isLeft
    )

    // Wrong fixed segment at same length.
    val wrongResourceSegment =
      List("api", "v1", "clusters", "local", "consumer-groups", "payments.orders")
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", wrongResourceSegment), None)
    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          readTopic,
          Some(cluster),
          wrongResourceSegment
        )
        .isLeft
    )

    // Unknown leading segment (neither "internal" nor "api").
    val wrongPrefix =
      List("public", "v1", "clusters", "local", "topics", "payments.orders")
    assertEquals(EndpointAuthorization.pathValue(readTopic, "topicName", wrongPrefix), None)

    // Multi-segment base path ahead of /api/v1 and stray slashes still resolve cleanly.
    val multiBasePath =
      List("", "org", "kui", "api", "v1", "", "clusters", "local", "topics", "payments.orders", "")
    assertEquals(
      EndpointAuthorization.pathValue(readTopic, "topicName", multiBasePath),
      Some("payments.orders")
    )
    assertEquals(EndpointAuthorization.pathValue(readTopic, "clusterId", multiBasePath), Some("local"))
    assertEquals(
      EndpointDecision.decide(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        readTopic,
        Some(cluster),
        multiBasePath
      ),
      Right(Decision.Allowed)
    )
  }

  test("empty actions in a ResourceRequirement fail closed instead of silently allowing") {
    val policy = policyGranting("payments\\..*", Action.TopicView)
    val emptyNamed =
      KuiEndpoint.internal.get
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" / path[String]("topicName"))
        .name("topic.empty")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one("topic.empty", ResourceRequirement.named(Resource.Topic, "topicName"))
        )
    val emptyInBody =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
        .name("topic.emptyBody")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one("topic.emptyBody", ResourceRequirement.inBody(Resource.Topic, "name"))
        )
    val emptyUnnamed =
      KuiEndpoint.internal.get
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "audit")
        .name("audit.empty")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one("audit.empty", ResourceRequirement.unnamed(Resource.Audit))
        )

    val topicSegments = List("api", "v1", "clusters", "local", "topics", "payments.orders")
    val createSegments = List("internal", "v1", "clusters", "local", "topics")
    val auditSegments = List("api", "v1", "clusters", "local", "audit")

    assert(
      EndpointDecision
        .decide(policy, principal("reader"), ClusterFlags.Writable, emptyNamed, Some(cluster), topicSegments)
        .isLeft
    )
    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          emptyInBody,
          Some(cluster),
          createSegments
        )
        .isLeft
    )
    assert(
      EndpointDecision
        .decideWithBody(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          emptyInBody,
          Some(cluster),
          createSegments,
          Map("name" -> List("payments.orders"))
        )
        .isLeft
    )
    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          emptyUnnamed,
          Some(cluster),
          auditSegments
        )
        .isLeft
    )
  }

  test("mismatched Action and Resource fail closed across path, body, and connector requirements") {
    val policy = policyGranting(".*", Action.TopicView)
    val wrongTopicAction =
      KuiEndpoint.internal.get
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" / path[String]("topicName"))
        .name("topic.wrongAction")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.wrongAction",
            ResourceRequirement.named(Resource.Topic, "topicName", Action.ConsumerGroupView)
          )
        )
    val mixedConnectorAction =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "connect" /
            path[String]("connectName") / "connectors" / path[String]("connectorName") / "restart"
        )
        .name("connector.mixedAction")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.mixedAction",
            ResourceRequirement.connector(
              "connectName",
              "connectorName",
              Action.ConnectorOperate,
              Action.TopicDelete
            )
          )
        )
    val wrongBodyAction =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
        .name("topic.wrongBodyAction")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.wrongBodyAction",
            ResourceRequirement.inBody(Resource.Topic, "name", Action.SchemaCreate)
          )
        )

    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          wrongTopicAction,
          Some(cluster),
          List("api", "v1", "clusters", "local", "topics", "orders")
        )
        .isLeft
    )
    assert(
      EndpointDecision
        .decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          mixedConnectorAction,
          Some(cluster),
          List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "sink", "restart")
        )
        .isLeft
    )
    assert(
      EndpointDecision
        .decideWithBody(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          wrongBodyAction,
          Some(cluster),
          List("internal", "v1", "clusters", "local", "topics"),
          Map("name" -> List("orders"))
        )
        .isLeft
    )
  }

  test("NameSource.Fixed rejects blank names and attaches parent Connect fallback for connectors") {
    def fixedEndpoint(
        resource: Resource,
        fixed: String,
        action: Action
    ): Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "fixed")
        .name("fixed.op")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "fixed.op",
            ResourceRequirement(resource, NameSource.Fixed(fixed), Set(action))
          )
        )

    val segments = List("api", "v1", "clusters", "local", "fixed")

    List("", "   ", "\t\n").foreach { blank =>
      assert(
        EndpointDecision
          .decide(
            policyGranting(".*", Action.TopicView),
            principal("reader"),
            ClusterFlags.Writable,
            fixedEndpoint(Resource.Topic, blank, Action.TopicView),
            Some(cluster),
            segments
          )
          .isLeft,
        s"expected blank Fixed name '$blank' to fail closed"
      )
    }

    val fixedTopic = fixedEndpoint(Resource.Topic, "payments.orders", Action.TopicView)
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        fixedTopic,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decide(
        policyGranting("other\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        fixedTopic,
        Some(cluster),
        segments
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.Topic, Some("payments.orders"), Set(Action.TopicView))
        )
      )
    )

    val fixedConnector = fixedEndpoint(Resource.Connector, "payments/orders-sink", Action.ConnectorOperate)
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments", Action.ConnectOperate),
        principal("reader"),
        ClusterFlags.Writable,
        fixedConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments/orders-sink", Action.ConnectorOperate),
        principal("reader"),
        ClusterFlags.Writable,
        fixedConnector,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assert(
      EndpointDecision
        .decide(
          policyGranting("analytics", Action.ConnectOperate),
          principal("reader"),
          ClusterFlags.Writable,
          fixedConnector,
          Some(cluster),
          segments
        )
        .exists(!_.isAllowed)
    )

    List("orders-sink", "/orders-sink", "payments/", "payments/a/b", " /sink", "payments/ ").foreach { bad =>
      assert(
        EndpointDecision
          .decide(
            policyGranting("payments", Action.ConnectOperate),
            principal("reader"),
            ClusterFlags.Writable,
            fixedEndpoint(Resource.Connector, bad, Action.ConnectorOperate),
            Some(cluster),
            segments
          )
          .isLeft,
        s"expected malformed Fixed connector '$bad' to fail closed"
      )
    }
  }

  test("ConnectorPath fails closed when paired with a non-Connector resource") {
    val misconfigured =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "connect" /
            path[String]("connectName") / "connectors" / path[String]("connectorName")
        )
        .name("connector.wrongResource")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.wrongResource",
            ResourceRequirement(
              Resource.Topic,
              NameSource.ConnectorPath("connectName", "connectorName"),
              Set(Action.TopicView)
            )
          )
        )

    assert(
      EndpointDecision
        .decide(
          policyGranting(".*", Action.TopicView),
          principal("reader"),
          ClusterFlags.Writable,
          misconfigured,
          Some(cluster),
          List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "sink")
        )
        .isLeft
    )
  }

  test("NameSource.PathParam rejects blank captures and attaches parent Connect fallback for connectors") {
    val topicEndpoint = readTopic
    val wildcardTopic = policyGranting(".*", Action.TopicView)

    List(" ", "\t", "   ").foreach { blank =>
      val outcome = EndpointDecision.decide(
        wildcardTopic,
        principal("reader"),
        ClusterFlags.Writable,
        topicEndpoint,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics", blank)
      )
      assert(outcome.isLeft, s"expected blank PathParam '$blank' to fail closed, got $outcome")
    }

    val connectorParamEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "connectors" / path[String]("name"))
        .name("connector.byFullName")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "connector.byFullName",
            ResourceRequirement.named(Resource.Connector, "name", Action.ConnectorOperate)
          )
        )

    val validSegments = List("api", "v1", "clusters", "local", "connectors", "payments/orders-sink")
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments", Action.ConnectOperate),
        principal("reader"),
        ClusterFlags.Writable,
        connectorParamEndpoint,
        Some(cluster),
        validSegments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments/orders-sink", Action.ConnectorOperate),
        principal("reader"),
        ClusterFlags.Writable,
        connectorParamEndpoint,
        Some(cluster),
        validSegments
      ),
      Right(Decision.Allowed)
    )

    List("orders-sink", "/orders-sink", "payments/", " /sink", "payments/ ", "payments/a/b").foreach { bad =>
      val outcome = EndpointDecision.decide(
        policyGranting("payments", Action.ConnectOperate),
        principal("reader"),
        ClusterFlags.Writable,
        connectorParamEndpoint,
        Some(cluster),
        List("api", "v1", "clusters", "local", "connectors", bad)
      )
      assert(outcome.isLeft, s"expected malformed PathParam connector '$bad' to fail closed, got $outcome")
    }
  }

  test("NameSource.ConnectorPath rejects blank connect or connector path captures") {
    val wildcardConnect = policyGranting(".*", Action.ConnectOperate)
    List(
      List("api", "v1", "clusters", "local", "connect", "   ", "connectors", "orders-sink", "restart"),
      List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "  \t ", "restart")
    ).foreach { segments =>
      val outcome = EndpointDecision.decide(
        wildcardConnect,
        principal("reader"),
        ClusterFlags.Writable,
        operateConnector,
        Some(cluster),
        segments
      )
      assert(outcome.isLeft, s"expected blank ConnectorPath capture to fail closed, got $outcome")
    }
  }

  test("NameSource.ConnectorPath rejects '/' in connect or connector path captures even under wildcards") {
    val wildcardConnect = policyGranting(".*", Action.ConnectOperate)
    val wildcardConnector = policyGranting(".*", Action.ConnectorOperate)
    val compiledOperate = EndpointAuthorization.compile(operateConnector)

    val smuggledSegments = List(
      List("api", "v1", "clusters", "local", "connect", "payments/a", "connectors", "b", "restart"),
      List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "a/b", "restart"),
      List("api", "v1", "clusters", "local", "connect", "/payments", "connectors", "sink", "restart"),
      List("api", "v1", "clusters", "local", "connect", "payments", "connectors", "sink/", "restart")
    )

    smuggledSegments.foreach { segments =>
      assert(
        compiledOperate.accessRequest(Some(cluster), segments).isLeft,
        s"expected ConnectorPath with '/' to fail closed in accessRequest: $segments"
      )
      List(wildcardConnect, wildcardConnector).foreach { policy =>
        val outcome = EndpointDecision.decide(
          policy,
          principal("reader"),
          ClusterFlags.Writable,
          operateConnector,
          Some(cluster),
          segments
        )
        assert(
          outcome.isLeft,
          s"expected ConnectorPath with '/' to fail closed under wildcard policy, got $outcome"
        )
      }
    }
  }

  test(
    "EndpointAuthorization.Compiled matches AnyEndpoint behavior across pathValue, decide, and decideWithBody"
  ) {
    val compiledRead = EndpointAuthorization.compile(readTopic)
    val compiledCreate = EndpointAuthorization.compile(createTopic)
    val compiledUndeclared = EndpointAuthorization.compile(undeclared)

    assertEquals(compiledRead.pathLength, EndpointAuthorization.pathLength(readTopic))
    assertEquals(compiledRead.pathParameters, EndpointAuthorization.pathParameters(readTopic))
    assert(compiledRead.hasParameter("clusterId"))
    assert(compiledRead.hasParameter("topicName"))
    assert(!compiledRead.hasParameter("missing"))
    assert(compiledRead.hasFixedPrefix(List("internal", "v1", "clusters")))
    assert(!compiledRead.hasFixedPrefix(List("api", "v1", "clusters")))
    assertEquals(compiledRead.parameterAt(3), Some("clusterId"))
    assertEquals(compiledRead.parameterAt(5), Some("topicName"))
    assertEquals(compiledRead.parameterAt(0), None)
    assertEquals(
      compiledRead.renderPath(name => if name.contains("clusterId") then "local" else "_"),
      Some("/internal/v1/clusters/local/topics/_")
    )

    val topicSegs = List("kui", "api", "v1", "clusters", "local", "topics", "payments.orders")
    assertEquals(compiledRead.pathValue("topicName", topicSegs), Some("payments.orders"))
    assertEquals(compiledRead.pathValue("clusterId", topicSegs), Some("local"))
    assertEquals(compiledRead.pathValue("topicName", List("api", "v1", "topics", "payments.orders")), None)

    val policy = policyGranting("payments\\..*", Action.TopicView, Action.TopicCreate)
    assertEquals(
      EndpointDecision
        .decide(policy, principal("reader"), ClusterFlags.Writable, compiledRead, Some(cluster), topicSegs),
      Right(Decision.Allowed)
    )
    assertEquals(
      compiledRead.accessRequest(Some(cluster), topicSegs),
      EndpointAuthorization.accessRequest(readTopic, Some(cluster), topicSegs)
    )

    val createSegs = List("internal", "v1", "clusters", "local", "topics")
    assertEquals(
      EndpointDecision.decideWithBody(
        policy,
        principal("reader"),
        ClusterFlags.Writable,
        compiledCreate,
        Some(cluster),
        createSegs,
        Map("name" -> List("payments.orders"))
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      compiledCreate.accessRequestWithBody(Some(cluster), createSegs, Map("name" -> List("payments.orders"))),
      EndpointAuthorization.accessRequestWithBody(
        createTopic,
        Some(cluster),
        createSegs,
        Map("name" -> List("payments.orders"))
      )
    )
    assert(
      EndpointDecision
        .decide(policy, principal("reader"), ClusterFlags.Writable, compiledUndeclared, Some(cluster), Nil)
        .isLeft
    )
  }

  test("compiled accessRequest handles single-param fast path and multi-param alignment identically") {
    val dualTopicEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" /
            path[String]("sourceTopic") / "copy" / path[String]("targetTopic")
        )
        .name("topic.copy")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization(
            "topic.copy",
            List(
              ResourceRequirement.named(Resource.Topic, "sourceTopic", Action.TopicMessagesRead),
              ResourceRequirement.named(Resource.Topic, "targetTopic", Action.TopicMessagesProduce)
            )
          )
        )

    val compiledDual = EndpointAuthorization.compile(dualTopicEndpoint)
    val segs = List("api", "v1", "clusters", "local", "topics", "orders", "copy", "orders-copy")
    assertEquals(
      compiledDual.accessRequest(Some(cluster), segs),
      Right(
        AccessRequest(
          Some(cluster),
          List(
            ResourceAccess.named(Resource.Topic, "orders", Action.TopicMessagesRead),
            ResourceAccess.named(Resource.Topic, "orders-copy", Action.TopicMessagesProduce)
          ),
          OperationName("topic.copy")
        )
      )
    )
    assert(
      compiledDual
        .accessRequest(Some(cluster), List("api", "v1", "wrong", "local", "topics", "a", "copy", "b"))
        .isLeft
    )

    val compiledSingle = EndpointAuthorization.compile(readTopic)
    val singleSegs = List("api", "v1", "clusters", "local", "topics", "payments.orders")
    assertEquals(
      compiledSingle.accessRequest(Some(cluster), singleSegs),
      Right(
        AccessRequest(
          Some(cluster),
          List(ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicView)),
          OperationName("topic.get")
        )
      )
    )
    assert(
      compiledSingle
        .accessRequest(Some(cluster), List("api", "v1", "wrong", "local", "topics", "payments.orders"))
        .isLeft
    )
  }

  test(
    "Compiled handles isGlobal, operationName, pathless renderPath, out-of-bounds parameterAt, and EndpointIO pairs"
  ) {
    val compiledRead = EndpointAuthorization.compile(readTopic)
    val compiledGlobal = EndpointAuthorization.compile(editRegistration)
    val compiledUndeclared = EndpointAuthorization.compile(undeclared)

    assert(!compiledRead.isGlobal)
    assert(compiledGlobal.isGlobal)
    assert(!compiledUndeclared.isGlobal)

    assertEquals(compiledRead.operationName, "topic.get")
    assertEquals(compiledGlobal.operationName, "cluster.put")
    assertEquals(compiledUndeclared.operationName, "cluster.list")

    assertEquals(compiledRead.parameterAt(-1), None)
    assertEquals(compiledRead.parameterAt(compiledRead.pathLength), None)
    assertEquals(compiledRead.parameterAt(99), None)

    val pathless = endpoint.get.name("root.ping")
    val compiledPathless = EndpointAuthorization.compile(pathless)
    assertEquals(compiledPathless.pathLength, 0)
    assertEquals(compiledPathless.renderPath(_ => "_"), None)
    assertEquals(compiledPathless.parameterAt(0), None)
    assertEquals(compiledPathless.operationName, "root.ping")

    // Traverse EndpointIO.Pair and EndpointIO.MappedPair alongside path segments in `slots`.
    final case class HeaderPair(a: String, b: String)
    val ioPair: EndpointIO[(String, String)] = header[String]("X-A").and(header[String]("X-B"))
    val mappedIoPair: EndpointIO[HeaderPair] = ioPair.mapTo[HeaderPair]
    val withIoPairs = endpoint.get
      .in(ioPair)
      .in(mappedIoPair)
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "items" / path[String]("itemId"))
      .name("item.get")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "item.get",
          ResourceRequirement.named(Resource.Topic, "itemId", Action.TopicView)
        )
      )

    val compiledWithIo = EndpointAuthorization.compile(withIoPairs)
    assertEquals(compiledWithIo.pathLength, 6)
    assertEquals(compiledWithIo.pathParameters, Set("clusterId", "itemId"))
    assertEquals(compiledWithIo.parameterAt(3), Some("clusterId"))
    assertEquals(compiledWithIo.parameterAt(5), Some("itemId"))
    assertEquals(
      compiledWithIo.pathValue("itemId", List("api", "v1", "clusters", "local", "items", "orders")),
      Some("orders")
    )
  }

  // -- SchemaModifyGlobalCompatibility unnamed-with-anyNamed fallback --------------------------------

  test("SchemaModifyGlobalCompatibility authorizes real patterned SCHEMA grants and preserves strictness") {
    val setGlobalCompat: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.put
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "schemas" / "compatibility")
        .name("schema.compatibility.global.set")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "schema.compatibility.global.set",
            ResourceRequirement.unnamed(Resource.Schema, Action.SchemaModifyGlobalCompatibility)
          )
        )

    val segments = List("api", "v1", "clusters", "local", "schemas", "compatibility")

    // Super-admin config grant: { resource: SCHEMA, value: ".*", actions: [ALL] }.
    val superAdminPolicy = RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("superadmin"),
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.allPermission(Resource.Schema, Some(ResourcePattern.Everything))
          )
        )
      ),
      defaultRole = None
    )
    assertEquals(
      EndpointDecision.decide(
        superAdminPolicy,
        principal("superadmin"),
        ClusterFlags.Writable,
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )

    // Scoped config-loaded SCHEMA grant carrying MODIFY_GLOBAL_COMPATIBILITY.
    val patternedCompatPolicy = policyGranting("orders-.*", Action.SchemaModifyGlobalCompatibility)
    assertEquals(
      EndpointDecision.decide(
        patternedCompatPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )

    // Synthetic unnamed SCHEMA grant (value = None) still works.
    val syntheticUnnamedPolicy = RbacPolicy(
      roles = List(
        Role(
          name = RoleName.unsafe("compat"),
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.Schema, None, Set(Action.SchemaModifyGlobalCompatibility))
          )
        )
      ),
      defaultRole = None
    )
    assertEquals(
      EndpointDecision.decide(
        syntheticUnnamedPolicy,
        principal("compat"),
        ClusterFlags.Writable,
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )

    // Wildcard SCHEMA grant WITHOUT MODIFY_GLOBAL_COMPATIBILITY is still denied.
    val editOnlyPolicy = policyGranting(".*", Action.SchemaView, Action.SchemaCreate, Action.SchemaEdit)
    assertEquals(
      EndpointDecision.decide(
        editOnlyPolicy,
        principal("reader"),
        ClusterFlags.Writable,
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(
        Decision.Denied(
          DenialReason.MissingActions(Resource.Schema, None, Set(Action.SchemaModifyGlobalCompatibility))
        )
      )
    )

    // Read-only cluster still refuses SchemaModifyGlobalCompatibility under both RBAC-on and RBAC-off.
    assertEquals(
      EndpointDecision.decide(
        superAdminPolicy,
        principal("superadmin"),
        ClusterFlags(readOnly = true),
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(
        Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.SchemaModifyGlobalCompatibility)))
      )
    )
    assertEquals(
      EndpointDecision.decide(
        RbacPolicy.Disabled,
        Principal.Anonymous,
        ClusterFlags(readOnly = true),
        setGlobalCompat,
        Some(cluster),
        segments
      ),
      Right(
        Decision.Denied(DenialReason.ReadOnlyCluster(cluster, Set(Action.SchemaModifyGlobalCompatibility)))
      )
    )

    // Control: other unnamed requirements on named resources keep strict Permission.covers (no fallback).
    val unnamedSchemaEdit: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.put
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "schemas" / "other")
        .name("schema.other")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "schema.other",
            ResourceRequirement.unnamed(Resource.Schema, Action.SchemaEdit)
          )
        )
    assertEquals(
      EndpointDecision.decide(
        superAdminPolicy,
        principal("superadmin"),
        ClusterFlags.Writable,
        unnamedSchemaEdit,
        Some(cluster),
        List("api", "v1", "clusters", "local", "schemas", "other")
      ),
      Right(Decision.Denied(DenialReason.MissingActions(Resource.Schema, None, Set(Action.SchemaEdit))))
    )
  }

  // -- Tapir path semantics: PathsCapture, duplicate params, empty FixedPath, securityInput/Auth -----

  test("wildcard PathsCapture fails closed across pathValue, align, accessRequest, and decide") {
    val wildcardEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.get
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "files" / paths)
        .name("files.get")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.clusterScoped("files.get")
        )

    val compiled = EndpointAuthorization.compile(wildcardEndpoint)
    // Attacker-controlled trailing segments mimicking the fixed prefix after `files`.
    val spoofedTail = List(
      "api",
      "v1",
      "clusters",
      "real-cluster",
      "files",
      "api",
      "v1",
      "clusters",
      "spoofed-cluster",
      "files"
    )

    assertEquals(compiled.pathValue("clusterId", spoofedTail), None)
    assertEquals(EndpointAuthorization.pathValue(wildcardEndpoint, "clusterId", spoofedTail), None)
    assertEquals(compiled.align(spoofedTail), None)
    assert(compiled.accessRequest(Some(cluster), spoofedTail).isLeft)
    assert(
      EndpointDecision
        .decide(
          RbacPolicy.Disabled,
          Principal.Anonymous,
          ClusterFlags.Writable,
          compiled,
          Some(cluster),
          spoofedTail
        )
        .isLeft
    )
    assert(
      EndpointDecision
        .decideWithBody(
          RbacPolicy.Disabled,
          Principal.Anonymous,
          ClusterFlags.Writable,
          compiled,
          Some(cluster),
          spoofedTail,
          Map.empty
        )
        .isLeft
    )
  }

  test("duplicate path parameter names are excluded from paramIndices and fail closed") {
    val duplicateEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.post
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" /
            path[String]("topicName") / "mirror" / path[String]("topicName")
        )
        .name("topic.mirror")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.mirror",
            ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicEdit)
          )
        )

    val compiled = EndpointAuthorization.compile(duplicateEndpoint)
    val segments = List("api", "v1", "clusters", "local", "topics", "allowed", "mirror", "secret")

    assert(!compiled.hasParameter("topicName"))
    assertEquals(compiled.pathParameters, Set("clusterId"))
    assertEquals(EndpointAuthorization.pathParameters(duplicateEndpoint), Set("clusterId"))
    assertEquals(compiled.pathValue("topicName", segments), None)
    assertEquals(compiled.pathValue("clusterId", segments), Some("local"))

    val decision = EndpointDecision.decide(
      policyGranting(".*", Action.TopicEdit),
      principal("reader"),
      ClusterFlags.Writable,
      compiled,
      Some(cluster),
      segments
    )
    assert(decision.isLeft, s"duplicate path parameter must fail closed, got $decision")
    assert(decision.left.exists(_.contains("topicName")), s"error should name duplicate param: $decision")

    // Even a clusterScoped endpoint with duplicate params fails closed.
    val clusterScopedDup = duplicateEndpoint.attribute(
      EndpointAuthorization.Key,
      EndpointAuthorization.clusterScoped("topic.mirror")
    )
    assert(
      EndpointDecision
        .decide(
          RbacPolicy.Disabled,
          Principal.Anonymous,
          ClusterFlags.Writable,
          clusterScopedDup,
          Some(cluster),
          segments
        )
        .isLeft
    )
  }

  test("empty FixedPath segments are skipped to match Tapir path normalization") {
    val withEmptyFixed: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      KuiEndpoint.internal.get
        .in("")
        .in(
          "internal" / "v1" / "clusters" / path[String]("clusterId") / "" / "topics" / path[String](
            "topicName"
          )
        )
        .in("")
        .name("topic.get.emptyFixed")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.get.emptyFixed",
            ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicView)
          )
        )

    val compiled = EndpointAuthorization.compile(withEmptyFixed)
    val segments = List("api", "v1", "clusters", "local", "topics", "payments.orders")

    assertEquals(compiled.pathLength, 6)
    assertEquals(EndpointAuthorization.pathLength(withEmptyFixed), 6)
    assertEquals(
      compiled.renderPath(name => s"{${name.getOrElse("_")}}"),
      Some("/internal/v1/clusters/{clusterId}/topics/{topicName}")
    )
    assertEquals(compiled.pathValue("topicName", segments), Some("payments.orders"))
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        compiled,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
  }

  test("securityInput path segments and Auth-wrapped path captures are compiled ahead of input") {
    val securedPathEndpoint: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      endpoint.get
        .securityIn("internal" / "v1" / "clusters")
        .securityIn(auth.apiKey(path[String]("clusterId")))
        .in("topics" / path[String]("topicName"))
        .errorOut(sttp.tapir.json.circe.jsonBody[ErrorEnvelope])
        .name("topic.securedPath")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "topic.securedPath",
            ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicView)
          )
        )

    val compiled = EndpointAuthorization.compile(securedPathEndpoint)
    val segments = List("api", "v1", "clusters", "local", "topics", "payments.orders")

    assertEquals(compiled.pathLength, 6)
    assertEquals(EndpointAuthorization.pathLength(securedPathEndpoint), 6)
    assertEquals(compiled.pathParameters, Set("clusterId", "topicName"))
    assert(compiled.hasFixedPrefix(List("internal", "v1", "clusters")))
    assertEquals(compiled.parameterAt(3), Some("clusterId"))
    assertEquals(compiled.parameterAt(5), Some("topicName"))
    assertEquals(compiled.pathValue("clusterId", segments), Some("local"))
    assertEquals(compiled.pathValue("topicName", segments), Some("payments.orders"))
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        compiled,
        Some(cluster),
        segments
      ),
      Right(Decision.Allowed)
    )
    assertEquals(
      EndpointDecision.decide(
        policyGranting("payments\\..*", Action.TopicView),
        principal("reader"),
        ClusterFlags.Writable,
        compiled,
        Some(cluster),
        List("api", "v1", "clusters", "local", "topics", "secrets")
      ),
      Right(
        Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("secrets"), Set(Action.TopicView)))
      )
    )

    // Duplicate parameter split across securityInput and input must also fail closed.
    val crossDuplicate: Endpoint[?, ?, ErrorEnvelope, ?, Any] =
      endpoint.get
        .securityIn("internal" / "v1" / "clusters" / path[String]("clusterId"))
        .in("topics" / path[String]("clusterId"))
        .errorOut(sttp.tapir.json.circe.jsonBody[ErrorEnvelope])
        .name("topic.crossDup")
        .attribute(EndpointAuthorization.Key, EndpointAuthorization.clusterScoped("topic.crossDup"))

    assert(
      EndpointDecision
        .decide(
          RbacPolicy.Disabled,
          Principal.Anonymous,
          ClusterFlags.Writable,
          crossDuplicate,
          Some(cluster),
          List("api", "v1", "clusters", "local", "topics", "other")
        )
        .isLeft
    )
  }
}
