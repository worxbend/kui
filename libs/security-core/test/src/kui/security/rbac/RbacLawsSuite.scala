package kui.security.rbac

import java.util.Locale

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.scalacheck.{Gen, Prop}

import kui.kernel.{ClusterId, RoleName, UserName}
import kui.security.{LocaleGuard, Principal, PrincipalKind}

/** The six laws ADR-021 names, plus the read-only rule, as properties.
  *
  * These are laws rather than examples because the interesting failures of an authorization evaluator are not
  * the cases somebody thought to write down. A worked example proves that deleting `orders` works; a property
  * proves that no combination of roles, patterns and actions the generators can produce makes a grant
  * disappear.
  */
final class RbacLawsSuite extends ScalaCheckSuite {

  import RbacGenerators.*

  private val Cluster: ClusterId = ClusterId.unsafe("production")
  private val Writable: ClusterFlags = ClusterFlags.Writable
  private val ReadOnly: ClusterFlags = ClusterFlags(readOnly = true)

  private def user(roles: RoleName*): Principal =
    Principal(UserName.unsafe("tester"), roles.toSet, PrincipalKind.Session)

  test("exported default-role grants are fallback-only, matching server decisions") {
    val default =
      DefaultRole(List(RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView))))
    val policy = RbacPolicy(List(editors), Some(default))
    val principal = user(RoleName.unsafe("editors"))
    val exported = Rbac.grants(policy, principal)
    List(Some(Cluster), Some(ClusterId.unsafe("other")), None).foreach { cluster =>
      val scoped = exported.filter(grant => cluster.forall(grant.clusters.includes))
      val primary = scoped.filterNot(_.defaultRole)
      val effective = if primary.nonEmpty then primary else scoped.filter(_.defaultRole)
      List("orders", "payments").foreach { name =>
        val client = effective.exists(grant =>
          grant.permission.covers(Resource.Topic, Some(name)) &&
            grant.permission.actions.contains(Action.TopicView)
        )
        val server = Rbac
          .decide(
            policy,
            principal,
            Writable,
            AccessRequest(
              cluster,
              List(ResourceAccess.named(Resource.Topic, name, Action.TopicView)),
              OperationName("view")
            )
          )
          .isAllowed
        assertEquals(client, server, s"cluster=$cluster name=$name")
      }
    }
  }

  test("RBAC vocabulary parsing does not depend on the host locale") {
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(Resource.fromWire("audit"), Some(Resource.Audit))
      assertEquals(Action.fromWire(Resource.Topic, "view"), Some(Action.TopicView))
      assertEquals(Provider.fromWire("oauth_github"), Some(Provider.OauthGithub))
      assertEquals(SubjectKind.fromWire("ORGANIZATION"), Some(SubjectKind.Organization))
    }
  }

  test("all enum wire lookups round-trip every value and reject unknown strings") {
    Resource.values.foreach { r =>
      assertEquals(Resource.fromWire(r.wire), Some(r))
      assertEquals(Resource.fromWire(s"  ${r.wire.toLowerCase(Locale.ROOT)}  "), Some(r))
      assertEquals(r.allActions, Action.values.filter(_.resource == r).toSet)
    }
    assertEquals(Resource.fromWire("NO_SUCH_RESOURCE"), None)

    Action.values.foreach { a =>
      assertEquals(Action.fromWire(a.resource, a.wire), Some(a))
      assertEquals(Action.fromWire(a.resource, s" ${a.wire.toLowerCase(Locale.ROOT)} "), Some(a))
    }
    assertEquals(Action.fromWire(Resource.Connect, "restart"), Some(Action.ConnectOperate))
    assertEquals(Action.fromWire(Resource.Connector, "restart"), None)
    assertEquals(Action.fromWire(Resource.Topic, "NO_SUCH_ACTION"), None)

    Provider.values.foreach { p =>
      assertEquals(Provider.fromWire(p.wire), Some(p))
      assertEquals(Provider.fromWire(s" ${p.wire.toLowerCase(Locale.ROOT)} "), Some(p))
    }
    assertEquals(Provider.fromWire("UNKNOWN_PROVIDER"), None)

    SubjectKind.values.foreach { sk =>
      assertEquals(SubjectKind.fromWire(sk.wire), Some(sk))
      assertEquals(SubjectKind.fromWire(s" ${sk.wire.toUpperCase(Locale.ROOT)} "), Some(sk))
    }
    assertEquals(SubjectKind.fromWire("unknown"), None)

    PrincipalKind.values.foreach { pk =>
      assertEquals(PrincipalKind.fromWire(pk.wire), Some(pk))
    }
    assertEquals(PrincipalKind.fromWire("unknown"), None)
  }

  property("RbacPolicy.held matches linear filter preserving declaration order and duplicates") {
    val rolePool = List(
      RoleName.unsafe("alpha"),
      RoleName.unsafe("beta"),
      RoleName.unsafe("gamma"),
      RoleName.unsafe("delta")
    )
    val genRoles = Gen.listOf(
      for {
        name <- Gen.oneOf(rolePool)
        perm <- permission
      } yield Role(name, Set(Cluster), Nil, List(perm))
    )
    val genQuery = Gen.listOf(Gen.oneOf(rolePool :+ RoleName.unsafe("missing"))).map(_.toSet)

    forAll(genRoles, genQuery) { (roles, queryNames) =>
      val policy = RbacPolicy(roles, None)
      assertEquals(policy.held(queryNames), roles.filter(r => queryNames.contains(r.name)))
    }
  }

  test("resourceGate combines partial permissions and reports only genuinely missing actions") {
    val combinedRole = Role(
      RoleName.unsafe("split"),
      Set(Cluster),
      Nil,
      List(
        RbacPolicy.permission(Resource.Topic, Some(compile("orders.*")), Set(Action.TopicMessagesRead)),
        RbacPolicy.permission(Resource.Topic, Some(compile("orders")), Set(Action.TopicEdit))
      )
    )
    val policy = RbacPolicy(List(combinedRole), None)
    val reqBoth = AccessRequest(
      Cluster,
      "readAndEdit",
      ResourceAccess.named(Resource.Topic, "orders", Action.TopicMessagesRead, Action.TopicEdit)
    )
    val reqPlusDelete = AccessRequest(
      Cluster,
      "readEditDelete",
      ResourceAccess.named(
        Resource.Topic,
        "orders",
        Action.TopicMessagesRead,
        Action.TopicEdit,
        Action.TopicDelete
      )
    )
    val reqEmptyActions = AccessRequest(
      Cluster,
      "noop",
      ResourceAccess(Resource.Topic, Some("orders"), Set.empty, None)
    )

    assertEquals(Rbac.decide(policy, user(RoleName.unsafe("split")), Writable, reqBoth), Decision.Allowed)
    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("split")), Writable, reqPlusDelete),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("orders"), Set(Action.TopicDelete)))
    )
    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("split")), Writable, reqEmptyActions),
      Decision.Allowed
    )
  }

  // -- Law 1: the implies closure is idempotent -----------------------------------------------------

  property("theImpliesClosureIsIdempotent") {
    forAll(Gen.listOf(anyAction)) { actions =>
      val once = Action.closure(actions.toSet)
      Action.closure(once) == once
    }
  }

  property("theImpliesClosureIsExtensive") {
    // Closing a set never takes an action away. Stated separately because an idempotent function that
    // returned the empty set would satisfy the law above.
    forAll(Gen.listOf(anyAction))(actions => actions.toSet.subsetOf(Action.closure(actions.toSet)))
  }

  property("everyWriteImpliesTheMatchingRead") {
    // The rule behind the whole dependency table: nobody is granted a change to a thing they may not see.
    // A delete without a view is a screen that shows an empty list with a delete button on it.
    // The sole documented exception is `Action.SchemaModifyGlobalCompatibility`, which changes the
    // registry-wide compatibility default rather than any single subject (Vocabulary.scala).
    forAll(anyAction) { action =>
      val view = Action.values.find(other => other.resource == action.resource && other.wire == "VIEW")

      view match {
        case Some(v) if action.isAlter && action != Action.SchemaModifyGlobalCompatibility =>
          Prop(Action.closure(Set(action)).contains(v))
            .label(s"${action.resource.wire}.${action.wire} does not imply VIEW")
        case _ => Prop.passed
      }
    }
  }

  test("SchemaModifyGlobalCompatibility is the sole Schema write that does not imply SchemaView") {
    assertEquals(
      Action.closure(Set(Action.SchemaModifyGlobalCompatibility)),
      Set(Action.SchemaModifyGlobalCompatibility)
    )
    List(Action.SchemaCreate, Action.SchemaEdit, Action.SchemaDelete).foreach { write =>
      assert(
        Action.closure(Set(write)).contains(Action.SchemaView),
        s"${write.wire} must imply SchemaView"
      )
    }
  }

  // -- Law 2: ALL is the full action set ------------------------------------------------------------

  property("allExpandsToEveryActionOfTheResource") {
    forAll(resource) { target =>
      val granted = RbacPolicy.allPermission(target, Some(ResourcePattern.Everything))
      granted.actions == target.allActions && granted.actions.forall(_.resource == target)
    }
  }

  property("allIsAlreadyClosed") {
    // Every action of a resource is present, so following `implies` cannot add one. This is what makes
    // "ALL" safe to write in a configuration file without a second expansion step.
    forAll(resource)(target => Action.closure(target.allActions) == target.allActions)
  }

  // -- Law 3: decide is monotone in permissions -----------------------------------------------------

  property("addingAPermissionNeverWithdrawsOne") {
    // Stated on policies with no default role, and that restriction is the interesting part. The default
    // role is a *floor* that applies only while the principal's own roles grant nothing on this cluster,
    // so giving somebody their first real permission legitimately replaces the floor — and the floor can
    // be the larger of the two. That is Kafbat's behaviour and ADR-021 keeps it; it means monotonicity
    // holds for the roles and not for the fallback between them.
    val setup = for {
      roles <- Gen.nonEmptyListOf(role)
      policy = RbacPolicy(roles, None)
      principal <- principalIn(policy)
      request <- request
      extra <- permission
    } yield (policy, principal, request, extra)

    forAll(setup) { case (policy, principal, request, extra) =>
      val richer = RbacPolicy(
        policy.roles.map(role =>
          if principal.roles.contains(role.name) then role.copy(permissions = extra :: role.permissions)
          else role
        ),
        None
      )

      val before = Rbac.decide(policy, principal, Writable, request)
      val after = Rbac.decide(richer, principal, Writable, request)

      Prop(!before.isAllowed || after.isAllowed)
        .label(s"was $before, became $after after granting $extra")
    }
  }

  // -- Law 4: the default role applies only when no role matches ------------------------------------

  test("theDefaultRoleIsUsedWhenThePrincipalHoldsNothingOnThisCluster") {
    val default =
      DefaultRole(List(RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView))))
    val policy = RbacPolicy(List(readers), Some(default))

    assertEquals(
      Rbac.decide(policy, user(), Writable, viewing("orders")),
      Decision.Allowed
    )
  }

  test("theDefaultRoleIsNotUsedWhenARoleAlreadyGrantsSomethingHere") {
    // `editors` grants `payments` on production and nothing on `orders`. The default role would allow
    // `orders`, and it must not be consulted, because this principal's own roles answered the question.
    val default =
      DefaultRole(List(RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView))))
    val policy = RbacPolicy(List(editors), Some(default))

    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("editors")), Writable, viewing("orders")),
      Decision.Denied(
        DenialReason.MissingActions(Resource.Topic, Some("orders"), Set(Action.TopicView))
      )
    )
  }

  test("theDefaultRoleAlsoOpensTheClusterGate") {
    // Without this, a default role would be unreachable on every cluster: the cluster gate runs first and
    // the default role names no clusters at all.
    val default = DefaultRole(List(RbacPolicy.permission(Resource.Audit, None, Set(Action.AuditView))))
    val policy = RbacPolicy(List(readers), Some(default))

    assertEquals(
      Rbac.decide(
        policy,
        user(),
        Writable,
        AccessRequest(Cluster, "readAudit", ResourceAccess.unnamed(Resource.Audit, Action.AuditView))
      ),
      Decision.Allowed
    )
  }

  // -- Law 5: the cluster gate precedes the resource gate -------------------------------------------

  test("aClusterNoRoleNamesIsRefusedForTheCluster") {
    // `readers` names `staging`. Asking about production must say "no role grants access to this cluster"
    // rather than "you lack TOPIC.VIEW" — an operator who is told the second goes and asks for a topic
    // permission they already have.
    val policy = RbacPolicy(List(readers), None)

    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("readers")), Writable, viewing("orders")),
      Decision.Denied(DenialReason.NoClusterAccess(Cluster))
    )
  }

  property("aRefusedClusterIsAlwaysRefusedForTheClusterAndNotForAResource") {
    val setup = for {
      roles <- Gen.nonEmptyListOf(role)
      policy = RbacPolicy(roles, None)
      principal <- principalIn(policy)
      accesses <- Gen.nonEmptyListOf(access)
    } yield (policy, principal, accesses)

    forAll(setup) { case (policy, principal, accesses) =>
      val unknown = ClusterId.unsafe("nowhere")
      val decision = Rbac.decide(
        policy,
        principal,
        Writable,
        AccessRequest(Some(unknown), accesses, OperationName("law"))
      )

      decision == Decision.Denied(DenialReason.NoClusterAccess(unknown))
    }
  }

  // -- Law 6: a connector falls back to its parent connect cluster ----------------------------------

  test("aPermissionOnTheConnectClusterCoversItsConnectors") {
    val policy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-admins"),
          Set(Cluster),
          List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
          List(
            RbacPolicy.permission(
              Resource.Connect,
              Some(compile("payments")),
              Set(Action.ConnectEdit)
            )
          )
        )
      ),
      None
    )

    assertEquals(
      Rbac.decide(
        policy,
        user(RoleName.unsafe("connect-admins")),
        Writable,
        AccessRequest(
          Cluster,
          "editConnector",
          ResourceAccess.connector("payments", "sink", Action.ConnectorEdit)
        )
      ),
      Decision.Allowed
    )
  }

  test("theConnectorFallbackDoesNotCrossToAnotherConnectCluster") {
    val policy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-admins"),
          Set(Cluster),
          List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
          List(RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectEdit)))
        )
      ),
      None
    )

    val decision = Rbac.decide(
      policy,
      user(RoleName.unsafe("connect-admins")),
      Writable,
      AccessRequest(
        Cluster,
        "editConnector",
        ResourceAccess.connector("orders", "sink", Action.ConnectorEdit)
      )
    )

    assertEquals(
      decision,
      Decision.Denied(
        DenialReason.MissingActions(Resource.Connector, Some("orders/sink"), Set(Action.ConnectorEdit))
      )
    )
  }

  test("resourceGate combines split Connector and parent Connect grants and reports Connector denials") {
    val splitPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("split-connect"),
          Set(Cluster),
          Nil,
          List(
            RbacPolicy.permission(
              Resource.Connector,
              Some(compile("payments/sink")),
              Set(Action.ConnectorEdit)
            ),
            RbacPolicy.permission(
              Resource.Connect,
              Some(compile("payments")),
              Set(Action.ConnectOperate)
            )
          )
        )
      ),
      None
    )

    val combinedReq = AccessRequest(
      Cluster,
      "editAndOperateConnector",
      ResourceAccess.connector("payments", "sink", Action.ConnectorEdit, Action.ConnectorOperate)
    )
    assertEquals(
      Rbac.decide(splitPolicy, user(RoleName.unsafe("split-connect")), Writable, combinedReq),
      Decision.Allowed
    )

    val plusDeleteReq = AccessRequest(
      Cluster,
      "editOperateAndDeleteConnector",
      ResourceAccess.connector(
        "payments",
        "sink",
        Action.ConnectorEdit,
        Action.ConnectorOperate,
        Action.ConnectorDelete
      )
    )
    assertEquals(
      Rbac.decide(splitPolicy, user(RoleName.unsafe("split-connect")), Writable, plusDeleteReq),
      Decision.Denied(
        DenialReason.MissingActions(Resource.Connector, Some("payments/sink"), Set(Action.ConnectorDelete))
      )
    )

    val anyNamedCombined = AccessRequest(
      Cluster,
      "anyNamedSplitConnector",
      ResourceAccess.anyNamed(Resource.Connector, Action.ConnectorEdit, Action.ConnectorOperate)
    )
    assertEquals(
      Rbac.decide(splitPolicy, user(RoleName.unsafe("split-connect")), Writable, anyNamedCombined),
      Decision.Allowed
    )

    val anyNamedPlusDelete = AccessRequest(
      Cluster,
      "anyNamedSplitConnectorWithDelete",
      ResourceAccess.anyNamed(
        Resource.Connector,
        Action.ConnectorEdit,
        Action.ConnectorOperate,
        Action.ConnectorDelete
      )
    )
    assertEquals(
      Rbac.decide(splitPolicy, user(RoleName.unsafe("split-connect")), Writable, anyNamedPlusDelete),
      Decision.Denied(
        DenialReason.MissingActions(Resource.Connector, None, Set(Action.ConnectorDelete))
      )
    )
  }

  // -- Read-only clusters (ADR-047) -----------------------------------------------------------------

  property("aReadOnlyClusterRefusesEveryAlteringRequest") {
    forAll(Gen.nonEmptyListOf(access)) { accesses =>
      val altering = accesses.flatMap(_.actions).exists(_.isAlter)
      val decision = Rbac.decide(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        AccessRequest(Some(Cluster), accesses, OperationName("law"))
      )

      if altering then !decision.isAllowed else decision.isAllowed
    }
  }

  test("aReadOnlyClusterStillAllowsAnAnalysisRun") {
    // The Kafbat exception, and the reason `isAlter` is a field on the action rather than a list of
    // exempt URLs somewhere else: running an analysis reads records and writes nothing.
    assertEquals(
      Rbac.decide(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        AccessRequest(
          Cluster,
          "analyseTopic",
          ResourceAccess.named(Resource.Topic, "orders", Action.TopicAnalysisRun)
        )
      ),
      Decision.Allowed
    )
  }

  test("readOnlyAppliesEvenWhenRbacIsSwitchedOff") {
    // It is a fact about the cluster, not an authorization rule. A deployment with no roles configured is
    // exactly the one most likely to be relying on the flag.
    val decision = Rbac.decide(
      RbacPolicy.Disabled,
      user(),
      ReadOnly,
      AccessRequest(
        Cluster,
        "deleteTopic",
        ResourceAccess.named(Resource.Topic, "orders", Action.TopicDelete)
      )
    )

    assertEquals(
      decision,
      Decision.Denied(DenialReason.ReadOnlyCluster(Cluster, Set(Action.TopicDelete)))
    )
  }

  // -- The resources with no read (W1-07) -----------------------------------------------------------

  test("runningAKsqlStatementImpliesBeingAbleToListKsqlObjects") {
    // The same rule as TopicCreate -> TopicView, applied where it was missing: a principal allowed to run a
    // statement has to be allowed to know the objects it names exist.
    assert(Action.closure(Set(Action.KsqlExecute)).contains(Action.KsqlView))
  }

  test("aReadOnlyClusterStillListsKsqlObjects") {
    // Ksql's only action used to be EXECUTE, which alters, so the read-only gate refused the resource
    // outright and the ksqlDB screen was empty on exactly the clusters most likely to be read-only.
    assertEquals(
      Rbac.decide(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        AccessRequest(Cluster, "listKsqlObjects", ResourceAccess.unnamed(Resource.Ksql, Action.KsqlView))
      ),
      Decision.Allowed
    )
  }

  test("aReadOnlyClusterStillRefusesAKsqlStatement") {
    // The other half of the pair, and the reason the fix is a second action rather than making EXECUTE a
    // read: a statement can create a stream and the topic under it.
    assertEquals(
      Rbac.decide(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        AccessRequest(Cluster, "runKsqlStatement", ResourceAccess.unnamed(Resource.Ksql, Action.KsqlExecute))
      ),
      Decision.Denied(DenialReason.ReadOnlyCluster(Cluster, Set(Action.KsqlExecute)))
    )
  }

  test("acknowledgingAnAlertImpliesSeeingTheFeed") {
    assert(Action.closure(Set(Action.AlertsAcknowledge)).contains(Action.AlertsView))
  }

  test("aReadOnlyClusterStillShowsItsMetricsAndItsAlerts") {
    // Neither reads anything from the cluster that a read-only flag is about. A dashboard that went blank
    // because the cluster was marked read-only would be read the wrong way round by every operator.
    assertEquals(
      Rbac.decide(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        AccessRequest(
          Cluster,
          "readDashboard",
          ResourceAccess.unnamed(Resource.Metrics, Action.MetricsView),
          ResourceAccess.unnamed(Resource.Alerts, Action.AlertsView)
        )
      ),
      Decision.Allowed
    )
  }

  test("theTwoNewResourcesAreUnnamed") {
    // `isNamed` is what the configuration loader asks before it demands a `value`, so getting this wrong
    // makes `resource: METRICS` a permission that grants nothing while looking like it grants everything.
    assert(!Resource.Metrics.isNamed)
    assert(!Resource.Alerts.isNamed)
  }

  test("aRoleGrantingTheAlertsFeedDoesNotGrantAcknowledgement") {
    // Reading and silencing are two grants. `ALL` is how an operator asks for both.
    val policy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("on-call"),
          Set(Cluster),
          List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
          List(RbacPolicy.permission(Resource.Alerts, None, Set(Action.AlertsView)))
        )
      ),
      None
    )

    assertEquals(
      Rbac.decide(
        policy,
        user(RoleName.unsafe("on-call")),
        Writable,
        AccessRequest(
          Cluster,
          "acknowledgeAlert",
          ResourceAccess.unnamed(Resource.Alerts, Action.AlertsAcknowledge)
        )
      ),
      Decision.Denied(DenialReason.MissingActions(Resource.Alerts, None, Set(Action.AlertsAcknowledge)))
    )
  }

  // -- RBAC switched off ----------------------------------------------------------------------------

  property("everyNonAlteringRequestIsAllowedWhenRbacIsOff") {
    forAll(request) { req =>
      Rbac.decide(RbacPolicy.Disabled, user(), Writable, req) == Decision.Allowed
    }
  }

  test("aDisabledPolicyGrantsEverythingToTheBrowserToo") {
    // `/auth/me` must not answer with an empty permission list here, or the interface hides every write
    // control in the deployment that asked for no authorization at all — which is the quickstart.
    val granted = Rbac.grants(RbacPolicy.Disabled, user())

    assertEquals(granted.map(_.permission.resource).toSet, Resource.values.toSet)
    assert(granted.forall(_.clusters == ClusterScope.Every))
    assert(granted.forall(_.clusters.includes(Cluster)))
    assert(granted.forall(entry => entry.permission.actions == entry.permission.resource.allActions))
    granted.foreach { entry =>
      val resource = entry.permission.resource
      val sampleName = Option.when(resource.isNamed)("example")
      assertEquals(
        entry.permission.value,
        Option.when(resource.isNamed)(ResourcePattern.Everything),
        s"unexpected pattern for ${resource.wire}"
      )
      assert(
        entry.permission.covers(resource, sampleName),
        s"disabled grant for ${resource.wire} failed to cover $sampleName"
      )
      resource.allActions.foreach { action =>
        val request = AccessRequest(
          Some(Cluster),
          List(ResourceAccess(resource, sampleName, Set(action), None)),
          OperationName(s"disabled:${resource.wire}:${action.wire}")
        )
        assertEquals(
          entry.permission.covers(resource, sampleName) && entry.permission.actions.contains(action),
          Rbac.decide(RbacPolicy.Disabled, user(), Writable, request).isAllowed,
          s"grant/decide mismatch for ${resource.wire}.${action.wire}"
        )
      }
    }
  }

  // -- Visibility filtering -------------------------------------------------------------------------

  test("aListIsFilteredRatherThanRefused") {
    val policy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("readers"),
          Set(Cluster),
          List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
          List(RbacPolicy.permission(Resource.Topic, Some(compile("orders.*")), Set(Action.TopicView)))
        )
      ),
      None
    )

    assertEquals(
      Rbac.visible(
        policy,
        user(RoleName.unsafe("readers")),
        Writable,
        Some(Cluster),
        Resource.Topic,
        Action.TopicView
      )(List("orders", "orders-dlq", "payments"))(identity),
      List("orders", "orders-dlq")
    )
  }

  property("visibilityNeverInventsAnItem") {
    val setup = for {
      policy <- enabledPolicy
      principal <- principalIn(policy)
    } yield (policy, principal)

    forAll(setup) { case (policy, principal) =>
      val items = resourceNames
      val shown = Rbac.visible(policy, principal, Writable, Some(Cluster), Resource.Topic, Action.TopicView)(
        items
      )(identity)

      shown.forall(items.contains) && shown.distinct == shown
    }
  }

  property("visibleMatchesFilteringByDecideAcrossFlagsClustersResourcesAndActions") {
    val setup = for {
      policy <- Gen.oneOf(Gen.const(RbacPolicy.Disabled), enabledPolicy)
      principal <- principalIn(policy)
      flags <- Gen.oneOf(Writable, ReadOnly)
      cluster <- Gen.oneOf(None, Some(Cluster), Some(ClusterId.unsafe("nowhere")))
      target <- resource
      action <- Gen.oneOf(target.allActions.toList)
    } yield (policy, principal, flags, cluster, target, action)

    forAll(setup) { case (policy, principal, flags, cluster, target, action) =>
      val items = resourceNames
      val shown = Rbac.visible(policy, principal, flags, cluster, target, action)(items)(identity)
      val expected =
        items.filter(item =>
          Rbac
            .decide(
              policy,
              principal,
              flags,
              AccessRequest(
                cluster,
                List(ResourceAccess(target, Some(item), Set(action), None)),
                OperationName(s"list:${target.wire}")
              )
            )
            .isAllowed
        )

      shown == expected
    }
  }

  test("visibleShortCircuitsWithoutEvaluatingNamesWhenClusterOrReadOnlyDenies") {
    val policy = RbacPolicy(List(readers), None)
    val items = List("orders", "payments")

    assertEquals(
      Rbac.visible(
        policy,
        user(RoleName.unsafe("readers")),
        Writable,
        Some(Cluster),
        Resource.Topic,
        Action.TopicView
      )(
        items
      )(_ => fail("nameOf must not be called when cluster gate denies")),
      Nil
    )

    val editorPolicy = RbacPolicy(List(editors), None)
    assertEquals(
      Rbac.visible(
        editorPolicy,
        user(RoleName.unsafe("editors")),
        ReadOnly,
        Some(Cluster),
        Resource.Topic,
        Action.TopicEdit
      )(items)(_ => fail("nameOf must not be called when read-only gate denies")),
      Nil
    )
  }

  test("visible and visibilityPredicate deny altering actions on read-only clusters even when RBAC is off") {
    val items = List("orders", "payments")

    assertEquals(
      Rbac.visible(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        Some(Cluster),
        Resource.Topic,
        Action.TopicDelete
      )(items)(_ => fail("nameOf must not be called when read-only denies with RBAC disabled")),
      Nil
    )

    val alteringPredicate = Rbac.visibilityPredicate(
      RbacPolicy.Disabled,
      user(),
      ReadOnly,
      Some(Cluster),
      Resource.Topic,
      Action.TopicEdit
    )
    assertEquals(items.filter(alteringPredicate), Nil)

    val readPredicate = Rbac.visibilityPredicate(
      RbacPolicy.Disabled,
      user(),
      ReadOnly,
      Some(Cluster),
      Resource.Topic,
      Action.TopicView
    )
    assertEquals(items.filter(readPredicate), items)
    assertEquals(
      Rbac.visible(
        RbacPolicy.Disabled,
        user(),
        ReadOnly,
        Some(Cluster),
        Resource.Topic,
        Action.TopicAnalysisRun
      )(items)(identity),
      items
    )
  }

  property("visibilityPredicateMatchesVisibleAndDecideAcrossFlagsClustersResourcesAndActions") {
    val setup = for {
      policy <- Gen.oneOf(Gen.const(RbacPolicy.Disabled), enabledPolicy)
      principal <- principalIn(policy)
      flags <- Gen.oneOf(Writable, ReadOnly)
      cluster <- Gen.oneOf(None, Some(Cluster), Some(ClusterId.unsafe("nowhere")))
      target <- resource
      action <- Gen.oneOf(target.allActions.toList)
    } yield (policy, principal, flags, cluster, target, action)

    forAll(setup) { case (policy, principal, flags, cluster, target, action) =>
      val predicate = Rbac.visibilityPredicate(policy, principal, flags, cluster, target, action)
      val viaPredicate = resourceNames.filter(predicate)
      val viaVisible =
        Rbac.visible(policy, principal, flags, cluster, target, action)(resourceNames)(identity)
      val viaDecide = resourceNames.filter(item =>
        Rbac
          .decide(
            policy,
            principal,
            flags,
            AccessRequest(
              cluster,
              List(ResourceAccess(target, Some(item), Set(action), None)),
              OperationName(s"predicate:${target.wire}")
            )
          )
          .isAllowed
      )
      viaPredicate == viaVisible && viaPredicate == viaDecide
    }
  }

  test("visible and visibilityPredicate inherit parent Connect permissions for Resource.Connector") {
    val parentOnlyPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-viewers"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectView)))
        )
      ),
      None
    )
    val principal = user(RoleName.unsafe("connect-viewers"))
    val items = List(
      "payments/orders-sink",
      "payments/billing-source",
      "orders/orders-sink",
      "payments",
      "/orders-sink",
      "payments/",
      " /orders-sink",
      "payments/ ",
      "payments/a/b"
    )

    val expected = List("payments/orders-sink", "payments/billing-source")
    assertEquals(
      Rbac.visible(
        parentOnlyPolicy,
        principal,
        Writable,
        Some(Cluster),
        Resource.Connector,
        Action.ConnectorView
      )(items)(identity),
      expected
    )
    val predicate = Rbac.visibilityPredicate(
      parentOnlyPolicy,
      principal,
      Writable,
      Some(Cluster),
      Resource.Connector,
      Action.ConnectorView
    )
    assertEquals(items.filter(predicate), expected)

    // Direct Connector permissions still match exact names, including names without parent Connect grants.
    val combinedPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("mixed-connect"),
          Set(Cluster),
          Nil,
          List(
            RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectView)),
            RbacPolicy.permission(
              Resource.Connector,
              Some(compile("orders/orders-sink")),
              Set(Action.ConnectorView)
            )
          )
        )
      ),
      None
    )
    val mixedPrincipal = user(RoleName.unsafe("mixed-connect"))
    val expectedCombined = List("payments/orders-sink", "payments/billing-source", "orders/orders-sink")
    assertEquals(
      Rbac.visible(
        combinedPolicy,
        mixedPrincipal,
        Writable,
        Some(Cluster),
        Resource.Connector,
        Action.ConnectorView
      )(items)(identity),
      expectedCombined
    )
    assertEquals(
      items.filter(
        Rbac.visibilityPredicate(
          combinedPolicy,
          mixedPrincipal,
          Writable,
          Some(Cluster),
          Resource.Connector,
          Action.ConnectorView
        )
      ),
      expectedCombined
    )
  }

  property("connector visibility matches Rbac.decide across direct, parent Connect, and malformed names") {
    val connectNames = List("payments", "orders", "analytics")
    val connectorSuffixes = List("sink", "orders-sink", "source")
    val validConnectorNames = for {
      c <- connectNames
      n <- connectorSuffixes
    } yield (c, n)
    val malformedConnectorNames = List(
      "payments",
      "/sink",
      "payments/",
      " /sink",
      "payments/ ",
      "payments/a/b",
      ""
    )

    val connectPatternGen: Gen[ResourcePattern] =
      Gen
        .oneOf(
          "payments",
          "orders",
          "payments/sink",
          "payments/.*",
          "orders/orders-sink",
          ".*"
        )
        .map(compile)

    val connectorOrConnectPermission: Gen[Permission] =
      for {
        target <- Gen.oneOf(Resource.Connect, Resource.Connector)
        actions <- Gen.nonEmptyListOf(Gen.oneOf(target.allActions.toList))
        value <- Gen.option(connectPatternGen)
      } yield RbacPolicy.permission(target, value, actions.toSet)

    val connectorRole: Gen[Role] =
      for {
        name <- roleName
        named <- Gen.nonEmptyListOf(cluster)
        permissions <- Gen.nonEmptyListOf(connectorOrConnectPermission)
      } yield Role(name, named.toSet, Nil, permissions)

    val connectorPolicy: Gen[RbacPolicy] =
      for {
        roles <- Gen.nonEmptyListOf(connectorRole)
        default <- Gen.option(Gen.nonEmptyListOf(connectorOrConnectPermission).map(DefaultRole.apply))
      } yield RbacPolicy(roles, default)

    val setup = for {
      policy <- Gen.oneOf(Gen.const(RbacPolicy.Disabled), connectorPolicy)
      principal <- principalIn(policy)
      flags <- Gen.oneOf(Writable, ReadOnly)
      targetCluster <- Gen.oneOf(None, Some(Cluster), Some(ClusterId.unsafe("nowhere")))
      action <- Gen.oneOf(Resource.Connector.allActions.toList)
    } yield (policy, principal, flags, targetCluster, action)

    forAll(setup) { case (policy, principal, flags, targetCluster, action) =>
      val predicate =
        Rbac.visibilityPredicate(policy, principal, flags, targetCluster, Resource.Connector, action)

      val validStrings = validConnectorNames.map(pair => s"${pair._1}/${pair._2}")
      val validViaVisible = Rbac.visible(
        policy,
        principal,
        flags,
        targetCluster,
        Resource.Connector,
        action
      )(validStrings)(identity)
      val validViaPredicate = validStrings.filter(predicate)
      val validViaDecide = validConnectorNames.collect {
        case (connect, connector)
            if Rbac
              .decide(
                policy,
                principal,
                flags,
                AccessRequest(
                  targetCluster,
                  List(ResourceAccess.connector(connect, connector, action)),
                  OperationName("connector.visibility.law")
                )
              )
              .isAllowed =>
          s"$connect/$connector"
      }

      val malformedViaVisible = Rbac.visible(
        policy,
        principal,
        flags,
        targetCluster,
        Resource.Connector,
        action
      )(malformedConnectorNames)(identity)
      val malformedViaPredicate = malformedConnectorNames.filter(predicate)
      val malformedViaDecide = malformedConnectorNames.filter(item =>
        Rbac
          .decide(
            policy,
            principal,
            flags,
            AccessRequest(
              targetCluster,
              List(ResourceAccess(Resource.Connector, Some(item), Set(action), None)),
              OperationName("connector.visibility.malformed.law")
            )
          )
          .isAllowed
      )

      validViaVisible == validViaDecide &&
      validViaPredicate == validViaDecide &&
      malformedViaVisible == malformedViaDecide &&
      malformedViaPredicate == malformedViaDecide
    }
  }

  // -- Coarse any-named accesses (RequestBody edge checks) ------------------------------------------

  test("anyNamed matches any named permission, ignores unnamed ones, and enforces read-only") {
    val namedTopicPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("creators"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Topic, Some(compile("payments\\..*")), Set(Action.TopicCreate)))
        )
      ),
      None
    )
    val unnamedTopicPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("creators"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Topic, None, Set(Action.TopicCreate)))
        )
      ),
      None
    )

    val createReq = AccessRequest(
      Cluster,
      "createTopic",
      ResourceAccess.anyNamed(Resource.Topic, Action.TopicCreate)
    )

    assertEquals(
      Rbac.decide(namedTopicPolicy, user(RoleName.unsafe("creators")), Writable, createReq),
      Decision.Allowed
    )
    assertEquals(
      Rbac.decide(unnamedTopicPolicy, user(RoleName.unsafe("creators")), Writable, createReq),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, None, Set(Action.TopicCreate)))
    )
    assertEquals(
      Rbac.decide(namedTopicPolicy, user(RoleName.unsafe("creators")), ReadOnly, createReq),
      Decision.Denied(DenialReason.ReadOnlyCluster(Cluster, Set(Action.TopicCreate)))
    )
    assertEquals(
      Rbac.decide(RbacPolicy.Disabled, user(), ReadOnly, createReq),
      Decision.Denied(DenialReason.ReadOnlyCluster(Cluster, Set(Action.TopicCreate)))
    )
  }

  test("anyNamed for Connector falls back to parent Connect via onParentConnect") {
    val connectPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-ops"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectOperate)))
        )
      ),
      None
    )
    val connectorPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connector-ops"),
          Set(Cluster),
          Nil,
          List(
            RbacPolicy.permission(
              Resource.Connector,
              Some(compile("payments/orders-sink")),
              Set(Action.ConnectorOperate)
            )
          )
        )
      ),
      None
    )

    val operateReq = AccessRequest(
      Cluster,
      "operateConnector",
      ResourceAccess.anyNamed(Resource.Connector, Action.ConnectorOperate)
    )

    assertEquals(
      Rbac.decide(connectPolicy, user(RoleName.unsafe("connect-ops")), Writable, operateReq),
      Decision.Allowed
    )
    assertEquals(
      Rbac.decide(connectorPolicy, user(RoleName.unsafe("connector-ops")), Writable, operateReq),
      Decision.Allowed
    )
    assertEquals(
      Rbac.decide(connectPolicy, user(RoleName.unsafe("connect-ops")), ReadOnly, operateReq),
      Decision.Denied(DenialReason.ReadOnlyCluster(Cluster, Set(Action.ConnectorOperate)))
    )
  }

  test("connector and anyNamed omit parent Connect fallback when any action lacks onParentConnect") {
    val connectPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-admins"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectEdit)))
        )
      ),
      None
    )

    val mixedConnector =
      ResourceAccess.connector("payments", "sink", Action.ConnectorEdit, Action.TopicDelete)
    assertEquals(mixedConnector.fallback, None)
    assert(
      !Rbac
        .decide(
          connectPolicy,
          user(RoleName.unsafe("connect-admins")),
          Writable,
          AccessRequest(Cluster, "mixedConnector", mixedConnector)
        )
        .isAllowed
    )

    val mixedAnyNamed =
      ResourceAccess.anyNamed(Resource.Connector, Action.ConnectorEdit, Action.TopicDelete)
    assertEquals(mixedAnyNamed.fallback, None)
    assert(
      !Rbac
        .decide(
          connectPolicy,
          user(RoleName.unsafe("connect-admins")),
          Writable,
          AccessRequest(Cluster, "mixedAnyNamed", mixedAnyNamed)
        )
        .isAllowed
    )

    assertEquals(ResourceAccess.connector("payments", "sink").fallback, None)
    assertEquals(ResourceAccess.anyNamed(Resource.Connector).fallback, None)
  }

  // -- Role resolution ------------------------------------------------------------------------------

  test("aSubjectMatchesItsOwnProviderOnly") {
    val github = Subject(Provider.OauthGithub, SubjectKind.Organization, "acme", isRegex = false)
    val policy = RbacPolicy(
      List(Role(RoleName.unsafe("acme"), Set(Cluster), List(github), List.empty)),
      None
    )

    val fromGithub =
      Map(Provider.OauthGithub -> IdentityAttributes(Map(SubjectKind.Organization -> Set("acme"))))
    val fromLdap = Map(Provider.Ldap -> IdentityAttributes(Map(SubjectKind.Organization -> Set("acme"))))

    assertEquals(Rbac.resolveRoles(policy, fromGithub), Set(RoleName.unsafe("acme")))
    assertEquals(Rbac.resolveRoles(policy, fromLdap), Set.empty[RoleName])
  }

  test("aNonRegexSubjectIsMatchedCaseInsensitively") {
    val subject = Subject(Provider.Ldap, SubjectKind.User, "Alice", isRegex = false)
    assert(subject.matches("alice"))
    assert(subject.matches("ALICE"))
    assert(!subject.matches("alice2"))
  }

  test("aRegexSubjectMustMatchInFull") {
    val subject = Subject(Provider.Ldap, SubjectKind.Group, "team-.*", isRegex = true)
    assert(subject.matches("team-platform"))
    assert(!subject.matches("other-team-platform"))
  }

  test("aRegexSubjectThatDoesNotCompileMatchesNothing") {
    // It must not throw at login. A configuration mistake that made every sign-in fail with a stack trace
    // would be a worse outcome than the role simply not applying, and the pattern linter is where an
    // operator is told about it.
    val subject = Subject(Provider.Ldap, SubjectKind.Group, "team-[", isRegex = true)
    assert(!subject.matches("team-platform"))
  }

  test("ResourceAccess.anyNamedSet and connectorSet match varargs factories including parent fallback") {
    assertEquals(
      ResourceAccess.anyNamedSet(Resource.Topic, Set(Action.TopicCreate, Action.TopicEdit)),
      ResourceAccess.anyNamed(Resource.Topic, Action.TopicCreate, Action.TopicEdit)
    )
    assertEquals(
      ResourceAccess.anyNamedSet(Resource.Connector, Set(Action.ConnectorEdit, Action.ConnectorOperate)),
      ResourceAccess.anyNamed(Resource.Connector, Action.ConnectorEdit, Action.ConnectorOperate)
    )
    assertEquals(
      ResourceAccess.connectorSet("payments", "sink", Set(Action.ConnectorEdit, Action.ConnectorOperate)),
      ResourceAccess.connector("payments", "sink", Action.ConnectorEdit, Action.ConnectorOperate)
    )
    assertEquals(
      ResourceAccess.connectorSet("payments", "sink", Set.empty),
      ResourceAccess.connector("payments", "sink")
    )
  }

  test("RbacPolicy.held caches the single-role list without per-call allocation") {
    val policy = RbacPolicy(List(readers, editors), None)
    val query = Set(RoleName.unsafe("editors"))
    val first = policy.held(query)
    val second = policy.held(query)
    assertEquals(first, List(editors))
    assert(first eq second, "single-role held lookup must return the cached List[Role]")
  }

  test("empty-permission held role falls back to defaultRole while cross-resource held role does not") {
    val default = DefaultRole(
      List(
        RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView)),
        RbacPolicy.permission(Resource.ConsumerGroup, Some(compile("cg-.*")), Set(Action.ConsumerGroupView))
      )
    )
    val emptyRole = Role(RoleName.unsafe("empty"), Set(Cluster), Nil, Nil)
    val groupOnlyRole = Role(
      RoleName.unsafe("group-only"),
      Set(Cluster),
      Nil,
      List(
        RbacPolicy.permission(Resource.ConsumerGroup, Some(compile("cg-1")), Set(Action.ConsumerGroupView))
      )
    )
    val policy = RbacPolicy(List(emptyRole, groupOnlyRole), Some(default))

    // Held role on cluster with zero permissions falls back to defaultRole.
    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("empty")), Writable, viewing("orders")),
      Decision.Allowed
    )
    assertEquals(
      Rbac.visible(
        policy,
        user(RoleName.unsafe("empty")),
        Writable,
        Some(Cluster),
        Resource.Topic,
        Action.TopicView
      )(
        List("orders", "payments")
      )(identity),
      List("orders")
    )

    // Held role on cluster granting a different resource suppresses defaultRole for Topic too.
    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("group-only")), Writable, viewing("orders")),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("orders"), Set(Action.TopicView)))
    )
    assertEquals(
      Rbac.visible(
        policy,
        user(RoleName.unsafe("group-only")),
        Writable,
        Some(Cluster),
        Resource.Topic,
        Action.TopicView
      )(List("orders", "payments"))(identity),
      Nil
    )
  }

  test("overlapping roles with duplicate patterns deduplicate cleanly in visible and visibilityPredicate") {
    val roleA = Role(
      RoleName.unsafe("a"),
      Set(Cluster),
      Nil,
      List(
        RbacPolicy.permission(Resource.Topic, Some(compile("orders.*")), Set(Action.TopicView)),
        RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectView)),
        RbacPolicy.permission(Resource.Connector, Some(compile("payments/sink")), Set(Action.ConnectorView))
      )
    )
    val roleB = Role(
      RoleName.unsafe("b"),
      Set(Cluster),
      Nil,
      List(
        RbacPolicy.permission(Resource.Topic, Some(compile("orders.*")), Set(Action.TopicView)),
        RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectView)),
        RbacPolicy.permission(Resource.Connector, Some(compile("payments/sink")), Set(Action.ConnectorView))
      )
    )
    val policy = RbacPolicy(List(roleA, roleB), None)
    val p = user(RoleName.unsafe("a"), RoleName.unsafe("b"))

    assertEquals(
      Rbac.visible(policy, p, Writable, Some(Cluster), Resource.Topic, Action.TopicView)(
        List("orders", "orders-dlq", "other")
      )(identity),
      List("orders", "orders-dlq")
    )
    val pred =
      Rbac.visibilityPredicate(policy, p, Writable, Some(Cluster), Resource.Connector, Action.ConnectorView)
    assert(pred("payments/sink"))
    assert(pred("payments/other"))
    assert(!pred("analytics/sink"))
  }

  test("effectivePermissions selects cluster roles, falls back to defaultRole, and handles global/disabled") {
    val defaultPerm = RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView))
    val defaultRole = DefaultRole(List(defaultPerm))
    val emptyRole = Role(RoleName.unsafe("empty"), Set(Cluster), Nil, Nil)
    val stagingRole = readers
    val prodRole = editors
    val policy = RbacPolicy(List(prodRole, stagingRole, emptyRole), Some(defaultRole))

    // Matching cluster role with permissions suppresses defaultRole.
    assertEquals(
      Rbac.effectivePermissions(policy, user(RoleName.unsafe("editors")), Some(Cluster)),
      prodRole.permissions
    )

    // Held role on cluster with zero permissions falls back to defaultRole.
    assertEquals(
      Rbac.effectivePermissions(policy, user(RoleName.unsafe("empty")), Some(Cluster)),
      defaultRole.permissions
    )

    // Held role on another cluster only falls back to defaultRole.
    assertEquals(
      Rbac.effectivePermissions(policy, user(RoleName.unsafe("readers")), Some(Cluster)),
      defaultRole.permissions
    )

    // cluster = None collects permissions across all held roles regardless of cluster.
    assertEquals(
      Rbac.effectivePermissions(
        policy,
        user(RoleName.unsafe("editors"), RoleName.unsafe("readers")),
        None
      ),
      prodRole.permissions ++ stagingRole.permissions
    )

    // cluster = None with only empty/unheld roles falls back to defaultRole.
    assertEquals(
      Rbac.effectivePermissions(policy, user(RoleName.unsafe("empty")), None),
      defaultRole.permissions
    )
    assertEquals(
      Rbac.effectivePermissions(policy, user(), None),
      defaultRole.permissions
    )

    // Policy without defaultRole yields Nil when no held role contributes permissions.
    val noDefault = RbacPolicy(List(prodRole, stagingRole, emptyRole), None)
    assertEquals(
      Rbac.effectivePermissions(noDefault, user(RoleName.unsafe("empty")), Some(Cluster)),
      Nil
    )
    assertEquals(
      Rbac.effectivePermissions(noDefault, user(RoleName.unsafe("readers")), Some(Cluster)),
      Nil
    )

    // Disabled policy has no roles and no defaultRole.
    assertEquals(
      Rbac.effectivePermissions(RbacPolicy.Disabled, user(RoleName.unsafe("editors")), Some(Cluster)),
      Nil
    )
    assertEquals(Rbac.effectivePermissions(RbacPolicy.Disabled, user(), None), Nil)
  }

  property("effectivePermissions matches the permissions decide consults on every enabled policy") {
    val setup = for {
      policy <- enabledPolicy
      principal <- principalIn(policy)
      targetCluster <- Gen.oneOf(None, Some(Cluster), Some(ClusterId.unsafe("nowhere")))
      target <- resource
      action <- Gen.oneOf(target.allActions.toList)
    } yield (policy, principal, targetCluster, target, action)

    forAll(setup) { case (policy, principal, targetCluster, target, action) =>
      val effective = Rbac.effectivePermissions(policy, principal, targetCluster)
      val sampleName = Option.when(target.isNamed)("orders")
      val accessReq = AccessRequest(
        targetCluster,
        List(ResourceAccess(target, sampleName, Set(action), None)),
        OperationName("effective.law")
      )
      val decided = Rbac.decide(policy, principal, Writable, accessReq)

      decided match {
        case Decision.Denied(DenialReason.NoClusterAccess(_)) =>
          targetCluster.isDefined && policy.defaultRole.isEmpty
        case other =>
          val expectedAllowed =
            effective.exists(p => p.covers(target, sampleName) && p.actions.contains(action))
          other.isAllowed == expectedAllowed
      }
    }
  }

  test("AccessRequest.global skips cluster and read-only gates and checks held roles across all clusters") {
    val appConfigRole = Role(
      RoleName.unsafe("global-admins"),
      Set(ClusterId.unsafe("staging")),
      Nil,
      List(RbacPolicy.permission(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit)))
    )
    val policy = RbacPolicy(List(appConfigRole), None)
    val globalReq = AccessRequest.global(
      "updateConfig",
      ResourceAccess.unnamed(Resource.ApplicationConfig, Action.ApplicationConfigEdit)
    )

    assertEquals(globalReq.cluster, None)
    assertEquals(globalReq.operation, OperationName("updateConfig"))
    assertEquals(
      Rbac.decide(policy, user(RoleName.unsafe("global-admins")), ReadOnly, globalReq),
      Decision.Allowed
    )
    assertEquals(
      Rbac.decide(policy, user(), ReadOnly, globalReq),
      Decision.Denied(
        DenialReason.MissingActions(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit))
      )
    )
  }

  test("resourceGate evaluates non-Connector fallback chains and preserves primary denial attribution") {
    val fallback2 = ResourceAccess.unnamed(Resource.ClusterConfig, Action.ClusterConfigEdit)
    val fallback1 = ResourceAccess(
      Resource.Audit,
      None,
      Set(Action.AuditView),
      Some(fallback2)
    )
    val primary = ResourceAccess(
      Resource.Topic,
      Some("orders"),
      Set(Action.TopicEdit, Action.TopicDelete),
      Some(fallback1)
    )
    val req = AccessRequest(Cluster, "chainedFallback", primary)

    // Allowed via first non-Connector fallback when primary is missing.
    val auditOnlyPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("auditor"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Audit, None, Set(Action.AuditView)))
        )
      ),
      None
    )
    assertEquals(
      Rbac.decide(auditOnlyPolicy, user(RoleName.unsafe("auditor")), Writable, req),
      Decision.Allowed
    )

    // Allowed via second chained fallback when primary and first fallback both miss.
    val configOnlyPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("cfg"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.ClusterConfig, None, Set(Action.ClusterConfigEdit)))
        )
      ),
      None
    )
    assertEquals(Rbac.decide(configOnlyPolicy, user(RoleName.unsafe("cfg")), Writable, req), Decision.Allowed)

    // When primary partially matches (TopicEdit granted, TopicDelete missing) and every fallback fails,
    // denial attribution keeps the primary resource, name, and only the missing primary actions.
    val partialPrimaryPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("partial"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicEdit)))
        )
      ),
      None
    )
    assertEquals(
      Rbac.decide(partialPrimaryPolicy, user(RoleName.unsafe("partial")), Writable, req),
      Decision.Denied(DenialReason.MissingActions(Resource.Topic, Some("orders"), Set(Action.TopicDelete)))
    )

    // Connector fallback whose parent Connect access only covers a subset of missing actions reports the
    // uncovered action on the original Connector resource.
    val partialParentFallback = ResourceAccess(
      resource = Resource.Connector,
      name = Some("payments/sink"),
      actions = Set(Action.ConnectorEdit, Action.ConnectorDelete),
      fallback = Some(ResourceAccess.named(Resource.Connect, "payments", Action.ConnectEdit))
    )
    val connectEditPolicy = RbacPolicy(
      List(
        Role(
          RoleName.unsafe("connect-editor"),
          Set(Cluster),
          Nil,
          List(RbacPolicy.permission(Resource.Connect, Some(compile("payments")), Set(Action.ConnectEdit)))
        )
      ),
      None
    )
    assertEquals(
      Rbac.decide(
        connectEditPolicy,
        user(RoleName.unsafe("connect-editor")),
        Writable,
        AccessRequest(Cluster, "partialParentFallback", partialParentFallback)
      ),
      Decision.Denied(
        DenialReason.MissingActions(Resource.Connector, Some("payments/sink"), Set(Action.ConnectorDelete))
      )
    )
  }

  test("Subject.matches and Rbac.resolveRoles reject Unicode homoglyphs spoofing ASCII subjects") {
    val adminRole = Role(
      RoleName.unsafe("admins"),
      Set(Cluster),
      List(
        Subject(Provider.Form, SubjectKind.User, "admin", isRegex = false),
        Subject(Provider.Oauth, SubjectKind.Group, "ops", isRegex = false),
        Subject(Provider.Oauth, SubjectKind.Group, "kafka-admins", isRegex = false)
      ),
      List(RbacPolicy.allPermission(Resource.Topic, Some(ResourcePattern.Everything)))
    )
    val policy = RbacPolicy(List(adminRole), None)

    // Legitimate ASCII case-insensitive matches still succeed even under Turkish locale.
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(
        Rbac.resolveRoles(
          policy,
          Map(Provider.Form -> IdentityAttributes(Map(SubjectKind.User -> Set("ADMIN"))))
        ),
        Set(RoleName.unsafe("admins"))
      )
      assertEquals(
        Rbac.resolveRoles(
          policy,
          Map(Provider.Oauth -> IdentityAttributes(Map(SubjectKind.Group -> Set("KAFKA-ADMINS"))))
        ),
        Set(RoleName.unsafe("admins"))
      )
    }

    // Homoglyphs U+0131 (dotless i), U+0130 (dotted I), U+017F (long s), U+212A (Kelvin K) must not match.
    val spoofedUsers = List("adm\u0131n", "adm\u0130n", "ADM\u0130N")
    spoofedUsers.foreach { spoof =>
      assertEquals(
        Rbac.resolveRoles(
          policy,
          Map(Provider.Form -> IdentityAttributes(Map(SubjectKind.User -> Set(spoof))))
        ),
        Set.empty[RoleName],
        s"spoofed user '$spoof' must not match ASCII subject 'admin'"
      )
    }

    val spoofedGroups = List("op\u017f", "\u212aafka-admins")
    spoofedGroups.foreach { spoof =>
      assertEquals(
        Rbac.resolveRoles(
          policy,
          Map(Provider.Oauth -> IdentityAttributes(Map(SubjectKind.Group -> Set(spoof))))
        ),
        Set.empty[RoleName],
        s"spoofed group '$spoof' must not match ASCII RBAC subject"
      )
    }

    // Cross-homoglyph pairs (U+0131 vs U+0130) must not collide with each other via ASCII 'I'/'i'.
    val dotlessSubject = Subject(Provider.Form, SubjectKind.User, "adm\u0131n", isRegex = false)
    assert(dotlessSubject.matches("adm\u0131n"))
    assert(!dotlessSubject.matches("adm\u0130n"))
    assert(!dotlessSubject.matches("admin"))
    assert(!dotlessSubject.matches("ADMIN"))

    // Non-ASCII case pairs (both characters non-ASCII) continue to match case-insensitively.
    val umlautSubject = Subject(Provider.Form, SubjectKind.User, "Äpfel", isRegex = false)
    assert(umlautSubject.matches("äpfel"))
    assert(umlautSubject.matches("ÄPFEL"))
    assert(!umlautSubject.matches("apfel"))
  }

  // -- Fixtures -------------------------------------------------------------------------------------

  private def compile(raw: String): ResourcePattern =
    ResourcePattern.compile(raw).getOrElse(ResourcePattern.Everything)

  private val orders: ResourcePattern = compile("orders")

  /** Names `staging` only, so that any question about `production` fails the cluster gate. */
  private val readers: Role = Role(
    RoleName.unsafe("readers"),
    Set(ClusterId.unsafe("staging")),
    List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
    List(RbacPolicy.permission(Resource.Topic, Some(orders), Set(Action.TopicView)))
  )

  /** Names `production` and grants something there, so the default role is not consulted. */
  private val editors: Role = Role(
    RoleName.unsafe("editors"),
    Set(Cluster),
    List(Subject(Provider.Oauth, SubjectKind.User, "tester", isRegex = false)),
    List(RbacPolicy.permission(Resource.Topic, Some(compile("payments")), Set(Action.TopicEdit)))
  )

  private def viewing(topic: String): AccessRequest =
    AccessRequest(Cluster, "viewTopic", ResourceAccess.named(Resource.Topic, topic, Action.TopicView))
}
