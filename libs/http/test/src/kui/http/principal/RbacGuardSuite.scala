package kui.http.principal

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import munit.CatsEffectSuite
import sttp.tapir.*

import kui.config.{ClusterConfig, LiveClusterState}
import kui.contracts.rbac.{EndpointAuthorization, ResourceRequirement}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.{ClusterId, RoleName, UserName}
import kui.observability.ContextKeys
import kui.observability.audit.LoggingAuditSink
import kui.security.rbac.*
import kui.security.{Principal, PrincipalKind}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The guard itself, constructed — which nothing in this repository did before.
  *
  * ==Why a suite here and not only in a service==
  *
  * `services/cluster/api`'s `ServiceRbacGuardSuite` drives real routes through a real server and is the
  * better test of the *seam*. What it cannot reach is the branch that fires when the question cannot be
  * formed at all: every endpoint a KUI service publishes carries a declaration, because each contract module
  * has a suite that fails the build if one does not. So `EndpointDecision.decide` never answers `Left` in
  * that suite, and `RbacGuard.fromPolicy`'s fail-closed branch was executed by nothing in the repository —
  * made to return `().asRight`, `./mill services.cluster.api.test` stayed at 752/752.
  *
  * An endpoint with no declaration is exactly what this file constructs, and it is not a contrived shape: it
  * is what a route added next year without one looks like from inside the guard. The rule the branch keeps is
  * the one `EndpointAuthorization.accessRequest`'s own scaladoc states — *"answering 'allowed' because the
  * question could not be formed is how authorization bypasses happen"* — and this is where it is asserted.
  */
final class RbacGuardSuite extends CatsEffectSuite {

  private val Cluster: ClusterId = ClusterId.unsafe("local")
  private val reader: RoleName = RoleName.unsafe("reader")

  private def principal(roles: RoleName*): Principal =
    Principal(UserName.unsafe("tester"), roles.toSet, PrincipalKind.Session)

  /** A policy granting `reader` the named actions over one resource, on this cluster only. */
  private def policy(resource: Resource, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(resource, None, actions.toSet))
        )
      ),
      defaultRole = None
    )

  /** A cluster-scoped read, declared the way every KUI endpoint declares itself. */
  private val declared: AnyEndpoint =
    endpoint.get
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "listTopics",
          ResourceRequirement.unnamed(Resource.Topic, Action.TopicView)
        )
      )

  /** The same path, with no declaration attached at all. This is the shape the fail-closed branch exists for.
    */
  private val undeclared: AnyEndpoint =
    endpoint.get.in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")

  /** An endpoint that names its resource with a path parameter its own path does not carry — the second way
    * `accessRequest` can fail to form a question, and the one a rename produces.
    */
  private val misdeclared: AnyEndpoint =
    endpoint.get
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" / path[String]("topic"))
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "getTopic",
          ResourceRequirement.named(Resource.Topic, "topicName", Action.TopicView)
        )
      )

  private def authorize(
      target: AnyEndpoint,
      requestPath: String,
      roles: Set[RoleName] = Set(reader),
      rbac: RbacPolicy = policy(Resource.Topic, Action.TopicView)
  ): IO[Either[kui.kernel.error.KuiError, Unit]] =
    FakeStructuredLogger[IO].flatMap { logger =>
      RbacGuard
        .fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
        .authorize(principal(roles.toSeq*), target, requestPath)
    }

  test("an endpoint that declares no permission is refused rather than allowed") {
    // The caller here holds the permission the *declared* endpoint needs, so a refusal cannot be a
    // permission failure: it is the guard refusing a question it could not form.
    authorize(undeclared, s"/internal/v1/clusters/${Cluster.value}/topics").map { decision =>
      assertEquals(decision.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
    }
  }

  test("an endpoint naming a path parameter its path does not carry is refused") {
    authorize(misdeclared, s"/internal/v1/clusters/${Cluster.value}/topics/orders").map { decision =>
      assertEquals(decision.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
    }
  }

  test("an undecidable endpoint is logged at error, because it is a bug and not a caller's mistake") {
    // `EndpointDecision`'s own scaladoc draws the distinction: a denial is a fact about the caller and
    // belongs in the audit trail; this is a fact about the code and should wake somebody. WARN and
    // ERROR are how the two are told apart by whatever reads the log.
    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](
        policy(Resource.Topic, Action.TopicView),
        _ => ClusterFlags.Writable,
        logger
      )

      guard
        .authorize(principal(reader), undeclared, s"/internal/v1/clusters/${Cluster.value}/topics")
        .flatMap(_ => logger.entries)
        .map { entries =>
          assertEquals(entries.map(_.level), List("error"))
          assert(
            entries.head.message.contains("could not be authorized"),
            entries.head.message
          )
        }
    }
  }

  test("a declared endpoint the caller holds the action for is allowed") {
    // The positive half, so that the two refusals above cannot be satisfied by a guard that refuses
    // everything — which is the shape a fail-closed assertion is easiest to fake with.
    authorize(declared, s"/internal/v1/clusters/${Cluster.value}/topics").map { decision =>
      assertEquals(decision, Right(()))
    }
  }

  test("a declared endpoint the caller holds no action for is refused by the ordinary denial branch") {
    authorize(
      declared,
      s"/internal/v1/clusters/${Cluster.value}/topics",
      rbac = policy(Resource.ConsumerGroup, Action.ConsumerGroupView)
    ).map { decision =>
      assertEquals(decision.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
    }
  }

  test("a denial is logged at warn, and an undecidable endpoint at error") {
    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](
        policy(Resource.ConsumerGroup, Action.ConsumerGroupView),
        _ => ClusterFlags.Writable,
        logger
      )

      guard
        .authorize(principal(reader), declared, s"/internal/v1/clusters/${Cluster.value}/topics")
        .flatMap(_ => logger.entries)
        .map(entries => assertEquals(entries.map(_.level), List("warn")))
    }
  }

  /** A cluster-scoped **write**, which is what a read-only cluster is allowed to refuse. */
  private val altering: AnyEndpoint =
    endpoint.post
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "createTopic",
          ResourceRequirement.unnamed(Resource.Topic, Action.TopicCreate)
        )
      )

  test("a write to a read-only cluster is refused by the service's own guard") {
    // ADR-021's second enforcement point, and the half of it nothing reached. Every existing case in
    // this file — and every route-driven case in the five service suites — hands the guard
    // `_ => ClusterFlags.Writable`, so `flagsFor`'s answer was never anything else: replacing the
    // lookup with a constant `Writable` left `libs.http.test` at 150, `services.cluster.api.test` at
    // 109 and the four other service `api` suites at 125, all green, with a read-only cluster's writes
    // allowed by the only check that runs when a caller reaches a service port directly.
    //
    // A service knows read-only from its own configuration precisely so the refusal does not depend on
    // the gateway having been asked first.
    val rbac = policy(Resource.Topic, Action.TopicCreate, Action.TopicView)

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags(readOnly = true), logger)

      guard
        .authorize(principal(reader), altering, s"/internal/v1/clusters/${Cluster.value}/topics")
        .map(decision => assertEquals(decision.left.map(_.code.wire), Left("KUI-FORBIDDEN")))
    }
  }

  test("the same write to a writable cluster is allowed, so the refusal is the flag and not the role") {
    // The other half, and it is what stops the case above from passing against a guard that refuses
    // every write: one caller, one policy, one endpoint, one bit different.
    val rbac = policy(Resource.Topic, Action.TopicCreate, Action.TopicView)

    FakeStructuredLogger[IO].flatMap { logger =>
      RbacGuard
        .fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
        .authorize(principal(reader), altering, s"/internal/v1/clusters/${Cluster.value}/topics")
        .map(decision => assertEquals(decision, Right(())))
    }
  }

  test("a read of a read-only cluster is still allowed, because read-only refuses writes and not reads") {
    FakeStructuredLogger[IO].flatMap { logger =>
      RbacGuard
        .fromPolicy[IO](policy(Resource.Topic, Action.TopicView), _ => ClusterFlags(readOnly = true), logger)
        .authorize(principal(reader), declared, s"/internal/v1/clusters/${Cluster.value}/topics")
        .map(decision => assertEquals(decision, Right(())))
    }
  }

  test("the cluster the flags are looked up for is the one named in the request path") {
    // Stated separately from the refusal above because the two failures are different: a guard that
    // ignores `flagsFor` and a guard that asks it about the wrong cluster both allow the write, and a
    // deployment with one read-only cluster beside three writable ones is where the second one hides.
    // `flagsFor` is a pure function, so what it was asked is recorded beside it rather than in `IO`.
    val asked = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](
        policy(Resource.Topic, Action.TopicCreate, Action.TopicView),
        id => {
          asked.updateAndGet(seen => seen :+ id.value)
          ClusterFlags(readOnly = true)
        },
        logger
      )

      guard
        .authorize(principal(reader), altering, "/internal/v1/clusters/frozen/topics")
        .map(_ => assertEquals(asked.get, List("frozen")))
    }
  }

  private val bodyNamedEndpoint: AnyEndpoint =
    endpoint.post
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "createTopic",
          ResourceRequirement.inBody(Resource.Topic, "name", Action.TopicCreate)
        )
      )

  private def patternPolicy(pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile(pattern).getOrElse(fail(s"'$pattern' does not compile"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  test("authorizeWithBody enforces exact pattern matching and fails closed on missing body fields") {
    val rbac = patternPolicy("sandbox\\..*", Action.TopicCreate)
    val reqPath = s"/internal/v1/clusters/${Cluster.value}/topics"

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      for {
        allowed <- guard.authorizeWithBody(
          principal(reader),
          bodyNamedEndpoint,
          reqPath,
          Map("name" -> List("sandbox.orders"))
        )
        denied <- guard.authorizeWithBody(
          principal(reader),
          bodyNamedEndpoint,
          reqPath,
          Map("name" -> List("production.orders"))
        )
        missing <- guard.authorizeWithBody(principal(reader), bodyNamedEndpoint, reqPath, Map.empty)
        logged <- logger.entries
      } yield {
        assertEquals(allowed, Right(()))
        assertEquals(denied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(missing.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(logged.map(_.level), List("warn", "error"))
      }
    }
  }

  test("authorizeResources enforces every resource in the list and respects read-only cluster flags") {
    val rbac = patternPolicy("payments\\..*", Action.TopicMessagesRead, Action.TopicMessagesProduce)

    FakeStructuredLogger[IO].flatMap { logger =>
      val writableGuard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val readOnlyGuard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags(readOnly = true), logger)

      for {
        allowed <- writableGuard.authorizeResources(
          principal(reader),
          Cluster,
          "track",
          List(
            ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicMessagesRead),
            ResourceAccess.named(Resource.Topic, "payments.refunds", Action.TopicMessagesRead)
          )
        )
        deniedOne <- writableGuard.authorizeResources(
          principal(reader),
          Cluster,
          "track",
          List(
            ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicMessagesRead),
            ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead)
          )
        )
        deniedReadOnly <- readOnlyGuard.authorizeResources(
          principal(reader),
          Cluster,
          "resend",
          List(ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicMessagesProduce))
        )
      } yield {
        assertEquals(allowed, Right(()))
        assertEquals(deniedOne.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(deniedReadOnly.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      }
    }
  }

  test("visibilityFilter enforces resource patterns when RBAC is enabled and fast-paths when disabled") {
    val rbac = patternPolicy("payments\\..*", Action.TopicView)

    FakeStructuredLogger[IO].map { logger =>
      val enabled = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val disabled = RbacGuard.fromPolicy[IO](RbacPolicy.Disabled, _ => ClusterFlags.Writable, logger)
      val allowAll = RbacGuard.allowAll[IO]

      val readerFilter =
        enabled.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicView)
      assert(readerFilter("payments.orders"))
      assert(!readerFilter("secrets"))

      val noRoleFilter = enabled.visibilityFilter(principal(), Cluster, Resource.Topic, Action.TopicView)
      assert(!noRoleFilter("payments.orders"))

      val otherCluster = enabled.visibilityFilter(
        principal(reader),
        ClusterId.unsafe("other"),
        Resource.Topic,
        Action.TopicView
      )
      assert(!otherCluster("payments.orders"))

      val disabledFilter = disabled.visibilityFilter(principal(), Cluster, Resource.Topic, Action.TopicView)
      assert(disabledFilter("secrets"))

      val allowAllFilter = allowAll.visibilityFilter(principal(), Cluster, Resource.Topic, Action.TopicView)
      assert(allowAllFilter("secrets"))
    }
  }

  private val deleteGroupEndpoint: AnyEndpoint =
    endpoint.delete
      .in(
        "internal" / "v1" / "clusters" / path[String]("clusterId") / "groups" / path[String]("groupId")
      )
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "deleteGroup",
          ResourceRequirement.named(Resource.ConsumerGroup, "groupId", Action.ConsumerGroupDelete)
        )
      )

  private val resetGroupWithBodyEndpoint: AnyEndpoint =
    endpoint.post
      .in(
        "internal" / "v1" / "clusters" / path[String]("clusterId") / "groups" / path[String]("groupId") /
          "offsets"
      )
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization(
          "resetGroupOffsets",
          List(
            ResourceRequirement.named(Resource.ConsumerGroup, "groupId", Action.ConsumerGroupResetOffsets),
            ResourceRequirement.inBody(Resource.Topic, "topic", Action.TopicView)
          )
        )
      )

  test(
    "authorizeSegments preserves %2F-decoded slashes inside path parameters and blocks cluster/read-only bypass"
  ) {
    val prod = ClusterId.unsafe("prod")
    val sandbox = ClusterId.unsafe("sandbox")
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(sandbox),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.ConsumerGroup,
              Some(ResourcePattern.compile("allowed|team/.*").getOrElse(fail("invalid regex"))),
              Set(Action.ConsumerGroupDelete)
            )
          )
        )
      ),
      defaultRole = None
    )
    val askedClusters = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)
    val flagsFor: ClusterId => ClusterFlags = id => {
      val _ = askedClusters.updateAndGet(_ :+ id.value)
      if id == prod then ClusterFlags(readOnly = true) else ClusterFlags.Writable
    }

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, flagsFor, logger)
      val spoofedSegments = List("internal", "v1", "clusters", "prod", "groups", "sandbox/groups/allowed")
      val allowedSegments = List("internal", "v1", "clusters", "sandbox", "groups", "team/orders")
      for {
        denied <- guard.authorizeSegments(
          principal(reader),
          deleteGroupEndpoint,
          "/internal/v1/clusters/prod/groups/sandbox/groups/allowed",
          spoofedSegments
        )
        allowed <- guard.authorizeSegments(
          principal(reader),
          deleteGroupEndpoint,
          "/internal/v1/clusters/sandbox/groups/team/orders",
          allowedSegments
        )
      } yield {
        assertEquals(denied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(allowed, Right(()))
        assertEquals(askedClusters.get, List("prod", "sandbox"))
      }
    }
  }

  test("authorizeWithBodySegments preserves %2F-decoded slashes and enforces cluster read-only flags") {
    val prod = ClusterId.unsafe("prod")
    val sandbox = ClusterId.unsafe("sandbox")
    val anyPattern = Some(ResourcePattern.compile(".*").getOrElse(fail("invalid regex")))
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(prod, sandbox),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.ConsumerGroup, anyPattern, Set(Action.ConsumerGroupResetOffsets)),
            RbacPolicy.permission(Resource.Topic, anyPattern, Set(Action.TopicView))
          )
        )
      ),
      defaultRole = None
    )
    val flagsFor: ClusterId => ClusterFlags =
      id => if id == prod then ClusterFlags(readOnly = true) else ClusterFlags.Writable

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, flagsFor, logger)
      for {
        deniedOnReadOnlyProd <- guard.authorizeWithBodySegments(
          principal(reader),
          resetGroupWithBodyEndpoint,
          "/internal/v1/clusters/prod/groups/sandbox/groups/allowed/offsets",
          List("internal", "v1", "clusters", "prod", "groups", "sandbox/groups/allowed", "offsets"),
          Map("topic" -> List("orders"))
        )
        allowedOnSandbox <- guard.authorizeWithBodySegments(
          principal(reader),
          resetGroupWithBodyEndpoint,
          "/internal/v1/clusters/sandbox/groups/team/orders/offsets",
          List("internal", "v1", "clusters", "sandbox", "groups", "team/orders", "offsets"),
          Map("topic" -> List("orders"))
        )
      } yield {
        assertEquals(deniedOnReadOnlyProd.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(allowedOnSandbox, Right(()))
      }
    }
  }

  test(
    "denial logs record hashed user.id instead of plaintext username and sanitize control characters in paths"
  ) {
    val sensitiveUser = Principal(
      UserName.unsafe("alice-private-login"),
      Set(reader),
      PrincipalKind.Session
    )
    val expectedUserId = PrincipalVerification.hashedUserId(sensitiveUser)
    val injectedPath = s"/internal/v1/clusters/${Cluster.value}/topics/bad\r\nFAKE=1\t\u0000\u007f"

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](
        policy(Resource.ConsumerGroup, Action.ConsumerGroupView),
        _ => ClusterFlags.Writable,
        logger
      )

      for {
        _ <- guard.authorizeSegments(
          sensitiveUser,
          declared,
          injectedPath,
          List("internal", "v1", "clusters", Cluster.value, "topics")
        )
        _ <- guard.authorizeResources(
          sensitiveUser,
          Cluster,
          "track\r\ninjected",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
        _ <- guard.authorizeSegments(
          sensitiveUser,
          undeclared,
          injectedPath,
          List("internal", "v1", "clusters", Cluster.value, "topics")
        )
        entries <- logger.entries
      } yield {
        assertEquals(entries.map(_.level), List("warn", "warn", "error"))

        entries.foreach { entry =>
          assert(
            !entry.context.contains("principal"),
            s"unexpected plaintext principal key: ${entry.context}"
          )
          assert(
            !entry.message.contains("alice-private-login"),
            s"raw username leaked in message: ${entry.message}"
          )
          entry.context.values.foreach { value =>
            assert(!value.contains("alice-private-login"), s"raw username leaked in MDC: ${entry.context}")
            assert(
              value.forall(c => c >= 0x20 && c != 0x7f),
              s"unsanitized control character in MDC value: $value"
            )
          }
        }

        val deniedEndpointEntry = entries(0)
        assertEquals(deniedEndpointEntry.context.get(ContextKeys.UserId), Some(expectedUserId))
        val sanitizedPath = deniedEndpointEntry.context.getOrElse("path", fail("missing path key"))
        assert(sanitizedPath.contains("\\r\\n"), sanitizedPath)
        assert(!sanitizedPath.contains("\r"), sanitizedPath)
        assert(!sanitizedPath.contains("\n"), sanitizedPath)

        val deniedResourcesEntry = entries(1)
        assertEquals(deniedResourcesEntry.context.get(ContextKeys.UserId), Some(expectedUserId))
        assertEquals(deniedResourcesEntry.context.get("operation"), Some("track\\r\\ninjected"))

        val undecidableEntry = entries(2)
        assert(
          undecidableEntry.context.get("path").exists(_.contains("\\r\\n")),
          undecidableEntry.context.toString
        )
      }
    }
  }

  test("denial and error logs neutralize C1 controls, Unicode line separators, and cap overlong paths") {
    val trickyPath =
      s"/internal/v1/clusters/${Cluster.value}/topics/c1\u0085nel\u009bcsi\u2028ls\u2029ps"
    val overlongPath = s"/internal/v1/clusters/${Cluster.value}/topics/${"x" * 2048}"
    val trickyOp = "track\u0085nel\u2028ls\u2029ps"

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](
        policy(Resource.ConsumerGroup, Action.ConsumerGroupView),
        _ => ClusterFlags.Writable,
        logger
      )

      for {
        _ <- guard.authorizeSegments(
          principal(reader),
          declared,
          trickyPath,
          List("internal", "v1", "clusters", Cluster.value, "topics")
        )
        _ <- guard.authorizeResources(
          principal(reader),
          Cluster,
          trickyOp,
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
        _ <- guard.authorizeSegments(
          principal(reader),
          undeclared,
          overlongPath,
          List("internal", "v1", "clusters", Cluster.value, "topics")
        )
        entries <- logger.entries
      } yield {
        assertEquals(entries.map(_.level), List("warn", "warn", "error"))

        val trickyLoggedPath = entries(0).context.getOrElse("path", fail("missing path"))
        assertEquals(trickyLoggedPath, LoggingAuditSink.sanitize(trickyPath))
        List('\u0085', '\u009b', '\u2028', '\u2029').foreach { unsafe =>
          assert(!trickyLoggedPath.contains(unsafe), s"unsafe char survived in path: $trickyLoggedPath")
        }

        val trickyLoggedOp = entries(1).context.getOrElse("operation", fail("missing operation"))
        assertEquals(trickyLoggedOp, LoggingAuditSink.sanitize(trickyOp))
        List('\u0085', '\u2028', '\u2029').foreach { unsafe =>
          assert(!trickyLoggedOp.contains(unsafe), s"unsafe char survived in operation: $trickyLoggedOp")
        }

        val cappedPath = entries(2).context.getOrElse("path", fail("missing overlong path"))
        assertEquals(cappedPath, LoggingAuditSink.sanitize(overlongPath))
        assert(cappedPath.endsWith("...(truncated)"), cappedPath)
        assert(cappedPath.length < 600, s"overlong path was not bounded: ${cappedPath.length}")
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // RbacGuard.live
  // ---------------------------------------------------------------------------------------------

  private val Prod: ClusterId = ClusterId.unsafe("prod")

  private val deleteConsumerGroupEndpoint: AnyEndpoint =
    endpoint.delete
      .in(
        "internal" / "v1" / "clusters" / path[String]("clusterId") / "consumer-groups" /
          path[String]("groupId")
      )
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "deleteConsumerGroup",
          ResourceRequirement.named(Resource.ConsumerGroup, "groupId", Action.ConsumerGroupDelete)
        )
      )

  /** `reader` may delete the `team/…` groups on `prod`, and nothing on any other cluster. */
  private val teamGroupsOnProd: RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Prod),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.ConsumerGroup,
              Some(ResourcePattern.compile("team/.*").getOrElse(fail("invalid regex"))),
              Set(Action.ConsumerGroupDelete)
            )
          )
        )
      ),
      defaultRole = None
    )

  /** The decorator shape `RbacGuard.live` replaces: correct-looking, and consulted through the trait's lossy
    * defaults for everything but `authorize`.
    */
  private def authorizeOnlyDecorator(
      policy: RbacPolicy,
      currentFlags: IO[ClusterId => ClusterFlags],
      logger: FakeStructuredLogger[IO]
  ): RbacGuard[IO] =
    new RbacGuard[IO] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): IO[Either[kui.kernel.error.KuiError, Unit]] =
        currentFlags.flatMap(flags =>
          RbacGuard.fromPolicy[IO](policy, flags, logger).authorize(principal, endpoint, requestPath)
        )
    }

  /** Flags that remember which clusters they were asked about. `flagsFor` is a pure function, so what it was
    * asked is recorded beside it rather than in `IO`, as in the read-only cases above.
    */
  private def recordingFlags(
      asked: java.util.concurrent.atomic.AtomicReference[List[String]]
  ): IO[ClusterId => ClusterFlags] =
    IO.pure { (id: ClusterId) =>
      val _ = asked.updateAndGet(seen => seen :+ id.value)
      ClusterFlags.Writable
    }

  test("live passes decoded segments through, so a %2F in a group id is decided for prod and team/app") {
    // The production shape: `DELETE /internal/v1/clusters/prod/consumer-groups/team%2Fapp`. The server
    // decodes the last segment to `team/app` and hands the guard the segments as they arrived; the
    // joined path has one `/` more than the endpoint has segments.
    val segments = List("internal", "v1", "clusters", "prod", "consumer-groups", "team/app")
    val joined = "/internal/v1/clusters/prod/consumer-groups/team/app"
    val askedLive = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)
    val askedNaive = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)

    for {
      logger <- FakeStructuredLogger[IO]
      live = RbacGuard.live[IO](teamGroupsOnProd, recordingFlags(askedLive), logger)
      naive = authorizeOnlyDecorator(teamGroupsOnProd, recordingFlags(askedNaive), logger)
      liveDecision <- live.authorizeSegments(principal(reader), deleteConsumerGroupEndpoint, joined, segments)
      naiveDecision <- naive.authorizeSegments(
        principal(reader),
        deleteConsumerGroupEndpoint,
        joined,
        segments
      )
      liveClusters <- IO(askedLive.get)
      naiveClusters <- IO(askedNaive.get)
    } yield {
      assertEquals(liveDecision, Right(()))
      assertEquals(liveClusters, List("prod"))

      // The control: the decorator `live` replaces falls back to re-splitting the joined path, whose extra
      // segment fails fixed-segment alignment in `EndpointAuthorization.pathValue` and fails closed before
      // any cluster lookup — proving the lossy default still breaks legitimate `%2F` requests that `live`
      // authorizes cleanly for `prod` and `team/app`.
      assertEquals(naiveDecision.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      assertEquals(naiveClusters, Nil)
    }
  }

  test("live refuses a %2F-smuggled group outside the granted pattern on the cluster in the path") {
    // The attack direction of the same alignment: the decoded group `other/team/app` does not match
    // `team/.*`, and a guard that re-split the path would instead have checked group `app`.
    val segments = List("internal", "v1", "clusters", "prod", "consumer-groups", "other/team/app")

    FakeStructuredLogger[IO].flatMap { logger =>
      RbacGuard
        .live[IO](teamGroupsOnProd, IO.pure(_ => ClusterFlags.Writable), logger)
        .authorizeSegments(
          principal(reader),
          deleteConsumerGroupEndpoint,
          "/internal/v1/clusters/prod/consumer-groups/other/team/app",
          segments
        )
        .map(decision => assertEquals(decision.left.map(_.code.wire), Left("KUI-FORBIDDEN")))
    }
  }

  test("live reads the current flags for every decision, so a cluster made read-only is refused writes") {
    val rbac = policy(Resource.Topic, Action.TopicCreate, Action.TopicView)
    val requestPath = s"/internal/v1/clusters/${Cluster.value}/topics"
    val segments = List("internal", "v1", "clusters", Cluster.value, "topics")

    for {
      logger <- FakeStructuredLogger[IO]
      readOnly <- Ref.of[IO, Boolean](false)
      reads <- Ref.of[IO, Int](0)
      flags = reads.update(_ + 1) >> readOnly.get.map(ro => (_: ClusterId) => ClusterFlags(readOnly = ro))
      guard = RbacGuard.live[IO](rbac, flags, logger)
      whileWritable <- guard.authorizeSegments(principal(reader), altering, requestPath, segments)
      _ <- readOnly.set(true)
      onceReadOnly <- guard.authorizeSegments(principal(reader), altering, requestPath, segments)
      readStillAllowed <- guard.authorize(principal(reader), declared, requestPath)
      count <- reads.get
    } yield {
      assertEquals(whileWritable, Right(()))
      assertEquals(onceReadOnly.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      assertEquals(readStillAllowed, Right(()))
      assertEquals(count, 3, "the flags must be read once per decision, not once per guard")
    }
  }

  test("live forwards body-named resources and segments to the real body check") {
    val rbac = patternPolicy("sandbox\\..*", Action.TopicCreate)
    val reqPath = s"/internal/v1/clusters/${Cluster.value}/topics"
    val segments = List("internal", "v1", "clusters", Cluster.value, "topics")

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.live[IO](rbac, IO.pure(_ => ClusterFlags.Writable), logger)
      for {
        allowed <- guard.authorizeWithBodySegments(
          principal(reader),
          bodyNamedEndpoint,
          reqPath,
          segments,
          Map("name" -> List("sandbox.orders"))
        )
        denied <- guard.authorizeWithBodySegments(
          principal(reader),
          bodyNamedEndpoint,
          reqPath,
          segments,
          Map("name" -> List("production.orders"))
        )
        deniedJoined <- guard.authorizeWithBody(
          principal(reader),
          bodyNamedEndpoint,
          reqPath,
          Map("name" -> List("production.orders"))
        )
      } yield {
        assertEquals(allowed, Right(()))
        // The trait's default would have checked the path alone and allowed both.
        assertEquals(denied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(deniedJoined.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      }
    }
  }

  test("live authorizeResources enforces policy and read-only flags while the trait default fails closed") {
    val rbac = patternPolicy("payments\\..*", Action.TopicMessagesRead, Action.TopicMessagesProduce)
    val secrets = List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
    val produce = List(ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicMessagesProduce))

    for {
      logger <- FakeStructuredLogger[IO]
      readOnly <- Ref.of[IO, Boolean](false)
      flags = readOnly.get.map(ro => (_: ClusterId) => ClusterFlags(readOnly = ro))
      live = RbacGuard.live[IO](rbac, flags, logger)
      naive = authorizeOnlyDecorator(rbac, flags, logger)
      refused <- live.authorizeResources(principal(reader), Cluster, "track", secrets)
      naiveRefused <- naive.authorizeResources(principal(reader), Cluster, "track", secrets)
      produceWhileWritable <- live.authorizeResources(principal(reader), Cluster, "resend", produce)
      _ <- readOnly.set(true)
      produceOnceReadOnly <- live.authorizeResources(principal(reader), Cluster, "resend", produce)
    } yield {
      assertEquals(refused.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      // Security (SEC-15): trait default now fails closed instead of failing open.
      assertEquals(naiveRefused.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      assertEquals(produceWhileWritable, Right(()))
      assertEquals(produceOnceReadOnly.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
    }
  }

  test("live visibilityFilter answers exactly what fromPolicy answers for VIEW, whatever the flags") {
    val rbac = patternPolicy("payments\\..*", Action.TopicView)
    val names = List("payments.orders", "payments.refunds", "secrets", "")
    val principals = List(principal(reader), principal())
    val clusters = List(Cluster, ClusterId.unsafe("other"))

    for {
      logger <- FakeStructuredLogger[IO]
      reads <- Ref.of[IO, Int](0)
      flags = reads.update(_ + 1).as((_: ClusterId) => ClusterFlags(readOnly = true))
      live = RbacGuard.live[IO](rbac, flags, logger)
      writable = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      readOnly = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags(readOnly = true), logger)
      disabled = RbacGuard.live[IO](RbacPolicy.Disabled, IO.pure(_ => ClusterFlags.Writable), logger)
      count <- reads.get
    } yield {
      for {
        who <- principals
        cluster <- clusters
        name <- names
      } {
        val expected = writable.visibilityFilter(who, cluster, Resource.Topic, Action.TopicView)(name)
        assertEquals(
          live.visibilityFilter(who, cluster, Resource.Topic, Action.TopicView)(name),
          expected,
          s"$who on ${cluster.value} seeing '$name'"
        )
        assertEquals(
          readOnly.visibilityFilter(who, cluster, Resource.Topic, Action.TopicView)(name),
          expected,
          "read-only must not affect VIEW, or delegating to writable flags would be wrong"
        )
      }
      assert(
        live.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicView)("payments.x")
      )
      assert(!live.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicView)("secrets"))
      assert(disabled.visibilityFilter(principal(), Cluster, Resource.Topic, Action.TopicView)("secrets"))
      assertEquals(count, 0, "a synchronous filter cannot have evaluated the effectful flags")
    }
  }

  test(
    "visibilityFilter compiles once per call, respects read-only for altering actions, and avoids per-row lookups"
  ) {
    val rbac = patternPolicy("payments\\..*", Action.TopicEdit)
    val flagCalls = new java.util.concurrent.atomic.AtomicInteger(0)

    FakeStructuredLogger[IO].map { logger =>
      val writable = RbacGuard.fromPolicy[IO](
        rbac,
        _ => {
          val _ = flagCalls.incrementAndGet()
          ClusterFlags.Writable
        },
        logger
      )
      val readOnly = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags(readOnly = true), logger)

      val predicate = writable.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicEdit)
      val names = List("payments.a", "payments.b", "payments.c", "secrets.a", "secrets.b")
      assertEquals(names.filter(predicate), List("payments.a", "payments.b", "payments.c"))
      assertEquals(flagCalls.get(), 1, "flagsFor must be evaluated once when compiling the predicate")

      val readOnlyPredicate =
        readOnly.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicEdit)
      assertEquals(names.filter(readOnlyPredicate), Nil)
    }
  }

  test("Forwarding delegates all six RbacGuard methods without falling back to lossy or fail-open defaults") {
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Prod),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.ConsumerGroup,
              Some(ResourcePattern.compile("team/.*").getOrElse(fail("invalid regex"))),
              Set(Action.ConsumerGroupDelete)
            ),
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile("sandbox\\..*").getOrElse(fail("invalid regex"))),
              Set(Action.TopicCreate, Action.TopicView, Action.TopicMessagesRead)
            )
          )
        )
      ),
      defaultRole = None
    )

    FakeStructuredLogger[IO].flatMap { logger =>
      val underlying = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val forwarded = new RbacGuard.Forwarding[IO](underlying) {}

      val segments = List("internal", "v1", "clusters", "prod", "consumer-groups", "team/app")
      val joined = "/internal/v1/clusters/prod/consumer-groups/team/app"
      val topicPath = s"/internal/v1/clusters/${Prod.value}/topics"
      val topicSegments = List("internal", "v1", "clusters", Prod.value, "topics")

      for {
        authDenied <- forwarded.authorize(principal(), declared, topicPath)
        segAllowed <- forwarded.authorizeSegments(
          principal(reader),
          deleteConsumerGroupEndpoint,
          joined,
          segments
        )
        bodyAllowed <- forwarded.authorizeWithBody(
          principal(reader),
          bodyNamedEndpoint,
          topicPath,
          Map("name" -> List("sandbox.orders"))
        )
        bodyDenied <- forwarded.authorizeWithBodySegments(
          principal(reader),
          bodyNamedEndpoint,
          topicPath,
          topicSegments,
          Map("name" -> List("production.orders"))
        )
        resDenied <- forwarded.authorizeResources(
          principal(reader),
          Prod,
          "track",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
      } yield {
        assertEquals(authDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(segAllowed, Right(()))
        assertEquals(bodyAllowed, Right(()))
        assertEquals(bodyDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(resDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        val filter = forwarded.visibilityFilter(principal(reader), Prod, Resource.Topic, Action.TopicView)
        assert(filter("sandbox.orders"))
        assert(!filter("secrets"))
      }
    }
  }

  test(
    "allowWhen admits matching non-body checks and forwards non-matching and body/resource/visibility checks"
  ) {
    val rbac = patternPolicy("sandbox\\..*", Action.TopicCreate, Action.TopicView, Action.TopicMessagesRead)
    val systemPrincipal = Principal(UserName.unsafe("kui-system"), Set.empty, PrincipalKind.System)
    val topicPath = s"/internal/v1/clusters/${Cluster.value}/topics"
    val topicSegments = List("internal", "v1", "clusters", Cluster.value, "topics")

    FakeStructuredLogger[IO].flatMap { logger =>
      val underlying = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val guard = RbacGuard.allowWhen[IO](underlying) { (who, ep) =>
        who.kind == PrincipalKind.System && EndpointAuthorization.of(ep).exists(_.operation == "listTopics")
      }

      for {
        systemRead <- guard.authorize(systemPrincipal, declared, topicPath)
        systemReadSeg <- guard.authorizeSegments(systemPrincipal, declared, topicPath, topicSegments)
        humanReadDenied <- guard.authorizeSegments(principal(), declared, topicPath, topicSegments)
        systemWriteDenied <- guard.authorizeSegments(systemPrincipal, altering, topicPath, topicSegments)
        bodyDenied <- guard.authorizeWithBodySegments(
          systemPrincipal,
          bodyNamedEndpoint,
          topicPath,
          topicSegments,
          Map("name" -> List("production.orders"))
        )
        resDenied <- guard.authorizeResources(
          systemPrincipal,
          Cluster,
          "track",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
      } yield {
        assertEquals(systemRead, Right(()))
        assertEquals(systemReadSeg, Right(()))
        assertEquals(humanReadDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(systemWriteDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(bodyDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(resDenied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        val filter = guard.visibilityFilter(systemPrincipal, Cluster, Resource.Topic, Action.TopicView)
        assert(!filter("sandbox.orders"))
      }
    }
  }

  test("cluster-scoped unnamed endpoints fail closed when clusterId cannot be resolved or is invalid") {
    val rbac = policy(Resource.Topic, Action.TopicCreate)

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags(readOnly = true), logger)
      val disabledGuard =
        RbacGuard.fromPolicy[IO](RbacPolicy.Disabled, _ => ClusterFlags(readOnly = true), logger)

      for {
        misaligned <- guard.authorizeSegments(
          principal(reader),
          altering,
          "/internal/v1/clusters/local/extra/topics",
          List("internal", "v1", "clusters", "local", "extra", "topics")
        )
        invalidCluster <- guard.authorizeSegments(
          principal(reader),
          altering,
          "/internal/v1/clusters/bad cluster/topics",
          List("internal", "v1", "clusters", "bad cluster", "topics")
        )
        misalignedDisabledRbac <- disabledGuard.authorizeSegments(
          principal(reader),
          altering,
          "/internal/v1/clusters/local/extra/topics",
          List("internal", "v1", "clusters", "local", "extra", "topics")
        )
        entries <- logger.entries
      } yield {
        assertEquals(misaligned.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(invalidCluster.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(misalignedDisabledRbac.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(entries.map(_.level), List("error", "error", "error"))
      }
    }
  }

  test("global endpoints carrying {clusterId} bypass cluster resolution and read-only cluster flags") {
    val globalClusterAdmin: AnyEndpoint =
      endpoint.put
        .in("internal" / "v1" / "clusters" / path[String]("clusterId"))
        .name("updateClusterConfig")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.global(
            "updateClusterConfig",
            ResourceRequirement.unnamed(Resource.ApplicationConfig, Action.ApplicationConfigEdit)
          )
        )
    val rbac = policy(Resource.ApplicationConfig, Action.ApplicationConfigEdit)
    val askedClusters = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)
    val flagsFor: ClusterId => ClusterFlags = id => {
      val _ = askedClusters.updateAndGet(_ :+ id.value)
      ClusterFlags(readOnly = true)
    }

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, flagsFor, logger)
      for {
        first <- guard.authorizeSegments(
          principal(reader),
          globalClusterAdmin,
          "/internal/v1/clusters/brand-new",
          List("internal", "v1", "clusters", "brand-new")
        )
        second <- guard.authorizeSegments(
          principal(reader),
          globalClusterAdmin,
          "/internal/v1/clusters/not a cluster id",
          List("internal", "v1", "clusters", "not a cluster id")
        )
      } yield {
        assertEquals(first, Right(()))
        assertEquals(second, Right(()))
        assertEquals(askedClusters.get, Nil, "global endpoints must not resolve a cluster or look up flags")
      }
    }
  }

  test(
    "cached cluster lookup preserves gateway prefix rewriting, %2F segments, error messages, and bounded overflow"
  ) {
    val anyPattern = ResourcePattern.compile(".*").getOrElse(fail("invalid regex"))
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.Topic, None, Set(Action.TopicView)),
            RbacPolicy.permission(Resource.Topic, Some(anyPattern), Set(Action.TopicView))
          )
        )
      ),
      defaultRole = None
    )
    val apiNamedEndpoint: AnyEndpoint =
      endpoint.get
        .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics" / path[String]("topic"))
        .name("getTopic")
        .attribute(
          EndpointAuthorization.Key,
          EndpointAuthorization.one(
            "getTopic",
            ResourceRequirement.named(Resource.Topic, "topic", Action.TopicView)
          )
        )

    FakeStructuredLogger[IO].flatMap { logger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val ephemeral = (0 until 1030).toList.map { i =>
        endpoint.get
          .in("internal" / "v1" / "clusters" / path[String]("clusterId") / s"ep$i")
          .name(s"ep$i")
          .attribute(
            EndpointAuthorization.Key,
            EndpointAuthorization.one(
              s"ep$i",
              ResourceRequirement.unnamed(Resource.Topic, Action.TopicView)
            )
          )
      }

      for {
        // First hit populates cache, second exercises cached /api gateway prefix and %2F-decoded segment,
        // third exercises empty-segment normalization.
        internalOk <- guard.authorizeSegments(
          principal(reader),
          apiNamedEndpoint,
          "/internal/v1/clusters/local/topics/orders",
          List("internal", "v1", "clusters", "local", "topics", "orders")
        )
        apiPrefixWithSlash <- guard.authorizeSegments(
          principal(reader),
          apiNamedEndpoint,
          "/kui/api/v1/clusters/local/topics/team/orders",
          List("", "kui", "api", "v1", "clusters", "local", "topics", "team/orders", "")
        )
        shortPath <- guard.authorizeSegments(
          principal(reader),
          apiNamedEndpoint,
          "/clusters/local",
          List("clusters", "local")
        )
        invalidCluster <- guard.authorizeSegments(
          principal(reader),
          apiNamedEndpoint,
          "/internal/v1/clusters/bad cluster/topics/orders",
          List("internal", "v1", "clusters", "bad cluster", "topics", "orders")
        )
        overflowResults <- ephemeral.zipWithIndex.traverse { (ep, i) =>
          guard.authorizeSegments(
            principal(reader),
            ep,
            s"/internal/v1/clusters/local/ep$i",
            List("internal", "v1", "clusters", "local", s"ep$i")
          )
        }
        entries <- logger.entries
      } yield {
        assertEquals(internalOk, Right(()))
        assertEquals(apiPrefixWithSlash, Right(()))
        assertEquals(shortPath.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(invalidCluster.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(overflowResults.size, 1030)
        assert(overflowResults.forall(_ == Right(())))
        assertEquals(entries.map(_.level), List("error", "error"))
        assert(
          entries(0).message.contains(
            "getTopic names its cluster with the path parameter 'clusterId', which this request's path does not carry"
          ),
          entries(0).message
        )
        assert(
          entries(1).message.contains("getTopic received an invalid 'clusterId' path parameter"),
          entries(1).message
        )
      }
    }
  }

  test(
    "isClusterVisible filters silently without refusal WARN logs across fromPolicy, live, Forwarding, and allowWhen"
  ) {
    val hiddenCluster = ClusterId.unsafe("hidden")
    val clusterScopedList: AnyEndpoint =
      endpoint.get
        .in("internal" / "v1" / "clusters")
        .name("cluster.list")
        .attribute(EndpointAuthorization.Key, EndpointAuthorization.clusterScoped("cluster.list"))
    val rbac = policy(Resource.Topic, Action.TopicView)
    val systemPrincipal = Principal(UserName.unsafe("kui-system"), Set.empty, PrincipalKind.System)

    FakeStructuredLogger[IO].flatMap { logger =>
      val fromPolicy = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      val live = RbacGuard.live[IO](rbac, IO.pure(_ => ClusterFlags.Writable), logger)
      val forwarded = new RbacGuard.Forwarding[IO](live) {}
      val admitted = RbacGuard.allowWhen[IO](live) { (who, ep) =>
        who.kind == PrincipalKind.System && EndpointAuthorization.of(ep).exists(_.operation == "cluster.list")
      }

      for {
        fpAllowed <- fromPolicy.isClusterVisible(principal(reader), clusterScopedList, Cluster)
        fpHidden <- fromPolicy.isClusterVisible(principal(reader), clusterScopedList, hiddenCluster)
        fpRoleless <- fromPolicy.isClusterVisible(principal(), clusterScopedList, Cluster)
        liveAllowed <- live.isClusterVisible(principal(reader), clusterScopedList, Cluster)
        liveHidden <- live.isClusterVisible(principal(reader), clusterScopedList, hiddenCluster)
        fwdAllowed <- forwarded.isClusterVisible(principal(reader), clusterScopedList, Cluster)
        fwdHidden <- forwarded.isClusterVisible(principal(reader), clusterScopedList, hiddenCluster)
        sysAdmitted <- admitted.isClusterVisible(systemPrincipal, clusterScopedList, hiddenCluster)
        humanHidden <- admitted.isClusterVisible(principal(reader), clusterScopedList, hiddenCluster)
        allowAllVisible <- RbacGuard
          .allowAll[IO]
          .isClusterVisible(principal(), clusterScopedList, hiddenCluster)
        entriesAfterFiltering <- logger.entries
        undeclaredVisible <- live.isClusterVisible(principal(reader), undeclared, Cluster)
        entriesAfterUndeclared <- logger.entries
      } yield {
        assertEquals(fpAllowed, true)
        assertEquals(fpHidden, false)
        assertEquals(fpRoleless, false)
        assertEquals(liveAllowed, true)
        assertEquals(liveHidden, false)
        assertEquals(fwdAllowed, true)
        assertEquals(fwdHidden, false)
        assertEquals(sysAdmitted, true)
        assertEquals(humanHidden, false)
        assertEquals(allowAllVisible, true)
        assertEquals(entriesAfterFiltering, Nil, s"expected zero refusal logs, got $entriesAfterFiltering")
        assertEquals(undeclaredVisible, false)
        assertEquals(entriesAfterUndeclared.map(_.level), List("error"))
      }
    }
  }

  test("default isClusterVisible delegates to authorize with the endpoint's cluster path") {
    val seenPaths = new java.util.concurrent.atomic.AtomicReference[List[String]](Nil)
    val customGuard = new RbacGuard[IO] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): IO[Either[kui.kernel.error.KuiError, Unit]] =
        IO {
          val _ = seenPaths.updateAndGet(_ :+ requestPath)
          if requestPath.contains(Cluster.value) then Right(())
          else Left(kui.kernel.error.ApplicationError.Forbidden("denied"))
        }
    }

    for {
      ok <- customGuard.isClusterVisible(principal(reader), declared, Cluster)
      denied <- customGuard.isClusterVisible(principal(reader), declared, ClusterId.unsafe("other"))
      paths <- IO(seenPaths.get)
    } yield {
      assertEquals(ok, true)
      assertEquals(denied, false)
      assertEquals(
        paths,
        List(s"/internal/v1/clusters/${Cluster.value}/topics", "/internal/v1/clusters/other/topics")
      )
    }
  }

  test(
    "PolicyGuard returns typed 403 / false instead of crashing when logger fails or throws across all paths"
  ) {
    val raisingLogger = new FailingStructuredLogger[IO](new IllegalStateException("appender failed"))
    val throwingLogger = new org.typelevel.log4cats.StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("appender threw synchronously")
      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom
      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

    val rbac = policy(Resource.ConsumerGroup, Action.ConsumerGroupView)
    val reqPath = s"/internal/v1/clusters/${Cluster.value}/topics"

    List(raisingLogger, throwingLogger).traverse_ { badLogger =>
      val guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, badLogger)
      for {
        deniedEndpoint <- guard.authorize(principal(reader), declared, reqPath)
        undecidableEndpoint <- guard.authorize(principal(reader), undeclared, reqPath)
        deniedResources <- guard.authorizeResources(
          principal(reader),
          Cluster,
          "track",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
        undecidableVisible <- guard.isClusterVisible(principal(reader), undeclared, Cluster)
      } yield {
        assertEquals(deniedEndpoint.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(undecidableEndpoint.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(deniedResources.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
        assertEquals(undecidableVisible, false)
      }
    }
  }

  test("liveClusterFlagsFromState enforces Removed, unknown-cluster, Present, and Unloaded precedence") {
    val staticReadOnly = ClusterId.unsafe("static-ro")
    val staticWritable = ClusterId.unsafe("static-rw")
    val unknown = ClusterId.unsafe("ghost")

    def cfg(id: ClusterId, readOnly: Boolean): ClusterConfig =
      ClusterConfig(
        id = id,
        name = id.value,
        bootstrapServers = BootstrapServers.unsafe("broker:9092"),
        security = ClusterSecurity.Plaintext,
        properties = ClientProperties.empty,
        readOnly = readOnly,
        admin = AdminTuning.default
      )

    val clusters = List(cfg(staticReadOnly, readOnly = true), cfg(staticWritable, readOnly = false))
    val stateMap = Map(
      staticReadOnly -> LiveClusterState.Removed,
      staticWritable -> LiveClusterState.Present(readOnly = true),
      unknown -> LiveClusterState.Present(readOnly = false)
    )
    val stateOf: IO[ClusterId => LiveClusterState] =
      IO.pure(id => stateMap.getOrElse(id, LiveClusterState.Unloaded))

    for {
      failClosed <- RbacGuard.liveClusterFlagsFromState[IO](clusters, stateOf)
      writableUnknown <- RbacGuard.liveClusterFlagsFromState[IO](
        clusters,
        stateOf,
        unknownClusterFlags = ClusterFlags.Writable
      )
      unloaded <- RbacGuard.liveClusterFlagsFromState[IO](clusters, IO.pure(_ => LiveClusterState.Unloaded))
      fromReadOnly <- RbacGuard.liveClusterFlags[IO](
        clusters,
        IO.pure {
          case id if id == staticReadOnly => Some(false)
          case id if id == unknown => Some(false)
          case _ => None
        }
      )
    } yield {
      // Removed clears stale static readOnly so 404 is not masked by 403.
      assertEquals(failClosed(staticReadOnly), ClusterFlags.Writable)
      // Live Present overrides static readOnly.
      assertEquals(failClosed(staticWritable), ClusterFlags(readOnly = true))
      // Unknown cluster fails closed by default even if live lookup claims Present(false).
      assertEquals(failClosed(unknown), ClusterFlags(readOnly = true))
      // Explicit unknownClusterFlags = Writable preserves Connect's 404 semantics.
      assertEquals(writableUnknown(unknown), ClusterFlags.Writable)
      // Unloaded falls back to static config for known clusters and fails closed for unknown.
      assertEquals(unloaded(staticReadOnly), ClusterFlags(readOnly = true))
      assertEquals(unloaded(staticWritable), ClusterFlags.Writable)
      assertEquals(unloaded(unknown), ClusterFlags(readOnly = true))
      // liveClusterFlags delegates cleanly via LiveClusterState.fromReadOnly.
      assertEquals(fromReadOnly(staticReadOnly), ClusterFlags.Writable)
      assertEquals(fromReadOnly(staticWritable), ClusterFlags.Writable)
      assertEquals(fromReadOnly(unknown), ClusterFlags(readOnly = true))
    }
  }

  test("SEC-15: minimal custom RbacGuard fails closed on authorizeResources and visibilityFilter defaults") {
    val minimal = new RbacGuard[IO] {
      def authorize(
          principal: Principal,
          endpoint: AnyEndpoint,
          requestPath: String
      ): IO[Either[kui.kernel.error.KuiError, Unit]] = IO.pure(Right(()))
    }

    for {
      res <- minimal.authorizeResources(
        principal(reader),
        Cluster,
        "topic.track",
        List(ResourceAccess(Resource.Topic, Some("orders"), Set(Action.TopicMessagesRead), None, false))
      )
    } yield {
      assertEquals(res.left.map(_.code), Left(kui.kernel.error.ErrorCode.Forbidden))
      val filter = minimal.visibilityFilter(principal(reader), Cluster, Resource.Topic, Action.TopicView)
      assertEquals(filter("orders"), false)
    }
  }
}
