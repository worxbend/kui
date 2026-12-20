package kui.consumer.app

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.Resource
import munit.CatsEffectSuite

import kui.config.{ClusterConfig, ConsumersConfig}
import kui.consumer.contract.{ConsumerEndpoints, ConsumerMutationEndpoints}
import kui.kernel.Secret
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.testkit.fakes.FakeStructuredLogger

/** The consumer service's composition root: what it serves, what it starts, and which signing key it used.
  *
  * The first two are the properties every KUI `app` module has and this one had no suite for. The third is
  * the one specific to this service, and it is the reason the module is no longer empty: the key that signs
  * an offset-reset plan token used to be generated per process, so a wizard an operator left open across a
  * restart could never be applied, and a second replica rejected the first one's tokens. It is configuration
  * now, and the only thing a composition-root suite can observe about a secret is which of the two paths was
  * taken — so that is what is asserted, through the line the wiring is required to log.
  */
final class ConsumerWiringSuite extends CatsEffectSuite {

  /** No clusters, because a configured cluster would have this suite open Kafka connections to nothing.
    *
    * That is not a limitation of the fixture; it is the property under test in `wiringOpensNoKafkaConnection`
    * below. The pool creates a client on first use and the first use is the background pass, so an empty
    * cluster list and a full one differ only in whether that fiber has anything to scrape.
    */
  private def wiring(
      cursorKey: Option[Secret[String]] = None,
      clusters: List[ClusterConfig] = Nil,
      refreshInterval: scala.concurrent.duration.FiniteDuration = ConsumersConfig.DefaultRefreshInterval
  ): Resource[IO, (ConsumerServer[IO], FakeStructuredLogger[IO])] =
    FakeStructuredLogger[IO].toResource.flatMap(logger =>
      ConsumerWiring
        .make[IO](
          clusters,
          kui.security.rbac.RbacPolicy.Disabled,
          refreshInterval,
          cursorKey,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
        .map(server => (server, logger))
    )

  test("wiringServesEveryEndpointTheContractPublishesAndNothingElse") {
    wiring().use { (server, _) =>
      IO {
        val served = server.routes.map(_.endpoint.showPathTemplate(showQueryParam = None)).toSet

        (ConsumerEndpoints.all ++ ConsumerMutationEndpoints.all).foreach(endpoint =>
          assert(
            served.contains(endpoint.showPathTemplate(showQueryParam = None)),
            s"$served does not serve $endpoint"
          )
        )

        // The count, not only the containment: a route served with no contract entry is a route that
        // appears in no OpenAPI document and that no client can be generated for.
        assertEquals(
          server.routes.size,
          ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3
        )
      }
    }
  }

  test("wiringBindsNoPortAndIsSafeToAllocateTwice") {
    // The ADR-010 property: `make` stops one step short of a running server, which is what lets the
    // all-in-one process mount this service beside three others over one listener. A wiring that bound a
    // port would fail the second allocation with "address already in use".
    for {
      first <- wiring().use((server, _) => IO.pure(server.routes.size))
      second <- wiring().use((server, _) => IO.pure(server.routes.size))
    } yield assertEquals(first, second)
  }

  test("wiringOpensNoKafkaConnectionAndReleasesItsBackgroundFibers") {
    // A one-second refresh interval against a configured cluster that does not exist. The wiring must
    // still allocate, and the release must still finish: a leaked scrape fiber here is a fiber
    // authenticating to somebody's Kafka cluster for the rest of the process's life.
    wiring(
      clusters = List(
        ClusterConfig(
          id = kui.kernel.ClusterId.unsafe("nowhere"),
          name = "nowhere",
          bootstrapServers = kui.kernel.cluster.BootstrapServers.unsafe("broker.invalid:9092"),
          security = kui.kernel.cluster.ClusterSecurity.Plaintext,
          properties = kui.kernel.cluster.ClientProperties.empty,
          readOnly = false,
          admin = kui.kernel.cluster.AdminTuning.default
        )
      ),
      refreshInterval = 5.seconds
    ).use((server, _) => IO.pure(server.routes.nonEmpty))
      .timeout(30.seconds)
      .map(assert(_))
  }

  test("aConfiguredSigningKeyIsUsedForPlanTokens") {
    // ADR-045's token is what the apply endpoint accepts *instead of* a specification, so a key only one
    // replica knows is a reset that works or fails depending on which container answered.
    wiring(cursorKey = Some(Secret("0123456789abcdef0123456789abcdef"))).use { (_, logger) =>
      logger.entries
        .map(_.map(_.message))
        .map(lines =>
          assert(
            lines.exists(_.contains("configured kui.streaming.cursorKey")),
            clue = s"the wiring did not report using the configured key: $lines"
          )
        )
    }
  }

  test("noConfiguredKeyFallsBackToAGeneratedOneAndSaysSo") {
    // The fallback is correct for a single process and wrong for two, and the only way an operator finds
    // out which one they are running is this line. A silent fallback is the defect, not the fallback.
    wiring(cursorKey = None).use { (_, logger) =>
      logger.entries
        .map(_.map(_.message))
        .map(lines =>
          assert(
            lines.exists(line =>
              line.contains("no kui.streaming.cursorKey is configured") && line.contains("second replica")
            ),
            clue = s"the wiring did not warn that the key is per-process: $lines"
          )
        )
    }
  }

  test("theDefaultRefreshIntervalIsTheConfigurationSectionsOwn") {
    // Two values that must not drift: the constant this object still exposes for callers with no
    // configuration in hand, and the default `kui.consumers.refreshInterval` documents.
    assertEquals(ConsumerWiring.DefaultRefreshInterval, ConsumersConfig.DefaultRefreshInterval)
    assertEquals(ConsumerWiring.DefaultRefreshInterval, 30.seconds)
  }

  test("fromProfilesServesAllEndpointsAndTracksRuntimeClusterAddRemoveAndReadOnlyFlips") {
    import cats.effect.Ref
    import cats.syntax.all.*
    import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
    import kui.kernel.ClusterId
    import kui.kernel.cluster.{
      AdminTuning,
      BootstrapServers,
      ClientProperties,
      ClusterConnection,
      ClusterSecurity
    }
    import kui.kernel.error.{ApplicationError, ErrorCode}
    import kui.security.Principal
    import kui.security.rbac.RbacPolicy

    def clusterProfile(id: ClusterId, readOnly: Boolean, version: Long): ClusterProfile =
      ClusterProfile(
        id = id,
        name = s"Cluster ${id.value}",
        readOnly = readOnly,
        connection = ClusterConnection(
          id = id,
          bootstrapServers = BootstrapServers.unsafe("broker.invalid:9092"),
          security = ClusterSecurity.Plaintext,
          overrides = ClientProperties.empty,
          admin = AdminTuning.default
        ),
        version = version
      )

    val alpha = ClusterId.unsafe("alpha")
    val deletePath = s"/internal/v1/clusters/${alpha.value}/consumer-groups/orders"

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      handlers <- Ref.of[IO, Map[Int, ProfileChange => IO[Unit]]](Map.empty)
      nextId <- Ref.of[IO, Int](0)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          nextId
            .getAndUpdate(_ + 1)
            .flatMap(id => handlers.update(_ + (id -> handler)).as(handlers.update(_ - id)))
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
      }
      emit = (change: ProfileChange) => handlers.get.flatMap(_.values.toList.traverse_(h => h(change)))
      logger <- FakeStructuredLogger[IO]
      _ <- ConsumerWiring
        .fromProfiles[IO](
          profiles,
          RbacPolicy.Disabled,
          refreshInterval = 30.seconds,
          cursorKey = Some(Secret("0123456789abcdef0123456789abcdef")),
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
        .use { server =>
          val guard = ConsumerWiring.liveRbacGuard[IO](RbacPolicy.Disabled, profiles, logger)
          for {
            initialCaps <- server.capabilities
            _ = assertEquals(
              server.routes.size,
              ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3
            )
            _ = assertEquals(initialCaps.clusters.keySet, Set.empty[ClusterId])

            // Add writable cluster at runtime.
            _ <- state.set(Map(alpha -> clusterProfile(alpha, readOnly = false, version = 1L)))
            _ <- emit(ProfileChange.Updated(alpha, None, 1L))
            allowedWhileWritable <- guard.authorize(
              Principal.Anonymous,
              ConsumerMutationEndpoints.deleteGroup,
              deletePath
            )

            // Flip cluster to read-only at runtime: live RBAC guard immediately refuses mutations.
            _ <- state.set(Map(alpha -> clusterProfile(alpha, readOnly = true, version = 2L)))
            _ <- emit(ProfileChange.Updated(alpha, Some(1L), 2L))
            refusedWhileReadOnly <- guard.authorize(
              Principal.Anonymous,
              ConsumerMutationEndpoints.deleteGroup,
              deletePath
            )
            withBodyRefused <- guard.authorizeWithBody(
              Principal.Anonymous,
              ConsumerMutationEndpoints.planReset,
              s"/internal/v1/clusters/${alpha.value}/consumer-groups/orders/offsets/plan",
              Map.empty
            )

            // Remove cluster at runtime.
            _ <- state.set(Map.empty)
            _ <- emit(ProfileChange.Removed(alpha))
            capsAfterRemove <- server.capabilities
          } yield {
            assertEquals(allowedWhileWritable, Right(()))
            // The RBAC read-only gate answers with the generic, non-oracular refusal: `Forbidden`, not
            // `ReadOnly` -- the use case's own read-only check is the one that names the remedy.
            assertEquals(
              refusedWhileReadOnly,
              Left(ApplicationError.Forbidden("You do not have permission to do that")),
              "readOnly=true cluster must be refused by live RBAC guard"
            )
            assertEquals(
              withBodyRefused,
              Left(ApplicationError.Forbidden("You do not have permission to do that")),
              "planReset on readOnly=true cluster must be refused"
            )
            assertEquals(withBodyRefused.left.map(_.code), Left(ErrorCode.Forbidden))
            assertEquals(capsAfterRemove.clusters.keySet, Set.empty[ClusterId])
          }
        }
      remainingHandlers <- handlers.get.map(_.size)
    } yield assertEquals(remainingHandlers, 0)
  }

  // -----------------------------------------------------------------------------------------------
  // The all-in-one guard: every method the routes call, over the live snapshot
  // -----------------------------------------------------------------------------------------------

  private val prod: kui.kernel.ClusterId = kui.kernel.ClusterId.unsafe("prod")
  private val operator: kui.kernel.RoleName = kui.kernel.RoleName.unsafe("operator")

  /** `operator` may see and delete the `team/…` groups on `prod`, and nothing anywhere else. */
  private val teamGroupsOnProd: kui.security.rbac.RbacPolicy = {
    import kui.security.rbac.{Action, RbacPolicy, ResourcePattern, Role}
    RbacPolicy(
      roles = List(
        Role(
          name = operator,
          clusters = Set(prod),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.ConsumerGroup,
              Some(ResourcePattern.compile("team/.*").getOrElse(fail("invalid regex"))),
              Set(Action.ConsumerGroupView, Action.ConsumerGroupDelete)
            )
          )
        )
      ),
      defaultRole = None
    )
  }

  private val asOperator: kui.security.Principal =
    kui.security.Principal(
      kui.kernel.UserName.unsafe("ada"),
      Set(operator),
      kui.security.PrincipalKind.Session
    )

  /** A live snapshot holding one cluster, whose `readOnly` a case can flip. */
  private def liveProfiles(
      readOnly: cats.effect.Ref[IO, Boolean]
  ): kui.cluster.client.ClusterProfiles[IO] =
    new kui.cluster.client.ClusterProfiles[IO] {
      import kui.cluster.client.{ClusterProfile, ProfileChange, ProfileClientHealth}
      import kui.kernel.ClusterId
      import kui.kernel.cluster.{
        AdminTuning,
        BootstrapServers,
        ClientProperties,
        ClusterConnection,
        ClusterSecurity
      }

      def all: IO[Map[ClusterId, ClusterProfile]] =
        readOnly.get.map(flag =>
          Map(
            prod -> ClusterProfile(
              id = prod,
              name = "Production",
              readOnly = flag,
              connection = ClusterConnection(
                id = prod,
                bootstrapServers = BootstrapServers.unsafe("broker.invalid:9092"),
                security = ClusterSecurity.Plaintext,
                overrides = ClientProperties.empty,
                admin = AdminTuning.default
              ),
              version = 1L
            )
          )
        )
      def get(id: ClusterId): IO[Option[ClusterProfile]] = all.map(_.get(id))
      def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
      def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
    }

  test("theLiveGuardDecidesAPercentEncodedGroupForTheClusterInThePathAndTheWholeGroupId") {
    // `DELETE /internal/v1/clusters/prod/consumer-groups/team%2Fapp`: the server decodes the last segment
    // to `team/app` and hands `SecuredRoutes` the segments as they arrived. The decorator this guard
    // replaced forwarded `authorize` only, so this call fell through to the trait's default, which
    // re-split the joined path and decided it for cluster `consumer-groups` and group `app` — refusing
    // a group the operator is granted, and checking a group nobody named.
    import kui.consumer.contract.ConsumerMutationEndpoints

    def segments(group: String): List[String] =
      List("internal", "v1", "clusters", prod.value, "consumer-groups", group)

    def joined(group: String): String = s"/internal/v1/clusters/${prod.value}/consumer-groups/$group"

    for {
      readOnly <- cats.effect.Ref.of[IO, Boolean](false)
      logger <- FakeStructuredLogger[IO]
      guard = ConsumerWiring.liveRbacGuard[IO](teamGroupsOnProd, liveProfiles(readOnly), logger)
      granted <- guard.authorizeSegments(
        asOperator,
        ConsumerMutationEndpoints.deleteGroup,
        joined("team/app"),
        segments("team/app")
      )
      // The attack direction of the same misalignment: `other/team/app` is outside `team/.*`, and a
      // guard that re-split the path would have been asked about group `app` on cluster `team` instead.
      smuggled <- guard.authorizeSegments(
        asOperator,
        ConsumerMutationEndpoints.deleteGroup,
        joined("other/team/app"),
        segments("other/team/app")
      )
      // And the read-only flag is still read per decision on the segment-aware path.
      _ <- readOnly.set(true)
      onceReadOnly <- guard.authorizeSegments(
        asOperator,
        ConsumerMutationEndpoints.deleteGroup,
        joined("team/app"),
        segments("team/app")
      )
    } yield {
      assertEquals(granted, Right(()))
      assertEquals(smuggled.left.map(_.code), Left(kui.kernel.error.ErrorCode.Forbidden))
      assertEquals(onceReadOnly.left.map(_.code), Left(kui.kernel.error.ErrorCode.Forbidden))
    }
  }

  test("theLiveGuardHidesTheGroupsAGrantDoesNotCoverFromEveryListEndpoint") {
    // The list, the lag poll and a topic's Consumers tab filter through `visibilityFilter` rather than
    // refusing. The trait's default answers `_ => true`, which is what the all-in-one deployment
    // inherited: every group shown to everyone, whatever their role said.
    import kui.security.rbac.{Action, Resource}

    for {
      readOnly <- cats.effect.Ref.of[IO, Boolean](false)
      logger <- FakeStructuredLogger[IO]
      guard = ConsumerWiring.liveRbacGuard[IO](teamGroupsOnProd, liveProfiles(readOnly), logger)
      visible = guard.visibilityFilter(asOperator, prod, Resource.ConsumerGroup, Action.ConsumerGroupView)
      // A view is not an alteration, so a read-only cluster hides nothing more.
      _ <- readOnly.set(true)
      visibleOnceReadOnly = guard.visibilityFilter(
        asOperator,
        prod,
        Resource.ConsumerGroup,
        Action.ConsumerGroupView
      )
    } yield {
      assert(visible("team/app"))
      assert(!visible("payroll-nightly"), "a group outside the grant was shown")
      assert(!visible("other/team/app"), "a group outside the grant was shown")
      assert(visibleOnceReadOnly("team/app"))
      assert(!visibleOnceReadOnly("payroll-nightly"))
    }
  }

  test("theLiveGuardLeavesAnUnknownClusterToTheUseCaseRatherThanRefusingIt") {
    // A cluster the snapshot does not hold is not read-only, so an altering call on it is not refused
    // here: the use case answers `KUI-CLUSTER-NOT-FOUND`, which a 403 from this guard would hide.
    import kui.consumer.contract.ConsumerMutationEndpoints

    val ghost = "ghost"
    val segments = List("internal", "v1", "clusters", ghost, "consumer-groups", "orders")

    for {
      readOnly <- cats.effect.Ref.of[IO, Boolean](true)
      logger <- FakeStructuredLogger[IO]
      decision <- ConsumerWiring
        .liveRbacGuard[IO](kui.security.rbac.RbacPolicy.Disabled, liveProfiles(readOnly), logger)
        .authorizeSegments(
          kui.security.Principal.Anonymous,
          ConsumerMutationEndpoints.deleteGroup,
          s"/internal/v1/clusters/$ghost/consumer-groups/orders",
          segments
        )
    } yield assertEquals(decision, Right(()))
  }

  test("theFallbackSigningKeyIsThirtyTwoFreshBytesEveryTime") {
    // Generated on the blocking pool from the default CSPRNG; a constant, or a short key, would sign
    // every replica's tokens alike.
    for {
      logger <- FakeStructuredLogger[IO]
      first <- ConsumerWiring.signingKey[IO](None, logger)
      second <- ConsumerWiring.signingKey[IO](None, logger)
    } yield {
      assertEquals(first.value.length, 32)
      assertEquals(second.value.length, 32)
      assert(!java.util.Arrays.equals(first.value, second.value), "two generated keys were identical")
    }
  }

  test("watchProfileConnections evicts on removal or connection change and ignores metadata-only edits") {
    import cats.effect.{Deferred, Ref}
    import cats.syntax.all.*
    import org.apache.kafka.clients.admin.Admin

    import kui.cache.SnapshotCell
    import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
    import kui.consumer.application.{GroupSnapshot, GroupSnapshots}
    import kui.kafka.AdminClientPool
    import kui.kernel.ClusterId
    import kui.kernel.cluster.{
      AdminTuning,
      BootstrapServers,
      ClientProperties,
      ClusterConnection,
      ClusterSecurity
    }

    val alpha = ClusterId.unsafe("alpha")
    val beta = ClusterId.unsafe("beta")

    def profile(
        id: ClusterId,
        name: String,
        readOnly: Boolean,
        bootstrap: String,
        version: Long
    ): ClusterProfile =
      ClusterProfile(
        id = id,
        name = name,
        readOnly = readOnly,
        connection = ClusterConnection(
          id = id,
          bootstrapServers = BootstrapServers.unsafe(bootstrap),
          security = ClusterSecurity.Plaintext,
          overrides = ClientProperties.empty,
          admin = AdminTuning.default
        ),
        version = version
      )

    def waitUntil(check: IO[Boolean]): IO[Unit] =
      check.flatMap {
        case true => IO.unit
        case false => IO.cede >> waitUntil(check)
      }

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](
        Map(alpha -> profile(alpha, "Alpha", readOnly = false, "broker-a:9092", 1L))
      )
      handlers <- Ref.of[IO, Map[Int, ProfileChange => IO[Unit]]](Map.empty)
      nextId <- Ref.of[IO, Int](0)
      events <- Ref.of[IO, List[String]](Nil)
      failEvictFor <- Ref.of[IO, Set[ClusterId]](Set.empty)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          nextId
            .getAndUpdate(_ + 1)
            .flatMap(id => handlers.update(_ + (id -> handler)).as(handlers.update(_ - id)))
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
      }
      emit = (change: ProfileChange) => handlers.get.flatMap(_.values.toList.traverse_(h => h(change)))
      pool = new AdminClientPool[IO] {
        def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
          IO.raiseError(new UnsupportedOperationException("unused"))
        def invalidate(id: ClusterId): IO[Unit] = IO.unit
        def evict(id: ClusterId): IO[Unit] =
          failEvictFor.get.flatMap { failing =>
            if failing.contains(id) then IO.raiseError(new RuntimeException(s"evict failed for ${id.value}"))
            else events.update(_ :+ s"evict:${id.value}")
          }
      }
      snapshots = new GroupSnapshots[IO] {
        def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] = IO.pure(None)
        def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] = IO.pure(Nil)
        def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
        def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
        def invalidate(cluster: ClusterId, reason: String): IO[Unit] =
          events.update(_ :+ s"invalidate:${cluster.value}:$reason")
      }
      logger <- FakeStructuredLogger[IO]
      observed <- ConsumerWiring.watchProfileConnections[IO](profiles, pool, snapshots, logger).use { _ =>
        for {
          // 1. Adding a new cluster neither evicts nor invalidates.
          _ <- state.update(_ + (beta -> profile(beta, "Beta", readOnly = false, "broker-b:9092", 1L)))
          _ <- emit(ProfileChange.Updated(beta, None, 1L))
          // 2. Metadata-only change (name + readOnly) neither evicts nor invalidates.
          _ <- state.update(
            _.updated(alpha, profile(alpha, "Alpha Renamed", readOnly = true, "broker-a:9092", 2L))
          )
          _ <- emit(ProfileChange.Updated(alpha, Some(1L), 2L))
          // 3. Connection change on alpha evicts admin client first, then invalidates snapshots.
          _ <- state.update(
            _.updated(alpha, profile(alpha, "Alpha Renamed", readOnly = true, "broker-a2:9092", 3L))
          )
          _ <- emit(ProfileChange.Updated(alpha, Some(2L), 3L))
          _ <- waitUntil(events.get.map(_.contains("invalidate:alpha:cluster connection updated")))
          afterConnectionChange <- events.get
          // 4. Cluster removal evicts admin client without calling snapshots.invalidate.
          _ <- state.update(_ - beta)
          _ <- emit(ProfileChange.Removed(beta))
          _ <- waitUntil(events.get.map(_.contains("evict:beta")))
          afterRemoval <- events.get
          // 5. A failing pool.evict is isolated: snapshots still invalidate and watcher stays alive.
          _ <- failEvictFor.set(Set(alpha))
          _ <- state.update(
            _.updated(alpha, profile(alpha, "Alpha Renamed", readOnly = true, "broker-a3:9092", 4L))
          )
          _ <- emit(ProfileChange.Updated(alpha, Some(3L), 4L))
          _ <- waitUntil(events.get.map(_.count(_ == "invalidate:alpha:cluster connection updated") == 2))
          _ <- failEvictFor.set(Set.empty)
          _ <- state.set(Map.empty)
          _ <- emit(ProfileChange.Removed(alpha))
          _ <- waitUntil(events.get.map(_.count(_ == "evict:alpha") == 2))
          finalEvents <- events.get
          done <- Deferred[IO, Unit].flatTap(_.complete(()))
          _ <- done.get
        } yield (afterConnectionChange, afterRemoval, finalEvents)
      }
      remainingHandlers <- handlers.get.map(_.size)
      logEntries <- logger.entries
    } yield observed match {
      case (afterConnectionChange, afterRemoval, finalEvents) =>
        assertEquals(
          afterConnectionChange,
          List("evict:alpha", "invalidate:alpha:cluster connection updated")
        )
        assertEquals(
          afterRemoval,
          List("evict:alpha", "invalidate:alpha:cluster connection updated", "evict:beta")
        )
        assertEquals(
          finalEvents,
          List(
            "evict:alpha",
            "invalidate:alpha:cluster connection updated",
            "evict:beta",
            "invalidate:alpha:cluster connection updated",
            "evict:alpha"
          )
        )
        assertEquals(remainingHandlers, 0)
        assert(
          logEntries.exists(entry =>
            entry.level == "warn" && entry.context.get("cluster.id").contains(alpha.value)
          ),
          clue = logEntries.map(e => s"${e.level} ${e.context}: ${e.message}").mkString("\n")
        )
    }
  }

  test("standalone uses live HttpClusterProfiles when kui.clusterProfiles.url is configured") {
    import kui.config.{KuiConfig, ProfileClientConfig, SafeUrl, UrlPolicy}
    import kui.kernel.ClusterId
    import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}

    val staticOnly = ClusterConfig(
      id = ClusterId.unsafe("static-only"),
      name = "Static Only",
      bootstrapServers = BootstrapServers.unsafe("broker.invalid:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )
    val remoteProfileConfig = ProfileClientConfig(
      url = SafeUrl.unsafe("http://127.0.0.1:1"),
      pollInterval = 30.seconds,
      requestTimeout = 1.second,
      reconnectBackoff = 5.seconds,
      maxReconnectBackoff = 30.seconds,
      startupTimeout = 2.seconds
    )
    val config = KuiConfig.Default.copy(
      clusters = List(staticOnly),
      topics = KuiConfig.Default.topics.copy(clusterProfiles = Some(remoteProfileConfig))
    )

    for {
      logger <- FakeStructuredLogger[IO]
      observed <- ConsumerWiring
        .standalone[IO](
          config,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          UrlPolicy.Strict
        )
        .use { server =>
          server.capabilities.map(caps => (server.routes.size, caps.clusters.keySet))
        }
      entries <- logger.entries
    } yield {
      assertEquals(observed._1, ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3)
      // Live profile path does not fall back to static `kui.clusters[]`.
      assertEquals(observed._2, Set.empty[ClusterId])
      assert(
        entries.exists(_.message.contains("using live cluster profiles")),
        entries.map(_.message).mkString("\n")
      )
    }
  }

  test("standalone uses gateway.services.cluster.url when kui.clusterProfiles is absent") {
    import kui.config.{KuiConfig, SafeUrl, UpstreamServiceConfig, UrlPolicy}
    import kui.kernel.{ClusterId, ServiceId}
    import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}

    val staticOnly = ClusterConfig(
      id = ClusterId.unsafe("static-only"),
      name = "Static Only",
      bootstrapServers = BootstrapServers.unsafe("broker.invalid:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )
    val clusterService = UpstreamServiceConfig(
      url = SafeUrl.unsafe("http://127.0.0.1:1"),
      timeout = UpstreamServiceConfig.DefaultTimeout,
      maxConcurrent = UpstreamServiceConfig.DefaultMaxConcurrent
    )
    val config = KuiConfig.Default.copy(
      clusters = List(staticOnly),
      gateway = KuiConfig.Default.gateway.copy(
        services = Map(ServiceId.unsafe("cluster") -> clusterService)
      )
    )

    for {
      logger <- FakeStructuredLogger[IO]
      observed <- ConsumerWiring
        .standalone[IO](
          config,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          UrlPolicy.Strict
        )
        .use { server =>
          server.capabilities.map(caps => (server.routes.size, caps.clusters.keySet))
        }
      entries <- logger.entries
    } yield {
      assertEquals(observed._1, ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3)
      assertEquals(observed._2, Set.empty[ClusterId])
      assert(
        entries.exists(_.message.contains("using live cluster profiles")),
        entries.map(_.message).mkString("\n")
      )
    }
  }

  test(
    "standalone falls back to static ConsumerWiring.make when no remote cluster profile URL is configured"
  ) {
    import kui.config.{KuiConfig, UrlPolicy}
    import kui.kernel.ClusterId
    import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}

    val staticId = ClusterId.unsafe("static-local")
    val staticCluster = ClusterConfig(
      id = staticId,
      name = "Static Local",
      bootstrapServers = BootstrapServers.unsafe("broker.invalid:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default
    )
    val config = KuiConfig.Default.copy(clusters = List(staticCluster))

    for {
      logger <- FakeStructuredLogger[IO]
      observed <- ConsumerWiring
        .standalone[IO](
          config,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          UrlPolicy.Strict
        )
        .use { server =>
          server.capabilities.map(caps => (server.routes.size, caps.clusters.keySet))
        }
      entries <- logger.entries
    } yield {
      assertEquals(observed._1, ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3)
      assertEquals(observed._2, Set(staticId))
      assert(
        entries.exists(_.message.contains("falling back to static kui.clusters[]")),
        entries.map(_.message).mkString("\n")
      )
    }
  }

  test("standalone 4-arg overload resolves UrlPolicy from env and wires cleanly") {
    import kui.config.KuiConfig

    for {
      logger <- FakeStructuredLogger[IO]
      routeCount <- ConsumerWiring
        .standalone[IO](
          KuiConfig.Default,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
        .use(server => IO.pure(server.routes.size))
    } yield assertEquals(routeCount, ConsumerEndpoints.all.size + ConsumerMutationEndpoints.all.size + 3)
  }

  test(
    "watchProfileConnections survives failing/throwing loggers and throwing collaborators without dying"
  ) {
    import cats.effect.Ref
    import cats.syntax.all.*
    import org.apache.kafka.clients.admin.Admin
    import org.typelevel.log4cats.StructuredLogger

    import kui.cache.SnapshotCell
    import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
    import kui.consumer.application.{GroupSnapshot, GroupSnapshots}
    import kui.kafka.AdminClientPool
    import kui.kernel.ClusterId
    import kui.kernel.cluster.{
      AdminTuning,
      BootstrapServers,
      ClientProperties,
      ClusterConnection,
      ClusterSecurity
    }
    import kui.testkit.fakes.FailingStructuredLogger

    val alpha = ClusterId.unsafe("alpha")

    def profile(bootstrap: String, version: Long): ClusterProfile =
      ClusterProfile(
        id = alpha,
        name = "Alpha",
        readOnly = false,
        connection = ClusterConnection(
          id = alpha,
          bootstrapServers = BootstrapServers.unsafe(bootstrap),
          security = ClusterSecurity.Plaintext,
          overrides = ClientProperties.empty,
          admin = AdminTuning.default
        ),
        version = version
      )

    def waitUntil(check: IO[Boolean]): IO[Unit] =
      check.flatMap {
        case true => IO.unit
        case false => IO.cede >> waitUntil(check)
      }

    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new RuntimeException("sync logger crash")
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

    val loggers: List[StructuredLogger[IO]] = List(
      new FailingStructuredLogger[IO](new RuntimeException("async logger crash")),
      throwingLogger
    )

    loggers.traverse_ { brokenLogger =>
      for {
        state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map(alpha -> profile("broker-1:9092", 1L)))
        allCalls = new java.util.concurrent.atomic.AtomicInteger(0)
        reconcileCalls <- Ref.of[IO, Int](0)
        handlers <- Ref.of[IO, Map[Int, ProfileChange => IO[Unit]]](Map.empty)
        nextId <- Ref.of[IO, Int](0)
        events <- Ref.of[IO, List[String]](Nil)
        throwEvict = new java.util.concurrent.atomic.AtomicBoolean(false)
        throwInvalidate = new java.util.concurrent.atomic.AtomicBoolean(false)
        evictThrew = new java.util.concurrent.atomic.AtomicBoolean(false)
        invalidateThrew = new java.util.concurrent.atomic.AtomicBoolean(false)
        profiles = new ClusterProfiles[IO] {
          def all: IO[Map[ClusterId, ClusterProfile]] = {
            val call = allCalls.getAndIncrement()
            if call == 0 then throw new RuntimeException("sync throw during initial profiles.all")
            else if call == 2 then throw new RuntimeException("sync throw during reconcile profiles.all")
            else reconcileCalls.update(_ + 1) *> state.get
          }
          def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
          def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
            nextId
              .getAndUpdate(_ + 1)
              .flatMap(id => handlers.update(_ + (id -> handler)).as(handlers.update(_ - id)))
          def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
        }
        emit = (change: ProfileChange) => handlers.get.flatMap(_.values.toList.traverse_(h => h(change)))
        pool = new AdminClientPool[IO] {
          def run[A](connection: ClusterConnection, operation: String)(call: Admin => IO[A]): IO[A] =
            IO.raiseError(new UnsupportedOperationException("unused"))
          def invalidate(id: ClusterId): IO[Unit] = IO.unit
          def evict(id: ClusterId): IO[Unit] =
            if throwEvict.get() then {
              evictThrew.set(true)
              throw new RuntimeException("sync throw in pool.evict")
            } else events.update(_ :+ s"evict:${id.value}")
        }
        snapshots = new GroupSnapshots[IO] {
          def of(cluster: ClusterId): IO[Option[SnapshotCell[IO, GroupSnapshot]]] = IO.pure(None)
          def all: IO[List[(ClusterId, SnapshotCell[IO, GroupSnapshot])]] = IO.pure(Nil)
          def previousOf(cluster: ClusterId): IO[Option[GroupSnapshot]] = IO.pure(None)
          def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
          def invalidate(cluster: ClusterId, reason: String): IO[Unit] =
            if throwInvalidate.get() then {
              invalidateThrew.set(true)
              throw new RuntimeException("sync throw in snapshots.invalidate")
            } else events.update(_ :+ s"invalidate:${cluster.value}")
        }
        observed <- ConsumerWiring.watchProfileConnections[IO](profiles, pool, snapshots, brokenLogger).use {
          _ =>
            for {
              // Call 1: establishes baseline `known` after call 0 threw synchronously during startup.
              _ <- emit(ProfileChange.Updated(alpha, None, 1L))
              _ <- waitUntil(reconcileCalls.get.map(_ >= 1))
              // Call 2: synchronous throw in profiles.all must not kill the watcher.
              _ <- emit(ProfileChange.Updated(alpha, Some(1L), 2L))
              _ <- waitUntil(IO.delay(allCalls.get() >= 3))
              // Call 3: connection change with synchronously throwing evict and invalidate.
              _ <- IO.delay {
                throwEvict.set(true)
                throwInvalidate.set(true)
              }
              _ <- state.set(Map(alpha -> profile("broker-2:9092", 3L)))
              _ <- emit(ProfileChange.Updated(alpha, Some(2L), 3L))
              _ <- waitUntil(IO.delay(evictThrew.get() && invalidateThrew.get()))
              // Call 4: watcher is still alive and handles subsequent removal cleanly.
              _ <- IO.delay {
                throwEvict.set(false)
                throwInvalidate.set(false)
              }
              _ <- state.set(Map.empty)
              _ <- emit(ProfileChange.Removed(alpha))
              _ <- waitUntil(events.get.map(_.contains("evict:alpha")))
              recorded <- events.get
            } yield recorded
        }
      } yield assertEquals(observed, List("evict:alpha"))
    }
  }
}
