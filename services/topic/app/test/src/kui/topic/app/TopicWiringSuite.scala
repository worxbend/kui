package kui.topic.app

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref}
import cats.syntax.all.*

import kui.cluster.client.{
  ClusterProfile,
  ClusterProfiles as ClientClusterProfiles,
  ProfileChange,
  ProfileClientHealth
}
import kui.config.{ClusterConfig, KuiConfig, TopicsConfig, UrlPolicy}
import kui.contracts.capability.ReasonCode
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, PageSize, Secret}
import kui.observability.Telemetry
import kui.security.audit.{AuditSink, MutationOutcome, MutationRecord}
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.security.{Principal, PrincipalCodec}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.api.TopicListDefaults
import kui.topic.application.{MutationGuard, TopicSnapshots}
import kui.topic.contract.TopicAdminEndpoints
import kui.topic.domain.{TopicError, TopicMutation}
import kui.topic.infrastructure.{ConfiguredClusterProfiles, LiveTopicSnapshots}

/** The plan-signing key, and the line an operator needs when it was not configured.
  *
  * `services/topic/app` declared a test module in `build.mill` and shipped no test source, so both halves of
  * `signingKey` were ungated. The fallback's consequence is invisible until a second replica exists — a plan
  * minted by one process is refused by the other, and the operator sees a confirmation that will not confirm
  * — which is exactly why the file says it is "logged loudly rather than being silent", and why that sentence
  * needs a case rather than a comment.
  */
final class TopicWiringSuite extends KuiIOSuite {

  test("the configured cursor key is the key plan tokens are signed with, byte for byte") {
    // Byte for byte and in UTF-8: two replicas given the same `kui.streaming.cursorKey` have to derive
    // the same bytes from it, or a plan minted on one is refused by the other.
    val configured = Secret("a-shared-secret-é")

    FakeStructuredLogger[IO].flatMap(fake =>
      TopicWiring.signingKey[IO](Some(configured), fake).map { key =>
        assertEquals(
          key.value.toSeq,
          configured.value.getBytes(StandardCharsets.UTF_8).toSeq
        )
      }
    )
  }

  test("a configured key is announced, so a log says which of the two modes this process is in") {
    FakeStructuredLogger[IO].flatMap(fake =>
      TopicWiring.signingKey[IO](Some(Secret("shared")), fake) *> fake.entries.map { entries =>
        assertEquals(entries.map(_.level), List("info"))
        assert(entries.head.message.contains("configured kui.streaming.cursorKey"), entries.head.message)
      }
    )
  }

  test("an unconfigured deployment gets a fresh key and is told what that costs") {
    // The three things the fallback promises: a key of its own, a different one each time, and a line
    // that names the consequence. Deleting the line leaves a deployment where confirmations fail at the
    // last step behind a load balancer and nothing ever said why.
    for {
      fake <- FakeStructuredLogger[IO]
      first <- TopicWiring.signingKey[IO](None, fake)
      second <- TopicWiring.signingKey[IO](None, fake)
      entries <- fake.entries
    } yield {
      assertEquals(first.value.length, 32)
      assert(
        !java.util.Arrays.equals(first.value, second.value),
        "two processes would sign plan tokens with the same generated key"
      )
      assertEquals(entries.map(_.level), List("info", "info"))
      val line = entries.head.message
      assert(line.contains("no kui.streaming.cursorKey is configured"), line)
      assert(line.contains("second replica"), clue = s"the line does not name the consequence: $line")
    }
  }

  test("the service and its instrumentation are named the same thing everywhere") {
    // A dashboard filtering on the meter's scope and a log search filtering on `service.name` have to
    // agree; nothing else in this repository compares them.
    assertEquals(TopicWiring.Instrumentation, "kui.topic")
    assertEquals(kui.topic.api.TopicApi.ServiceName, "kui-topic")
    assertEquals(kui.topic.api.TopicApi.Id.value, "topic")
  }

  test(
    "LiveTopicSnapshots.asKuiError maps retryable timeouts to UpstreamTimeout and permanent ones to UpstreamUnavailable"
  ) {
    assertEquals(
      ReasonCode.of(LiveTopicSnapshots.asKuiError(TopicError.Unreachable("Timeout", retryable = true))),
      ReasonCode.UpstreamTimeout
    )
    assertEquals(
      ReasonCode.of(LiveTopicSnapshots.asKuiError(TopicError.Unreachable("Config", retryable = false))),
      ReasonCode.UpstreamUnavailable
    )
    assertEquals(
      ReasonCode.of(LiveTopicSnapshots.asKuiError(TopicError.Forbidden("TopicAuthorization"))),
      ReasonCode.Forbidden
    )
  }

  // -----------------------------------------------------------------------------------------------
  // Read-only, from a live source
  // -----------------------------------------------------------------------------------------------

  private val prod: ClusterId = ClusterId.unsafe("prod")
  private val staging: ClusterId = ClusterId.unsafe("staging")
  private val ghost: ClusterId = ClusterId.unsafe("ghost")

  private def clusterConfig(id: ClusterId, readOnly: Boolean): ClusterConfig =
    ClusterConfig(
      id = id,
      name = id.value,
      bootstrapServers = BootstrapServers.unsafe("127.0.0.1:1"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = readOnly,
      admin = AdminTuning.default.copy(requestTimeout = 50.millis, apiTimeout = 100.millis)
    )

  /** `prod` is writable and `staging` read-only in `kui.clusters[]`; a live source can say otherwise. */
  private val statics: List[ClusterConfig] =
    List(clusterConfig(prod, readOnly = false), clusterConfig(staging, readOnly = true))

  /** A live source a case can change: a map of the clusters it has an opinion about. */
  private def liveSource: IO[(Ref[IO, Map[ClusterId, Boolean]], IO[ClusterId => Option[Boolean]])] =
    Ref.of[IO, Map[ClusterId, Boolean]](Map.empty).map(ref => (ref, ref.get.map(current => current.get)))

  /** No snapshot for any cluster: the guard only asks for a refresh after a success. */
  private val noSnapshots: TopicSnapshots[IO] =
    new TopicSnapshots[IO] {
      def of(cluster: ClusterId) = IO.pure(None)
      def requestRefresh(cluster: ClusterId): IO[Boolean] = IO.pure(false)
    }

  private def recording(records: Ref[IO, List[MutationRecord]]): AuditSink[IO] =
    new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
    }

  test("a live answer overrides the static read-only flag either way, and silence keeps the static one") {
    for {
      configured <- ConfiguredClusterProfiles.of[IO](statics)
      (live, readOnlyOf) <- liveSource
      profiles = TopicWiring.liveReadOnlyProfiles[IO](configured, readOnlyOf)
      before <- profiles.all
      _ <- live.set(Map(prod -> true, staging -> false, ghost -> true))
      after <- profiles.all
      prodNow <- profiles.get(prod)
      ghostNow <- profiles.get(ghost)
    } yield {
      assertEquals(before.map(ref => ref.id -> ref.readOnly), List(prod -> false, staging -> true))
      assertEquals(after.map(ref => ref.id -> ref.readOnly), List(prod -> true, staging -> false))
      assertEquals(prodNow.map(_.readOnly), Some(true))
      // Only `readOnly` follows the live source: a cluster the static list does not hold is not added,
      // because nothing here could connect to it.
      assertEquals(ghostNow, None)
      assertEquals(after.map(_.name), before.map(_.name))
    }
  }

  test("a cluster made read-only at runtime is refused a delete with KUI-READ-ONLY and one Refused record") {
    // The `MutationGuard` reads the decorated port, which is what was frozen at start-up before: the
    // cluster registry's override reached the consumer service and never reached this one.
    for {
      configured <- ConfiguredClusterProfiles.of[IO](statics)
      (live, readOnlyOf) <- liveSource
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      ran <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      guard = MutationGuard.make[IO](
        TopicWiring.liveReadOnlyProfiles[IO](configured, readOnlyOf),
        noSnapshots,
        recording(records),
        logger
      )
      delete = guard.guard(Principal.Anonymous, prod, TopicMutation.Delete, "orders")(
        ran.update(_ + 1).as(().asRight[TopicError])
      )
      whileWritable <- delete
      _ <- live.set(Map(prod -> true))
      onceReadOnly <- delete
      runs <- ran.get
      written <- records.get
    } yield {
      assertEquals(whileWritable, Right(()))
      assertEquals(onceReadOnly.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(runs, 1, "the delete ran on a cluster the live source had made read-only")
      assertEquals(written.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Refused))
      assertEquals(written.map(_.cluster), List(prod, prod))
    }
  }

  test("the service guard reads its flags from the same decorated port the MutationGuard reads") {
    // One source for both checks, so they cannot disagree about a cluster: once the live source says
    // `prod` is read-only, the guard refuses the delete before the use case is reached.
    val segments = List("internal", "v1", "clusters", prod.value, "topics", "orders")
    val requestPath = segments.mkString("/", "/", "")

    for {
      configured <- ConfiguredClusterProfiles.of[IO](statics)
      (live, readOnlyOf) <- liveSource
      logger <- FakeStructuredLogger[IO]
      profiles = TopicWiring.liveReadOnlyProfiles[IO](configured, readOnlyOf)
      guard = kui.http.principal.RbacGuard
        .live[IO](RbacPolicy.Disabled, TopicWiring.flagsOf[IO](profiles), logger)
      staticFlags <- TopicWiring.flagsOf[IO](profiles)
      allowed <- guard.authorizeSegments(
        Principal.Anonymous,
        TopicAdminEndpoints.deleteTopic,
        requestPath,
        segments
      )
      _ <- live.set(Map(prod -> true))
      liveFlags <- TopicWiring.flagsOf[IO](profiles)
      refused <- guard.authorizeSegments(
        Principal.Anonymous,
        TopicAdminEndpoints.deleteTopic,
        requestPath,
        segments
      )
    } yield {
      assertEquals(staticFlags(prod), ClusterFlags.Writable)
      assertEquals(staticFlags(staging), ClusterFlags(readOnly = true))
      // Unknown to the port, so writable here: the use case answers KUI-CLUSTER-NOT-FOUND for it.
      assertEquals(staticFlags(ghost), ClusterFlags.Writable)
      assertEquals(liveFlags(prod), ClusterFlags(readOnly = true))
      assertEquals(allowed, Right(()))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.Forbidden))
    }
  }

  test("make is makeWithLiveReadOnly with no live opinion, and both serve the same routes") {
    // `make` delegates rather than keeping a second composition, so a static-only deployment is wired
    // exactly as before: the same routes, and every flag the static list's.
    def routesOf(
        build: FakeStructuredLogger[IO] => cats.effect.Resource[IO, TopicServer[IO]]
    ): IO[List[String]] =
      FakeStructuredLogger[IO].flatMap(logger =>
        build(logger).use(server =>
          IO.pure(server.routes.map(_.endpoint.showPathTemplate(showQueryParam = None)).sorted)
        )
      )

    for {
      viaMake <- routesOf(logger =>
        TopicWiring.make[IO](
          Nil,
          RbacPolicy.Disabled,
          1.minute,
          "_",
          Some(Secret("0123456789abcdef0123456789abcdef")),
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
      )
      viaLive <- routesOf(logger =>
        TopicWiring.makeWithLiveReadOnly[IO](
          Nil,
          RbacPolicy.Disabled,
          1.minute,
          "_",
          Some(Secret("0123456789abcdef0123456789abcdef")),
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          readOnlyOf = IO.pure(_ => Some(true))
        )
      )
    } yield {
      assert(viaMake.nonEmpty)
      assertEquals(viaLive, viaMake)
    }
  }

  test("fromProfiles reflects runtime cluster additions and removals in capabilities without restart") {
    val dynamicCluster = clusterConfig(prod, readOnly = false)
    val dynamicProfile = ClusterProfile(prod, "Prod", readOnly = false, dynamicCluster.connection, 1L)

    def await[A](read: IO[A])(holds: A => Boolean): IO[A] = {
      def loop: IO[A] =
        read.flatMap(value => if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> loop)
      loop.timeout(5.seconds)
    }

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      handlers <- Ref.of[IO, List[ProfileChange => IO[Unit]]](Nil)
      logger <- FakeStructuredLogger[IO]
      profiles = new ClientClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] =
          handlers.update(_ :+ handler).as(handlers.update(_.filterNot(_ eq handler)))
        def health: IO[ProfileClientHealth] =
          IO.pure(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
      }
      _ <- TopicWiring
        .fromProfiles[IO](
          profiles,
          RbacPolicy.Disabled,
          1.minute,
          "__",
          Some(Secret("0123456789abcdef0123456789abcdef")),
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          scrapeTimeout = Some(200.millis)
        )
        .use { server =>
          for {
            initial <- server.capabilities
            _ <- state.set(Map(prod -> dynamicProfile))
            _ <- handlers.get.flatMap(_.traverse_(_(ProfileChange.Updated(prod, None, 1L))))
            afterAdd <- await(server.capabilities)(_.clusters.contains(prod))
            _ <- state.set(Map.empty)
            _ <- handlers.get.flatMap(_.traverse_(_(ProfileChange.Removed(prod))))
            afterRemove <- await(server.capabilities)(_.clusters.isEmpty)
          } yield {
            assertEquals(initial.clusters, Map.empty)
            assertEquals(afterAdd.clusters.keySet, Set(prod))
            assertEquals(afterRemove.clusters, Map.empty)
          }
        }
    } yield ()
  }

  test("standalone falls back to static clusters when no clusterProfiles URL is configured") {
    val config = KuiConfig.Default.copy(
      topics = TopicsConfig.Default.copy(
        defaultSearchMode = kui.kernel.search.SearchMode.Fts,
        defaultPageSize = PageSize.unsafe(10),
        maxPageSize = PageSize.unsafe(50)
      )
    )

    assertEquals(
      TopicWiring.listDefaultsOf(config.topics),
      TopicListDefaults(
        defaultSearchMode = kui.kernel.search.SearchMode.Fts,
        defaultPageSize = PageSize.unsafe(10),
        maxPageSize = PageSize.unsafe(50)
      )
    )

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- TopicWiring
        .standalone[IO](config, Telemetry.noop[IO], PrincipalCodec.inProcess[IO], logger, UrlPolicy.Strict)
        .use(server => IO(assert(server.routes.nonEmpty)))
      entries <- logger.entries
    } yield assert(
      entries.exists(_.message.contains("falling back to static kui.clusters[]")),
      entries.toString
    )
  }

  test("liveProfileFlags resolves live readOnly flags in O(1) and reflects live updates") {
    val prodConfig = clusterConfig(prod, readOnly = false)
    val stagingConfig = clusterConfig(staging, readOnly = true)

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](
        Map(
          prod -> ClusterProfile(prod, "Prod", readOnly = false, prodConfig.connection, 1L),
          staging -> ClusterProfile(staging, "Staging", readOnly = true, stagingConfig.connection, 1L)
        )
      )
      profiles = new ClientClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] =
          IO.pure(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
      }
      liveFlags = TopicWiring.liveProfileFlags[IO](profiles)
      before <- liveFlags
      _ <- state.set(
        Map(
          prod -> ClusterProfile(prod, "Prod", readOnly = true, prodConfig.connection, 2L)
        )
      )
      after <- liveFlags
    } yield {
      assertEquals(before(prod), ClusterFlags.Writable)
      assertEquals(before(staging), ClusterFlags(readOnly = true))
      assertEquals(before(ghost), ClusterFlags.Writable)
      assertEquals(after(prod), ClusterFlags(readOnly = true))
      assertEquals(after(staging), ClusterFlags.Writable)
      assertEquals(after(ghost), ClusterFlags.Writable)
    }
  }

  test("staticOverlayFlags overlays live readOnly only for configured clusters and keeps unknown writable") {
    val staticReadOnly = Map(prod -> false, staging -> true)

    for {
      (live, readOnlyOf) <- liveSource
      flags = TopicWiring.staticOverlayFlags[IO](staticReadOnly, readOnlyOf)
      before <- flags
      _ <- live.set(Map(prod -> true, staging -> false, ghost -> true))
      after <- flags
    } yield {
      assertEquals(before(prod), ClusterFlags.Writable)
      assertEquals(before(staging), ClusterFlags(readOnly = true))
      assertEquals(before(ghost), ClusterFlags.Writable)

      assertEquals(after(prod), ClusterFlags(readOnly = true))
      assertEquals(after(staging), ClusterFlags.Writable)
      // Unknown cluster must remain writable even if the live overlay has an entry for it.
      assertEquals(after(ghost), ClusterFlags.Writable)
    }
  }
}
