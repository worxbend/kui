package kui.allinone

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.concurrent.SignallingRef
import sttp.client4.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.model.Uri

import kui.cluster.api.ClusterApi
import kui.cluster.app.{ClusterServer, ClusterServiceConfig}
import kui.cluster.application.{CapabilityReportUseCase, ClusterRegistry, RegistrySnapshot, RegistryVersion}
import kui.cluster.client.{ClusterProfile, ClusterProfiles, ProfileChange, ProfileClientHealth}
import kui.cluster.domain.{
  ClusterProfile as DomainClusterProfile,
  ClusterRef as DomainClusterRef,
  ProfileOrigin,
  ProfileVersion,
  StoreHealth
}
import kui.config.*
import kui.connect.api.ConnectApi
import kui.connect.contract.ConnectEndpoints
import kui.consumer.api.ConsumerApi
import kui.consumer.app.ConsumerWiring
import kui.gateway.app.GatewayWiring
import kui.gateway.application.client.{ServiceClient, ServiceClients}
import kui.http.KuiServer
import kui.http.health.HealthEndpoints
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, Host, Port, ServiceId, TopicName}
import kui.ksql.api.KsqlApi
import kui.ksql.contract.KsqlEndpoints
import kui.ksql.contract.dto.StatementRequestDto
import kui.message.api.MessageApi
import kui.message.contract.{MessageMutationEndpoints, PurgeConfirmRequest}
import kui.observability.Telemetry
import kui.schema.api.SchemaApi
import kui.schema.contract.SchemaMutationEndpoints
import kui.schema.contract.dto.SetCompatibilityRequest
import kui.security.PrincipalCodec
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.api.TopicApi
import kui.topic.contract.TopicAdminEndpoints

final class ProfileCompositionSuite extends KuiIOSuite {

  private val cluster = ClusterConfig(
    ClusterId.unsafe("authoritative"),
    "Authoritative",
    BootstrapServers.unsafe("127.0.0.1:1"),
    ClusterSecurity.Plaintext,
    ClientProperties.empty,
    false,
    AdminTuning.default.copy(requestTimeout = 50.millis, apiTimeout = 100.millis)
  )

  /** Every service, with the cluster service holding `resolved` and the bootstrap list holding `bootstrap`.
    *
    * The two lists differ on purpose. In a running deployment the cluster service's view moves away from the
    * file when an operator edits a cluster in the UI; handing the two sides different lists is that
    * divergence without a metadata store, and it is the only way to tell which list a service followed.
    */
  private def services(
      resolved: List[ClusterConfig],
      bootstrap: List[ClusterConfig],
      logger: FakeStructuredLogger[IO]
  ) =
    AllInOneWiring
      .services[IO](
        ClusterServiceConfig.Default.copy(clusters = resolved),
        bootstrap,
        TopicsConfig.Default,
        ConsumersConfig.Default,
        StreamingConfig.Default,
        AuthConfig.Default,
        RbacPolicy.Disabled,
        StoreConfig.Default,
        MetricsConfig.Default,
        AlertsConfig.Default,
        Telemetry.noop[IO],
        PrincipalCodec.inProcess[IO],
        logger
      )

  private def client(clients: ServiceClients[IO], id: ServiceId): ServiceClient[IO] =
    clients.get(id).getOrElse(fail(s"missing ${id.value}"))

  /** A topic delete with a token nothing minted. It touches no broker on either branch: the service guard
    * refuses it first on a read-only cluster, and the token check refuses it first on a writable one.
    */
  private def deleteTopic(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, TopicApi.Id)
      .call(
        TopicAdminEndpoints.deleteTopic,
        ("csrf", cluster.id, TopicName.unsafe("orders"), "not-a-plan-token")
      )(AllInOneFixture.context)

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] = {
    def loop: IO[A] =
      read.flatMap(value => if holds(value) then IO.pure(value) else IO.sleep(20.millis) >> loop)

    loop.timeout(10.seconds)
  }

  test("all-in-one collectors use the cluster service's resolved snapshot, not the bootstrap list") {
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- services(List(cluster), Nil, logger)
        .use { clients =>
          List("alerts", "consumer", "metrics", "topic").traverse_ { name =>
            val service = client(clients, ServiceId.unsafe(name))
            service.callPublic(HealthEndpoints.capabilities, ())(AllInOneFixture.context).map { result =>
              val document = result.toOption.getOrElse(fail(s"$name capabilities failed"))
              assertEquals(document.clusters.keySet, Set(cluster.id), s"$name capability clusters")
            }
          }
        }
    } yield ()
  }

  test("all-in-one topic writes follow the cluster service's live read-only flag, not the bootstrap list") {
    // The file says writable; the cluster service resolves the cluster read-only, which is what a stored
    // override from the UI produces. The topic service used to read the file alone and accepted the
    // delete; it now refuses it the moment the cluster service's view reaches it.
    for {
      logger <- FakeStructuredLogger[IO]
      refused <- services(List(cluster.copy(readOnly = true)), List(cluster), logger).use { clients =>
        eventually(deleteTopic(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
      }
    } yield assertEquals(refused.left.map(_.code), Left(ErrorCode.Forbidden))
  }

  test("a static-only all-in-one topic service is unchanged: a writable cluster is not refused as read-only") {
    for {
      logger <- FakeStructuredLogger[IO]
      answered <- services(List(cluster), List(cluster), logger).use(deleteTopic)
    } yield
      // Refused for its token, which is the use case answering — not the guard, and not as read-only.
      assertEquals(
        answered.left.map(_.code),
        Left(ErrorCode.Validation),
        s"a delete with a forged token must be refused as validation, got: $answered"
      )
  }

  test("the topic service's live lookup answers only for the clusters the cluster service holds") {
    // `None` for anything else, which leaves the topic service's static flag in force — including before
    // the profile client's first fetch has completed, when the snapshot is empty.
    val known = ClusterId.unsafe("known")
    val other = ClusterId.unsafe("other")

    def profileOf(readOnly: Boolean): ClusterProfile =
      ClusterProfile(known, "Known", readOnly, cluster.copy(id = known).connection, 1L)

    for {
      state <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = state.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = state.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] = IO.pure(ProfileClientHealth.initial)
      }
      beforeFetch <- AllInOneWiring.liveReadOnly[IO](profiles)
      _ <- state.set(Map(known -> profileOf(readOnly = true)))
      readOnly <- AllInOneWiring.liveReadOnly[IO](profiles)
      _ <- state.set(Map(known -> profileOf(readOnly = false)))
      writable <- AllInOneWiring.liveReadOnly[IO](profiles)
    } yield {
      assertEquals(beforeFetch(known), None)
      assertEquals(readOnly(known), Some(true))
      assertEquals(readOnly(other), None)
      assertEquals(writable(known), Some(false))
    }
  }

  private def purgeMessages(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, MessageApi.Id)
      .call(
        MessageMutationEndpoints.purge,
        ("csrf", cluster.id, TopicName.unsafe("orders"), PurgeConfirmRequest("not-a-plan-token"))
      )(AllInOneFixture.context)

  private def setGlobalCompatibility(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, SchemaApi.Id)
      .call(
        SchemaMutationEndpoints.setGlobalCompatibility,
        ("csrf", cluster.id, SetCompatibilityRequest("NONE"))
      )(AllInOneFixture.context)

  private def pauseConnector(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, ConnectApi.Id)
      .call(
        ConnectEndpoints.pause,
        ("csrf", cluster.id, "payments", "orders-sink")
      )(AllInOneFixture.context)

  private def planKsql(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
    client(clients, KsqlApi.Id)
      .call(
        KsqlEndpoints.plan,
        ("csrf", cluster.id, StatementRequestDto("CREATE STREAM X (ID STRING);", None))
      )(AllInOneFixture.context)

  test("all-in-one message, schema, connect, and ksql writes follow live readOnly in both directions") {
    for {
      logger <- FakeStructuredLogger[IO]
      // Startup says writable; cluster service resolves readOnly=true -> every service blocks mutations with 403.
      refused <- services(List(cluster.copy(readOnly = true)), List(cluster), logger).use { clients =>
        for {
          msg <- eventually(purgeMessages(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
          schema <- eventually(setGlobalCompatibility(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
          connect <- eventually(pauseConnector(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
          ksql <- eventually(planKsql(clients))(_.left.exists(_.code == ErrorCode.Forbidden))
        } yield (msg, schema, connect, ksql)
      }
      // Startup says readOnly=true; cluster service resolves writable -> none is blocked as readOnly.
      unlocked <- services(List(cluster.copy(readOnly = false)), List(cluster.copy(readOnly = true)), logger)
        .use { clients =>
          for {
            msg <- eventually(purgeMessages(clients))(_.left.exists(_.code != ErrorCode.Forbidden))
            schema <- eventually(setGlobalCompatibility(clients))(
              _.left.exists(_.code != ErrorCode.Forbidden)
            )
            connect <- eventually(pauseConnector(clients))(_.left.exists(_.code != ErrorCode.Forbidden))
            ksql <- eventually(planKsql(clients))(_.left.exists(_.code != ErrorCode.Forbidden))
          } yield (msg, schema, connect, ksql)
        }
    } yield {
      refused match {
        case (msg, schema, connect, ksql) =>
          assertEquals(msg.left.map(_.code), Left(ErrorCode.Forbidden))
          assertEquals(schema.left.map(_.code), Left(ErrorCode.Forbidden))
          assertEquals(connect.left.map(_.code), Left(ErrorCode.Forbidden))
          assertEquals(ksql.left.map(_.code), Left(ErrorCode.Forbidden))
      }
      unlocked match {
        case (msg, schema, connect, ksql) =>
          assertEquals(msg.left.map(_.code), Left(ErrorCode.Validation))
          assertEquals(schema.left.map(_.code), Left(ErrorCode.Unsupported))
          assertEquals(connect.left.map(_.code), Left(ErrorCode.Unsupported))
          assertEquals(ksql.left.map(_.code), Left(ErrorCode.Unsupported))
      }
    }
  }

  test("runtime readOnly flips propagate end-to-end through GatewayWiring and all-in-one services") {
    val telemetry = Telemetry.noop[IO]
    val principals = PrincipalCodec.inProcess[IO]

    def domainProfile(readOnly: Boolean, version: Long): DomainClusterProfile =
      DomainClusterProfile
        .from(
          cluster.id,
          cluster.name,
          cluster.bootstrapServers,
          cluster.security,
          cluster.properties,
          cluster.admin,
          readOnly,
          None,
          ProfileVersion.unsafe(version),
          ProfileOrigin.Stored
        )
        .getOrElse(fail("invalid test cluster profile"))

    val startupReadOnly = cluster.copy(readOnly = true)
    val allInOneConfig = AllInOneConfig.Default.copy(
      server = ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      clusters = List(startupReadOnly)
    )

    for {
      logger <- FakeStructuredLogger[IO]
      state <- SignallingRef[IO, RegistrySnapshot](
        RegistrySnapshot(
          Map(cluster.id -> domainProfile(readOnly = false, version = 1L)),
          RegistryVersion.Initial.next,
          StoreHealth.Online,
          Instant.EPOCH
        )
      )
      registry = new ClusterRegistry[IO] {
        def snapshot = state.get
        def list: IO[List[DomainClusterProfile]] = state.get.map(_.profiles.values.toList)
        def refs: IO[List[DomainClusterRef]] = state.get.map(_.refs)
        def registryVersion = state.get.map(_.version)
        def reload = state.get
        def resolve(id: ClusterId): IO[Either[KuiError, DomainClusterProfile]] =
          state.get.map(
            _.get(id).toRight(ApplicationError.NotFound("cluster", id.value, ErrorCode.ClusterNotFound))
          )
        def changes = state.discrete
      }
      meter <- telemetry.meter("allinone-live-readonly-test")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      clusterInterceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
      clusterRoutes = ClusterApi.routes[IO](
        registry,
        EmptyClusterUseCases.topology,
        EmptyClusterUseCases.brokers,
        EmptyClusterUseCases.writes,
        EmptyClusterUseCases.probe,
        EmptyClusterUseCases.uiSettings,
        CapabilityReportUseCase.constant[IO](Set.empty),
        Nil,
        principals,
        rejections,
        telemetry,
        logger,
        RbacGuard.allowAll[IO]
      )
      clusterServer = ClusterServer[IO](
        clusterRoutes,
        clusterInterceptors,
        Nil,
        IO.raiseError(new IllegalStateException("capabilities unused"))
      )
      _ <- (for {
        profiles <- InProcessClusterProfiles.resource(clusterServer, telemetry, principals, logger)
        liveLookup = AllInOneWiring.liveReadOnly[IO](profiles)
        schemaService <- kui.schema.app.SchemaWiring.makeWithLiveReadOnly[IO](
          List(startupReadOnly),
          UrlPolicy.Strict,
          RbacPolicy.Disabled,
          telemetry,
          principals,
          logger,
          liveLookup
        )
        clients = ServiceClients.of[IO](
          List(
            InProcessServiceClient
              .make[IO](SchemaApi.Id, schemaService.routes, schemaService.interceptors, principals)
          )
        )
        gateway <- GatewayWiring.over[IO](
          allInOneConfig.gatewayView,
          telemetry,
          logger,
          cats.effect.kernel.Resource.pure(clients),
          clusterFlagsFor = Some(AllInOneWiring.liveClusterFlags[IO](allInOneConfig.clusters, profiles))
        )
        binding <- KuiServer.resource[IO](
          allInOneConfig.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend, profiles)).use { case (binding, backend, profiles) =>
        val baseUrl = s"http://127.0.0.1:${binding.port}"
        val putUrl = Uri.unsafeParse(s"$baseUrl/api/v1/clusters/${cluster.id.value}/schemas/compatibility")

        def putCompatibility(cookie: String, csrf: String): IO[Response[String]] =
          basicRequest
            .put(putUrl)
            .header("Cookie", cookie)
            .header(kui.contracts.HttpHeaders.Csrf, csrf)
            .contentType("application/json")
            .body("""{"level":"NONE"}""")
            .response(asStringAlways)
            .send(backend)

        for {
          // Wait for initial live profile (readOnly=false, overriding startup readOnly=true).
          _ <- eventually(profiles.get(cluster.id))(_.exists(!_.readOnly))
          seed <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/auth/me"))
            .response(asStringAlways)
            .send(backend)
          cookieHeader = seed
            .headers("Set-Cookie")
            .map(_.takeWhile(_ != ';'))
            .find(_.startsWith("kui_session="))
            .getOrElse(fail(s"missing session cookie: ${seed.headers("Set-Cookie")}"))
          csrf = io.circe.parser
            .parse(seed.body)
            .flatMap(_.hcursor.get[String]("csrfToken"))
            .fold(err => fail(s"missing csrfToken in ${seed.body}: $err"), identity)
          // Live readOnly=false overrides static readOnly=true -> passes gateway & service guard (400/501 KUI-UNSUPPORTED, NOT 403).
          whenWritable <- putCompatibility(cookieHeader, csrf)
          // Flip readOnly=true at runtime -> gateway edge immediately blocks with 403.
          _ <- state.update(prev =>
            prev.copy(
              profiles = Map(cluster.id -> domainProfile(readOnly = true, version = 2L)),
              version = prev.version.next
            )
          )
          _ <- eventually(profiles.get(cluster.id))(_.exists(_.readOnly))
          whenReadOnly <- putCompatibility(cookieHeader, csrf)
          // Flip readOnly=false back at runtime -> gateway edge lifts block immediately without restart.
          _ <- state.update(prev =>
            prev.copy(
              profiles = Map(cluster.id -> domainProfile(readOnly = false, version = 3L)),
              version = prev.version.next
            )
          )
          _ <- eventually(profiles.get(cluster.id))(_.exists(!_.readOnly))
          afterReopen <- putCompatibility(cookieHeader, csrf)
        } yield {
          assertNotEquals(whenWritable.code.code, 403, whenWritable.body)
          assert(whenWritable.body.contains("KUI-UNSUPPORTED"), whenWritable.body)
          assertEquals(whenReadOnly.code.code, 403, whenReadOnly.body)
          assert(whenReadOnly.body.contains("KUI-FORBIDDEN"), whenReadOnly.body)
          assertNotEquals(afterReopen.code.code, 403, afterReopen.body)
          assert(afterReopen.body.contains("KUI-UNSUPPORTED"), afterReopen.body)
        }
      }
    } yield ()
  }

  test(
    "liveClusterFlags avoids reading profiles.health on the hot path when profile is present and falls back to startup readOnly only before initial fetch"
  ) {
    val startupReadOnly = cluster.copy(readOnly = true)
    val profile = ClusterProfile(cluster.id, cluster.name, readOnly = true, cluster.connection, 1L)

    for {
      profilesRef <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      healthRef <- Ref.of[IO, ProfileClientHealth](ProfileClientHealth.initial)
      healthReads <- Ref.of[IO, Int](0)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = profilesRef.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = profilesRef.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] = healthReads.update(_ + 1) *> healthRef.get
      }
      lookup = AllInOneWiring.liveClusterFlags[IO](List(startupReadOnly), profiles)
      beforeInitialFetch <- lookup(cluster.id)
      readsAfterFallback <- healthReads.get
      _ <- profilesRef.set(Map(cluster.id -> profile))
      _ <- healthRef.set(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
      whilePresent <- lookup(cluster.id)
      readsAfterHotHit <- healthReads.get
      _ <- profilesRef.set(Map.empty)
      afterDeletion <- lookup(cluster.id)
      readsAfterDeletion <- healthReads.get
    } yield {
      assertEquals(beforeInitialFetch, ClusterFlags(readOnly = true))
      assertEquals(readsAfterFallback, 1)
      assertEquals(whilePresent, ClusterFlags(readOnly = true))
      assertEquals(
        readsAfterHotHit,
        readsAfterFallback,
        "profiles.health must not be read when profiles.get(cluster) hits"
      )
      assertEquals(afterDeletion, ClusterFlags.Writable)
      assertEquals(readsAfterDeletion, readsAfterHotHit + 1)
    }
  }

  test(
    "liveClusterFlags does not fail open as Writable when initial snapshot commits between get and health"
  ) {
    val startupReadOnly = cluster.copy(readOnly = true)
    val profile = ClusterProfile(cluster.id, cluster.name, readOnly = true, cluster.connection, 1L)

    for {
      profilesRef <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      healthRef <- Ref.of[IO, ProfileClientHealth](ProfileClientHealth.initial)
      committedOnce <- Ref.of[IO, Boolean](false)
      racingProfiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = profilesRef.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = profilesRef.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] =
          // Simulate the initial authoritative snapshot committing right after the first `get(cluster)`
          // returned `None` and before `health` is read.
          committedOnce
            .getAndSet(true)
            .flatMap { already =>
              if already then IO.unit
              else
                profilesRef.set(Map(cluster.id -> profile)) *>
                  healthRef.set(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
            } *> healthRef.get
      }
      lookup = AllInOneWiring.liveClusterFlags[IO](List(startupReadOnly), racingProfiles)
      flagsDuringRace <- lookup(cluster.id)

      // Conversely, if the authoritative snapshot commits without the cluster (deleted at runtime),
      // the re-check sees None and returns Writable so downstream 404 is not masked.
      emptyAfterCommit = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = IO.pure(Map.empty)
        def get(id: ClusterId): IO[Option[ClusterProfile]] = IO.pure(None)
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] =
          IO.pure(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
      }
      flagsWhenDeleted <- AllInOneWiring.liveClusterFlags[IO](List(startupReadOnly), emptyAfterCommit)(
        cluster.id
      )
    } yield {
      assertEquals(
        flagsDuringRace,
        ClusterFlags(readOnly = true),
        "startup TOCTOU race must re-check profiles.get and never fail open as Writable"
      )
      assertEquals(flagsWhenDeleted, ClusterFlags.Writable)
    }
  }

  test(
    "deleting a startup readOnly cluster at runtime yields 404 downstream instead of 403 at gateway edge"
  ) {
    val telemetry = Telemetry.noop[IO]
    val principals = PrincipalCodec.inProcess[IO]

    def domainProfile(readOnly: Boolean, version: Long): DomainClusterProfile =
      DomainClusterProfile
        .from(
          cluster.id,
          cluster.name,
          cluster.bootstrapServers,
          cluster.security,
          cluster.properties,
          cluster.admin,
          readOnly,
          None,
          ProfileVersion.unsafe(version),
          ProfileOrigin.Stored
        )
        .getOrElse(fail("invalid test cluster profile"))

    val startupReadOnly = cluster.copy(readOnly = true)
    val allInOneConfig = AllInOneConfig.Default.copy(
      server = ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(0), "/"),
      gateway = GatewayConfig.Default.copy(readinessInterval = 1.hour),
      clusters = List(startupReadOnly)
    )

    for {
      logger <- FakeStructuredLogger[IO]
      state <- SignallingRef[IO, RegistrySnapshot](
        RegistrySnapshot(
          Map(cluster.id -> domainProfile(readOnly = true, version = 1L)),
          RegistryVersion.Initial.next,
          StoreHealth.Online,
          Instant.EPOCH
        )
      )
      registry = new ClusterRegistry[IO] {
        def snapshot = state.get
        def list: IO[List[DomainClusterProfile]] = state.get.map(_.profiles.values.toList)
        def refs: IO[List[DomainClusterRef]] = state.get.map(_.refs)
        def registryVersion = state.get.map(_.version)
        def reload = state.get
        def resolve(id: ClusterId): IO[Either[KuiError, DomainClusterProfile]] =
          state.get.map(
            _.get(id).toRight(ApplicationError.NotFound("cluster", id.value, ErrorCode.ClusterNotFound))
          )
        def changes = state.discrete
      }
      meter <- telemetry.meter("allinone-deleted-readonly-test")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      clusterInterceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
      clusterRoutes = ClusterApi.routes[IO](
        registry,
        EmptyClusterUseCases.topology,
        EmptyClusterUseCases.brokers,
        EmptyClusterUseCases.writes,
        EmptyClusterUseCases.probe,
        EmptyClusterUseCases.uiSettings,
        CapabilityReportUseCase.constant[IO](Set.empty),
        Nil,
        principals,
        rejections,
        telemetry,
        logger,
        RbacGuard.allowAll[IO]
      )
      clusterServer = ClusterServer[IO](
        clusterRoutes,
        clusterInterceptors,
        Nil,
        IO.raiseError(new IllegalStateException("capabilities unused"))
      )
      _ <- (for {
        profiles <- InProcessClusterProfiles.resource(clusterServer, telemetry, principals, logger)
        consumerService <- ConsumerWiring.fromProfiles[IO](
          profiles,
          RbacPolicy.Disabled,
          ConsumersConfig.Default.refreshInterval,
          StreamingConfig.Default.cursorKey,
          telemetry,
          principals,
          logger
        )
        clients = ServiceClients.of[IO](
          List(
            InProcessServiceClient
              .make[IO](ConsumerApi.Id, consumerService.routes, consumerService.interceptors, principals)
          )
        )
        gateway <- GatewayWiring.over[IO](
          allInOneConfig.gatewayView,
          telemetry,
          logger,
          cats.effect.kernel.Resource.pure(clients),
          clusterFlagsFor = Some(AllInOneWiring.liveClusterFlags[IO](allInOneConfig.clusters, profiles))
        )
        binding <- KuiServer.resource[IO](
          allInOneConfig.server,
          gateway.routes,
          gateway.interceptors,
          logger,
          gracefulShutdown = 10.millis
        )
        backend <- HttpClientFs2Backend.resource[IO]()
      } yield (binding, backend, profiles)).use { case (binding, backend, profiles) =>
        val baseUrl = s"http://127.0.0.1:${binding.port}"
        val deleteUrl = Uri.unsafeParse(s"$baseUrl/api/v1/clusters/${cluster.id.value}/consumer-groups/cg-1")

        def deleteGroup(cookie: String, csrf: String): IO[Response[String]] =
          basicRequest
            .delete(deleteUrl)
            .header("Cookie", cookie)
            .header(kui.contracts.HttpHeaders.Csrf, csrf)
            .response(asStringAlways)
            .send(backend)

        for {
          _ <- eventually(profiles.get(cluster.id))(_.exists(_.readOnly))
          seed <- basicRequest
            .get(Uri.unsafeParse(s"$baseUrl/api/v1/auth/me"))
            .response(asStringAlways)
            .send(backend)
          cookieHeader = seed
            .headers("Set-Cookie")
            .map(_.takeWhile(_ != ';'))
            .find(_.startsWith("kui_session="))
            .getOrElse(fail(s"missing session cookie: ${seed.headers("Set-Cookie")}"))
          csrf = io.circe.parser
            .parse(seed.body)
            .flatMap(_.hcursor.get[String]("csrfToken"))
            .fold(err => fail(s"missing csrfToken in ${seed.body}: $err"), identity)
          beforeDelete <- deleteGroup(cookieHeader, csrf)
          // Delete the startup readOnly=true cluster at runtime.
          _ <- state.update(prev => prev.copy(profiles = Map.empty, version = prev.version.next))
          _ <- eventually(profiles.get(cluster.id))(_.isEmpty)
          afterDelete <- deleteGroup(cookieHeader, csrf)
        } yield {
          assertEquals(beforeDelete.code.code, 403, beforeDelete.body)
          assert(beforeDelete.body.contains("KUI-FORBIDDEN"), beforeDelete.body)
          assertEquals(afterDelete.code.code, 404, afterDelete.body)
          assert(afterDelete.body.contains("KUI-CLUSTER-NOT-FOUND"), afterDelete.body)
        }
      }
    } yield ()
  }

  test("liveClusterState distinguishes Unloaded, Present, and Removed based on profile health") {
    val profile = ClusterProfile(cluster.id, cluster.name, readOnly = true, cluster.connection, 1L)

    for {
      profilesRef <- Ref.of[IO, Map[ClusterId, ClusterProfile]](Map.empty)
      healthRef <- Ref.of[IO, ProfileClientHealth](ProfileClientHealth.initial)
      profiles = new ClusterProfiles[IO] {
        def all: IO[Map[ClusterId, ClusterProfile]] = profilesRef.get
        def get(id: ClusterId): IO[Option[ClusterProfile]] = profilesRef.get.map(_.get(id))
        def onChange(handler: ProfileChange => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
        def health: IO[ProfileClientHealth] = healthRef.get
      }
      beforeFetch <- AllInOneWiring.liveClusterState[IO](profiles)
      _ <- profilesRef.set(Map(cluster.id -> profile))
      _ <- healthRef.set(ProfileClientHealth(Some(Instant.EPOCH), None, None, subscribed = true))
      whilePresent <- AllInOneWiring.liveClusterState[IO](profiles)
      _ <- profilesRef.set(Map.empty)
      afterDeletion <- AllInOneWiring.liveClusterState[IO](profiles)
    } yield {
      assertEquals(beforeFetch(cluster.id), LiveClusterState.Unloaded)
      assertEquals(whilePresent(cluster.id), LiveClusterState.Present(readOnly = true))
      assertEquals(afterDeletion(cluster.id), LiveClusterState.Removed)
    }
  }

  test(
    "deleting a startup readOnly=true cluster yields 404 KUI-CLUSTER-NOT-FOUND on static-list services and topic"
  ) {
    // Cluster is in startup bootstrap list with readOnly=true, but absent from the live resolved cluster
    // service (deleted at runtime). Every static-list service (message, schema, connect, ksql) and
    // profile-backed topic service must return 404 KUI-CLUSTER-NOT-FOUND instead of stale 403s.
    val startupReadOnly = cluster.copy(readOnly = true)

    def planDeleteTopic(clients: ServiceClients[IO]): IO[Either[KuiError, ?]] =
      client(clients, TopicApi.Id)
        .call(
          TopicAdminEndpoints.planDeletion,
          ("csrf", cluster.id, TopicName.unsafe("orders"))
        )(AllInOneFixture.context)

    for {
      logger <- FakeStructuredLogger[IO]
      answers <- services(resolved = Nil, bootstrap = List(startupReadOnly), logger).use { clients =>
        for {
          topic <- eventually(planDeleteTopic(clients))(_.left.exists(_.code == ErrorCode.ClusterNotFound))
          msg <- eventually(purgeMessages(clients))(_.left.exists(_.code == ErrorCode.ClusterNotFound))
          schema <- eventually(setGlobalCompatibility(clients))(
            _.left.exists(_.code == ErrorCode.ClusterNotFound)
          )
          connect <- eventually(pauseConnector(clients))(
            _.left.exists(_.code == ErrorCode.ClusterNotFound)
          )
          ksql <- eventually(planKsql(clients))(_.left.exists(_.code == ErrorCode.ClusterNotFound))
        } yield (topic, msg, schema, connect, ksql)
      }
    } yield {
      assertEquals(answers._1.left.map(_.code), Left(ErrorCode.ClusterNotFound), s"topic: ${answers._1}")
      assertEquals(answers._2.left.map(_.code), Left(ErrorCode.ClusterNotFound), s"message: ${answers._2}")
      assertEquals(answers._3.left.map(_.code), Left(ErrorCode.ClusterNotFound), s"schema: ${answers._3}")
      assertEquals(answers._4.left.map(_.code), Left(ErrorCode.ClusterNotFound), s"connect: ${answers._4}")
      assertEquals(answers._5.left.map(_.code), Left(ErrorCode.ClusterNotFound), s"ksql: ${answers._5}")
    }
  }
}
