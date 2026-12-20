package kui.cluster.api

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.Stream
import io.circe.parser.parse
import munit.CatsEffectSuite
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.cluster.application.{ClusterRegistry, RegistrySnapshot, RegistryVersion}
import kui.cluster.contract.ProfileEndpoints
import kui.cluster.domain.{ClusterProfile, StoreHealth}
import kui.contracts.KuiEndpoint
import kui.http.principal.RbacGuard
import kui.http.sse.{Sse, SseWire}
import kui.observability.{Correlation, MetricNames, Telemetry}
import kui.security.*
import kui.testkit.fakes.FakeStructuredLogger

/** That a service fetching a cluster's settings gets them, gets told when they have not changed, and never
  * gets a credential.
  */
final class ProfileRoutesSuite extends CatsEffectSuite {

  private val profile = ClusterFixtures.profile()
  private val path = "/internal/v1/clusters/prod-eu/profile"

  private def server(
      registry: ClusterRegistry[IO] = new ClusterFixtures.StubRegistry(List(profile)),
      guard: FakeStructuredLogger[IO] => RbacGuard[IO] = _ => RbacGuard.allowAll[IO]
  ): Resource[IO, ClusterTestServer] =
    OtelJavaTestkit.inMemory[IO]().evalMap { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val codec = PrincipalCodec.inProcess[IO]

      for {
        logger <- FakeStructuredLogger[IO]
        rejections <- ClusterTestServer.rejectionCounter(testkit)
        interceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
      } yield ClusterTestServer(
        TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(
            ProfileRoutes[IO](registry, codec, rejections, telemetry, logger, guard(logger))
          )
          .backend(),
        logger,
        codec,
        testkit
      )
    }

  private def get(
      service: ClusterTestServer,
      at: String,
      ifNoneMatch: Option[String] = None,
      kind: PrincipalKind = PrincipalKind.System,
      subject: String = "kui-topic",
      roles: Set[kui.kernel.RoleName] = Set.empty
  ): IO[Response[String]] =
    IO.realTimeInstant.flatMap { now =>
      service.principals
        .sign(
          PrincipalClaims(
            subject = kui.kernel.UserName.unsafe(subject),
            roles = roles,
            kind = kind,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            requestDigest = RequestDigest.ofRequestLine("GET", at)
          )
        )
        .flatMap { token =>
          val base = basicRequest
            .get(Uri.unsafeParse(s"http://cluster$at"))
            .header(KuiEndpoint.PrincipalHeader, token.value)
            .response(asStringAlways)

          ifNoneMatch
            .fold(base)(tag => base.header(ProfileEndpoints.IfNoneMatchHeader, tag))
            .send(service.backend)
        }
    }

  test("theProfileIsAnswerableWithAnEtagThatIsItsStoreVersion") {
    server().use(get(_, path)).map { response =>
      val json = parse(response.body).getOrElse(fail(response.body)).hcursor

      assertEquals(response.code.code, 200, response.body)
      assertEquals(response.header("ETag"), Some("\"7\""))
      assertEquals(response.header("Cache-Control"), Some("no-store"))
      assertEquals(json.get[Long]("version"), Right(7L))
      assertEquals(json.get[String]("id"), Right("prod-eu"))
    }
  }

  test("aCallerHoldingTheCurrentVersionIsToldSoWithNoBody") {
    server().use(get(_, path, ifNoneMatch = Some("\"7\""))).map { response =>
      assertEquals(response.code.code, 304, response.body)
      assertEquals(response.header("ETag"), Some("\"7\""))
      assertEquals(response.header("Cache-Control"), Some("no-store"))
      assertEquals(response.body, "")
    }
  }

  test("aCallerHoldingAnOlderVersionGetsTheProfile") {
    server().use(get(_, path, ifNoneMatch = Some("\"6\""))).map { response =>
      assertEquals(response.code.code, 200, response.body)
    }
  }

  test("aWildcardAlwaysFetches") {
    // On a read, the only useful reading of `*` is "unconditional": answering 304 to it would leave a
    // caller that has nothing with nothing.
    server().use(get(_, path, ifNoneMatch = Some("*"))).map { response =>
      assertEquals(response.code.code, 200, response.body)
    }
  }

  test("theProfileCarriesTheSecurityMaterial") {
    // The inversion ADR-046 makes. Until M2 this asserted the opposite, and correctly: there was no
    // consumer that built a Kafka client from this document. There is one now, and a SCRAM password that
    // did not survive the route is a topic service that cannot connect.
    //
    // The assertion that used to live here has not been dropped — it moved to `SecretLeakSuite`, which
    // asserts over *every* declared endpoint that this is the only one a credential reaches.
    server().use(get(_, path)).map { response =>
      assertEquals(response.code.code, 200, response.body)
      assert(response.body.contains(ClusterFixtures.Canary), response.body)
      assert(response.body.contains("ssl.truststore.password"), response.body)
    }
  }

  test("anUnknownClusterIsFourOhFour") {
    server(registry = new ClusterFixtures.StubRegistry(Nil)).use(get(_, path)).map { response =>
      assertEquals(response.code.code, 404, response.body)
      assert(response.body.contains("KUI-CLUSTER-NOT-FOUND"), response.body)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // The change stream
  // -----------------------------------------------------------------------------------------------

  /** A registry snapshot at the given generation. The generation is the registry's own counter and is not
    * what a consumer compares - each profile carries its own store version, which is what moves.
    */
  private def snapshotOf(profiles: List[ClusterProfile], generation: Int): RegistrySnapshot =
    RegistrySnapshot(
      profiles.map(p => p.id -> p).toMap,
      List.fill(generation)(()).foldLeft(RegistryVersion.Initial)((version, _) => version.next),
      StoreHealth.Online,
      ClusterFixtures.At
    )

  test("streamFiltersBothUpdatesAndRemovalsByPrincipalScope") {
    import kui.security.rbac.{ClusterFlags, RbacPolicy, Role}
    import kui.kernel.{ClusterId, RoleName, UserName}
    val hidden = ClusterFixtures.profile(id = ClusterId.unsafe("secret-cluster"))
    val role = RoleName.unsafe("reader")
    val policy = RbacPolicy(List(Role(role, Set(profile.id), Nil, Nil)), None)
    val caller = Principal(UserName.unsafe("alice"), Set(role), PrincipalKind.Session)
    val registry = new ClusterFixtures.StubRegistry(
      List(profile, hidden),
      published =
        Some(Stream.emits(List(snapshotOf(Nil, 1), snapshotOf(List(profile, hidden), 2), snapshotOf(Nil, 3))))
    )
    for {
      logger <- FakeStructuredLogger[IO]
      guard = RbacGuard.fromPolicy[IO](policy, _ => ClusterFlags.Writable, logger)
      visible <- ProfileRoutes.visibleChanges(registry, caller, guard).compile.toList
      anonymous <- ProfileRoutes.visibleChanges(registry, Principal.Anonymous, guard).compile.toList
      warns <- logger.entries.map(_.filter(_.level == "warn"))
    } yield {
      assertEquals(
        visible.map(_.data.hcursor.get[String]("id")),
        List(Right(profile.id.value), Right(profile.id.value))
      )
      assertEquals(
        visible.map(_.data.hcursor.get[String]("change")),
        List(Right("updated"), Right("removed"))
      )
      assertEquals(anonymous, Nil)
      assertEquals(warns, Nil, s"filtering stream events must not emit refusal WARN logs: $warns")
    }
  }

  test("anEditedProfileBecomesOneUpdatedEvent") {
    val edited = ClusterFixtures.profile(version = 8L)
    val events = ProfileRoutes.diff(
      snapshotOf(List(profile), 1),
      snapshotOf(List(edited), 2),
      ClusterFixtures.At
    )

    assertEquals(events.map(_.name), List("clusters"))
    assertEquals(events.head.data.hcursor.get[String]("change"), Right("updated"))
    assertEquals(events.head.data.hcursor.get[Long]("version"), Right(8L))
  }

  test("aProfileThatDidNotChangeProducesNoEvent") {
    // The registry republishes a whole snapshot on every reload, including the ones that resolved to the
    // same thing. Forwarding those would make every consumer rebuild its Kafka clients on a schedule.
    assertEquals(
      ProfileRoutes.diff(snapshotOf(List(profile), 1), snapshotOf(List(profile), 2), ClusterFixtures.At),
      Nil
    )
  }

  test("aSameVersionRecreationWithDifferentSettingsEmitsAnUpdatedEvent") {
    // SignallingRef.discrete conflates intermediate snapshots for slow SSE subscribers. Deleting and
    // recreating a cluster at the same store version with different bootstrap servers or credentials must
    // still emit an updated event rather than being dropped because the version number matches.
    val recreated = ClusterProfile
      .from(
        id = profile.id,
        displayName = profile.displayName,
        bootstrap = kui.kernel.cluster.BootstrapServers.unsafe("broker-2.example.com:9093"),
        security = kui.kernel.cluster.ClusterSecurity.Plaintext,
        properties = profile.properties,
        admin = profile.admin,
        readOnly = profile.readOnly,
        colour = profile.colour.map(_.token),
        version = profile.version,
        origin = profile.origin
      )
      .fold(error => fail(error.message), identity)

    val events = ProfileRoutes.diff(
      snapshotOf(List(profile), 1),
      snapshotOf(List(recreated), 2),
      ClusterFixtures.At
    )

    assertEquals(events.size, 1)
    assertEquals(events.head.name, "clusters")
    assertEquals(events.head.data.hcursor.get[String]("id"), Right(profile.id.value))
    assertEquals(events.head.data.hcursor.get[String]("change"), Right("updated"))
    assertEquals(events.head.data.hcursor.get[Long]("version"), Right(profile.version.value))
  }

  test("aRemovedClusterIsItsOwnEventRatherThanSilence") {
    // A cluster an operator deleted has to make every consumer drop its clients. "I have heard nothing
    // about it" is indistinguishable from a healthy quiet cluster.
    val events =
      ProfileRoutes.diff(snapshotOf(List(profile), 1), snapshotOf(Nil, 2), ClusterFixtures.At)

    assertEquals(events.size, 1)
    assertEquals(events.head.data.hcursor.get[String]("change"), Right("removed"))
    assertEquals(events.head.data.hcursor.get[String]("id"), Right("prod-eu"))
  }

  test("theFirstSnapshotProducesNoEvents") {
    // It is the state a subscriber has just fetched, not a change to it. Emitting it would make every
    // consumer re-fetch every profile the moment it connected.
    val registry = new ClusterFixtures.StubRegistry(List(profile))

    ProfileRoutes.changes[IO](registry).compile.toList.map(events => assertEquals(events, Nil))
  }

  test("aChangeAfterTheFirstSnapshotIsForwarded") {
    val edited = ClusterFixtures.profile(version = 9L)
    val registry = new ClusterFixtures.StubRegistry(
      List(profile),
      published = Some(Stream.emits(List(snapshotOf(List(profile), 1), snapshotOf(List(edited), 2))))
    )

    ProfileRoutes.changes[IO](registry).compile.toList.map { events =>
      assertEquals(events.map(_.name), List("clusters"))
      assertEquals(events.head.data.hcursor.get[Long]("version"), Right(9L))
    }
  }

  test("everyChangeCarriesAnIdAVersionAKindAndATime, and no profile") {
    val edited = ClusterFixtures.profile(version = 8L)
    val event =
      ProfileRoutes.diff(snapshotOf(List(profile), 1), snapshotOf(List(edited), 2), ClusterFixtures.At).head

    assertEquals(
      event.data.asObject.map(_.keys.toList.sorted),
      Some(List("at", "change", "id", "version"))
    )
    assert(!event.data.noSpaces.contains(ClusterFixtures.Canary), event.data.noSpaces)
  }

  test("theStreamPathIsTheOneTheEndpointDeclares") {
    assertEquals(ClusterStreamEndpoint.StreamPath, "/internal/v1/clusters/stream")
  }

  // -----------------------------------------------------------------------------------------------
  // KUI's own profile distribution under strict enterprise RBAC
  // -----------------------------------------------------------------------------------------------

  /** RBAC on, no default role, and no role naming `prod-eu`: a role-less caller is refused everything. */
  private val strict: kui.security.rbac.RbacPolicy =
    kui.security.rbac.RbacPolicy(
      List(
        kui.security.rbac.Role(
          kui.kernel.RoleName.unsafe("operators"),
          Set(kui.kernel.ClusterId.unsafe("elsewhere")),
          Nil,
          Nil
        )
      ),
      defaultRole = None
    )

  private def strictGuard(logger: FakeStructuredLogger[IO]): RbacGuard[IO] =
    RbacGuard.fromPolicy[IO](strict, _ => kui.security.rbac.ClusterFlags.Writable, logger)

  test("kuisOwnSystemPrincipalReadsAProfileUnderStrictRbacWhileAPersonIsRefused") {
    server(guard = strictGuard).use { service =>
      for {
        system <- get(service, path, kind = PrincipalKind.System)
        person <- get(service, path, kind = PrincipalKind.Session)
        bearer <- get(service, path, kind = PrincipalKind.Bearer)
      } yield {
        assertEquals(system.code.code, 200, system.body)
        assertEquals(system.header("ETag"), Some("\"7\""))
        assertEquals(person.code.code, 403, person.body)
        assertEquals(bearer.code.code, 403, bearer.body)
      }
    }
  }

  test("kuisOwnSystemPrincipalHearsEveryChangeUnderStrictRbacWhileAPersonHearsNone") {
    val other = ClusterFixtures.profile(id = kui.kernel.ClusterId.unsafe("prod-us"))
    val registry = new ClusterFixtures.StubRegistry(
      List(profile, other),
      published = Some(Stream.emits(List(snapshotOf(Nil, 1), snapshotOf(List(profile, other), 2))))
    )
    val system = Principal(kui.kernel.UserName.unsafe("kui-consumer"), Set.empty, PrincipalKind.System)
    val person = Principal(kui.kernel.UserName.unsafe("alice"), Set.empty, PrincipalKind.Session)

    for {
      logger <- FakeStructuredLogger[IO]
      guard = SystemProfileAccess.admitting[IO](strictGuard(logger))
      heard <- ProfileRoutes.visibleChanges(registry, system, guard).compile.toList
      silent <- ProfileRoutes.visibleChanges(registry, person, guard).compile.toList
      warns <- logger.entries.map(_.filter(_.level == "warn"))
    } yield {
      assertEquals(
        heard.map(_.data.hcursor.get[String]("id")),
        List(Right("prod-eu"), Right("prod-us"))
      )
      assertEquals(silent, Nil)
      assertEquals(warns, Nil, s"expected zero WARN logs during stream visibility filtering: $warns")
    }
  }

  test("theSystemAdmissionCoversOnlyTheProfileDistributionEndpoints") {
    // Never a mutation, an administrative route or a single-cluster browser read: those still meet the guard.
    val system = Principal(kui.kernel.UserName.unsafe("kui-consumer"), Set.empty, PrincipalKind.System)
    val person = Principal(kui.kernel.UserName.unsafe("alice"), Set.empty, PrincipalKind.Session)

    assert(SystemProfileAccess.admits(system, kui.cluster.contract.ClusterEndpoints.listClusters))
    assert(SystemProfileAccess.admits(system, ProfileEndpoints.profile))
    assert(SystemProfileAccess.admits(system, ClusterStreamEndpoint.endpoint[IO]))
    assert(!SystemProfileAccess.admits(person, kui.cluster.contract.ClusterEndpoints.listClusters))
    assert(!SystemProfileAccess.admits(person, ProfileEndpoints.profile))
    assert(!SystemProfileAccess.admits(system, kui.cluster.contract.ClusterEndpoints.getCluster))
    assert(!SystemProfileAccess.admits(system, kui.cluster.contract.ClusterWriteEndpoints.put))
    assert(!SystemProfileAccess.admits(system, kui.cluster.contract.ClusterWriteEndpoints.delete))

    FakeStructuredLogger[IO].flatMap { logger =>
      SystemProfileAccess
        .admitting[IO](strictGuard(logger))
        .authorize(system, kui.cluster.contract.ClusterEndpoints.getCluster, "/internal/v1/clusters/prod-eu")
        .map(decision => assert(decision.isLeft, decision.toString))
    }
  }

  test("nonSystemPrincipalsAreAlwaysForbiddenFromReadingProfilesEvenWithRbacDisabledOrAdminRole") {
    import kui.http.principal.PrincipalVerification
    import kui.kernel.{RoleName, UserName}
    import kui.security.rbac.{Action, ClusterFlags, RbacPolicy, Resource, Role}

    val adminRole = RoleName.unsafe("super-admin")
    val adminPolicy = RbacPolicy(
      roles = List(
        Role(
          name = adminRole,
          clusters = Set(profile.id),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit))
          )
        )
      ),
      defaultRole = None
    )

    val guards: List[(String, FakeStructuredLogger[IO] => RbacGuard[IO])] = List(
      "RbacPolicy.Disabled" -> (logger =>
        RbacGuard.fromPolicy[IO](RbacPolicy.Disabled, _ => ClusterFlags.Writable, logger)
      ),
      "ApplicationConfig.Edit" -> (logger =>
        RbacGuard.fromPolicy[IO](adminPolicy, _ => ClusterFlags.Writable, logger)
      )
    )

    val disallowedKinds = List(PrincipalKind.Session, PrincipalKind.Bearer, PrincipalKind.Anonymous)

    guards.foldLeft(IO.unit) { case (acc, (label, guardFactory)) =>
      acc *> server(guard = guardFactory).use { service =>
        disallowedKinds.foldLeft(IO.unit) { (inner, kind) =>
          inner *> (for {
            _ <- service.logger.reset
            response <- get(service, path, kind = kind, subject = "alice-secret-name", roles = Set(adminRole))
            entries <- service.logger.entries
          } yield {
            assertEquals(response.code.code, 403, s"$label/$kind: ${response.body}")
            assert(response.body.contains("KUI-FORBIDDEN"), s"$label/$kind: ${response.body}")
            assert(!response.body.contains(ClusterFixtures.Canary), s"$label/$kind leaked canary")

            val expectedHash = PrincipalVerification.hashedUserId(
              Principal(UserName.unsafe("alice-secret-name"), Set(adminRole), kind)
            )
            val warns = entries.filter(_.level == "warn")
            assert(warns.nonEmpty, s"expected WARN log for $label/$kind, got $entries")
            val ctx = warns.last.context
            assertEquals(ctx.get("user.id"), Some(expectedHash))
            assertEquals(ctx.get("principal.kind"), Some(kind.wire))
            assertEquals(ctx.get("cluster.id"), Some(profile.id.value))
            assert(!warns.mkString("\n").contains("alice-secret-name"), warns.toString)
          })
        }
      }
    }
  }

  private def openStream(
      service: ClusterTestServer,
      correlationId: Option[String] = None
  ): IO[Response[Stream[IO, Byte]]] =
    IO.realTimeInstant.flatMap { now =>
      service.principals
        .sign(
          PrincipalClaims(
            subject = kui.kernel.UserName.unsafe("kui-topic"),
            roles = Set.empty,
            kind = PrincipalKind.System,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            requestDigest = RequestDigest.ofRequestLine("GET", ClusterStreamEndpoint.StreamPath)
          )
        )
        .flatMap { token =>
          val base = basicRequest
            .get(Uri.unsafeParse(s"http://cluster${ClusterStreamEndpoint.StreamPath}"))
            .header(KuiEndpoint.PrincipalHeader, token.value)
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

          correlationId
            .fold(base)(id => base.header(Correlation.HeaderName, id))
            .send(service.backend)
        }
    }

  test("streamRouteFramesMidStreamFailureAsErrorEventWithCorrelationIdAndLogsCauseOnce") {
    val edited = ClusterFixtures.profile(version = 8L)
    val secretFailure = new RuntimeException("internal-registry-boom-secret-detail")
    val failingRegistry = new ClusterFixtures.StubRegistry(
      List(profile),
      published = Some(
        Stream.emits(List(snapshotOf(List(profile), 1), snapshotOf(List(edited), 2))) ++
          Stream.raiseError[IO](secretFailure)
      )
    )
    val suppliedCorrelationId = "0123456789abcdef0123456789abcdef"

    server(registry = failingRegistry).use { service =>
      for {
        response <- openStream(service, correlationId = Some(suppliedCorrelationId))
        events <- response.body.through(SseWire.parseBounded()).compile.toList
        logs <- service.logger.entries
      } yield {
        assertEquals(response.code.code, 200)
        assertEquals(events.map(_.name), List(ClusterStreamEndpoint.EventName, "error"))

        val errorData = events.last.data.hcursor
        assertEquals(errorData.get[String]("code"), Right("KUI-INTERNAL"))
        assertEquals(errorData.get[String]("correlationId"), Right(suppliedCorrelationId))
        assert(
          !events.last.data.noSpaces.contains("internal-registry-boom-secret-detail"),
          events.last.data.noSpaces
        )

        val errorLogs = logs.filter(_.level == "error")
        assertEquals(errorLogs.size, 1, logs.toString)
        assertEquals(errorLogs.head.context.get("correlation.id"), Some(suppliedCorrelationId))
        assertEquals(
          errorLogs.head.context.get(MetricNames.Attr.Stream),
          Some(ClusterStreamEndpoint.EventName)
        )
        assertEquals(errorLogs.head.throwable.map(_.getMessage), Some("internal-registry-boom-secret-detail"))
      }
    }
  }

  test("streamRouteGeneratesCorrelationIdWhenAbsentAndReusesPreAllocatedSseInstruments") {
    val edited = ClusterFixtures.profile(version = 8L)
    val registry = new ClusterFixtures.StubRegistry(
      List(profile),
      published = Some(
        Stream.emits(List(snapshotOf(List(profile), 1), snapshotOf(List(edited), 2))) ++
          Stream.raiseError[IO](new RuntimeException("boom"))
      )
    )

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val codec = PrincipalCodec.inProcess[IO]

      for {
        logger <- FakeStructuredLogger[IO]
        rejections <- ClusterTestServer.rejectionCounter(testkit)
        instruments <- Sse.instruments[IO](telemetry, ClusterStreamEndpoint.EventName)
        interceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
        service = ClusterTestServer(
          TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
            .whenServerEndpointsRunLogic(
              ProfileRoutes[IO](registry, codec, rejections, instruments, logger, RbacGuard.allowAll[IO])
            )
            .backend(),
          logger,
          codec,
          testkit
        )
        firstResp <- openStream(service)
        firstEvents <- firstResp.body.through(SseWire.parseBounded()).compile.toList
        secondResp <- openStream(service)
        secondEvents <- secondResp.body.through(SseWire.parseBounded()).compile.toList
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(firstEvents.map(_.name), List(ClusterStreamEndpoint.EventName, "error"))
        assertEquals(secondEvents.map(_.name), List(ClusterStreamEndpoint.EventName, "error"))
        assert(firstEvents.last.data.hcursor.get[String]("correlationId").exists(_.nonEmpty))

        val activePoints = metrics
          .filter(_.getName == MetricNames.StreamActive)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
        assertEquals(activePoints.map(_.getValue).sum, 0L)

        val emittedEvents = metrics
          .filter(_.getName == MetricNames.StreamEvents)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map(_.getValue)
          .sum
        assertEquals(emittedEvents, 4L)
      }
    }
  }

  test("nonSystemPrincipalsAreAlwaysForbiddenFromSubscribingToTheClusterChangeStream") {
    import kui.http.principal.PrincipalVerification
    import kui.kernel.{RoleName, UserName}
    import kui.security.rbac.{Action, ClusterFlags, RbacPolicy, Resource, Role}

    val adminRole = RoleName.unsafe("super-admin")
    val adminPolicy = RbacPolicy(
      roles = List(
        Role(
          name = adminRole,
          clusters = Set(profile.id),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(Resource.ApplicationConfig, None, Set(Action.ApplicationConfigEdit))
          )
        )
      ),
      defaultRole = None
    )

    val guards: List[(String, FakeStructuredLogger[IO] => RbacGuard[IO])] = List(
      "RbacPolicy.Disabled" -> (logger =>
        RbacGuard.fromPolicy[IO](RbacPolicy.Disabled, _ => ClusterFlags.Writable, logger)
      ),
      "ApplicationConfig.Edit" -> (logger =>
        RbacGuard.fromPolicy[IO](adminPolicy, _ => ClusterFlags.Writable, logger)
      ),
      "strict" -> strictGuard
    )

    val disallowedKinds = List(PrincipalKind.Session, PrincipalKind.Bearer, PrincipalKind.Anonymous)

    guards.foldLeft(IO.unit) { case (acc, (label, guardFactory)) =>
      acc *> server(guard = guardFactory).use { service =>
        val checkDisallowed = disallowedKinds.foldLeft(IO.unit) { (inner, kind) =>
          inner *> (for {
            _ <- service.logger.reset
            response <- get(
              service,
              ClusterStreamEndpoint.StreamPath,
              kind = kind,
              subject = "alice-secret-name",
              roles = Set(adminRole)
            )
            entries <- service.logger.entries
          } yield {
            assertEquals(response.code.code, 403, s"$label/$kind: ${response.body}")
            assert(response.body.contains("KUI-FORBIDDEN"), s"$label/$kind: ${response.body}")

            val expectedHash = PrincipalVerification.hashedUserId(
              Principal(UserName.unsafe("alice-secret-name"), Set(adminRole), kind)
            )
            val warns = entries.filter(_.level == "warn")
            assert(warns.nonEmpty, s"expected WARN log for $label/$kind, got $entries")
            val ctx = warns.last.context
            assertEquals(ctx.get("user.id"), Some(expectedHash))
            assertEquals(ctx.get("principal.kind"), Some(kind.wire))
            assert(!warns.mkString("\n").contains("alice-secret-name"), warns.toString)
          })
        }

        val checkSystem = openStream(service).flatMap { response =>
          response.body.compile.drain.as(assertEquals(response.code.code, 200, s"$label/system"))
        }

        checkDisallowed *> checkSystem
      }
    }
  }

  test("streamRouteRefusalStillReturns403WhenLoggerFails") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      val codec = PrincipalCodec.inProcess[IO]
      val failingLogger = new kui.testkit.fakes.FailingStructuredLogger[IO](
        new RuntimeException("log sink down")
      )

      for {
        rejections <- ClusterTestServer.rejectionCounter(testkit)
        interceptors <- ClusterApi.interceptors[IO](telemetry, rejections, failingLogger)
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(
            ProfileRoutes[IO](
              new ClusterFixtures.StubRegistry(List(profile)),
              codec,
              rejections,
              telemetry,
              failingLogger,
              RbacGuard.allowAll[IO]
            )
          )
          .backend()
        now <- IO.realTimeInstant
        token <- codec.sign(
          PrincipalClaims(
            subject = kui.kernel.UserName.unsafe("alice"),
            roles = Set.empty,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            requestDigest = RequestDigest.ofRequestLine("GET", ClusterStreamEndpoint.StreamPath)
          )
        )
        response <- basicRequest
          .get(Uri.unsafeParse(s"http://cluster${ClusterStreamEndpoint.StreamPath}"))
          .header(KuiEndpoint.PrincipalHeader, token.value)
          .response(asStringAlways)
          .send(backend)
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assert(response.body.contains("KUI-FORBIDDEN"), response.body)
      }
    }
  }
}
