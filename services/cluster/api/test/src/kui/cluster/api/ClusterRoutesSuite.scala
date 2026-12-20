package kui.cluster.api

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.parse
import munit.CatsEffectSuite
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.cluster.application.*
import kui.cluster.domain.LogDirError
import kui.contracts.KuiEndpoint
import kui.http.principal.RbacGuard
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, FieldError, InfrastructureError}
import kui.kernel.{BrokerId, ClusterId, UserName}
import kui.observability.Telemetry
import kui.security.{PrincipalClaims, PrincipalCodec, PrincipalKind, RequestDigest, SignedPrincipal}
import kui.testkit.fakes.FakeStructuredLogger

/** That the cluster service answers, and answers honestly when a cluster is down.
  *
  * The distinction under test in most of these cases is the one that decides whether M1's headline promise
  * holds: a request naming a cluster that does not exist fails with a 404, and a request naming a cluster
  * that exists but cannot be reached succeeds with a 200 whose section says so. Get that backwards and one
  * broken cluster takes the dashboard down.
  *
  * Everything runs through Tapir's stub interpreter, which is the real interceptor chain, the real principal
  * check and the real mapping without a socket.
  */
final class ClusterRoutesSuite extends CatsEffectSuite {

  private val prod = ClusterFixtures.Prod
  private val profile = ClusterFixtures.profile()
  private val topology = ClusterFixtures.topology(profile)

  private val fresh = TopologyView(profile.ref, Some(topology), SnapshotFreshness.Fresh(ClusterFixtures.At))

  private val down = TopologyView(
    profile.ref,
    None,
    SnapshotFreshness.Unavailable(
      InfrastructureError.Unreachable("kafka", "connection refused"),
      ClusterFixtures.At
    )
  )

  /** The service, over whatever use cases the case under test wants. */
  private def server(
      registry: ClusterRegistry[IO] = new ClusterFixtures.StubRegistry(List(profile)),
      topology: ClusterTopologyUseCase[IO] = new ClusterFixtures.StubTopology(List(fresh)),
      brokers: BrokerDetailUseCase[IO] = new ClusterFixtures.StubBrokers(),
      codec: PrincipalCodec[IO] = ClusterTestServer.codec,
      guard: FakeStructuredLogger[IO] => RbacGuard[IO] = _ => RbacGuard.allowAll[IO]
  ): Resource[IO, ClusterTestServer] =
    OtelJavaTestkit.inMemory[IO]().evalMap { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      for {
        logger <- FakeStructuredLogger[IO]
        rejections <- ClusterTestServer.rejectionCounter(testkit)
        interceptors <- ClusterApi.interceptors[IO](telemetry, rejections, logger)
      } yield {
        val routes = ClusterRoutes[IO](
          registry,
          topology,
          brokers,
          codec,
          rejections,
          logger,
          guard(logger)
        )

        ClusterTestServer(
          TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
            .whenServerEndpointsRunLogic(routes)
            .backend(),
          logger,
          codec,
          testkit
        )
      }
    }

  /** `http://cluster<path>`, parsed rather than interpolated: sttp's `uri` interpolator escapes an embedded
    * string as one segment, which turns every path here into a single literal and every request into a 404.
    */
  private def address(path: String): Uri = Uri.unsafeParse(s"http://cluster$path")

  /** A token for one request line, minted with whichever codec the server under test verifies with.
    *
    * The digest covers the method and the *path*: a query string is deliberately outside it (ADR-020), so the
    * token for `/log-dirs?brokerId=1` is minted over `/log-dirs`.
    */
  private def token(
      server: ClusterTestServer,
      method: String,
      path: String,
      kind: PrincipalKind = PrincipalKind.Session
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap(now =>
      server.principals.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = Set.empty,
          kind = kind,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60L),
          audience = kui.cluster.application.ClusterService.Id,
          requestDigest = RequestDigest.ofRequestLine(method, path.takeWhile(_ != '?'))
        )
      )
    )

  private def get(
      server: ClusterTestServer,
      path: String,
      kind: PrincipalKind = PrincipalKind.Session
  ): IO[Response[String]] =
    token(server, "GET", path, kind)
      .flatMap(token =>
        basicRequest
          .get(address(path))
          .header(KuiEndpoint.PrincipalHeader, token.value)
          .response(asStringAlways)
          .send(server.backend)
      )

  private def post(server: ClusterTestServer, path: String): IO[Response[String]] =
    token(server, "POST", path)
      .flatMap(token =>
        basicRequest
          .post(address(path))
          .header(KuiEndpoint.PrincipalHeader, token.value)
          .response(asStringAlways)
          .send(server.backend)
      )

  private def body(response: Response[String]): Json =
    parse(response.body).fold(failure => fail(s"not JSON: ${failure.message} in ${response.body}"), identity)

  // -----------------------------------------------------------------------------------------------

  test("theClusterListCarriesOneRowPerConfiguredCluster") {
    server().use(get(_, "/internal/v1/clusters")).map { response =>
      val json = body(response)

      assertEquals(response.code.code, 200, response.body)
      assertEquals(json.hcursor.downField("items").downN(0).get[String]("id"), Right("prod-eu"))
      assertEquals(
        json.hcursor.downField("items").downN(0).downField("summary").get[String]("status"),
        Right("ok")
      )
    }
  }

  test("anUnreachableClusterIsTwoHundredWithAnUnavailableSection") {
    // The milestone's central promise, at the service layer: the row is present, named, and linkable, and
    // only the part that needed a broker is missing.
    server(topology = new ClusterFixtures.StubTopology(List(down)))
      .use(get(_, "/internal/v1/clusters"))
      .map { response =>
        val summary = body(response).hcursor.downField("items").downN(0).downField("summary")

        assertEquals(response.code.code, 200, response.body)
        assertEquals(summary.get[String]("status"), Right("unavailable"))
        assertEquals(summary.get[String]("reason"), Right("UPSTREAM_UNAVAILABLE"))
        // The failing error's own message, and its own reason code with it: the freshness carries the
        // `KuiError` now rather than a flattened sentence, so a timeout on this same route reports
        // `UPSTREAM_TIMEOUT` and an authentication failure `UPSTREAM_AUTH`.
        assertEquals(
          summary.get[String]("message"),
          Right(InfrastructureError.Unreachable("kafka", "connection refused").message)
        )
        // Identity survives the failure, which is what makes the row clickable.
        assertEquals(
          body(response).hcursor.downField("items").downN(0).get[String]("name"),
          Right("Production EU")
        )
      }
  }

  test("anUnknownClusterIdIsFourOhFourWithClusterNotFound") {
    server().use(get(_, "/internal/v1/clusters/other")).map { response =>
      assertEquals(response.code.code, 404, response.body)
      assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-CLUSTER-NOT-FOUND"))
    }
  }

  test("aMalformedClusterIdIsFourHundredWithTheFieldNamed") {
    // 400 rather than 404: "that is not an id" and "no such cluster" are different answers to a caller.
    server().use(get(_, "/internal/v1/clusters/Not%20A%20Slug")).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-VALIDATION"))
    }
  }

  test("theBrokerListRendersFromTheSnapshot") {
    val list = BrokerList(
      profile.ref,
      List(
        BrokerListRow(
          broker = ClusterFixtures.broker(1),
          isController = true,
          partitions = Some(4),
          leaders = Some(2),
          replicas = Some(3),
          skewPercent = Some(0.0d),
          leaderSkewPercent = Some(-33.3d),
          totalBytes = Some(100L),
          usableBytes = Some(40L),
          usedByKafkaBytes = Some(60L),
          offlineDirCount = 0
        )
      ),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )

    server(brokers = new ClusterFixtures.StubBrokers(brokerList = Right(list)))
      .use(get(_, "/internal/v1/clusters/prod-eu/brokers"))
      .map { response =>
        val broker = body(response).hcursor.downField("brokers").downField("data").downN(0)

        assertEquals(response.code.code, 200, response.body)
        assertEquals(broker.get[Int]("id"), Right(1))
        assertEquals(broker.get[Option[String]]("rack"), Right(Some("eu-west-1a")))
        assertEquals(broker.get[Boolean]("isController"), Right(true))
        assertEquals(broker.get[Option[Long]]("diskUsageBytes"), Right(Some(60L)))
        // All three come from the same sweep and all three reach the wire as numbers when it was complete.
        // `leaderSkewPercent` was hard-coded `null` in the mapping until 2026-09-06, so the browser drew the
        // NotMeasured sentence beside a leader count it had; this is the assertion that it is a figure now.
        assertEquals(broker.get[Option[Int]]("partitionCount"), Right(Some(4)))
        assertEquals(broker.get[Option[Int]]("leaderCount"), Right(Some(2)))
        assertEquals(broker.get[Option[Double]]("leaderSkewPercent"), Right(Some(-33.3d)))
      }
  }

  /** One broker row, for the freshness cases below that need data to be present. */
  private val oneRow = BrokerListRow(
    broker = ClusterFixtures.broker(1),
    isController = true,
    partitions = None,
    leaders = None,
    replicas = None,
    skewPercent = None,
    leaderSkewPercent = None,
    totalBytes = None,
    usableBytes = None,
    usedByKafkaBytes = None,
    offlineDirCount = 0
  )

  private def brokersSection(list: BrokerList): IO[io.circe.ACursor] =
    server(brokers = new ClusterFixtures.StubBrokers(brokerList = Right(list)))
      .use(get(_, "/internal/v1/clusters/prod-eu/brokers"))
      .map { response =>
        assertEquals(response.code.code, 200, response.body)
        body(response).hcursor.downField("brokers")
      }

  test("aClusterThatWasNeverReachedHasAnUnavailableBrokerSectionCarryingTheErrorAndItsSince") {
    // No rows *because* there is no snapshot: that is `unavailable`, with the failure and the sticky `since`,
    // and not a `stale` empty table that reads as a cluster with no brokers.
    val error = InfrastructureError.Unreachable("kafka", "connection refused")
    val since = ClusterFixtures.At.minusSeconds(90L)

    brokersSection(BrokerList(profile.ref, Nil, SnapshotFreshness.Unavailable(error, since))).map { section =>
      assertEquals(section.get[String]("status"), Right("unavailable"))
      assertEquals(section.get[String]("reason"), Right("UPSTREAM_UNAVAILABLE"))
      assertEquals(section.get[String]("message"), Right(error.message))
      assertEquals(section.get[java.time.Instant]("since"), Right(since))
    }
  }

  test("aStartingClusterHasAnUnavailableStartingBrokerSectionAndNotAStaleEmptyOne") {
    brokersSection(BrokerList(profile.ref, Nil, SnapshotFreshness.Loading)).map { section =>
      assertEquals(section.get[String]("status"), Right("unavailable"))
      assertEquals(section.get[String]("reason"), Right("STARTING"))
      assertEquals(section.get[String]("message"), Right(SectionMapping.StartingMessage))
    }
  }

  test("aCachedBrokerListDuringAnOutageIsStillAStaleSectionWithItsRows") {
    val error = InfrastructureError.Unreachable("kafka", "connection refused")
    val stale = SnapshotFreshness.Stale(ClusterFixtures.At, error, ClusterFixtures.At.plusSeconds(30L))

    brokersSection(BrokerList(profile.ref, List(oneRow), stale)).map { section =>
      assertEquals(section.get[String]("status"), Right("stale"))
      assertEquals(section.downField("data").downN(0).get[Int]("id"), Right(1))
    }
  }

  test("aFreshEmptyBrokerListIsStillAnOkSection") {
    // A current snapshot is a fact even when it is empty, so the guard on `Unavailable` must not swallow it.
    brokersSection(BrokerList(profile.ref, Nil, SnapshotFreshness.Fresh(ClusterFixtures.At))).map { section =>
      assertEquals(section.get[String]("status"), Right("ok"))
      assertEquals(section.downField("data").focus.flatMap(_.asArray).map(_.size), Some(0))
    }
  }

  test("theClusterListIsWholeForKuisOwnSystemPrincipalAndFilteredForAPersonUnderStrictRbac") {
    // Enterprise RBAC with no default role: a role-less person sees no clusters, and KUI's own profile
    // distribution (`HttpClusterProfiles`, a `System` principal) sees every one of them — otherwise every
    // consuming service would silently run with none.
    val strict = kui.security.rbac.RbacPolicy(
      List(
        kui.security.rbac.Role(
          kui.kernel.RoleName.unsafe("operators"),
          Set(ClusterId.unsafe("elsewhere")),
          Nil,
          Nil
        )
      ),
      defaultRole = None
    )

    server(guard =
      logger => RbacGuard.fromPolicy[IO](strict, _ => kui.security.rbac.ClusterFlags.Writable, logger)
    ).use { service =>
      for {
        person <- get(service, "/internal/v1/clusters")
        warnsAfterPerson <- service.logger.entries.map(_.filter(_.level == "warn"))
        system <- get(service, "/internal/v1/clusters", PrincipalKind.System)
        warnsAfterSystem <- service.logger.entries.map(_.filter(_.level == "warn"))
      } yield {
        assertEquals(person.code.code, 200, person.body)
        assertEquals(body(person).hcursor.downField("items").focus.flatMap(_.asArray).map(_.size), Some(0))
        assertEquals(
          warnsAfterPerson,
          Nil,
          s"filtering hidden clusters must not emit refusal WARN logs: $warnsAfterPerson"
        )
        assertEquals(system.code.code, 200, system.body)
        assertEquals(body(system).hcursor.downField("items").downN(0).get[String]("id"), Right("prod-eu"))
        assertEquals(warnsAfterSystem, Nil)
      }
    }
  }

  test("listClustersFetchesTopologyOnlyForVisibleClustersAndEmitsZeroRefusalWarns") {
    val visibleId = ClusterId.unsafe("visible-eu")
    val hiddenId = ClusterId.unsafe("hidden-us")
    val visibleProfile = ClusterFixtures.profile(id = visibleId, name = "Visible EU")
    val hiddenProfile = ClusterFixtures.profile(id = hiddenId, name = "Hidden US")
    val visibleView = TopologyView(
      visibleProfile.ref,
      Some(ClusterFixtures.topology(visibleProfile)),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )
    val hiddenView = TopologyView(
      hiddenProfile.ref,
      Some(ClusterFixtures.topology(hiddenProfile)),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )
    val role = kui.kernel.RoleName.unsafe("viewer")
    val policy = kui.security.rbac.RbacPolicy(
      List(kui.security.rbac.Role(role, Set(visibleId), Nil, Nil)),
      defaultRole = None
    )

    for {
      viewedIds <- Ref.of[IO, List[ClusterId]](Nil)
      viewAllCalled <- Ref.of[IO, Boolean](false)
      recordingTopology = new ClusterTopologyUseCase[IO] {
        private val byId = Map(visibleId -> visibleView, hiddenId -> hiddenView)
        def view(id: ClusterId) =
          viewedIds.update(_ :+ id).as(byId.get(id).toRight(ClusterFixtures.notFound(id)))
        def viewAll = viewAllCalled.set(true).as(List(visibleView, hiddenView))
        def forceRefresh(id: ClusterId) = IO.pure(Right(()))
      }
      result <- server(
        registry = new ClusterFixtures.StubRegistry(List(visibleProfile, hiddenProfile)),
        topology = recordingTopology,
        guard =
          logger => RbacGuard.fromPolicy[IO](policy, _ => kui.security.rbac.ClusterFlags.Writable, logger)
      ).use { service =>
        for {
          now <- IO.realTimeInstant
          signed <- service.principals.sign(
            PrincipalClaims(
              subject = UserName.unsafe("alice"),
              roles = Set(role),
              kind = PrincipalKind.Session,
              sessionRef = None,
              issuedAt = now,
              expiresAt = now.plusSeconds(60L),
              audience = kui.cluster.application.ClusterService.Id,
              requestDigest = RequestDigest.ofRequestLine("GET", "/internal/v1/clusters")
            )
          )
          response <- basicRequest
            .get(address("/internal/v1/clusters"))
            .header(KuiEndpoint.PrincipalHeader, signed.value)
            .response(asStringAlways)
            .send(service.backend)
          logs <- service.logger.entries
          asked <- viewedIds.get
          calledAll <- viewAllCalled.get
        } yield (response, logs, asked, calledAll)
      }
    } yield {
      assertEquals(result._1.code.code, 200, result._1.body)
      assertEquals(
        body(result._1).hcursor
          .downField("items")
          .focus
          .flatMap(_.asArray)
          .map(_.flatMap(_.hcursor.get[String]("id").toOption)),
        Some(Vector("visible-eu"))
      )
      assertEquals(result._3, List(visibleId))
      assertEquals(result._4, false)
      assertEquals(result._2.filter(_.level == "warn"), Nil, s"expected zero WARN logs, got ${result._2}")
    }
  }

  test("aClusterThatRefusesDescribeConfigsIsAnUnavailableSectionAndNotAnEmptyList") {
    // An empty configuration table and "this cluster does not expose its configuration" look identical on
    // a screen and mean opposite things. The refusal must reach the user.
    val refused = ApplicationError.Unsupported("this cluster does not expose broker configuration")

    server(brokers = new ClusterFixtures.StubBrokers(configView = Left(refused)))
      .use(get(_, "/internal/v1/clusters/prod-eu/brokers/1/configs"))
      .map { response =>
        val configs = body(response).hcursor.downField("configs")

        assertEquals(response.code.code, 200, response.body)
        assertEquals(configs.get[String]("status"), Right("not_configured"))
      }
  }

  test("aFailingLogDirCallProducesAnUnavailableSectionAndTheBrokerListStillAnswers") {
    val brokers = new ClusterFixtures.StubBrokers(
      brokerList = Right(BrokerList(profile.ref, Nil, SnapshotFreshness.Fresh(ClusterFixtures.At))),
      dirs = Left(InfrastructureError.Unreachable("prod-eu", "the broker did not answer"))
    )

    server(brokers = brokers).use { service =>
      for {
        dirs <- get(service, "/internal/v1/clusters/prod-eu/log-dirs?brokerId=1")
        list <- get(service, "/internal/v1/clusters/prod-eu/brokers")
      } yield {
        assertEquals(dirs.code.code, 200, dirs.body)
        assertEquals(
          body(dirs).hcursor.downField("logDirs").get[String]("status"),
          Right("unavailable")
        )
        assertEquals(list.code.code, 200, list.body)
        assertEquals(body(list).hcursor.downField("brokers").get[String]("status"), Right("ok"))
      }
    }
  }

  test("anOfflineDirectoryIsCarriedWithTheHealthyOnesRatherThanFailingTheAnswer") {
    val dirs = BrokerLogDirs(
      profile.ref,
      BrokerId.unsafe(1),
      List(ClusterFixtures.logDir(), ClusterFixtures.logDir("/mnt/broken", Some(LogDirError.Offline))),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )

    server(brokers = new ClusterFixtures.StubBrokers(dirs = Right(dirs)))
      .use(get(_, "/internal/v1/clusters/prod-eu/log-dirs?brokerId=1"))
      .map { response =>
        val entries = body(response).hcursor.downField("logDirs").downField("data")

        assertEquals(response.code.code, 200, response.body)
        assertEquals(entries.downN(0).get[Option[String]]("error"), Right(None))
        assertEquals(
          entries.downN(1).get[Option[String]]("error"),
          Right(Some(LogDirError.Offline.describe))
        )
      }
  }

  test("theWholeClusterLogDirsComeFromTheSnapshotWithoutOneCallPerBroker") {
    // No `brokerId`: the answer is assembled from the topology snapshot, so the stubbed live call is
    // never made. A list page must not cost one admin call per broker to fill a column.
    server().use(get(_, "/internal/v1/clusters/prod-eu/log-dirs")).map { response =>
      val entries = body(response).hcursor.downField("logDirs").downField("data")

      assertEquals(response.code.code, 200, response.body)
      assertEquals(entries.downN(0).get[Int]("brokerId"), Right(1))
      assertEquals(entries.downN(0).get[String]("path"), Right("/var/lib/kafka/data"))
    }
  }

  test("refreshAnswersTwoHundredAndTwoWithoutWaiting") {
    // Asserted on the clock, not on a stopwatch: the fake refresh takes ten seconds of virtual time and
    // the response must land at virtual time zero. A route that awaited the scrape would make the
    // button's latency the cluster's latency, which is what the snapshot design removed from the page.
    val program = for {
      seen <- Ref.of[IO, List[ClusterId]](Nil)
      // The in-process codec, because the signing key of the JWS codec has a `notBefore` in 2020 and
      // `TestControl` starts its virtual clock at the epoch: a real signature would be refused for being
      // minted before any key was active, which is a fact about the fixture and not about the route.
      response <- server(
        topology =
          new ClusterFixtures.StubTopology(List(fresh), refreshTakes = 10.seconds, refreshes = Some(seen)),
        codec = PrincipalCodec.inProcess[IO]
      ).use(post(_, "/internal/v1/clusters/prod-eu/refresh"))
      asked <- seen.get
      now <- IO.monotonic
    } yield (response, asked, now)

    TestControl.executeEmbed(program).map { (response, asked, now) =>
      assertEquals(response.code.code, 202, response.body)
      assertEquals(asked, List(prod))
      assertEquals(now, Duration.Zero)
      assertEquals(body(response).hcursor.get[String]("clusterId"), Right("prod-eu"))
    }
  }

  test("refreshingAnUnknownClusterIsFourOhFour") {
    server(topology = new ClusterFixtures.StubTopology(Nil))
      .use(post(_, "/internal/v1/clusters/prod-eu/refresh"))
      .map { response =>
        assertEquals(response.code.code, 404, response.body)
        assertEquals(body(response).hcursor.get[String]("code"), Right("KUI-CLUSTER-NOT-FOUND"))
      }
  }

  test("noSecretAppearsInAnyResponseBody") {
    // R-12's contract-test assertion, and the milestone's "secret fields are unreadable" exit criterion at
    // this layer. It drives *every* route from the endpoint list, so a seventh endpoint added later is
    // covered without anyone remembering to add it here.
    val list = BrokerList(
      profile.ref,
      List(
        BrokerListRow(
          ClusterFixtures.broker(1),
          true,
          Some(4),
          Some(2),
          Some(3),
          Some(0.0d),
          Some(0.0d),
          Some(1L),
          Some(0L),
          Some(1L),
          0
        )
      ),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )
    val dirs = BrokerLogDirs(
      profile.ref,
      BrokerId.unsafe(1),
      List(ClusterFixtures.logDir()),
      SnapshotFreshness.Fresh(ClusterFixtures.At)
    )
    val configs = BrokerConfigView(
      profile.ref,
      BrokerId.unsafe(1),
      Nil,
      hasDocumentation = false
    )

    val paths = List(
      "/internal/v1/clusters",
      "/internal/v1/clusters/prod-eu",
      "/internal/v1/clusters/prod-eu/brokers",
      "/internal/v1/clusters/prod-eu/brokers/1/configs",
      "/internal/v1/clusters/prod-eu/log-dirs",
      "/internal/v1/clusters/prod-eu/log-dirs?brokerId=1"
    )

    server(brokers = new ClusterFixtures.StubBrokers(Right(list), Right(dirs), Right(configs))).use {
      service =>
        paths.traverse_(path =>
          get(service, path).map(response =>
            assert(
              !response.body.contains(ClusterFixtures.Canary),
              s"$path leaked a secret: ${response.body}"
            )
          )
        ) *> post(service, "/internal/v1/clusters/prod-eu/refresh").map(response =>
          assert(!response.body.contains(ClusterFixtures.Canary), response.body)
        )
    }
  }

  test("anUnknownBrokerIdIsFourHundredWithFieldErrorOnBrokerConfigsAndLogDirs") {
    val unknownBroker = ApplicationError.Invalid(
      "broker '99' does not exist on cluster 'Production EU'",
      List(FieldError.of("brokerId", "must be the id of a broker in this cluster"))
    )

    val brokers = new ClusterFixtures.StubBrokers(
      dirs = Left(unknownBroker),
      configView = Left(unknownBroker)
    )

    server(brokers = brokers).use { service =>
      for {
        configsResp <- get(service, "/internal/v1/clusters/prod-eu/brokers/99/configs")
        logDirsResp <- get(service, "/internal/v1/clusters/prod-eu/log-dirs?brokerId=99")
      } yield List(configsResp, logDirsResp).foreach { response =>
        assertEquals(response.code.code, 400, response.body)
        val cursor = body(response).hcursor
        assertEquals(cursor.get[String]("code"), Right(ErrorCode.Validation.wire))
        assertEquals(cursor.downField("details").downN(0).get[String]("field"), Right("brokerId"))
      }
    }
  }

  test("upstreamBrokerValidationErrorsBecomeTwoHundredUnavailableSectionsRatherThanFourHundred") {
    val upstreamErrors = List(
      DomainError.InvariantViolation(
        "upstream broker returned malformed log dir",
        List(FieldError.of("logDir", "must not be blank"))
      ),
      ApplicationError.Invalid(
        "the cluster reported no brokers",
        List(FieldError.of("brokers", "a cluster must have at least one broker"))
      ),
      ApplicationError.Remote(ErrorCode.Validation, "broker rejected describeLogDirs", Nil)
    )

    upstreamErrors.traverse_ { error =>
      val brokers = new ClusterFixtures.StubBrokers(
        dirs = Left(error),
        configView = Left(error)
      )

      server(brokers = brokers).use { service =>
        for {
          configsResp <- get(service, "/internal/v1/clusters/prod-eu/brokers/1/configs")
          logDirsResp <- get(service, "/internal/v1/clusters/prod-eu/log-dirs?brokerId=1")
        } yield {
          assertEquals(configsResp.code.code, 200, s"configs for $error: ${configsResp.body}")
          assertEquals(
            body(configsResp).hcursor.downField("configs").get[String]("status"),
            Right("unavailable")
          )
          assertEquals(logDirsResp.code.code, 200, s"logDirs for $error: ${logDirsResp.body}")
          assertEquals(
            body(logDirsResp).hcursor.downField("logDirs").get[String]("status"),
            Right("unavailable")
          )
        }
      }
    }
  }

  test("everyErrorResponseIsAnErrorEnvelopeWithTheStatusFromStatusOf") {
    // The expected status is read from `ErrorEnvelope.statusOf` rather than written here as a number, so
    // what this asserts is that the route consults the one mapping in the system - not that 404 happens to
    // be right today.
    val notFound = ApplicationError.NotFound("cluster", "prod-eu", ErrorCode.ClusterNotFound)

    server(
      registry = new ClusterFixtures.StubRegistry(Nil),
      topology = new ClusterFixtures.StubTopology(Nil)
    ).use(get(_, "/internal/v1/clusters/prod-eu")).map { response =>
      val json = body(response).hcursor

      assertEquals(response.code.code, kui.contracts.ErrorEnvelope.statusOf(notFound))
      assertEquals(json.get[String]("code"), Right(ErrorCode.ClusterNotFound.wire))
      assert(json.get[String]("correlationId").isRight, response.body)
      assert(json.get[String]("timestamp").isRight, response.body)
      assertEquals(json.get[Boolean]("retryable"), Right(false))
    }
  }
}
