package kui.cluster.api

import java.nio.charset.StandardCharsets

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.cluster.contract.ClusterWriteEndpoints
import kui.cluster.contract.dto.*
import kui.cluster.domain.{ClusterProfile, Connectivity, ProfileVersion}
import kui.contracts.KuiEndpoint
import kui.http.principal.RbacGuard
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, RoleName, Secret, UserName}
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac as rbac
import kui.security.rbac.{Action, DefaultRole, RbacPolicy, Role}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** That the one write M1 ships is safe to expose to a wizard a milestone from now.
  *
  * Each case is one row of the endpoint's status table, and the table is the specification: which failures a
  * caller can tell apart decides whether a retry is safe, whether the caller should change what it sent, and
  * whether an operator has to change the deployment.
  */
final class ClusterWriteRoutesSuite extends CatsEffectSuite {

  private val path = "/internal/v1/clusters/prod-eu"

  private val editorRole: RoleName = RoleName.unsafe("cluster-admin")

  /** A deployment that has configured RBAC: one role that may edit KUI's own configuration, and a default
    * role for everybody else that may only look at it.
    *
    * A policy with something in it is what switches RBAC on at all (`RbacPolicy.enabled`), so this is also
    * what makes the refusals below refusals rather than the "no policy, allow everything" answer every other
    * endpoint in KUI gives.
    */
  private val policy: RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = editorRole,
          clusters = Set.empty,
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              rbac.Resource.ApplicationConfig,
              None,
              Set(Action.ApplicationConfigEdit)
            )
          )
        )
      ),
      defaultRole = Some(
        DefaultRole(
          List(
            RbacPolicy.permission(rbac.Resource.ApplicationConfig, None, Set(Action.ApplicationConfigView))
          )
        )
      )
    )

  /** The check three of these routes run, over the policy above. */
  private val underPolicy: Principal => Boolean = ClusterWriteRoutes.permissionFrom(policy)

  /** A principal in the role that grants the edit. */
  private val editor: Principal =
    Principal(UserName.unsafe("operator"), Set(editorRole), PrincipalKind.Session)

  private val request = ClusterWriteRequest(
    name = "prod eu",
    readOnly = false,
    bootstrapServers = "broker-1.example.com:9093",
    security = ClusterSecurityWrite(
      protocol = "SASL_SSL",
      mechanism = Some("SCRAM-SHA-512"),
      username = Some(ClusterFixtures.Canary),
      password = Some(Secret(ClusterFixtures.Canary)),
      truststore =
        Some(StoreMaterialWrite(Secret(ClusterFixtures.Base64Canary), Some(Secret(ClusterFixtures.Canary)))),
      keystore = None,
      verifyHostname = true
    ),
    properties = Map("ssl.truststore.password" -> ClusterFixtures.Canary),
    admin = AdminTuningWrite(timeoutMs = 15000L, batchSize = 200, parallelism = 4)
  )

  private def server(
      writes: ClusterWriteUseCaseStub,
      permitted: Principal => Boolean = _ => true,
      probe: kui.cluster.application.ClusterProbeUseCase[IO] = new ClusterFixtures.StubProbe(),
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
            ClusterWriteRoutes[IO](
              writes,
              probe,
              codec,
              rejections,
              logger,
              guard(logger),
              permitted
            )
          )
          .backend(),
        logger,
        codec,
        testkit
      )
    }

  /** The stub, with the fields each case needs. Kept local rather than in the shared fixtures because the
    * timing case needs the delay and nothing else does.
    */
  final private class ClusterWriteUseCaseStub(
      val answer: ClusterProfile => Either[KuiError, ClusterProfile] = _.asRight[KuiError],
      val takes: FiniteDuration = Duration.Zero,
      val seen: Option[Ref[IO, List[(ClusterProfile, ProfileVersion)]]] = None,
      val removal: Either[KuiError, Unit] = Right(()),
      val removals: Option[Ref[IO, List[(ClusterId, ProfileVersion)]]] = None,
      val seenActors: Option[Ref[IO, List[(String, String, String)]]] = None
  ) extends kui.cluster.application.ClusterWriteUseCase[IO] {

    def put(profile: ClusterProfile, expected: ProfileVersion): IO[Either[KuiError, ClusterProfile]] =
      seen.traverse_(_.update(_ :+ ((profile, expected)))) *> IO.sleep(takes).as(answer(profile))

    override def put(
        profile: ClusterProfile,
        expected: ProfileVersion,
        actorId: String,
        principalKind: String
    ): IO[Either[KuiError, ClusterProfile]] =
      seenActors.traverse_(_.update(_ :+ (("put", actorId, principalKind)))) *> put(profile, expected)

    def delete(id: ClusterId, expected: ProfileVersion): IO[Either[KuiError, Unit]] =
      removals.traverse_(_.update(_ :+ ((id, expected)))) *> IO.sleep(takes).as(removal)

    override def delete(
        id: ClusterId,
        expected: ProfileVersion,
        actorId: String,
        principalKind: String
    ): IO[Either[KuiError, Unit]] =
      seenActors.traverse_(_.update(_ :+ (("delete", actorId, principalKind)))) *> delete(id, expected)
  }

  private def put(
      service: ClusterTestServer,
      body: Json = request.asJson,
      ifMatch: Option[String] = Some("\"0\""),
      principal: Principal = editor,
      at: String = path
  ): IO[Response[String]] =
    IO.realTimeInstant.flatMap { now =>
      service.principals
        .sign(
          PrincipalClaims(
            subject = principal.name,
            roles = principal.roles,
            kind = principal.kind,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            // The body, hashed, because this endpoint carries one (ADR-020 Amendment 1). Signing the
            // request line alone is what the gateway used to do and what the route used to check, and
            // both were wrong: a token so bound is replayable with any body at all against this path.
            requestDigest = RequestDigests.of("PUT", at, body.noSpaces.getBytes(StandardCharsets.UTF_8))
          )
        )
        .flatMap { token =>
          val base = basicRequest
            .put(Uri.unsafeParse(s"http://cluster$at"))
            .header(KuiEndpoint.PrincipalHeader, token.value)
            .header(kui.contracts.HttpHeaders.Csrf, "a-csrf-token")
            .header("Content-Type", "application/json")
            .body(body.noSpaces)
            .response(asStringAlways)

          ifMatch
            .fold(base)(tag => base.header(ClusterWriteEndpoints.IfMatchHeader, tag))
            .send(service.backend)
        }
    }

  private def code(response: Response[String]): Option[String] =
    parse(response.body).toOption.flatMap(_.hcursor.get[String]("code").toOption)

  // -----------------------------------------------------------------------------------------------

  test("aSuccessfulWriteReadsBackTheStoredProfileAndNotTheRequest") {
    // What is asserted is that it is the *stored* profile (with credentials redacted) and not an echo of the
    // request: the id comes from the path and the shape from the store.
    server(new ClusterWriteUseCaseStub()).use(put(_)).map { response =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(
        parse(response.body).flatMap(_.hcursor.get[String]("id")),
        Right("prod-eu")
      )
      assertEquals(
        parse(response.body).flatMap(_.hcursor.downField("security").get[String]("protocol")),
        Right("SASL_SSL")
      )
    }
  }

  test("aSuccessfulWriteRedactsEveryCredentialInItsResponseBody") {
    val withCredentials = request.copy(
      security = request.security.copy(
        username = Some("kui-service"),
        password = Some(Secret(ClusterFixtures.Canary)),
        truststore = Some(
          StoreMaterialWrite(Secret(ClusterFixtures.Base64Canary), Some(Secret(ClusterFixtures.Canary)))
        ),
        keystore = Some(
          StoreMaterialWrite(Secret(ClusterFixtures.Base64Canary), Some(Secret(ClusterFixtures.Canary)))
        )
      ),
      properties = Map(
        "ssl.endpoint.identification.algorithm" -> "https",
        "ssl.truststore.password" -> ClusterFixtures.Canary
      )
    )

    server(new ClusterWriteUseCaseStub()).use(put(_, body = withCredentials.asJson)).map { response =>
      assertEquals(response.code.code, 200, response.body)
      assert(!response.body.contains(ClusterFixtures.Canary), response.body)
      assert(!response.body.contains(ClusterFixtures.Base64Canary), response.body)

      val cursor = parse(response.body).fold(failure => fail(failure.message), _.hcursor)
      assertEquals(
        cursor.downField("security").downField("mechanism").get[String]("username"),
        Right("kui-service")
      )
      assertEquals(cursor.downField("security").downField("mechanism").get[String]("password"), Right("***"))
      assertEquals(
        cursor
          .downField("security")
          .downField("tls")
          .downField("truststore")
          .downField("source")
          .get[String]("base64"),
        Right("***")
      )
      assertEquals(
        cursor.downField("security").downField("tls").downField("truststore").get[String]("password"),
        Right("***")
      )
      assertEquals(
        cursor
          .downField("security")
          .downField("tls")
          .downField("keystore")
          .downField("source")
          .get[String]("base64"),
        Right("***")
      )
      assertEquals(
        cursor.downField("security").downField("tls").downField("keystore").get[String]("password"),
        Right("***")
      )
      assertEquals(
        cursor.downField("properties").downField("ssl.truststore.password").get[String]("value"),
        Right("***")
      )
      assertEquals(
        cursor.downField("properties").downField("ssl.truststore.password").get[Boolean]("sensitive"),
        Right(true)
      )
      assertEquals(
        cursor
          .downField("properties")
          .downField("ssl.endpoint.identification.algorithm")
          .get[String]("value"),
        Right("https")
      )
    }
  }

  test("theRouteWaitsForReadBackBeforeAnsweringTwoHundred") {
    // The exit criterion "a write returns 200 only after the writer has read its own record back". The
    // store's `put` returns once the record is readable; asserted on a virtual clock so it is a fact about
    // ordering rather than a stopwatch reading.
    val program = server(new ClusterWriteUseCaseStub(takes = 2.seconds))
      .use(put(_))
      .flatMap(response => IO.monotonic.map((response, _)))

    TestControl.executeEmbed(program).map { (response, elapsed) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(elapsed, 2.seconds)
    }
  }

  test("aVersionThatDoesNotMatchIsFourOhNineWithTheConflictCode") {
    // `Remote` is how an adapter carries a code the store decided: the version check happens in the log,
    // not here, so the code travels rather than being re-derived.
    val conflict = ApplicationError.Remote(
      ErrorCode.ConfigVersionConflict,
      "the cluster was changed by someone else",
      Nil
    )

    server(new ClusterWriteUseCaseStub(answer = _ => Left(conflict))).use(put(_)).map { response =>
      assertEquals(response.code.code, 409, response.body)
      assertEquals(code(response), Some(ErrorCode.ConfigVersionConflict.wire))
    }
  }

  test("aDeploymentWithNoStoreIsToldSoAndToldWhichSettingToSet") {
    // 501 and not 500: nothing is broken. An operator reading "not implemented" with no detail would
    // reasonably conclude KUI cannot do this at all.
    server(new ClusterWriteUseCaseStub(answer = _ => Left(ClusterWriteRoutes.NoStore))).use(put(_)).map {
      response =>
        assertEquals(response.code.code, 501, response.body)
        assertEquals(code(response), Some(ErrorCode.Unsupported.wire))
        assert(response.body.contains("kui.store.kafka.bootstrapServers"), response.body)
    }
  }

  test("anUnreachableStoreRejectsTheWriteRatherThanBufferingIt") {
    // The exit criterion "writes are rejected rather than lost". A queued configuration change that
    // applies twenty minutes later against a version that no longer exists is worse than a refusal.
    val unreachable = InfrastructureError.Unreachable("store", "connection refused")

    server(new ClusterWriteUseCaseStub(answer = _ => Left(unreachable))).use(put(_)).map { response =>
      assertEquals(response.code.code, 503, response.body)
      assertEquals(code(response), Some(ErrorCode.UpstreamUnavailable.wire))
    }
  }

  test("anAbsentIfMatchIsFourHundredWithTheHeaderNamed") {
    // The header is required rather than optional: an unconditional write to a versioned record is a lost
    // update waiting for a second replica, and optional would make the safe path the one to remember.
    server(new ClusterWriteUseCaseStub()).use(put(_, ifMatch = None)).map { response =>
      assertEquals(response.code.code, 400, response.body)
    }
  }

  test("anUnparseableIfMatchIsFourHundredWithTheHeaderNamed") {
    server(new ClusterWriteUseCaseStub()).use(put(_, ifMatch = Some("\"latest\""))).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(response.body.contains("If-Match"), response.body)
    }
  }

  test("aNameThatSlugsToADifferentIdIsFourHundred") {
    // Renaming a cluster produces a new id, which is a create plus a delete and not a PUT. Accepting it
    // would leave a record whose key and name disagree.
    val renamed = request.copy(name = "somewhere else")

    server(new ClusterWriteUseCaseStub()).use(put(_, body = renamed.asJson)).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(response.body.contains("somewhere-else"), response.body)
    }
  }

  test("everyValidationFailureIsReportedTogether") {
    // ADR-013's accumulate-everything rule, applied to a request body: someone who got three fields wrong
    // should be told about all three rather than discovering them one request at a time.
    val broken = request.copy(
      bootstrapServers = "not a broker list",
      security = request.security.copy(protocol = "TELEPATHY"),
      admin = AdminTuningWrite(timeoutMs = -1L, batchSize = 200, parallelism = 4)
    )

    server(new ClusterWriteUseCaseStub()).use(put(_, body = broken.asJson)).map { response =>
      val details = parse(response.body)
        .flatMap(_.hcursor.downField("details").as[List[Json]])
        .getOrElse(Nil)

      assertEquals(response.code.code, 400, response.body)
      assert(details.size >= 3, s"expected every failure at once, got ${details.size}: ${response.body}")
    }
  }

  List(
    "Long.MinValue" -> Long.MinValue,
    "Long.MaxValue" -> Long.MaxValue,
    "negative overflow wrap (-9_223_372_036_855L)" -> -9_223_372_036_855L,
    "zero" -> 0L,
    "just above Int.MaxValue" -> (Int.MaxValue.toLong + 1L),
    "just above max nanos" -> ((Long.MaxValue / 1_000_000L) + 1L)
  ).foreach { case (label, badTimeout) =>
    test(s"outOfRangeAdminTimeoutIsRejectedAtTheBoundary-$label") {
      Ref.of[IO, List[(ClusterProfile, ProfileVersion)]](Nil).flatMap { seen =>
        val broken = request.copy(admin = request.admin.copy(timeoutMs = badTimeout))

        server(new ClusterWriteUseCaseStub(seen = Some(seen)))
          .use(put(_, body = broken.asJson))
          .flatMap(response => seen.get.map((response, _)))
          .map { (response, written) =>
            assertEquals(response.code.code, 400, response.body)
            assertEquals(code(response), Some(ErrorCode.Validation.wire))
            assert(response.body.contains("admin.timeoutMs"), response.body)
            assertEquals(written, Nil)
          }
      }
    }
  }

  test("invalidAdminTimeoutAndBatchSizeAreAccumulatedTogether") {
    val broken =
      request.copy(admin = AdminTuningWrite(timeoutMs = Long.MaxValue, batchSize = 0, parallelism = 4))

    server(new ClusterWriteUseCaseStub()).use(put(_, body = broken.asJson)).map { response =>
      val details = parse(response.body)
        .flatMap(_.hcursor.downField("details").as[List[Json]])
        .getOrElse(Nil)

      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(details.size >= 2, s"expected timeout and batchSize errors together, got ${response.body}")
    }
  }

  test("maxValidAdminTimeoutIsAcceptedWithoutOverflow") {
    val maxTimeoutMs = Int.MaxValue.toLong
    val atMax = request.copy(admin = request.admin.copy(timeoutMs = maxTimeoutMs))

    server(new ClusterWriteUseCaseStub()).use(put(_, body = atMax.asJson)).map { response =>
      assertEquals(response.code.code, 200, response.body)
    }
  }

  test("aPrincipalWithoutThePermissionIsForbiddenAndTheWriteNeverHappens") {
    Ref.of[IO, List[(ClusterProfile, ProfileVersion)]](Nil).flatMap { seen =>
      val writes = new ClusterWriteUseCaseStub(seen = Some(seen))

      server(writes, permitted = underPolicy)
        .use(put(_, principal = Principal.Anonymous))
        .flatMap(response => seen.get.map((response, _)))
        .map { (response, written) =>
          assertEquals(response.code.code, 403, response.body)
          assertEquals(code(response), Some(ErrorCode.Forbidden.wire))
          assertEquals(written, Nil)
        }
    }
  }

  test("aRequestBodyNeverReachesALogLine") {
    // `Secret` redacts in `toString`, so this is true today; the test is what keeps it true when someone
    // adds a log line with the request in it.
    val failing = new ClusterWriteUseCaseStub(answer = _ => Left(ClusterWriteRoutes.NoStore))

    server(failing).use(service => put(service).as(service)).flatMap { service =>
      service.logger.entries
        .map(lines => assert(!lines.mkString("\n").contains(ClusterFixtures.Canary), lines.toString))
    }
  }

  // ----------------------------------------------------------------------------------------------
  // Removing a cluster
  // ----------------------------------------------------------------------------------------------

  private def remove(
      service: ClusterTestServer,
      ifMatch: Option[String] = Some("\"3\""),
      principal: Principal = editor,
      at: String = path
  ): IO[Response[String]] =
    IO.realTimeInstant.flatMap { now =>
      service.principals
        .sign(
          PrincipalClaims(
            subject = principal.name,
            roles = principal.roles,
            kind = principal.kind,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            // No body, so the request line is the whole digest — which is what `SecuredRoutes.apply`
            // checks against for a body-less endpoint.
            requestDigest = RequestDigest.ofRequestLine("DELETE", at)
          )
        )
        .flatMap { token =>
          val base = basicRequest
            .delete(Uri.unsafeParse(s"http://cluster$at"))
            .header(KuiEndpoint.PrincipalHeader, token.value)
            .header(kui.contracts.HttpHeaders.Csrf, "a-csrf-token")
            .response(asStringAlways)

          ifMatch
            .fold(base)(tag => base.header(ClusterWriteEndpoints.IfMatchHeader, tag))
            .send(service.backend)
        }
    }

  test("aDeleteRemovesTheClusterAtTheVersionTheCallerNamed") {
    Ref.of[IO, List[(ClusterId, ProfileVersion)]](Nil).flatMap { removals =>
      server(new ClusterWriteUseCaseStub(removals = Some(removals)))
        .use(remove(_))
        .flatMap(response => removals.get.map((response, _)))
        .map { (response, seen) =>
          assertEquals(response.code.code, 200, response.body)
          // The version travels from the header into the store call unchanged. A delete that dropped it
          // would be an unconditional delete, which races with somebody else's edit.
          assertEquals(seen.map((id, version) => (id.value, version.value)), List(("prod-eu", 3L)))
        }
    }
  }

  test("aDeleteWithoutIfMatchIsRefusedBeforeAnythingIsRemoved") {
    Ref.of[IO, List[(ClusterId, ProfileVersion)]](Nil).flatMap { removals =>
      server(new ClusterWriteUseCaseStub(removals = Some(removals)))
        .use(remove(_, ifMatch = None))
        .flatMap(response => removals.get.map((response, _)))
        .map { (response, seen) =>
          assertEquals(response.code.code, 400, response.body)
          assertEquals(seen, Nil)
        }
    }
  }

  test("aDeleteAtTheCreateVersionIsRefusedByName") {
    // `"0"` means "create; fail if it exists". Handing it to the store would produce "no record at
    // version 0", which reads as a bug rather than as the caller having sent the wrong header.
    server(new ClusterWriteUseCaseStub()).use(remove(_, ifMatch = Some("\"0\""))).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(response.body.contains("If-Match"), response.body)
    }
  }

  test("aDeleteOfAStaticallyConfiguredClusterIsFourOhNineNamingTheFile") {
    // The store record would go and the configuration file would put it straight back on the next
    // resolve. An operator watching a row they deleted reappear has no way to tell that from a bug.
    val refused = new ClusterWriteUseCaseStub(
      removal =
        Left(kui.cluster.application.ClusterWriteUseCase.staticallyDefined(ClusterId.unsafe("prod-eu")))
    )

    server(refused).use(remove(_)).map { response =>
      assertEquals(response.code.code, 409, response.body)
      assert(response.body.contains("kui.clusters[]"), response.body)
    }
  }

  test("aPrincipalWithoutThePermissionCannotDelete") {
    Ref.of[IO, List[(ClusterId, ProfileVersion)]](Nil).flatMap { removals =>
      server(
        new ClusterWriteUseCaseStub(removals = Some(removals)),
        permitted = underPolicy
      ).use(remove(_, principal = Principal.Anonymous))
        .flatMap(response => removals.get.map((response, _)))
        .map { (response, seen) =>
          assertEquals(response.code.code, 403, response.body)
          assertEquals(seen, Nil)
        }
    }
  }

  // ----------------------------------------------------------------------------------------------
  // Testing a connection
  // ----------------------------------------------------------------------------------------------

  private val probePath = "/internal/v1/clusters/connection-test"

  private def test_connection(
      service: ClusterTestServer,
      body: Json = request.asJson,
      principal: Principal = editor
  ): IO[Response[String]] =
    IO.realTimeInstant.flatMap { now =>
      service.principals
        .sign(
          PrincipalClaims(
            subject = principal.name,
            roles = principal.roles,
            kind = principal.kind,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = kui.cluster.application.ClusterService.Id,
            requestDigest =
              RequestDigests.of("POST", probePath, body.noSpaces.getBytes(StandardCharsets.UTF_8))
          )
        )
        .flatMap { token =>
          basicRequest
            .post(Uri.unsafeParse(s"http://cluster$probePath"))
            .header(KuiEndpoint.PrincipalHeader, token.value)
            .header(kui.contracts.HttpHeaders.Csrf, "a-csrf-token")
            .header("Content-Type", "application/json")
            .body(body.noSpaces)
            .response(asStringAlways)
            .send(service.backend)
        }
    }

  test("aConnectionTestReportsTheThreeVerdictsDistinguishably") {
    // One boolean would send an operator to the network when the answer is a password. These are the two
    // different places the two failures send them.
    val cases = List(
      Connectivity.Reachable -> ("reachable", true),
      Connectivity.AuthenticationFailed("the cluster rejected KUI's credentials") ->
        ("authentication-failed", false),
      Connectivity.Unreachable("KUI could not open a connection to this cluster") -> ("unreachable", false)
    )

    cases.traverse_ { (verdict, expected) =>
      server(new ClusterWriteUseCaseStub(), probe = new ClusterFixtures.StubProbe(verdict))
        .use(test_connection(_))
        .map { response =>
          assertEquals(response.code.code, 200, response.body)
          assertEquals(parse(response.body).flatMap(_.hcursor.get[String]("status")), Right(expected._1))
          assertEquals(parse(response.body).flatMap(_.hcursor.get[Boolean]("reachable")), Right(expected._2))
        }
    }
  }

  test("aConnectionTestValidatesTheSettingsBeforeItOpensAnything") {
    // "That is not a bootstrap list" and "that address does not answer" are different problems, and the
    // first one must not be reported as the second.
    val broken = request.copy(bootstrapServers = "not a broker list")

    server(new ClusterWriteUseCaseStub()).use(test_connection(_, body = broken.asJson)).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
    }
  }

  test("aConnectionTestIsBehindTheSamePermissionAsTheWrite") {
    // Unguarded, it would let any caller use KUI to open connections to whatever KUI's network can reach
    // and read the answers off the three verdicts.
    server(new ClusterWriteUseCaseStub(), permitted = underPolicy)
      .use(test_connection(_, principal = Principal.Anonymous))
      .map(response => assertEquals(response.code.code, 403, response.body))
  }

  test("aConnectionTestNeverEchoesACredential") {
    server(new ClusterWriteUseCaseStub()).use(service => test_connection(service).map((service, _))).flatMap {
      (service, response) =>
        assert(!response.body.contains(ClusterFixtures.Canary), response.body)
        service.logger.entries
          .map(lines => assert(!lines.mkString("\n").contains(ClusterFixtures.Canary), lines.toString))
    }
  }

  test("everyWriteEndpointIsPublishedAndMarked") {
    // The inverse of what this suite used to assert. `put` was deliberately absent from the list the
    // gateway derives its routes from, because it had no screen; it has one now, and an endpoint the
    // browser cannot reach would make that screen a set of buttons that answer 404. What keeps an
    // unauthorised caller out is the permission, which is a rule the product states, rather than a missing
    // route, which is only a rule nobody has got round to breaking.
    assertEquals(
      ClusterWriteEndpoints.all.flatMap(_.info.name).sorted,
      List("cluster.delete", "cluster.probe", "cluster.put")
    )

    // Every one of them classified for read-only mode. An unmarked mutation keeps answering on a cluster
    // an operator has marked read-only and nothing reports it as an exception (ADR-047).
    assert(
      ClusterWriteEndpoints.all.forall(endpoint => endpoint.attribute(KuiEndpoint.MutationKey).isDefined),
      ClusterWriteEndpoints.all.flatMap(_.info.name).toString
    )

    // Only the delete is destructive: a write replaces a record KUI can be told again, a delete removes
    // credentials KUI cannot reconstruct.
    assertEquals(ClusterWriteEndpoints.mutating.flatMap(_.info.name), List("cluster.delete"))
  }

  test("a deployment that has not configured RBAC lets a caller change its cluster list") {
    // The defect this pair of tests exists for. The check used to compare the principal's *role names* to
    // the literal string "ApplicationConfig.Edit", which is not a name any role vocabulary produces -- so
    // every deployment refused every cluster write, and the administration screen was a form, three buttons
    // and a 403. Meanwhile `/api/v1/auth/me` was telling the same browser it held APPLICATIONCONFIG EDIT
    // over every cluster, because that is what an unconfigured policy grants everywhere else in KUI.
    //
    // `RbacPolicy.Disabled` is that deployment, and it must allow, for the same reason the quickstart can
    // create a topic without anybody logging in.
    assert(ClusterWriteRoutes.permissionFrom(RbacPolicy.Disabled)(Principal.Anonymous))
    assert(ClusterWriteRoutes.defaultPermission(Principal.Anonymous))
  }

  test("a configured policy grants the edit to the role that has it and to nobody else") {
    assert(underPolicy(editor))
    assert(!underPolicy(Principal.Anonymous))
    assert(
      !underPolicy(
        Principal(UserName.unsafe("viewer"), Set(RoleName.unsafe("reader")), PrincipalKind.Session)
      )
    )
  }

  // ----------------------------------------------------------------------------------------------
  // Behind the service's real guard
  // ----------------------------------------------------------------------------------------------

  /** The guard `ClusterWiring` builds, over the policy above, with `prod-eu` read-only. */
  private def realGuard(logger: FakeStructuredLogger[IO]): RbacGuard[IO] =
    RbacGuard.fromPolicy[IO](
      policy,
      cluster => rbac.ClusterFlags(readOnly = cluster == ClusterId.unsafe("prod-eu")),
      logger
    )

  test("aGlobalApplicationConfigEditorRegistersAClusterIdNoRoleListsYet") {
    // The editor's role names no cluster at all: `ApplicationConfig.Edit` is about KUI, not about a Kafka
    // cluster. Decided on the id in the path, a brand-new cluster could never be created by anybody whose
    // role did not already list an id that did not exist yet.
    val brandNew = request.copy(name = "brand new")

    server(new ClusterWriteUseCaseStub(), guard = realGuard)
      .use(put(_, body = brandNew.asJson, at = "/internal/v1/clusters/brand-new"))
      .map { response =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(parse(response.body).flatMap(_.hcursor.get[String]("id")), Right("brand-new"))
      }
  }

  test("aReadOnlyClustersRegistrationCanStillBeEditedAndRemovedByAnEditor") {
    // Read-only is a property of KUI's connection to a Kafka cluster; it must not lock the operator out of
    // fixing that connection's credentials, or out of making it writable again.
    val writable = request.copy(readOnly = false)

    server(new ClusterWriteUseCaseStub(), guard = realGuard).use { service =>
      for {
        edited <- put(service, body = writable.asJson, ifMatch = Some("\"3\""))
        removed <- remove(service)
      } yield {
        assertEquals(edited.code.code, 200, edited.body)
        assertEquals(removed.code.code, 200, removed.body)
      }
    }
  }

  test("theRealGuardRefusesEveryClusterWriteToACallerWithoutTheEdit") {
    Ref.of[IO, List[(ClusterId, ProfileVersion)]](Nil).flatMap { removals =>
      server(new ClusterWriteUseCaseStub(removals = Some(removals)), guard = realGuard).use { service =>
        for {
          written <- put(service, principal = Principal.Anonymous)
          deleted <- remove(service, principal = Principal.Anonymous)
          probed <- test_connection(service, principal = Principal.Anonymous)
          seen <- removals.get
        } yield {
          assertEquals(written.code.code, 403, written.body)
          assertEquals(deleted.code.code, 403, deleted.body)
          assertEquals(probed.code.code, 403, probed.body)
          assertEquals(seen, Nil)
        }
      }
    }
  }

  test("theEditorMayTestAConnectionBehindTheRealGuard") {
    server(new ClusterWriteUseCaseStub(), guard = realGuard)
      .use(test_connection(_))
      .map(response => assertEquals(response.code.code, 200, response.body))
  }

  test("dangerousKafkaPropertiesAreRejectedWith400BeforeReachingWriteOrProbe") {
    val injected = request.copy(
      properties = Map(
        "sasl.kerberos.kinit.cmd" -> "/bin/sh",
        "ssl.keystore.location" -> "/etc/passwd",
        "sasl.oauthbearer.token.endpoint.url" -> "http://169.254.169.254/latest/meta-data/",
        "ssl.endpoint.identification.algorithm" -> ""
      )
    )

    for {
      seenWrites <- Ref.of[IO, List[(ClusterProfile, ProfileVersion)]](Nil)
      seenProbes <- Ref.of[IO, List[ClusterProfile]](Nil)
      recordingProbe = new kui.cluster.application.ClusterProbeUseCase[IO] {
        def probe(profile: ClusterProfile): IO[Either[KuiError, Connectivity]] =
          seenProbes.update(_ :+ profile).as(Right(Connectivity.Reachable))
      }
      outcome <- server(new ClusterWriteUseCaseStub(seen = Some(seenWrites)), probe = recordingProbe).use {
        service =>
          for {
            putResp <- put(service, body = injected.asJson)
            probeResp <- test_connection(service, body = injected.asJson)
            writes <- seenWrites.get
            probes <- seenProbes.get
          } yield (putResp, probeResp, writes, probes)
      }
    } yield {
      val (putResp, probeResp, writes, probes) = outcome
      assertEquals(putResp.code.code, 400, putResp.body)
      assertEquals(code(putResp), Some(ErrorCode.Validation.wire))
      assertEquals(probeResp.code.code, 400, probeResp.body)
      assertEquals(code(probeResp), Some(ErrorCode.Validation.wire))
      assertEquals(writes, Nil)
      assertEquals(probes, Nil)
    }
  }

  test("writesDeletesAndProbesForwardHashedActorIdentityAndEmitStructuredAuditLogsWithoutPlaintextUser") {
    import kui.http.principal.PrincipalVerification

    val expectedHash = PrincipalVerification.hashedUserId(editor)

    for {
      writeActors <- Ref.of[IO, List[(String, String, String)]](Nil)
      probeActors <- Ref.of[IO, List[(String, String)]](Nil)
      recordingProbe = new kui.cluster.application.ClusterProbeUseCase[IO] {
        def probe(profile: ClusterProfile): IO[Either[KuiError, Connectivity]] =
          IO.pure(Right(Connectivity.Reachable))
        override def probe(
            profile: ClusterProfile,
            actorId: String,
            principalKind: String
        ): IO[Either[KuiError, Connectivity]] =
          probeActors.update(_ :+ ((actorId, principalKind))).as(Right(Connectivity.Reachable))
      }
      writes = new ClusterWriteUseCaseStub(
        answer = p => Right(p.at(ProfileVersion.unsafe(1L), kui.cluster.domain.ProfileOrigin.Stored)),
        seenActors = Some(writeActors)
      )
      outcome <- server(writes, probe = recordingProbe).use { service =>
        for {
          putResp <- put(service, principal = editor)
          delResp <- remove(service, principal = editor)
          probeResp <- test_connection(service, principal = editor)
          logs <- service.logger.entries
          wActors <- writeActors.get
          pActors <- probeActors.get
        } yield (putResp, delResp, probeResp, logs, wActors, pActors)
      }
    } yield {
      val (putResp, delResp, probeResp, logs, wActors, pActors) = outcome
      assertEquals(putResp.code.code, 200, putResp.body)
      assertEquals(delResp.code.code, 200, delResp.body)
      assertEquals(probeResp.code.code, 200, probeResp.body)

      assertEquals(wActors, List(("put", expectedHash, "session"), ("delete", expectedHash, "session")))
      assertEquals(pActors, List((expectedHash, "session")))

      val putAudit = logs.find(_.message == "cluster write audit").getOrElse(fail(logs.toString))
      assertEquals(putAudit.context.get("user.id"), Some(expectedHash))
      assertEquals(putAudit.context.get("principal.kind"), Some("session"))
      assertEquals(putAudit.context.get("operation"), Some(ClusterWriteEndpoints.WriteOperation))
      assertEquals(putAudit.context.get("cluster.id"), Some("prod-eu"))
      assertEquals(putAudit.context.get("version.from"), Some("0"))
      assertEquals(putAudit.context.get("version.to"), Some("1"))
      assertEquals(putAudit.context.get("outcome"), Some("succeeded"))

      val delAudit = logs.find(_.message == "cluster delete audit").getOrElse(fail(logs.toString))
      assertEquals(delAudit.context.get("user.id"), Some(expectedHash))
      assertEquals(delAudit.context.get("principal.kind"), Some("session"))
      assertEquals(delAudit.context.get("operation"), Some(ClusterWriteEndpoints.DeleteOperation))
      assertEquals(delAudit.context.get("cluster.id"), Some("prod-eu"))
      assertEquals(delAudit.context.get("version.from"), Some("3"))
      assertEquals(delAudit.context.get("outcome"), Some("succeeded"))

      val probeAudit = logs.find(_.message == "cluster connection test audit").getOrElse(fail(logs.toString))
      assertEquals(probeAudit.context.get("user.id"), Some(expectedHash))
      assertEquals(probeAudit.context.get("principal.kind"), Some("session"))
      assertEquals(
        probeAudit.context.get("operation"),
        Some(kui.cluster.application.ClusterProbeUseCase.Operation)
      )
      assertEquals(probeAudit.context.get("cluster.id"), Some("prod-eu"))
      assertEquals(probeAudit.context.get("outcome"), Some("reachable"))

      val renderedLogs = logs.mkString("\n")
      assert(!renderedLogs.contains("operator"), s"plaintext username leaked into logs: $renderedLogs")
      assert(!renderedLogs.contains(ClusterFixtures.Canary), s"secret canary leaked into logs: $renderedLogs")
    }
  }

  test("whitespacePaddedSensitivePropertyKeysAreTrimmedClassifiedAndRedactedOnWrite") {
    val withPaddedKey = request.copy(
      security = request.security.copy(username = Some("kui-service")),
      properties = Map("ssl.truststore.password " -> ClusterFixtures.Canary)
    )

    server(new ClusterWriteUseCaseStub()).use { service =>
      for {
        response <- put(service, body = withPaddedKey.asJson)
        logs <- service.logger.entries
      } yield {
        assertEquals(response.code.code, 200, response.body)
        assert(!response.body.contains(ClusterFixtures.Canary), response.body)
        assert(!logs.mkString("\n").contains(ClusterFixtures.Canary), logs.toString)

        val props =
          parse(response.body).fold(failure => fail(failure.message), _.hcursor.downField("properties"))
        assertEquals(props.downField("ssl.truststore.password").get[Boolean]("sensitive"), Right(true))
        assertEquals(props.downField("ssl.truststore.password").get[String]("value"), Right("***"))
      }
    }
  }

  test("postTrimDuplicatePropertyKeysAreRejectedWith400WithoutEchoingValues") {
    val colliding = request.copy(
      properties = Map(
        "ssl.truststore.password" -> ClusterFixtures.Canary,
        "ssl.truststore.password " -> "second-secret-value"
      )
    )

    server(new ClusterWriteUseCaseStub()).use(put(_, body = colliding.asJson)).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))
      assert(!response.body.contains(ClusterFixtures.Canary), response.body)
      assert(!response.body.contains("second-secret-value"), response.body)
    }
  }

  test("securityProvidersAndPrefixedReservedKeysAreRejectedOnWriteAndProbeWithoutEchoingValues") {
    val forbidden = List(
      "security.providers" -> "evil.SecurityProviderCreator",
      "producer.override.security.providers" -> "evil.SecurityProviderCreator",
      "admin.override.sasl.jaas.config" -> "super-secret-jaas-value",
      "producer.override.bootstrap.servers" -> "evil.broker:9092",
      "consumer.override.security.protocol" -> "PLAINTEXT",
      "admin.override.sasl.mechanism" -> "PLAIN",
      "producer.override.client.id" -> "spoofed-id"
    )

    forbidden.traverse_ { case (key, value) =>
      val payload = request.copy(properties = Map(key -> value))
      for {
        seenWrites <- Ref.of[IO, List[(ClusterProfile, ProfileVersion)]](Nil)
        seenProbes <- Ref.of[IO, List[ClusterProfile]](Nil)
        recordingProbe = new kui.cluster.application.ClusterProbeUseCase[IO] {
          def probe(profile: ClusterProfile): IO[Either[KuiError, Connectivity]] =
            seenProbes.update(_ :+ profile).as(Right(Connectivity.Reachable))
        }
        outcome <- server(new ClusterWriteUseCaseStub(seen = Some(seenWrites)), probe = recordingProbe).use {
          service =>
            for {
              putResp <- put(service, body = payload.asJson)
              probeResp <- test_connection(service, body = payload.asJson)
              writes <- seenWrites.get
              probes <- seenProbes.get
            } yield (putResp, probeResp, writes, probes)
        }
      } yield {
        val (putResp, probeResp, writes, probes) = outcome
        assertEquals(putResp.code.code, 400, s"$key PUT: ${putResp.body}")
        assertEquals(code(putResp), Some(ErrorCode.Validation.wire))
        assert(!putResp.body.contains(value), s"$key PUT echoed value: ${putResp.body}")
        assertEquals(probeResp.code.code, 400, s"$key PROBE: ${probeResp.body}")
        assertEquals(code(probeResp), Some(ErrorCode.Validation.wire))
        assert(!probeResp.body.contains(value), s"$key PROBE echoed value: ${probeResp.body}")
        assertEquals(writes, Nil)
        assertEquals(probes, Nil)
      }
    }
  }

  test("connectionTestAccumulatesUnsluggableNameWithAllOtherFieldErrors") {
    val broken = request.copy(
      name = "!!!",
      bootstrapServers = "not a broker list",
      security = request.security.copy(protocol = "TELEPATHY"),
      properties = Map("sasl.kerberos.kinit.cmd" -> "/bin/sh"),
      admin = AdminTuningWrite(timeoutMs = -1L, batchSize = 0, parallelism = 4)
    )

    server(new ClusterWriteUseCaseStub()).use(test_connection(_, body = broken.asJson)).map { response =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(code(response), Some(ErrorCode.Validation.wire))

      val fields = parse(response.body)
        .flatMap(_.hcursor.downField("details").as[List[Json]])
        .getOrElse(Nil)
        .flatMap(_.hcursor.get[String]("field").toOption)
        .toSet

      assert(fields.contains("name"), s"expected name error, got $fields (${response.body})")
      assert(fields.contains("bootstrapServers"), s"expected bootstrapServers error, got $fields")
      assert(fields.contains("security.protocol"), s"expected security.protocol error, got $fields")
      assert(fields.contains("properties"), s"expected properties error, got $fields")
      assert(fields.contains("admin.timeoutMs"), s"expected admin.timeoutMs error, got $fields")
      assert(fields.contains("admin"), s"expected admin error, got $fields")
    }
  }

  test("connectionTestAccumulatesControlCharAndOverlongNameWithBootstrapError") {
    val withControl = request.copy(name = "prod\neu", bootstrapServers = "not a broker list")
    val overlong = request.copy(
      name = "a" * (ClusterProfile.MaxDisplayNameLength + 1),
      bootstrapServers = "not a broker list"
    )

    server(new ClusterWriteUseCaseStub()).use { service =>
      for {
        controlResp <- test_connection(service, body = withControl.asJson)
        overlongResp <- test_connection(service, body = overlong.asJson)
      } yield List(controlResp, overlongResp).foreach { response =>
        assertEquals(response.code.code, 400, response.body)
        val fields = parse(response.body)
          .flatMap(_.hcursor.downField("details").as[List[Json]])
          .getOrElse(Nil)
          .flatMap(_.hcursor.get[String]("field").toOption)
          .toSet
        assertEquals(fields, Set("name", "bootstrapServers"), response.body)
      }
    }
  }

  test("reservedRouteSegmentClusterNamesAreRejectedWith400OnWriteAndProbe") {
    val cases = List(
      ("/internal/v1/clusters/stream", "Stream"),
      ("/internal/v1/clusters/connection-test", "Connection Test")
    )

    cases.traverse_ { case (writePath, reservedName) =>
      val payload = request.copy(name = reservedName)
      for {
        seenWrites <- Ref.of[IO, List[(ClusterProfile, ProfileVersion)]](Nil)
        seenProbes <- Ref.of[IO, List[ClusterProfile]](Nil)
        recordingProbe = new kui.cluster.application.ClusterProbeUseCase[IO] {
          def probe(profile: ClusterProfile): IO[Either[KuiError, Connectivity]] =
            seenProbes.update(_ :+ profile).as(Right(Connectivity.Reachable))
        }
        outcome <- server(new ClusterWriteUseCaseStub(seen = Some(seenWrites)), probe = recordingProbe).use {
          service =>
            for {
              putResp <- put(service, body = payload.asJson, at = writePath)
              probeResp <- test_connection(service, body = payload.asJson)
              writes <- seenWrites.get
              probes <- seenProbes.get
            } yield (putResp, probeResp, writes, probes)
        }
      } yield {
        val putResp = outcome._1
        val probeResp = outcome._2
        val writes = outcome._3
        val probes = outcome._4
        assertEquals(putResp.code.code, 400, s"$reservedName PUT: ${putResp.body}")
        assertEquals(code(putResp), Some(ErrorCode.Validation.wire))
        assert(putResp.body.contains("reserved"), putResp.body)
        assertEquals(probeResp.code.code, 400, s"$reservedName PROBE: ${probeResp.body}")
        assertEquals(code(probeResp), Some(ErrorCode.Validation.wire))
        assert(probeResp.body.contains("reserved"), probeResp.body)
        assertEquals(writes, Nil)
        assertEquals(probes, Nil)
      }
    }
  }

  test("validationErrorsNeverEchoRawCallerStringsForNameProtocolOrMechanism") {
    val sentinel = "RAW-CALLER-SENTINEL-DO-NOT-ECHO"
    val brokenSasl = request.copy(
      name = s"other $sentinel\nline",
      security = request.security.copy(
        protocol = "SASL_SSL",
        mechanism = Some(s"CUSTOM-$sentinel\r\n")
      )
    )
    val brokenProtocol = request.copy(
      name = s"other $sentinel",
      security = request.security.copy(
        protocol = s"UNKNOWN-$sentinel\n",
        mechanism = Some(s"MECH-$sentinel")
      )
    )
    val brokenPlaintextMech = request.copy(
      security = request.security.copy(
        protocol = "PLAINTEXT",
        mechanism = Some(s"MECH-$sentinel\n")
      )
    )

    server(new ClusterWriteUseCaseStub()).use { service =>
      for {
        r1 <- put(service, body = brokenSasl.asJson)
        r2 <- put(service, body = brokenProtocol.asJson)
        r3 <- put(service, body = brokenPlaintextMech.asJson)
      } yield List(r1, r2, r3).foreach { response =>
        assertEquals(response.code.code, 400, response.body)
        assertEquals(code(response), Some(ErrorCode.Validation.wire))
        assert(!response.body.contains(sentinel), s"raw input echoed in 400 body: ${response.body}")
      }
    }
  }

  test("failingAndThrowingLoggerPreserveWriteDeleteAndProbeStatusCodes") {
    val throwingLogger: StructuredLogger[IO] = new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("logger threw synchronously")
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

    val loggers: List[(String, StructuredLogger[IO])] = List(
      "raising-logger" -> new FailingStructuredLogger[IO](new RuntimeException("logger failed")),
      "throwing-logger" -> throwingLogger
    )

    val conflict = ApplicationError.Remote(
      ErrorCode.ConfigVersionConflict,
      "the cluster was changed by someone else",
      Nil
    )

    def serverWithLogger(
        writes: ClusterWriteUseCaseStub,
        routeLogger: StructuredLogger[IO],
        permitted: Principal => Boolean = _ => true
    ): Resource[IO, ClusterTestServer] =
      OtelJavaTestkit.inMemory[IO]().evalMap { testkit =>
        val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
        val codec = PrincipalCodec.inProcess[IO]

        for {
          interceptorLogger <- FakeStructuredLogger[IO]
          rejections <- ClusterTestServer.rejectionCounter(testkit)
          interceptors <- ClusterApi.interceptors[IO](telemetry, rejections, interceptorLogger)
        } yield ClusterTestServer(
          TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
            .whenServerEndpointsRunLogic(
              ClusterWriteRoutes[IO](
                writes,
                new ClusterFixtures.StubProbe(),
                codec,
                rejections,
                routeLogger,
                RbacGuard.allowAll[IO],
                permitted
              )
            )
            .backend(),
          interceptorLogger,
          codec,
          testkit
        )
      }

    loggers.traverse_ { case (label, badLogger) =>
      for {
        _ <- serverWithLogger(new ClusterWriteUseCaseStub(), badLogger, permitted = underPolicy).use {
          service =>
            for {
              putOk <- put(service)
              putInvalidVersion <- put(service, ifMatch = Some("\"bad\""))
              putInvalidBody <- put(service, body = request.copy(bootstrapServers = "bad").asJson)
              putForbidden <- put(service, principal = Principal.Anonymous)
              deleteOk <- remove(service)
              deleteZero <- remove(service, ifMatch = Some("\"0\""))
              deleteInvalidVersion <- remove(service, ifMatch = Some("\"bad\""))
              deleteForbidden <- remove(service, principal = Principal.Anonymous)
              probeOk <- test_connection(service)
              probeInvalid <- test_connection(service, body = request.copy(bootstrapServers = "bad").asJson)
              probeForbidden <- test_connection(service, principal = Principal.Anonymous)
            } yield {
              assertEquals(putOk.code.code, 200, s"$label putOk: ${putOk.body}")
              assertEquals(putInvalidVersion.code.code, 400, s"$label putInvalidVersion")
              assertEquals(putInvalidBody.code.code, 400, s"$label putInvalidBody")
              assertEquals(putForbidden.code.code, 403, s"$label putForbidden")
              assertEquals(deleteOk.code.code, 200, s"$label deleteOk: ${deleteOk.body}")
              assertEquals(deleteZero.code.code, 400, s"$label deleteZero")
              assertEquals(deleteInvalidVersion.code.code, 400, s"$label deleteInvalidVersion")
              assertEquals(deleteForbidden.code.code, 403, s"$label deleteForbidden")
              assertEquals(probeOk.code.code, 200, s"$label probeOk: ${probeOk.body}")
              assertEquals(probeInvalid.code.code, 400, s"$label probeInvalid")
              assertEquals(probeForbidden.code.code, 403, s"$label probeForbidden")
            }
        }
        _ <- serverWithLogger(
          new ClusterWriteUseCaseStub(answer = _ => Left(conflict), removal = Left(conflict)),
          badLogger
        ).use { service =>
          for {
            putConflict <- put(service)
            deleteConflict <- remove(service)
          } yield {
            assertEquals(putConflict.code.code, 409, s"$label putConflict")
            assertEquals(code(putConflict), Some(ErrorCode.ConfigVersionConflict.wire), label)
            assertEquals(deleteConflict.code.code, 409, s"$label deleteConflict")
            assertEquals(code(deleteConflict), Some(ErrorCode.ConfigVersionConflict.wire), label)
          }
        }
      } yield ()
    }
  }
}
