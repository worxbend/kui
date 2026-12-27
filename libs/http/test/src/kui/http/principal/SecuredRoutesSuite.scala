package kui.http.principal

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{Codec, HCursor, Json}
import io.opentelemetry.api.common.AttributeKey
import munit.CatsEffectSuite
import org.typelevel.log4cats.{SelfAwareStructuredLogger, StructuredLogger}
import org.typelevel.otel4s.metrics.{Counter, KuiTestFailingCounter}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.model.Uri
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.contracts.rbac.{EndpointAuthorization, ResourceRequirement}
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.ErrorInterceptor
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, RoleName, Secret, ServiceId, UserName}
import kui.observability.{Correlation, MetricNames}
import kui.security.*
import kui.security.rbac.*
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** ADR-020 Amendment 1 and [[SecuredRoutes]] end-to-end verification.
  *
  * Covers body-bound principal verification (`withBody`), body-resource RBAC (`withBodyAuthorized`),
  * body-less and streaming endpoints (`apply`, `stream`), explicit resource authorization
  * (`authorizeResources`), and exact `kui.principal.rejected{reason}` metric assertions.
  */
final class SecuredRoutesSuite extends CatsEffectSuite {

  private val Service: ServiceId = ServiceId.unsafe("message")
  private val Cluster: ClusterId = ClusterId.unsafe("local")
  private val ReaderRole: RoleName = RoleName.unsafe("Reader")
  private val Path: String = "/internal/v1/echo"

  /** A tiny bodied contract, written out rather than borrowed from a service: `libs/http` may not see one
    * (rule A5), and the point being tested is the mechanism, not any particular service's shape.
    */
  final case class Echo(text: String)

  object Echo {
    given Codec[Echo] = Codec.from(
      (cursor: HCursor) => cursor.get[String]("text").map(Echo.apply),
      (echo: Echo) => Json.obj("text" -> echo.text.asJson)
    )

    given Schema[Echo] = Schema.derived[Echo]
    given CanEqual[Echo, Echo] = CanEqual.derived
  }

  private val echoEndpoint: Endpoint[SignedPrincipal, Echo, ErrorEnvelope, Echo, Any] =
    KuiEndpoint.internal.post.in("internal" / "v1" / "echo").in(jsonBody[Echo]).out(jsonBody[Echo])

  private val topicsEndpoint: Endpoint[SignedPrincipal, Option[Int], ErrorEnvelope, String, Any] =
    KuiEndpoint.internal.get
      .in("internal" / "v1" / "topics")
      .in(query[Option[Int]]("limit"))
      .out(stringBody)
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one("listTopics", ResourceRequirement.unnamed(Resource.Topic, Action.TopicView))
      )

  private val streamEndpoint
      : Endpoint[SignedPrincipal, Unit, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]] =
    KuiEndpoint.internal.get
      .in("internal" / "v1" / "events")
      .out(streamTextBody(Fs2Streams[IO])(CodecFormat.TextPlain(), Some(StandardCharsets.UTF_8)))
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "streamEvents",
          ResourceRequirement.unnamed(Resource.Topic, Action.TopicMessagesRead)
        )
      )

  private val createTopicEndpoint: Endpoint[SignedPrincipal, (String, Echo), ErrorEnvelope, Echo, Any] =
    KuiEndpoint.internal.post
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "topics")
      .in(jsonBody[Echo])
      .out(jsonBody[Echo])
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "createTopic",
          ResourceRequirement.inBody(Resource.Topic, "name", Action.TopicCreate)
        )
      )

  private def stubBackend(
      endpoints: List[ServerEndpoint[Fs2Streams[IO], IO]]
  ): StreamBackend[IO, Fs2Streams[IO]] =
    TapirStreamStubInterpreter[IO, Fs2Streams[IO]](
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]])
    )
      .whenServerEndpointsRunLogic(endpoints)
      .backend()

  private def rejectionCounts(testkit: OtelJavaTestkit[IO]): IO[Map[String, Long]] =
    testkit.collectMetrics.map { metrics =>
      val reasonKey = AttributeKey.stringKey(MetricNames.Attr.Reason)
      metrics
        .filter(_.getName == MetricNames.PrincipalRejected)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .map(point => point.getAttributes.get(reasonKey) -> point.getValue)
        .toMap
    }

  private def withTestkit[A](
      body: (OtelJavaTestkit[IO], Counter[IO, Long], FakeStructuredLogger[IO]) => IO[A]
  ): IO[A] =
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meter <- testkit.meterProvider.get("test")
        counter <- PrincipalVerification.rejectionCounter[IO](meter)
        logger <- FakeStructuredLogger[IO]
        result <- body(testkit, counter, logger)
      } yield result
    }

  /** A token for this call, bound to whatever digest and audience the case wants to try. */
  private def token(
      digest: RequestDigest,
      audience: ServiceId = Service,
      roles: Set[RoleName] = Set(ReaderRole)
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap(now =>
      PrincipalCodec
        .inProcess[IO]
        .sign(
          PrincipalClaims(
            subject = UserName.unsafe("operator"),
            roles = roles,
            kind = PrincipalKind.Session,
            sessionRef = None,
            issuedAt = now,
            expiresAt = now.plusSeconds(60L),
            audience = audience,
            requestDigest = digest
          )
        )
    )

  private def staleToken(digest: RequestDigest): IO[SignedPrincipal] =
    PrincipalCodec
      .inProcess[IO]
      .sign(
        PrincipalClaims(
          subject = UserName.unsafe("operator"),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = Instant.EPOCH,
          expiresAt = Instant.EPOCH.plusSeconds(60L),
          audience = Service,
          requestDigest = digest
        )
      )

  private def post(
      sent: Echo,
      digest: Echo => RequestDigest
  ): IO[(Response[String], Map[String, Long])] =
    withTestkit { (testkit, counter, logger) =>
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
      val backend = stubBackend(
        List(
          secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo]) { _ => input =>
            input.asRight[KuiError].pure[IO]
          }
        )
      )
      for {
        header <- token(digest(sent))
        response <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, header.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield (response, rejections)
    }

  private def bound(echo: Echo): RequestDigest =
    RequestDigests.of("POST", Path, SecuredRoutes.bodyBytes(echo))

  private def code(response: Response[String]): Option[String] =
    parse(response.body).toOption.flatMap(_.hcursor.get[String]("code").toOption)

  private def messageOf(response: Response[String]): Option[String] =
    parse(response.body).toOption.flatMap(_.hcursor.get[String]("message").toOption)

  private def correlationOf(body: String): Option[String] =
    parse(body).toOption.flatMap(_.hcursor.get[String]("correlationId").toOption)

  private def assertCorrelationHeaderMatchesBody(response: Response[String]): Unit = {
    val bodyId = correlationOf(response.body)
    assert(bodyId.exists(_.nonEmpty), s"expected non-empty correlationId in body: ${response.body}")
    assertEquals(response.header(Correlation.HeaderName), bodyId)
  }

  private def topicPolicy(pattern: Option[String], actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = ReaderRole,
          clusters = Set(Cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Topic,
              pattern.map(p => ResourcePattern.compile(p).getOrElse(fail(s"invalid regex: $p"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  // -----------------------------------------------------------------------------------------------
  // withBody (ADR-020 Amendment 1)
  // -----------------------------------------------------------------------------------------------

  test("aTokenBoundToTheBodyIsAccepted") {
    post(Echo("orders"), bound).map { (response, rejections) =>
      assertEquals(response.code.code, 200)
      assertEquals(
        parse(response.body).toOption.flatMap(_.hcursor.get[String]("text").toOption),
        Some("orders")
      )
      assertEquals(rejections, Map.empty[String, Long])
    }
  }

  test("aTokenBoundToTheRequestLineAloneIsRefused") {
    // This is the shape the gateway would produce under the alternative the amendment rejected, and the
    // shape every service checked before it. It must not be accepted, or the body binding is decoration.
    post(Echo("orders"), _ => RequestDigest.ofRequestLine("POST", Path)).map { (response, rejections) =>
      assertEquals(response.code.code, 401)
      assertEquals(code(response), Some("KUI-UNAUTHENTICATED"))
      assertEquals(rejections, Map("request_mismatch" -> 1L))
    }
  }

  test("aTokenMintedForADifferentBodyCannotBeReplayed") {
    // The property that protects an operator: a token intercepted on its way to publish one record is
    // useless for publishing another.
    post(Echo("orders"), _ => bound(Echo("payments"))).map { (response, rejections) =>
      assertEquals(response.code.code, 401)
      assertEquals(code(response), Some("KUI-UNAUTHENTICATED"))
      assertEquals(rejections, Map("request_mismatch" -> 1L))
    }
  }

  test("theRefusalIsTheSameFourOhOneWhicheverCheckFailed") {
    // Two different forgeries, one indistinguishable answer. An endpoint that answered "wrong body" for
    // one and "wrong audience" for another is an oracle.
    for {
      wrongBody <- post(Echo("orders"), _ => bound(Echo("payments")))
      wrongLine <- post(Echo("orders"), _ => RequestDigest.ofRequestLine("POST", Path))
    } yield {
      assertEquals(wrongBody._1.code.code, wrongLine._1.code.code)
      assertEquals(messageOf(wrongBody._1), messageOf(wrongLine._1))
      assertEquals(wrongBody._2, Map("request_mismatch" -> 1L))
      assertEquals(wrongLine._2, Map("request_mismatch" -> 1L))
    }
  }

  test("bodyBytesIsTheCompactPrinterBothSidesUse") {
    // The two hashes agree by construction only while this stays `Printer.noSpaces` over the contract's
    // own encoder. A pretty printer here would refuse every bodied call with a 401 naming nothing.
    assertEquals(
      new String(SecuredRoutes.bodyBytes(Echo("orders")), StandardCharsets.UTF_8),
      """{"text":"orders"}"""
    )
  }

  test("anExpiredTokenIsStillRefusedOnABodiedCall") {
    // `withBody` verifies later than `apply` does; it must not verify *less*. Everything `checkClaims`
    // does still runs, expiry included.
    withTestkit { (testkit, counter, logger) =>
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
      val backend = stubBackend(
        List(
          secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo]) { _ => input =>
            input.asRight[KuiError].pure[IO]
          }
        )
      )
      val sent = Echo("orders")
      for {
        stale <- staleToken(bound(sent))
        response <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, stale.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(response.code.code, 401)
        assertEquals(code(response), Some("KUI-UNAUTHENTICATED"))
        assertEquals(rejections, Map("expired" -> 1L))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // apply: request-line digest, query-string handling, authn, RBAC 403, domain errors
  // -----------------------------------------------------------------------------------------------

  test("theRequestLineDigestBindsTheCanonicalQueryString") {
    // Security (SEC-10): `SecuredRoutes.apply` binds the canonical query string into `RequestDigest` so a
    // token minted for `/internal/v1/topics?limit=50` succeeds, while a path-only token or a token minted
    // for a different query (`?limit=500`) is refused as `request_mismatch`.
    withTestkit { (testkit, counter, logger) =>
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
      val backend = stubBackend(
        List(
          secured(topicsEndpoint) { principal => limit =>
            s"${principal.name.value}:${limit.getOrElse(0)}".asRight[KuiError].pure[IO]
          }
        )
      )
      for {
        matchingToken <- token(SecuredRoutes.requestDigest("GET", "/internal/v1/topics?limit=50"))
        pathOnlyToken <- token(RequestDigest.ofRequestLine("GET", "/internal/v1/topics"))
        tamperedQueryToken <- token(SecuredRoutes.requestDigest("GET", "/internal/v1/topics?limit=500"))
        accepted <- basicRequest
          .get(uri"http://message/internal/v1/topics?limit=50")
          .header(KuiEndpoint.PrincipalHeader, matchingToken.value)
          .response(asStringAlways)
          .send(backend)
        rejectedPathOnly <- basicRequest
          .get(uri"http://message/internal/v1/topics?limit=50")
          .header(KuiEndpoint.PrincipalHeader, pathOnlyToken.value)
          .response(asStringAlways)
          .send(backend)
        rejectedTampered <- basicRequest
          .get(uri"http://message/internal/v1/topics?limit=50")
          .header(KuiEndpoint.PrincipalHeader, tamperedQueryToken.value)
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(accepted.code.code, 200)
        assertEquals(accepted.body, "operator:50")
        assertEquals(rejectedPathOnly.code.code, 401)
        assertEquals(code(rejectedPathOnly), Some("KUI-UNAUTHENTICATED"))
        assertEquals(rejectedTampered.code.code, 401)
        assertEquals(code(rejectedTampered), Some("KUI-UNAUTHENTICATED"))
        assertEquals(rejections, Map("request_mismatch" -> 2L))
      }
    }
  }

  test("apply enforces audience verification, RBAC 403 short-circuiting, and KuiError mapping") {
    withTestkit { (testkit, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        topicPolicy(None, Action.TopicView),
        _ => ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)

      for {
        invocations <- Ref.of[IO, Int](0)
        backend = stubBackend(
          List(
            secured(topicsEndpoint) { _ => limit =>
              invocations.update(_ + 1).flatMap { _ =>
                if limit.contains(-1) then
                  ApplicationError
                    .NotFound("topic", "missing", ErrorCode.TopicNotFound)
                    .asLeft[String]
                    .pure[IO]
                else "ok".asRight[KuiError].pure[IO]
              }
            }
          )
        )
        digest = RequestDigest.ofRequestLine("GET", "/internal/v1/topics")
        wrongAud <- token(digest, audience = ServiceId.unsafe("topic"))
        unprivileged <- token(digest, roles = Set(RoleName.unsafe("Guest")))
        authorized <- token(SecuredRoutes.requestDigest("GET", "/internal/v1/topics?limit=-1"))
        resp401 <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, wrongAud.value)
          .response(asStringAlways)
          .send(backend)
        resp403 <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, unprivileged.value)
          .response(asStringAlways)
          .send(backend)
        callsAfter403 <- invocations.get
        resp404 <- basicRequest
          .get(uri"http://message/internal/v1/topics?limit=-1")
          .header(KuiEndpoint.PrincipalHeader, authorized.value)
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(resp401.code.code, 401)
        assertEquals(code(resp401), Some("KUI-UNAUTHENTICATED"))
        assertCorrelationHeaderMatchesBody(resp401)
        assertEquals(resp403.code.code, 403)
        assertEquals(code(resp403), Some("KUI-FORBIDDEN"))
        assertCorrelationHeaderMatchesBody(resp403)
        assertEquals(callsAfter403, 0, "handler logic must not run when RBAC denies")
        assertEquals(resp404.code.code, 404)
        assertEquals(code(resp404), Some(ErrorCode.TopicNotFound.wire))
        assertCorrelationHeaderMatchesBody(resp404)
        assertEquals(rejections, Map("wrong_audience" -> 1L))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // stream
  // -----------------------------------------------------------------------------------------------

  test("stream passes verified principal and correlation id, enforces RBAC 403, and maps errors") {
    withTestkit { (testkit, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        topicPolicy(None, Action.TopicMessagesRead),
        _ => ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)

      for {
        invocations <- Ref.of[IO, Int](0)
        failLogic <- Ref.of[IO, Boolean](false)
        backend = stubBackend(
          List(
            secured.stream(streamEndpoint) { principal => ctx => _ =>
              invocations.update(_ + 1) *> failLogic.get.map {
                case true =>
                  ApplicationError
                    .NotFound("stream", "gone", ErrorCode.TopicNotFound)
                    .asLeft[Stream[IO, Byte]]
                case false =>
                  val payload = s"${principal.name.value}:${ctx.correlationId.map(_.value).getOrElse("none")}"
                  Stream.emits(payload.getBytes(StandardCharsets.UTF_8)).covary[IO].asRight[KuiError]
              }
            }
          )
        )
        digest = RequestDigest.ofRequestLine("GET", "/internal/v1/events")
        valid <- token(digest)
        denied <- token(digest, roles = Set(RoleName.unsafe("Guest")))
        wrongPath <- token(RequestDigest.ofRequestLine("GET", "/internal/v1/other"))

        readStream = asStream(Fs2Streams[IO])(_.through(fs2.text.utf8.decode).compile.string)

        resp401 <- basicRequest
          .get(uri"http://message/internal/v1/events")
          .header(KuiEndpoint.PrincipalHeader, wrongPath.value)
          .response(readStream)
          .send(backend)
        resp403 <- basicRequest
          .get(uri"http://message/internal/v1/events")
          .header(KuiEndpoint.PrincipalHeader, denied.value)
          .response(readStream)
          .send(backend)
        callsBeforeAllow <- invocations.get
        resp200 <- basicRequest
          .get(uri"http://message/internal/v1/events")
          .header(KuiEndpoint.PrincipalHeader, valid.value)
          .header(Correlation.HeaderName, "corr-stream-1")
          .response(readStream)
          .send(backend)
        _ <- failLogic.set(true)
        resp404 <- basicRequest
          .get(uri"http://message/internal/v1/events")
          .header(KuiEndpoint.PrincipalHeader, valid.value)
          .response(readStream)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(resp401.code.code, 401)
        assertEquals(
          resp401.body.left.toOption.flatMap(b =>
            parse(b).toOption.flatMap(_.hcursor.get[String]("code").toOption)
          ),
          Some("KUI-UNAUTHENTICATED")
        )
        assertEquals(
          resp401.header(Correlation.HeaderName),
          resp401.body.left.toOption.flatMap(correlationOf)
        )
        assertEquals(resp403.code.code, 403)
        assertEquals(
          resp403.body.left.toOption.flatMap(b =>
            parse(b).toOption.flatMap(_.hcursor.get[String]("code").toOption)
          ),
          Some("KUI-FORBIDDEN")
        )
        assertEquals(
          resp403.header(Correlation.HeaderName),
          resp403.body.left.toOption.flatMap(correlationOf)
        )
        assertEquals(callsBeforeAllow, 0, "stream logic must not run when RBAC denies")
        assertEquals(resp200.code.code, 200)
        assertEquals(resp200.body, Right("operator:corr-stream-1"))
        assertEquals(resp404.code.code, 404)
        assertEquals(
          resp404.body.left.toOption.flatMap(b =>
            parse(b).toOption.flatMap(_.hcursor.get[String]("code").toOption)
          ),
          Some(ErrorCode.TopicNotFound.wire)
        )
        assertEquals(
          resp404.header(Correlation.HeaderName),
          resp404.body.left.toOption.flatMap(correlationOf)
        )
        assertEquals(rejections, Map("request_mismatch" -> 1L))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // withBodyAuthorized & authorizeResources
  // -----------------------------------------------------------------------------------------------

  test("withBodyAuthorized checks body-named resources before running logic and maps errors") {
    val reqPath = s"/internal/v1/clusters/${Cluster.value}/topics"

    withTestkit { (testkit, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        topicPolicy(Some("sandbox\\..*"), Action.TopicCreate),
        _ => ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)

      for {
        invocations <- Ref.of[IO, Int](0)
        backend = stubBackend(
          List(
            secured.withBodyAuthorized(createTopicEndpoint)(input => SecuredRoutes.bodyBytes(input._2))(
              input => Map("name" -> List(input._2.text))
            ) { _ => input =>
              invocations.update(_ + 1).flatMap { _ =>
                if input._2.text == "sandbox.conflict" then
                  ApplicationError.Conflict("topic already exists").asLeft[Echo].pure[IO]
                else input._2.asRight[KuiError].pure[IO]
              }
            }
          )
        )
        deniedBody = Echo("prod.orders")
        allowedBody = Echo("sandbox.orders")
        conflictBody = Echo("sandbox.conflict")
        deniedToken <- token(RequestDigests.of("POST", reqPath, SecuredRoutes.bodyBytes(deniedBody)))
        allowedToken <- token(RequestDigests.of("POST", reqPath, SecuredRoutes.bodyBytes(allowedBody)))
        conflictToken <- token(RequestDigests.of("POST", reqPath, SecuredRoutes.bodyBytes(conflictBody)))

        resp403 <- basicRequest
          .post(Uri.unsafeParse(s"http://message$reqPath"))
          .header(KuiEndpoint.PrincipalHeader, deniedToken.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(deniedBody))
          .response(asStringAlways)
          .send(backend)
        callsAfter403 <- invocations.get
        resp200 <- basicRequest
          .post(Uri.unsafeParse(s"http://message$reqPath"))
          .header(KuiEndpoint.PrincipalHeader, allowedToken.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(allowedBody))
          .response(asStringAlways)
          .send(backend)
        resp409 <- basicRequest
          .post(Uri.unsafeParse(s"http://message$reqPath"))
          .header(KuiEndpoint.PrincipalHeader, conflictToken.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(conflictBody))
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(resp403.code.code, 403)
        assertEquals(code(resp403), Some("KUI-FORBIDDEN"))
        assertCorrelationHeaderMatchesBody(resp403)
        assertEquals(callsAfter403, 0, "handler logic must not run when body-resource RBAC denies")
        assertEquals(resp200.code.code, 200)
        assertEquals(
          parse(resp200.body).toOption.flatMap(_.hcursor.get[String]("text").toOption),
          Some("sandbox.orders")
        )
        assertEquals(resp409.code.code, 409)
        assertEquals(code(resp409), Some(ErrorCode.InvalidState.wire))
        assertCorrelationHeaderMatchesBody(resp409)
        assertEquals(rejections, Map.empty[String, Long])
      }
    }
  }

  test("authorizeResources delegates to the route set's RbacGuard") {
    withTestkit { (_, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        topicPolicy(Some("payments\\..*"), Action.TopicMessagesRead),
        _ => ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)
      val caller = Principal(UserName.unsafe("operator"), Set(ReaderRole), PrincipalKind.Session)

      for {
        allowed <- secured.authorizeResources(
          caller,
          Cluster,
          "track",
          List(ResourceAccess.named(Resource.Topic, "payments.orders", Action.TopicMessagesRead))
        )
        denied <- secured.authorizeResources(
          caller,
          Cluster,
          "track",
          List(ResourceAccess.named(Resource.Topic, "secrets", Action.TopicMessagesRead))
        )
      } yield {
        assertEquals(allowed, Right(()))
        assertEquals(denied.left.map(_.code.wire), Left("KUI-FORBIDDEN"))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // %2F-encoded path parameters: segment-aligned RBAC enforcement
  // -----------------------------------------------------------------------------------------------

  private val deleteGroupEndpoint: Endpoint[SignedPrincipal, (String, String), ErrorEnvelope, String, Any] =
    KuiEndpoint.internal.delete
      .in("internal" / "v1" / "clusters" / path[String]("clusterId") / "groups" / path[String]("groupId"))
      .out(stringBody)
      .attribute(
        EndpointAuthorization.Key,
        EndpointAuthorization.one(
          "deleteGroup",
          ResourceRequirement.named(Resource.ConsumerGroup, "groupId", Action.ConsumerGroupDelete)
        )
      )

  private val resetGroupEndpoint
      : Endpoint[SignedPrincipal, (String, String, Echo), ErrorEnvelope, Echo, Any] =
    KuiEndpoint.internal.post
      .in(
        "internal" / "v1" / "clusters" / path[String]("clusterId") / "groups" / path[String]("groupId") /
          "offsets"
      )
      .in(jsonBody[Echo])
      .out(jsonBody[Echo])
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

  test("apply refuses %2F path parameter spoofing against unauthorized or read-only clusters") {
    val prod = ClusterId.unsafe("prod")
    val sandbox = ClusterId.unsafe("sandbox")
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = ReaderRole,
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

    withTestkit { (_, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        rbac,
        id => if id == prod then ClusterFlags(readOnly = true) else ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)

      for {
        invocations <- Ref.of[IO, Int](0)
        backend = stubBackend(
          List(
            secured(deleteGroupEndpoint) { _ => input =>
              invocations.update(_ + 1).as(s"${input._1}:${input._2}".asRight[KuiError])
            }
          )
        )
        attackUri = Uri.unsafeParse(
          "http://message/internal/v1/clusters/prod/groups/sandbox%2Fgroups%2Fallowed"
        )
        attackToken <- token(
          RequestDigest.ofRequestLine("DELETE", attackUri.path.mkString("/", "/", ""))
        )
        legitUri = Uri.unsafeParse("http://message/internal/v1/clusters/sandbox/groups/team%2Forders")
        legitToken <- token(
          RequestDigest.ofRequestLine("DELETE", legitUri.path.mkString("/", "/", ""))
        )
        attackResp <- basicRequest
          .delete(attackUri)
          .header(KuiEndpoint.PrincipalHeader, attackToken.value)
          .response(asStringAlways)
          .send(backend)
        callsAfterAttack <- invocations.get
        legitResp <- basicRequest
          .delete(legitUri)
          .header(KuiEndpoint.PrincipalHeader, legitToken.value)
          .response(asStringAlways)
          .send(backend)
      } yield {
        assertEquals(attackResp.code.code, 403)
        assertEquals(code(attackResp), Some("KUI-FORBIDDEN"))
        assertEquals(callsAfterAttack, 0, "handler logic must not run on %2F RBAC bypass attempt")
        assertEquals(legitResp.code.code, 200)
        assertEquals(legitResp.body, "sandbox:team/orders")
      }
    }
  }

  test("withBodyAuthorized refuses %2F path parameter spoofing against read-only clusters") {
    val prod = ClusterId.unsafe("prod")
    val sandbox = ClusterId.unsafe("sandbox")
    val anyPattern = Some(ResourcePattern.compile(".*").getOrElse(fail("invalid regex")))
    val rbac = RbacPolicy(
      roles = List(
        Role(
          name = ReaderRole,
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

    withTestkit { (_, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        rbac,
        id => if id == prod then ClusterFlags(readOnly = true) else ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)
      val body = Echo("orders")

      for {
        invocations <- Ref.of[IO, Int](0)
        backend = stubBackend(
          List(
            secured.withBodyAuthorized(resetGroupEndpoint)(input => SecuredRoutes.bodyBytes(input._3))(
              input => Map("topic" -> List(input._3.text))
            ) { _ => input =>
              invocations.update(_ + 1).as(input._3.asRight[KuiError])
            }
          )
        )
        attackUri = Uri.unsafeParse(
          "http://message/internal/v1/clusters/prod/groups/sandbox%2Fgroups%2Fallowed/offsets"
        )
        attackToken <- token(
          RequestDigests.of("POST", attackUri.path.mkString("/", "/", ""), SecuredRoutes.bodyBytes(body))
        )
        legitUri = Uri.unsafeParse(
          "http://message/internal/v1/clusters/sandbox/groups/team%2Forders/offsets"
        )
        legitToken <- token(
          RequestDigests.of("POST", legitUri.path.mkString("/", "/", ""), SecuredRoutes.bodyBytes(body))
        )
        attackResp <- basicRequest
          .post(attackUri)
          .header(KuiEndpoint.PrincipalHeader, attackToken.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(body))
          .response(asStringAlways)
          .send(backend)
        callsAfterAttack <- invocations.get
        legitResp <- basicRequest
          .post(legitUri)
          .header(KuiEndpoint.PrincipalHeader, legitToken.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(body))
          .response(asStringAlways)
          .send(backend)
      } yield {
        assertEquals(attackResp.code.code, 403)
        assertEquals(code(attackResp), Some("KUI-FORBIDDEN"))
        assertCorrelationHeaderMatchesBody(attackResp)
        assertEquals(callsAfterAttack, 0)
        assertEquals(legitResp.code.code, 200)
      }
    }
  }

  test("401 from SecuredRoutes matches PrincipalInterceptor wire shape including X-Kui-Correlation-Id") {
    withTestkit { (_, counter, logger) =>
      val secured = new SecuredRoutes[IO](PrincipalCodec.unsigned[IO], Service, counter, logger)
      val interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
        ErrorInterceptor.interceptors[IO](logger)
      val backend = TapirStreamStubInterpreter[IO, Fs2Streams[IO]](
        interceptors,
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]])
      )
        .whenServerEndpointsRunLogic(
          List(
            secured(topicsEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO]),
            secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo])(_ =>
              input => input.asRight[KuiError].pure[IO]
            )
          )
        )
        .backend()

      for {
        wrongAud <- token(
          RequestDigest.ofRequestLine("GET", "/internal/v1/topics"),
          audience = ServiceId.unsafe("topic")
        )
        wrongBodyToken <- token(bound(Echo("other")))
        missingHeader <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(Correlation.HeaderName, "corr-oracle-1")
          .response(asStringAlways)
          .send(backend)
        invalidToken <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, wrongAud.value)
          .header(Correlation.HeaderName, "corr-oracle-1")
          .response(asStringAlways)
          .send(backend)
        invalidBodyToken <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, wrongBodyToken.value)
          .header(Correlation.HeaderName, "corr-oracle-2")
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(Echo("orders")))
          .response(asStringAlways)
          .send(backend)
      } yield {
        val missingEnv =
          parse(missingHeader.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        val invalidEnv =
          parse(invalidToken.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)
        val invalidBodyEnv =
          parse(invalidBodyToken.body).flatMap(_.as[ErrorEnvelope]).fold(f => fail(f.toString), identity)

        assertEquals(missingHeader.code, invalidToken.code)
        assertEquals(missingHeader.code.code, 401)
        assertEquals(missingHeader.header(Correlation.HeaderName), Some("corr-oracle-1"))
        assertEquals(invalidToken.header(Correlation.HeaderName), Some("corr-oracle-1"))
        assertEquals(missingEnv.code, invalidEnv.code)
        assertEquals(missingEnv.message, invalidEnv.message)
        assertEquals(missingEnv.details, invalidEnv.details)
        assertEquals(missingEnv.correlationId, invalidEnv.correlationId)
        assertEquals(missingEnv.retryable, invalidEnv.retryable)

        assertEquals(invalidBodyToken.code.code, 401)
        assertEquals(invalidBodyToken.header(Correlation.HeaderName), Some("corr-oracle-2"))
        assertEquals(invalidBodyEnv.code, "KUI-UNAUTHENTICATED")
        assertEquals(invalidBodyEnv.message, "Unauthenticated")
        assertEquals(invalidBodyEnv.correlationId, "corr-oracle-2")
      }
    }
  }

  test("visibilityFilter delegates to the route set's RbacGuard") {
    withTestkit { (_, counter, logger) =>
      val guard = RbacGuard.fromPolicy[IO](
        topicPolicy(Some("payments\\..*"), Action.TopicView),
        _ => ClusterFlags.Writable,
        logger
      )
      val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger, guard)
      val caller = Principal(UserName.unsafe("operator"), Set(ReaderRole), PrincipalKind.Session)
      val visible = secured.visibilityFilter(caller, Cluster, Resource.Topic, Action.TopicView)

      IO {
        assert(visible("payments.orders"))
        assert(!visible("secrets.payroll"))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Pre-body verification on bodied routes (withBody / withBodyAuthorized)
  // -----------------------------------------------------------------------------------------------

  test(
    "withBody rejects forged, unknown-kid, bad-signature, wrong-audience, and expired tokens before body decoding"
  ) {
    val activeKeyBytes = "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8)
    val wrongKeyBytes = "fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.UTF_8)
    val issuer = "kui-gateway"

    val verifierCodec = JwsPrincipalCodec
      .make[IO](NonEmptyList.one(SigningKey("k1", Secret(activeKeyBytes), Instant.EPOCH)), issuer)
      .fold(w => fail(w.message), identity)
    val unknownKidCodec = JwsPrincipalCodec
      .make[IO](NonEmptyList.one(SigningKey("k-unknown", Secret(activeKeyBytes), Instant.EPOCH)), issuer)
      .fold(w => fail(w.message), identity)
    val wrongSecretSameKidCodec = JwsPrincipalCodec
      .make[IO](NonEmptyList.one(SigningKey("k1", Secret(wrongKeyBytes), Instant.EPOCH)), issuer)
      .fold(w => fail(w.message), identity)

    def signWith(
        codec: PrincipalCodec[IO],
        audience: ServiceId,
        issuedAt: Instant,
        expiresAt: Instant,
        digest: RequestDigest
    ): IO[SignedPrincipal] =
      codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("operator"),
          roles = Set(ReaderRole),
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = issuedAt,
          expiresAt = expiresAt,
          audience = audience,
          requestDigest = digest
        )
      )

    def runCase(headerValue: String, expectedReason: String): IO[Unit] =
      withTestkit { (testkit, counter, logger) =>
        val corrId = s"corr-prebody-${expectedReason.replace('_', '-')}"
        val secured = new SecuredRoutes[IO](verifierCodec, Service, counter, logger)
        val interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
          ErrorInterceptor.interceptors[IO](logger)
        for {
          invocations <- Ref.of[IO, Int](0)
          backend = TapirStreamStubInterpreter[IO, Fs2Streams[IO]](
            interceptors,
            StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]])
          )
            .whenServerEndpointsRunLogic(
              List(
                secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo]) { _ => input =>
                  invocations.update(_ + 1).as(input.asRight[KuiError])
                }
              )
            )
            .backend()
          response <- basicRequest
            .post(Uri.unsafeParse(s"http://message$Path"))
            .header(KuiEndpoint.PrincipalHeader, headerValue)
            .header(Correlation.HeaderName, corrId)
            .header("Content-Type", "application/json")
            .body("""{not valid json at all""")
            .response(asStringAlways)
            .send(backend)
          calls <- invocations.get
          rejections <- rejectionCounts(testkit)
          logs <- logger.entries
        } yield {
          assertEquals(
            response.code.code,
            401,
            s"$expectedReason returned ${response.code}: ${response.body}"
          )
          assertEquals(code(response), Some("KUI-UNAUTHENTICATED"))
          assertEquals(messageOf(response), Some("Unauthenticated"))
          assertEquals(response.header(Correlation.HeaderName), Some(corrId))
          assertEquals(calls, 0, s"handler logic must not run for $expectedReason")
          assertEquals(
            rejections,
            Map(expectedReason -> 1L),
            s"expected single rejection for $expectedReason"
          )
          val warns = logs.filter(_.level == "warn")
          assertEquals(warns.size, 1, s"expected single warn log for $expectedReason: $warns")
          assertEquals(warns.head.context.get(MetricNames.Attr.Reason), Some(expectedReason))
        }
      }

    for {
      now <- IO.realTimeInstant
      bodyDigest = bound(Echo("orders"))
      unknownKid <- signWith(unknownKidCodec, Service, now, now.plusSeconds(60L), bodyDigest)
      badSig <- signWith(wrongSecretSameKidCodec, Service, now, now.plusSeconds(60L), bodyDigest)
      wrongAud <- signWith(verifierCodec, ServiceId.unsafe("topic"), now, now.plusSeconds(60L), bodyDigest)
      expired <- signWith(verifierCodec, Service, Instant.EPOCH, Instant.EPOCH.plusSeconds(60L), bodyDigest)
      _ <- runCase("x", "malformed")
      _ <- runCase(unknownKid.value, "unknown_key_id")
      _ <- runCase(badSig.value, "bad_signature")
      _ <- runCase(wrongAud.value, "wrong_audience")
      _ <- runCase(expired.value, "expired")
    } yield ()
  }

  test("withBodyAuthorized rejects forged token before decoding invalid body while valid token gets 400") {
    val reqPath = s"/internal/v1/clusters/${Cluster.value}/topics"

    withTestkit { (testkit, counter, logger) =>
      val secured = new SecuredRoutes[IO](PrincipalCodec.unsigned[IO], Service, counter, logger)
      val interceptors = PrincipalInterceptor.interceptor[IO](logger, counter) ::
        ErrorInterceptor.interceptors[IO](logger)
      val backend = TapirStreamStubInterpreter[IO, Fs2Streams[IO]](
        interceptors,
        StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]])
      )
        .whenServerEndpointsRunLogic(
          List(
            secured.withBodyAuthorized(createTopicEndpoint)(input => SecuredRoutes.bodyBytes(input._2))(
              input => Map("name" -> List(input._2.text))
            ) { _ => input =>
              input._2.asRight[KuiError].pure[IO]
            }
          )
        )
        .backend()

      for {
        validToken <- token(RequestDigests.of("POST", reqPath, SecuredRoutes.bodyBytes(Echo("orders"))))
        forgedResp <- basicRequest
          .post(Uri.unsafeParse(s"http://message$reqPath"))
          .header(KuiEndpoint.PrincipalHeader, "forged-not-json")
          .header("Content-Type", "application/json")
          .body("""{"unexpected": 123}""")
          .response(asStringAlways)
          .send(backend)
        authedInvalidBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$reqPath"))
          .header(KuiEndpoint.PrincipalHeader, validToken.value)
          .header("Content-Type", "application/json")
          .body("""{"unexpected": 123}""")
          .response(asStringAlways)
          .send(backend)
        rejections <- rejectionCounts(testkit)
      } yield {
        assertEquals(forgedResp.code.code, 401)
        assertEquals(code(forgedResp), Some("KUI-UNAUTHENTICATED"))
        assertEquals(authedInvalidBody.code.code, 400)
        assertEquals(code(authedInvalidBody), Some("KUI-VALIDATION"))
        assertEquals(rejections, Map("malformed" -> 1L))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Observability error isolation in PrincipalVerification via SecuredRoutes (ADR-020)
  // -----------------------------------------------------------------------------------------------

  private def throwingSelfAwareLogger(
      failIsDebugEnabled: Boolean,
      throwSynchronously: Boolean
  ): SelfAwareStructuredLogger[IO] =
    new SelfAwareStructuredLogger[IO] {
      private def explode[A](label: String): IO[A] =
        if throwSynchronously then throw new IllegalStateException(s"sync throw: $label")
        else IO.raiseError(new IllegalStateException(s"raised error: $label"))

      def isTraceEnabled: IO[Boolean] = IO.pure(false)
      def isDebugEnabled: IO[Boolean] =
        if failIsDebugEnabled then explode("isDebugEnabled") else IO.pure(true)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = explode("trace")
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = explode("debug")
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = explode("info")
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = explode("warn")
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = explode("error")

      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = explode("trace")
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = explode("debug")
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = explode("info")
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = explode("warn")
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = explode("error")

      def trace(msg: => String): IO[Unit] = explode("trace")
      def debug(msg: => String): IO[Unit] = explode("debug")
      def info(msg: => String): IO[Unit] = explode("info")
      def warn(msg: => String): IO[Unit] = explode("warn")
      def error(msg: => String): IO[Unit] = explode("error")

      def trace(t: Throwable)(msg: => String): IO[Unit] = explode("trace")
      def debug(t: Throwable)(msg: => String): IO[Unit] = explode("debug")
      def info(t: Throwable)(msg: => String): IO[Unit] = explode("info")
      def warn(t: Throwable)(msg: => String): IO[Unit] = explode("warn")
      def error(t: Throwable)(msg: => String): IO[Unit] = explode("error")
    }

  private def stubBackendWithInterceptors(
      endpoints: List[ServerEndpoint[Fs2Streams[IO], IO]],
      logger: StructuredLogger[IO],
      counter: Counter[IO, Long]
  ): StreamBackend[IO, Fs2Streams[IO]] =
    TapirStreamStubInterpreter[IO, Fs2Streams[IO]](
      PrincipalInterceptor.interceptor[IO](logger, counter) :: ErrorInterceptor.interceptors[IO](logger),
      StreamBackendStub[IO, Fs2Streams[IO]](summon[sttp.monad.MonadError[IO]])
    )
      .whenServerEndpointsRunLogic(endpoints)
      .backend()

  test(
    "SecuredRoutes returns uniform 401 KUI-UNAUTHENTICATED when rejection counter or logger fails or throws"
  ) {
    val raisingCounter = KuiTestFailingCounter(IO.raiseError(new IllegalStateException("counter raised")))
    val throwingCounter = KuiTestFailingCounter(throw new IllegalStateException("counter threw"))
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger raised"))
    val syncThrowingLogger = throwingSelfAwareLogger(failIsDebugEnabled = false, throwSynchronously = true)

    withTestkit { (testkit, workingCounter, workingLogger) =>
      def buildBackend(counter: Counter[IO, Long], logger: StructuredLogger[IO]) = {
        val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, logger)
        stubBackendWithInterceptors(
          List(
            secured(topicsEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO]),
            secured.stream(streamEndpoint)(_ =>
              _ =>
                _ => Stream.emits("ok".getBytes(StandardCharsets.UTF_8)).covary[IO].asRight[KuiError].pure[IO]
            ),
            secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo])(_ =>
              input => input.asRight[KuiError].pure[IO]
            )
          ),
          logger,
          counter
        )
      }

      val sent = Echo("orders")
      val readStream = asStream(Fs2Streams[IO])(_.through(fs2.text.utf8.decode).compile.string)

      for {
        expiredGet <- staleToken(RequestDigest.ofRequestLine("GET", "/internal/v1/topics"))
        expiredStream <- staleToken(RequestDigest.ofRequestLine("GET", "/internal/v1/events"))
        expiredBody <- staleToken(bound(sent))
        mismatchedBody <- token(bound(Echo("different")))

        // Case 1: raising counter + working logger -> 401 AND warn still logged across apply/stream/withBody.
        b1 = buildBackend(raisingCounter, workingLogger)
        r1Get <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, expiredGet.value)
          .response(asStringAlways)
          .send(b1)
        r1Stream <- basicRequest
          .get(uri"http://message/internal/v1/events")
          .header(KuiEndpoint.PrincipalHeader, expiredStream.value)
          .response(readStream)
          .send(b1)
        r1PreBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, expiredBody.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(b1)
        r1PostBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, mismatchedBody.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(b1)
        logs1 <- workingLogger.entries

        // Case 2: working counter + failing logger -> 401 AND counter still incremented.
        b2 = buildBackend(workingCounter, failingLogger)
        r2Get <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, expiredGet.value)
          .response(asStringAlways)
          .send(b2)
        r2PostBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, mismatchedBody.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(b2)
        counts2 <- rejectionCounts(testkit)

        // Case 3: synchronously throwing counter + synchronously throwing logger -> still uniform 401.
        b3 = buildBackend(throwingCounter, syncThrowingLogger)
        r3Get <- basicRequest
          .get(uri"http://message/internal/v1/topics")
          .header(KuiEndpoint.PrincipalHeader, expiredGet.value)
          .response(asStringAlways)
          .send(b3)
        r3PreBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, expiredBody.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(b3)
        r3PostBody <- basicRequest
          .post(Uri.unsafeParse(s"http://message$Path"))
          .header(KuiEndpoint.PrincipalHeader, mismatchedBody.value)
          .header("Content-Type", "application/json")
          .body(SecuredRoutes.bodyBytes(sent))
          .response(asStringAlways)
          .send(b3)
      } yield {
        List(r1Get, r1PreBody, r1PostBody, r2Get, r2PostBody, r3Get, r3PreBody, r3PostBody).foreach { resp =>
          assertEquals(resp.code.code, 401, resp.body)
          assertEquals(code(resp), Some("KUI-UNAUTHENTICATED"), resp.body)
          assertEquals(messageOf(resp), Some("Unauthenticated"), resp.body)
        }
        assertEquals(r1Stream.code.code, 401)
        assertEquals(
          r1Stream.body.left.toOption.flatMap(b =>
            parse(b).toOption.flatMap(_.hcursor.get[String]("code").toOption)
          ),
          Some("KUI-UNAUTHENTICATED")
        )
        assertEquals(
          logs1.count(_.level == "warn"),
          4,
          s"warn must still be logged when counter fails: $logs1"
        )
        assertEquals(counts2, Map("expired" -> 1L, "request_mismatch" -> 1L))
      }
    }
  }

  test(
    "SecuredRoutes serves 200 for valid principals when logger.debug or isDebugEnabled fails or throws"
  ) {
    val loggers: List[(String, StructuredLogger[IO])] = List(
      "FailingStructuredLogger" -> new FailingStructuredLogger[IO](new IllegalStateException("debug raised")),
      "SelfAware raising isDebugEnabled" ->
        throwingSelfAwareLogger(failIsDebugEnabled = true, throwSynchronously = false),
      "SelfAware throwing isDebugEnabled" ->
        throwingSelfAwareLogger(failIsDebugEnabled = true, throwSynchronously = true),
      "SelfAware raising debug" ->
        throwingSelfAwareLogger(failIsDebugEnabled = false, throwSynchronously = false),
      "SelfAware throwing debug" ->
        throwingSelfAwareLogger(failIsDebugEnabled = false, throwSynchronously = true)
    )

    val sent = Echo("orders")
    val readStream = asStream(Fs2Streams[IO])(_.through(fs2.text.utf8.decode).compile.string)

    withTestkit { (_, counter, _) =>
      loggers.traverse_ { case (label, badLogger) =>
        val secured = new SecuredRoutes[IO](PrincipalCodec.inProcess[IO], Service, counter, badLogger)
        val backend = stubBackendWithInterceptors(
          List(
            secured(topicsEndpoint)(_ => _ => "ok".asRight[KuiError].pure[IO]),
            secured.stream(streamEndpoint)(_ =>
              _ =>
                _ =>
                  Stream
                    .emits("stream-ok".getBytes(StandardCharsets.UTF_8))
                    .covary[IO]
                    .asRight[KuiError]
                    .pure[IO]
            ),
            secured.withBody(echoEndpoint)(SecuredRoutes.bodyBytes[Echo])(_ =>
              input => input.asRight[KuiError].pure[IO]
            )
          ),
          badLogger,
          counter
        )

        for {
          getTok <- token(RequestDigest.ofRequestLine("GET", "/internal/v1/topics"))
          streamTok <- token(RequestDigest.ofRequestLine("GET", "/internal/v1/events"))
          bodyTok <- token(bound(sent))
          getResp <- basicRequest
            .get(uri"http://message/internal/v1/topics")
            .header(KuiEndpoint.PrincipalHeader, getTok.value)
            .response(asStringAlways)
            .send(backend)
          streamResp <- basicRequest
            .get(uri"http://message/internal/v1/events")
            .header(KuiEndpoint.PrincipalHeader, streamTok.value)
            .response(readStream)
            .send(backend)
          bodyResp <- basicRequest
            .post(Uri.unsafeParse(s"http://message$Path"))
            .header(KuiEndpoint.PrincipalHeader, bodyTok.value)
            .header("Content-Type", "application/json")
            .body(SecuredRoutes.bodyBytes(sent))
            .response(asStringAlways)
            .send(backend)
        } yield {
          assertEquals(getResp.code.code, 200, clue = label)
          assertEquals(getResp.body, "ok", clue = label)
          assertEquals(streamResp.code.code, 200, clue = label)
          assertEquals(streamResp.body, Right("stream-ok"), clue = label)
          assertEquals(bodyResp.code.code, 200, clue = label)
        }
      }
    }
  }
}
