package kui.message.api

import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Ref
import io.circe.parser.decode
import io.circe.syntax.*
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.message.DecodedPayloadDto
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard, SecuredRoutes}
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, FieldError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, RoleName, Secret, UserName}
import kui.message.application.FilterUseCase
import kui.message.contract.{
  FilterIdDto,
  FilterRegistrationDto,
  FilterTestDto,
  FilterTestResultDto,
  MessageDto
}
import kui.message.domain.ports.{FilterSample, FilterVerdict}
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.{ClusterFlags, RbacPolicy, Role}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class FilterRoutesSuite extends KuiIOSuite {

  private val registerPath = "/internal/v1/clusters/local/messages/filters"
  private val path = "/internal/v1/clusters/local/messages/filters/test"

  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

  private def messageAt(timestamp: Instant): MessageDto =
    MessageDto(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(1L),
      timestamp = timestamp,
      timestampType = MessageDto.TimestampType.CreateTime,
      key = DecodedPayloadDto("k", DecodedPayloadDto.Kind.Text, "String", Map.empty),
      value = DecodedPayloadDto("""{"ok":true}""", DecodedPayloadDto.Kind.Json, "Json", Map.empty),
      headers = Map.empty,
      keySize = 1,
      valueSize = 11,
      headersSize = 0,
      deserializeErrors = Nil
    )

  private def sendRawTimestamp(
      rawTimestamp: String,
      recorded: Ref[IO, List[FilterSample]]
  ): IO[Response[String]] =
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      filters = new FilterUseCase[IO] {
        def register(cluster: ClusterId, source: String): IO[Either[KuiError, String]] =
          IO.raiseError(new AssertionError("register should not be called"))
        def test(
            cluster: ClusterId,
            source: String,
            record: FilterSample
        ): IO[Either[KuiError, FilterVerdict]] =
          recorded.update(_ :+ record).as(Right(FilterVerdict.Matched))
      }
      secured = MessageApi.Securing[IO](codec, rejections, logger, RbacGuard.allowAll[IO])
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(FilterRoutes[IO](filters, secured))
        .backend()
      base = FilterTestDto("record.value.ok == true", messageAt(Instant.EPOCH))
      bodyJson = base.asJson.hcursor
        .downField("record")
        .downField("timestamp")
        .withFocus(_ => rawTimestamp.asJson)
        .top
        .getOrElse(fail("failed to rewrite timestamp"))
      body = bodyJson.noSpaces
      decoded = bodyJson
        .as[FilterTestDto]
        .fold(err => fail(s"expected valid FilterTestDto JSON for $rawTimestamp: $err"), identity)
      now <- IO.realTimeInstant
      signed <- codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60),
          audience = MessageApi.Id,
          requestDigest = RequestDigests.of("POST", path, SecuredRoutes.bodyBytes(decoded))
        )
      )
      response <- basicRequest
        .post(uri"${s"http://message$path"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .contentType("application/json")
        .body(body)
        .response(asStringAlways)
        .send(backend)
    } yield response

  test(
    "out-of-epoch-ms sample timestamp returns 400 validation error naming record.timestamp instead of 500"
  ) {
    val overflow = Instant.ofEpochSecond(Long.MaxValue / 1000L + 1L)
    val underflow = Instant.ofEpochSecond(Long.MinValue / 1000L - 1L)
    val maxYear = Instant.parse("+999999999-12-31T23:59:59Z")
    val minYear = Instant.parse("-999999999-01-01T00:00:00Z")

    List(overflow, underflow, maxYear, minYear).foldLeft(IO.unit) { (acc, badTimestamp) =>
      acc >> (for {
        recorded <- Ref.of[IO, List[FilterSample]](Nil)
        response <- sendRawTimestamp(badTimestamp.toString, recorded)
        seen <- recorded.get
      } yield {
        assertEquals(response.code.code, 400, s"for timestamp=$badTimestamp: ${response.body}")
        val envelope = decode[ErrorEnvelope](response.body).fold(
          err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
          identity
        )
        assertEquals(envelope.code, ErrorCode.Validation.wire)
        assertEquals(envelope.details.flatMap(_.field), List("record.timestamp"))
        assertEquals(seen, Nil)
      })
    }
  }

  test("in-range sample timestamp passes epoch milliseconds to FilterUseCase and returns 200") {
    val timestamp = Instant.parse("2026-09-06T10:00:00.123Z")
    for {
      recorded <- Ref.of[IO, List[FilterSample]](Nil)
      response <- sendRawTimestamp(timestamp.toString, recorded)
      seen <- recorded.get
    } yield {
      assertEquals(response.code.code, 200, response.body)
      assertEquals(
        decode[FilterTestResultDto](response.body),
        Right(FilterTestResultDto(matched = true, None))
      )
      assertEquals(seen.map(_.timestampMs), List(timestamp.toEpochMilli))
    }
  }

  private def backendWith(
      filters: FilterUseCase[IO],
      rbac: Option[RbacPolicy] = None
  ): IO[Backend[IO]] =
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      guard = rbac.fold(RbacGuard.allowAll[IO])(policy =>
        RbacGuard.fromPolicy[IO](policy, _ => ClusterFlags.Writable, logger)
      )
      secured = MessageApi.Securing[IO](codec, rejections, logger, guard)
    } yield TapirStubInterpreter(interceptors, BackendStub[IO](summon))
      .whenServerEndpointsRunLogic(FilterRoutes[IO](filters, secured))
      .backend()

  private def signedPost(
      backend: Backend[IO],
      targetPath: String,
      signedBody: Array[Byte],
      sentBody: String,
      roles: Set[RoleName] = Set.empty
  ): IO[Response[String]] =
    for {
      now <- IO.realTimeInstant
      signed <- codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60),
          audience = MessageApi.Id,
          requestDigest = RequestDigests.of("POST", targetPath, signedBody)
        )
      )
      response <- basicRequest
        .post(uri"${s"http://message$targetPath"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .contentType("application/json")
        .body(sentBody)
        .response(asStringAlways)
        .send(backend)
    } yield response

  test("testRoute maps DidNotMatch and Failed verdicts to their exact wire DTOs") {
    val cases: List[(FilterVerdict, FilterTestResultDto)] = List(
      FilterVerdict.DidNotMatch -> FilterTestResultDto(matched = false, error = None),
      FilterVerdict.Failed("no such field 'status'") ->
        FilterTestResultDto(matched = false, error = Some("no such field 'status'"))
    )

    val dto = FilterTestDto("record.value.status == 'PAID'", messageAt(Instant.parse("2026-09-06T10:00:00Z")))

    cases.foldLeft(IO.unit) { case (acc, (verdict, expected)) =>
      acc >> (for {
        filters = new FilterUseCase[IO] {
          def register(cluster: ClusterId, source: String) =
            IO.raiseError(new AssertionError("register should not be called"))
          def test(cluster: ClusterId, source: String, record: FilterSample) =
            IO.pure(Right(verdict))
        }
        backend <- backendWith(filters)
        resp <- signedPost(backend, path, SecuredRoutes.bodyBytes(dto), dto.asJson.noSpaces)
      } yield {
        assertEquals(resp.code.code, 200, resp.body)
        assertEquals(decode[FilterTestResultDto](resp.body), Right(expected))
      })
    }
  }

  test("registerRoute forwards cluster and expression source and returns 200 FilterIdDto") {
    val dto = FilterRegistrationDto("record.partition == 0", Some("partition-zero"))

    for {
      seen <- Ref.of[IO, List[(ClusterId, String)]](Nil)
      filters = new FilterUseCase[IO] {
        def register(cluster: ClusterId, source: String): IO[Either[KuiError, String]] =
          seen.update(_ :+ (cluster, source)).as(Right("0123456789abcdef"))
        def test(cluster: ClusterId, source: String, record: FilterSample) =
          IO.raiseError(new AssertionError("test should not be called"))
      }
      backend <- backendWith(filters)
      resp <- signedPost(backend, registerPath, SecuredRoutes.bodyBytes(dto), dto.asJson.noSpaces)
      calls <- seen.get
    } yield {
      assertEquals(resp.code.code, 200, resp.body)
      assertEquals(decode[FilterIdDto](resp.body), Right(FilterIdDto("0123456789abcdef")))
      assertEquals(calls, List((ClusterId.unsafe("local"), "record.partition == 0")))
    }
  }

  test("registerRoute surfaces compile errors, rejects tampered body with 401, and enforces RBAC 403") {
    val compileError = ApplicationError.Refused(ErrorCode.FilterCompile, "line 1: syntax error")
    val dto = FilterRegistrationDto("record.value.==", None)
    val tampered = FilterRegistrationDto("record.value.ok == true", None)
    val otherClusterRole = RoleName.unsafe("staging-only")
    val rbacPolicy = RbacPolicy(
      roles = List(Role(otherClusterRole, Set(ClusterId.unsafe("staging")), Nil, Nil)),
      defaultRole = None
    )

    for {
      calls <- Ref.of[IO, Int](0)
      filters = new FilterUseCase[IO] {
        def register(cluster: ClusterId, source: String): IO[Either[KuiError, String]] =
          calls.update(_ + 1).as(Left(compileError))
        def test(cluster: ClusterId, source: String, record: FilterSample) =
          IO.raiseError(new AssertionError("test should not be called"))
      }
      openBackend <- backendWith(filters)
      compileResp <- signedPost(openBackend, registerPath, SecuredRoutes.bodyBytes(dto), dto.asJson.noSpaces)
      tamperedResp <- signedPost(
        openBackend,
        registerPath,
        SecuredRoutes.bodyBytes(dto),
        tampered.asJson.noSpaces
      )
      restrictedBackend <- backendWith(filters, rbac = Some(rbacPolicy))
      forbiddenResp <- signedPost(
        restrictedBackend,
        registerPath,
        SecuredRoutes.bodyBytes(dto),
        dto.asJson.noSpaces,
        roles = Set(otherClusterRole)
      )
      totalCalls <- calls.get
    } yield {
      assertEquals(compileResp.code.code, compileError.code.httpStatus, compileResp.body)
      assertEquals(decode[ErrorEnvelope](compileResp.body).map(_.code), Right(ErrorCode.FilterCompile.wire))
      assertEquals(tamperedResp.code.code, 401, tamperedResp.body)
      assertEquals(forbiddenResp.code.code, 403, forbiddenResp.body)
      assertEquals(decode[ErrorEnvelope](forbiddenResp.body).map(_.code), Right(ErrorCode.Forbidden.wire))
      assertEquals(totalCalls, 1)
    }
  }

  test(
    "normalizeWireFields remaps filterSource to source on Invalid, FilterCompile, and InvariantViolation"
  ) {
    val invalid = ApplicationError.Invalid(
      "too large",
      List(FieldError.of("filterSource", "at most 8192 bytes"), FieldError.of("other", "unchanged"))
    )
    val compile = ApplicationError.FilterCompile(
      "syntax error",
      List(FieldError.of("filterSource", "line 1, column 10"))
    )
    val invariant = DomainError.InvariantViolation(
      "bad expression",
      List(FieldError.of("filterSource", "non-empty"))
    )
    val untouched = ApplicationError.NotFound("cluster", "ghost", ErrorCode.ClusterNotFound)

    assertEquals(
      FilterRoutes.normalizeWireFields(invalid).details,
      List(FieldError.of("source", "at most 8192 bytes"), FieldError.of("other", "unchanged"))
    )
    assertEquals(
      FilterRoutes.normalizeWireFields(compile).details,
      List(FieldError.of("source", "line 1, column 10"))
    )
    assertEquals(
      FilterRoutes.normalizeWireFields(invariant).details,
      List(FieldError.of("source", "non-empty"))
    )
    assertEquals(FilterRoutes.normalizeWireFields(untouched), untouched)
  }

  test("registerRoute and testRoute emit JSON body field 'source' instead of internal 'filterSource'") {
    val compileErr = ApplicationError.FilterCompile(
      "syntax error",
      List(FieldError.of("filterSource", "line 1, column 14: syntax error"))
    )
    val guardrailErr = ApplicationError.Invalid(
      "too long",
      List(FieldError.of("filterSource", "at most 8192 bytes"))
    )
    val regDto = FilterRegistrationDto("record.value.==", None)
    val testDto = FilterTestDto("record.value.==", messageAt(Instant.parse("2026-09-06T10:00:00Z")))

    val filters = new FilterUseCase[IO] {
      def register(cluster: ClusterId, source: String): IO[Either[KuiError, String]] =
        IO.pure(Left(compileErr))
      def test(
          cluster: ClusterId,
          source: String,
          record: FilterSample
      ): IO[Either[KuiError, FilterVerdict]] =
        IO.pure(Left(guardrailErr))
    }

    for {
      backend <- backendWith(filters)
      regResp <- signedPost(backend, registerPath, SecuredRoutes.bodyBytes(regDto), regDto.asJson.noSpaces)
      testResp <- signedPost(backend, path, SecuredRoutes.bodyBytes(testDto), testDto.asJson.noSpaces)
    } yield {
      assertEquals(regResp.code.code, 400, regResp.body)
      val regEnv = decode[ErrorEnvelope](regResp.body)
        .fold(err => fail(s"expected ErrorEnvelope JSON: $err"), identity)
      assertEquals(regEnv.code, ErrorCode.FilterCompile.wire)
      assertEquals(regEnv.details.flatMap(_.field), List("source"))

      assertEquals(testResp.code.code, 400, testResp.body)
      val testEnv = decode[ErrorEnvelope](testResp.body)
        .fold(err => fail(s"expected ErrorEnvelope JSON: $err"), identity)
      assertEquals(testEnv.code, ErrorCode.Validation.wire)
      assertEquals(testEnv.details.flatMap(_.field), List("source"))
    }
  }
}
