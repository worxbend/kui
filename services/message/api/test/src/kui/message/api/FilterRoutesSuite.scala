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
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, UserName}
import kui.message.application.FilterUseCase
import kui.message.contract.{FilterTestDto, FilterTestResultDto, MessageDto}
import kui.message.domain.ports.{FilterSample, FilterVerdict}
import kui.observability.Telemetry
import kui.security.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class FilterRoutesSuite extends KuiIOSuite {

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
}
