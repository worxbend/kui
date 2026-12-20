package kui.message.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Ref
import fs2.Stream
import io.circe.parser.decode
import io.circe.syntax.*
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.kernel.browse.PollBudget
import kui.kernel.error.{ApplicationError, ErrorCode}
import kui.kernel.serde.{PayloadKind, SerdeName}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName, UserName}
import kui.message.application.{TrackEvent, TrackUseCase}
import kui.message.contract.{TrackMatchDto, TrackQueryDto, TrackResultDto}
import kui.message.domain.{Decoded, DecodedRecord, TimestampType, TrackHit, TrackQuery}
import kui.observability.Telemetry
import kui.security.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class TrackRoutesSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val path: String = s"/internal/v1/clusters/${cluster.value}/messages/track"

  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

  private def decodedRecord(offset: Long, value: String): DecodedRecord =
    DecodedRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(offset),
      timestamp = Instant.EPOCH.plusSeconds(offset),
      timestampType = TimestampType.CreateTime,
      key = Decoded.absent(SerdeName.String),
      value = Decoded(value, PayloadKind.Text, SerdeName.String, Map.empty),
      headers = Nil,
      keySize = 0,
      valueSize = value.length,
      headersSize = 0,
      decodeErrors = Nil
    )

  private def postTrack(
      track: TrackUseCase[IO],
      topics: List[String],
      windowSeconds: Long = 300L
  ): IO[Response[String]] =
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      secured = MessageApi.Securing[IO](codec, rejections, logger, RbacGuard.allowAll[IO])
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(TrackRoutes[IO](track, secured))
        .backend()
      now <- IO.realTimeInstant
      dto = TrackQueryDto(
        topics = topics.map(TopicName.unsafe),
        `match` = TrackMatchDto(
          source = TrackMatchDto.Source.Value,
          header = None,
          operator = TrackMatchDto.Operator.Contains,
          value = "order-42"
        ),
        from = now.minusSeconds(windowSeconds),
        to = now,
        limit = Some(10)
      )
      body = dto.asJson.noSpaces
      signed <- codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60),
          audience = MessageApi.Id,
          requestDigest = RequestDigests.of("POST", path, body.getBytes(StandardCharsets.UTF_8))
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

  test("TrackRoutes stops pulling subsequent topics immediately after an early TrackEvent.Failed") {
    val firstTopic = TopicName.unsafe("orders.a")
    val secondTopic = TopicName.unsafe("orders.b")
    val thirdTopic = TopicName.unsafe("orders.c")
    val boom = ApplicationError.NotFound("topic", firstTopic.value, ErrorCode.TopicNotFound)

    for {
      pulledTopics <- Ref.of[IO, List[TopicName]](Nil)
      track = new TrackUseCase[IO] {
        def track(query: TrackQuery, budget: PollBudget): Stream[IO, TrackEvent] =
          Stream.emits(query.topics.toList).flatMap { topic =>
            Stream.eval(pulledTopics.update(_ :+ topic)) >> (
              if topic == firstTopic then
                Stream.emits(
                  List(
                    TrackEvent.Hit(TrackHit(firstTopic, decodedRecord(0L, "order-42"))),
                    TrackEvent.Scanned(firstTopic, read = 500L, matched = 1L),
                    TrackEvent.Failed(boom)
                  )
                )
              else Stream.emit(TrackEvent.Hit(TrackHit(topic, decodedRecord(1L, "order-42"))))
            )
          }
      }
      response <- postTrack(track, List(firstTopic.value, secondTopic.value, thirdTopic.value))
      pulled <- pulledTopics.get
    } yield {
      assertEquals(pulled, List(firstTopic), s"later topics must not be pulled after Failed: $pulled")
      assertEquals(response.code.code, boom.code.httpStatus, response.body)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, boom.code.wire)
      assertEquals(envelope.message, boom.message)
    }
  }

  test("TrackRoutes preserves hit order, drops Scanned events, and reports Finished counts") {
    val topicA = TopicName.unsafe("orders.a")
    val topicB = TopicName.unsafe("orders.b")
    val track = new TrackUseCase[IO] {
      def track(query: TrackQuery, budget: PollBudget): Stream[IO, TrackEvent] =
        Stream.emits(
          List(
            TrackEvent.Scanned(topicA, read = 500L, matched = 0L),
            TrackEvent.Hit(TrackHit(topicA, decodedRecord(1L, "order-42-first"))),
            TrackEvent.Scanned(topicB, read = 1000L, matched = 1L),
            TrackEvent.Hit(TrackHit(topicB, decodedRecord(2L, "order-42-second"))),
            TrackEvent.Finished(read = 1234L, matched = 2L, truncated = true)
          )
        )
    }

    postTrack(track, List(topicA.value, topicB.value)).map { response =>
      assertEquals(response.code.code, 200, response.body)
      val result = decode[TrackResultDto](response.body).toOption.get
      assertEquals(
        result.hits.map(h => (h.topic, h.record.offset.value, h.record.value.text)),
        List((topicA, 1L, "order-42-first"), (topicB, 2L, "order-42-second"))
      )
      assertEquals(result.scanned, 1234L)
      assertEquals(result.matched, 2L)
      assertEquals(result.truncated, true)
    }
  }

  test(
    "TrackRoutes.collect keeps the first Failed or first Finished and falls back when Finished is absent"
  ) {
    val topic = TopicName.unsafe("orders.a")
    val hit1 = TrackEvent.Hit(TrackHit(topic, decodedRecord(1L, "one")))
    val hit2 = TrackEvent.Hit(TrackHit(topic, decodedRecord(2L, "two")))
    val firstErr = ApplicationError.NotFound("topic", "orders.a", ErrorCode.TopicNotFound)
    val secondErr = ApplicationError.Refused(ErrorCode.InvalidState, "later error")

    assertEquals(
      TrackRoutes.collect(List(hit1, TrackEvent.Failed(firstErr), hit2, TrackEvent.Failed(secondErr))),
      Left(firstErr)
    )

    val withoutFinished = TrackRoutes.collect(List(hit1, TrackEvent.Scanned(topic, 50L, 1L), hit2))
    assertEquals(withoutFinished.map(_.hits.map(_.record.offset.value)), Right(List(1L, 2L)))
    assertEquals(withoutFinished.map(r => (r.scanned, r.matched, r.truncated)), Right((0L, 2L, false)))

    val twoFinished = TrackRoutes.collect(
      List(
        hit1,
        TrackEvent.Finished(read = 10L, matched = 1L, truncated = true),
        TrackEvent.Finished(read = 99L, matched = 9L, truncated = false)
      )
    )
    assertEquals(twoFinished.map(r => (r.scanned, r.matched, r.truncated)), Right((10L, 1L, true)))
  }

  test("TrackRoutes maps domain 'until' validation failures to HTTP wire field 'to'") {
    val unusedTrack = new TrackUseCase[IO] {
      def track(query: TrackQuery, budget: PollBudget): Stream[IO, TrackEvent] =
        Stream.raiseError[IO](new AssertionError("track should not be invoked on validation failure"))
    }
    val eightDaysSeconds = 8L * 24L * 3600L

    for {
      zeroWidth <- postTrack(unusedTrack, List("orders"), windowSeconds = 0L)
      tooWide <- postTrack(unusedTrack, List("orders"), windowSeconds = eightDaysSeconds)
    } yield List(zeroWidth, tooWide).foreach { response =>
      assertEquals(response.code.code, 400, response.body)
      val envelope = decode[ErrorEnvelope](response.body).fold(
        err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
        identity
      )
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      assertEquals(envelope.details.flatMap(_.field), List("to"))
    }
  }
}
