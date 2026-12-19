package kui.message.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.decode
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.Tracer
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.contracts.message.DecodedPayloadDto
import kui.contracts.sse.SseEventName
import kui.contracts.{ErrorEnvelope, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.Sse
import kui.kernel.browse.{Direction, PollBudget, SeekMode}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.serde.{PayloadKind, SerdeName, SerdeUse, Target}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName, UserName}
import kui.message.application.cursor.CursorCodec
import kui.message.application.{BrowseEnd, BrowseEvent, BrowseUseCase, RawRecord, RecordMasking, RecordSource}
import kui.message.domain.ports.{BrowseCluster, ClusterProfileSource, FilterSource, SerdeChoice, SerdeSource}
import kui.message.domain.{BrowseLimits, BrowseRequest, Decoded, TimestampType}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class MessageRoutesSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("local")
  private val topic = TopicName.unsafe("orders")
  private val basePath = "/internal/v1/clusters/local/topics/orders/messages/stream"

  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

  private val unusedBrowse: BrowseUseCase[IO] = new BrowseUseCase[IO] {
    def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
      Stream.raiseError[IO](new AssertionError("browse should not be invoked on query validation failure"))

    def resume(
        cluster: ClusterId,
        topic: TopicName,
        cursor: String,
        stringFilter: Option[String],
        limits: BrowseLimits,
        filterSource: Option[String]
    ): IO[Either[KuiError, BrowseRequest]] =
      IO.raiseError(new AssertionError("resume should not be invoked"))
  }

  /** The browse route over `browse`, served by Tapir's stub interpreter with the service's own interceptors.
    */
  private def backendFor(
      browse: BrowseUseCase[IO],
      logger: FakeStructuredLogger[IO]
  ): IO[StreamBackend[IO, Fs2Streams[IO]]] =
    for {
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      routes = MessageRoutes[IO](
        browse = browse,
        principals = codec,
        rejections = rejections,
        logger = logger,
        telemetry = Telemetry.noop[IO],
        guard = RbacGuard.allowAll[IO]
      )
    } yield TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
      .whenServerEndpointsRunLogic(routes)
      .backend()

  /** A signed principal for one `GET` of `pathWithQuery`, as the gateway would attach it. */
  private def principalFor(pathWithQuery: String): IO[String] =
    for {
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
          requestDigest = RequestDigests.of("GET", pathWithQuery, Array.emptyByteArray)
        )
      )
    } yield signed.value

  private def requestStream(query: String): IO[Response[String]] =
    for {
      logger <- FakeStructuredLogger[IO]
      backend <- backendFor(unusedBrowse, logger)
      pathWithQuery = if query.isEmpty then basePath else s"$basePath?$query"
      principal <- principalFor(pathWithQuery)
      response <- basicRequest
        .get(uri"${s"http://message$pathWithQuery"}")
        .header(KuiEndpoint.PrincipalHeader, principal)
        .response(asStringAlways)
        .send(backend)
    } yield response

  test("a browse that fails mid-stream ends with one error event and one ERROR log entry under its id") {
    // The event's correlation id is the only thing a user can hand to an operator, and it led nowhere: the
    // non-logging `withErrorEvent` sent the fixed envelope and dropped the cause on the floor.
    val correlation = "corr-message-browse-err-1"
    val secret = "sasl.jaas.config=secret-123"
    val failing: BrowseUseCase[IO] = new BrowseUseCase[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
        Stream.emit(BrowseEvent.Phase("seeking")) ++
          Stream.raiseError[IO](new IllegalStateException(s"the consumer poll failed: $secret"))

      def resume(
          cluster: ClusterId,
          topic: TopicName,
          cursor: String,
          stringFilter: Option[String],
          limits: BrowseLimits,
          filterSource: Option[String]
      ): IO[Either[KuiError, BrowseRequest]] =
        IO.raiseError(new AssertionError("resume should not be invoked"))
    }

    for {
      logger <- FakeStructuredLogger[IO]
      backend <- backendFor(failing, logger)
      principal <- principalFor(basePath)
      response <- basicRequest
        .get(uri"${s"http://message$basePath"}")
        .header(KuiEndpoint.PrincipalHeader, principal)
        .header(Correlation.HeaderName, correlation)
        .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
        .send(backend)
      wire <- response.body.through(fs2.text.utf8.decode).compile.string
      logged <- logger.entries
    } yield {
      assertEquals(response.code.code, 200, wire)
      assert(clue(wire).contains("event: error\n"))
      assert(wire.contains(ErrorCode.Internal.wire), wire)
      assert(wire.contains(correlation), wire)
      assert(!wire.contains(secret), s"the cause reached the wire: $wire")

      val failures = logged.filter(entry =>
        entry.level == "error" && entry.context.get(ContextKeys.CorrelationId).contains(correlation)
      )
      assertEquals(failures.size, 1, logged.mkString("\n"))
      assertEquals(failures.head.context.get(MetricNames.Attr.Stream), Some(MessageRoutes.StreamName))
      assertEquals(failures.head.context.get("error.code"), Some(ErrorCode.Internal.wire))
      assert(failures.head.throwable.exists(_.getMessage.contains(secret)), "the cause must reach the log")
    }
  }

  test("blank optional seekTo returns 400 naming empty value rather than claiming seekTo is required") {
    requestStream("seekTo=").map { response =>
      assertEquals(response.code.code, 400, response.body)
      val envelope = decode[ErrorEnvelope](response.body).fold(
        err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
        identity
      )
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      val details = (envelope.message :: envelope.details.flatMap(_.restrictions)).mkString(" ")
      assert(!details.contains("is required"), s"optional seekTo must not be reported as required: $details")
      assert(details.contains("empty"), s"expected error to mention empty value: $details")
    }
  }

  test("mixed blank partition segment returns 400 validation error") {
    requestStream("partition=0,,3").map { response =>
      assertEquals(response.code.code, 400, response.body)
      val envelope = decode[ErrorEnvelope](response.body).fold(
        err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
        identity
      )
      assertEquals(envelope.code, ErrorCode.Validation.wire)
    }
  }

  test("BrowseUseCase to MessageMapping preserves zero-byte empty strings separately from tombstones") {
    val tombstone = RawRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(0L),
      timestamp = Instant.parse("2026-09-06T10:00:00Z"),
      timestampType = TimestampType.CreateTime,
      key = Some("k-1".getBytes(StandardCharsets.UTF_8)),
      value = None,
      headers = Nil,
      keySize = 3,
      valueSize = 0,
      headersSize = 0
    )
    val emptyPayload = RawRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(1L),
      timestamp = Instant.parse("2026-09-06T10:00:01Z"),
      timestampType = TimestampType.CreateTime,
      key = Some(Array.emptyByteArray),
      value = Some(Array.emptyByteArray),
      headers = Nil,
      keySize = 0,
      valueSize = 0,
      headersSize = 0
    )

    val clusters: ClusterProfileSource[IO] =
      _ => IO.pure(Right(BrowseCluster(cluster, "Local", readOnly = false, Instant.EPOCH, false)))

    val serdes: SerdeSource[IO] = new SerdeSource[IO] {
      def decode(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          bytes: Option[Array[Byte]]
      ): IO[(Decoded, Option[String])] =
        IO.pure(
          bytes match {
            case None => (Decoded.absent(SerdeName.String), None)
            case Some(raw) =>
              (
                Decoded(
                  new String(raw, StandardCharsets.UTF_8),
                  PayloadKind.Text,
                  SerdeName.String,
                  Map.empty
                ),
                None
              )
          }
        )

      def serialize(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          properties: Map[String, String],
          text: Option[String]
      ): IO[Either[KuiError, Option[Array[Byte]]]] = IO.pure(Right(None))

      def choices(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          use: SerdeUse
      ): IO[Either[KuiError, List[SerdeChoice]]] = IO.pure(Right(Nil))
    }

    val recordSource: RecordSource[IO] = new RecordSource[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
        Stream.emits(List(tombstone.asRight[KuiError], emptyPayload.asRight[KuiError]))

      def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
        IO.pure(Right(Map(PartitionId.unsafe(0) -> Offset.unsafe(0L))))
    }

    val useCase = BrowseUseCase.make[IO](
      clusters = clusters,
      serdes = serdes,
      source = recordSource,
      cursors = CursorCodec.hmacSha256[IO](Secret("test-key".getBytes(StandardCharsets.UTF_8))),
      filters = FilterSource.unsupported[IO],
      masking = RecordMasking.none[IO]
    )

    val browseRequest = BrowseRequest
      .of(
        cluster = cluster,
        topic = topic,
        seek = SeekMode.Beginning,
        direction = Some(Direction.Forward),
        partitions = None,
        limit = Some(10),
        isolation = None,
        keySerde = None,
        valueSerde = None,
        stringFilter = None,
        filter = None,
        live = false
      )
      .getOrElse(fail("valid browse request"))

    useCase
      .browse(browseRequest, PollBudget.unsafe(100, 1L << 20, 30.seconds))
      .compile
      .toList
      .map { events =>
        val dtos = events.collect { case BrowseEvent.Record(record) => MessageMapping.message(record) }
        assertEquals(dtos.size, 2)

        assertEquals(dtos(0).key.kind, DecodedPayloadDto.Kind.Text)
        assertEquals(dtos(0).key.text, "k-1")
        assertEquals(dtos(0).value.kind, DecodedPayloadDto.Kind.Absent)
        assertEquals(dtos(0).valueSize, 0)

        assertEquals(dtos(1).key.kind, DecodedPayloadDto.Kind.Text)
        assertEquals(dtos(1).key.text, "")
        assertEquals(dtos(1).keySize, 0)
        assertEquals(dtos(1).value.kind, DecodedPayloadDto.Kind.Text)
        assertEquals(dtos(1).value.text, "")
        assertEquals(dtos(1).valueSize, 0)
      }
  }

  test("MessageRoutes reuses pre-allocated Sse.Instruments across multiple browse requests") {
    val quickBrowse: BrowseUseCase[IO] = new BrowseUseCase[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
        Stream.emits(
          List(
            BrowseEvent.Phase("reading"),
            BrowseEvent.Finished(BrowseEnd.Exhausted, None)
          )
        )

      def resume(
          cluster: ClusterId,
          topic: TopicName,
          cursor: String,
          stringFilter: Option[String],
          limits: BrowseLimits,
          filterSource: Option[String]
      ): IO[Either[KuiError, BrowseRequest]] =
        IO.raiseError(new AssertionError("resume should not be invoked"))
    }

    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        streamMeterLookups <- Ref.of[IO, Int](0)
        telemetry = new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = testkit.tracerProvider.get(name)
          def meter(name: String): IO[Meter[IO]] =
            IO.whenA(name == "kui.stream")(streamMeterLookups.update(_ + 1)) *>
              testkit.meterProvider.get(name)
        }
        logger <- FakeStructuredLogger[IO]
        meter <- telemetry.meter(MessageRoutes.StreamName)
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        interceptors <- MessageApi.interceptors[IO](telemetry, rejections, logger)
        instruments <- Sse.instruments[IO](telemetry, MessageRoutes.StreamName)
        routes = MessageRoutes[IO](
          browse = quickBrowse,
          principals = codec,
          rejections = rejections,
          logger = logger,
          instruments = instruments,
          guard = RbacGuard.allowAll[IO]
        )
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()
        principal <- principalFor(basePath)
        runOnce = basicRequest
          .get(uri"${s"http://message$basePath"}")
          .header(KuiEndpoint.PrincipalHeader, principal)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
          .flatMap(_.body.through(fs2.text.utf8.decode).compile.string)
        first <- runOnce
        second <- runOnce
        third <- runOnce
        lookups <- streamMeterLookups.get
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(lookups, 1, clue = "kui.stream meter must be fetched once at startup, not per request")
        List(first, second, third).foreach { wire =>
          assert(wire.contains(s"event: ${SseEventName.Phase}\n"), wire)
          assert(wire.contains(s"event: ${SseEventName.Done}\n"), wire)
        }
        val eventCounts = metrics
          .filter(_.getName == MetricNames.StreamEvents)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map { point =>
            val attrs = point.getAttributes.asMap.asScala.map((k, v) => k.getKey -> v.toString).toMap
            attrs.getOrElse(MetricNames.Attr.Event, "") -> point.getValue
          }
          .toMap
        assertEquals(eventCounts.get(SseEventName.Phase), Some(3L))
        assertEquals(eventCounts.get(SseEventName.Done), Some(3L))
      }
    }
  }
}
