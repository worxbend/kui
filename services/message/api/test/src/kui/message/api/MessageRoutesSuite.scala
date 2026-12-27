package kui.message.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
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
import kui.http.principal.{PrincipalVerification, RbacGuard, SecuredRoutes}
import kui.http.sse.{Sse, SseConfig}
import kui.kernel.browse.{Direction, PollBudget, SeekMode}
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.serde.{PayloadKind, SerdeName, SerdeUse, Target}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName, UserName}
import kui.message.application.cursor.CursorCodec
import kui.message.application.{BrowseEnd, BrowseEvent, BrowseUseCase, RawRecord, RecordMasking, RecordSource}
import kui.message.contract.MessageEndpoints
import kui.message.domain.ports.{BrowseCluster, ClusterProfileSource, FilterSource, SerdeChoice, SerdeSource}
import kui.message.domain.{BrowseLimits, BrowseRequest, Decoded, FilterRef, TimestampType}
import kui.observability.{ContextKeys, Correlation, MetricNames, Telemetry}
import kui.security.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FakeStructuredLogger, LogEntry}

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
      logger: FakeStructuredLogger[IO],
      sse: SseConfig = SseConfig.default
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
        guard = RbacGuard.allowAll[IO],
        sse = sse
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
          requestDigest = SecuredRoutes.requestDigest("GET", pathWithQuery)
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

  test("non-canonical seekTo and partition integers return 400 KUI-VALIDATION end to end") {
    List(
      "seekTo=offset::-0",
      "seekTo=offset::+10",
      "seekTo=timestamp::-0",
      "seekTo=00::1",
      "partition=-0",
      "partition=00",
      "partition=01",
      "partition=%D9%A0" // UTF-8 encoding of Arabic-Indic digit zero (U+0660)
    ).traverse_ { query =>
      requestStream(query).map { response =>
        assertEquals(response.code.code, 400, s"query '$query': ${response.body}")
        val envelope = decode[ErrorEnvelope](response.body).fold(
          err => fail(s"expected ErrorEnvelope JSON for '$query', got ${response.body}: $err"),
          identity
        )
        assertEquals(envelope.code, ErrorCode.Validation.wire, s"query '$query'")
      }
    }
  }

  test(
    "cursor resume validates filterId format and reconciles it against the cursor before opening a stream"
  ) {
    val filterA = "0123456789abcdef"
    val filterB = "fedcba9876543210"

    def resumedRequest(filterId: Option[String]): BrowseRequest =
      BrowseRequest
        .of(
          cluster = cluster,
          topic = topic,
          seek = SeekMode.AtOffsets(Map(PartitionId.unsafe(0) -> Offset.unsafe(5L))),
          direction = Some(Direction.Forward),
          partitions = Some(Set(PartitionId.unsafe(0))),
          limit = Some(10),
          isolation = None,
          keySerde = None,
          valueSerde = None,
          stringFilter = None,
          filter = filterId.map(id => FilterRef.of(id, None).getOrElse(fail(s"invalid id $id"))),
          live = false
        )
        .getOrElse(fail("valid resumed request"))

    def runWith(
        cursorFilter: Option[String],
        query: String
    ): IO[(Response[String], Int, Int)] =
      for {
        resumeCalls <- Ref.of[IO, Int](0)
        browseCalls <- Ref.of[IO, Int](0)
        useCase = new BrowseUseCase[IO] {
          def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
            Stream.eval(browseCalls.update(_ + 1)) >>
              Stream.emit(BrowseEvent.Finished(BrowseEnd.Exhausted, None))

          def resume(
              cluster: ClusterId,
              topic: TopicName,
              cursor: String,
              stringFilter: Option[String],
              limits: BrowseLimits,
              filterSource: Option[String]
          ): IO[Either[KuiError, BrowseRequest]] =
            resumeCalls.update(_ + 1).as(Right(resumedRequest(cursorFilter)))
        }
        logger <- FakeStructuredLogger[IO]
        backend <- backendFor(useCase, logger)
        pathWithQuery = s"$basePath?$query"
        principal <- principalFor(pathWithQuery)
        response <- basicRequest
          .get(uri"${s"http://message$pathWithQuery"}")
          .header(KuiEndpoint.PrincipalHeader, principal)
          .response(asStream(Fs2Streams[IO])(_.through(fs2.text.utf8.decode).compile.string))
          .send(backend)
        body = response.body.merge
        resumes <- resumeCalls.get
        browses <- browseCalls.get
      } yield (response.copy(body = body), resumes, browses)

    for {
      malformed <- runWith(Some(filterA), "cursor=tok&filterId=not-a-kui-filter-id")
      unfilteredCursorWithFilter <- runWith(None, s"cursor=tok&filterId=$filterA")
      mismatchedFilter <- runWith(Some(filterA), s"cursor=tok&filterId=$filterB")
      matchingFilter <- runWith(Some(filterA), s"cursor=tok&filterId=$filterA")
      omittedWithFilteredCursor <- runWith(Some(filterA), "cursor=tok")
      omittedWithUnfilteredCursor <- runWith(None, "cursor=tok")
    } yield {
      // Malformed filterId fails pre-stream before calling resume or browse.
      assertEquals(malformed._1.code.code, 400, malformed._1.body)
      assertEquals(malformed._2, 0)
      assertEquals(malformed._3, 0)
      val malformedEnv = decode[ErrorEnvelope](malformed._1.body).toOption.get
      assertEquals(malformedEnv.code, ErrorCode.Validation.wire)
      assertEquals(malformedEnv.details.flatMap(_.field), List(MessageEndpoints.FilterIdParam))

      // Valid filterId against an unfiltered cursor is refused pre-stream.
      assertEquals(unfilteredCursorWithFilter._1.code.code, 400, unfilteredCursorWithFilter._1.body)
      assertEquals(unfilteredCursorWithFilter._2, 1)
      assertEquals(unfilteredCursorWithFilter._3, 0)
      val unfilteredEnv = decode[ErrorEnvelope](unfilteredCursorWithFilter._1.body).toOption.get
      assertEquals(unfilteredEnv.code, ErrorCode.Validation.wire)
      assertEquals(unfilteredEnv.details.flatMap(_.field), List(MessageEndpoints.FilterIdParam))

      // Valid filterId disagreeing with the cursor's filterId is refused pre-stream.
      assertEquals(mismatchedFilter._1.code.code, 400, mismatchedFilter._1.body)
      assertEquals(mismatchedFilter._2, 1)
      assertEquals(mismatchedFilter._3, 0)
      val mismatchedEnv = decode[ErrorEnvelope](mismatchedFilter._1.body).toOption.get
      assertEquals(mismatchedEnv.code, ErrorCode.Validation.wire)
      assertEquals(mismatchedEnv.details.flatMap(_.field), List(MessageEndpoints.FilterIdParam))

      // Matching filterId (sent by the browser) and omitted filterId remain allowed.
      assertEquals(matchingFilter._1.code.code, 200, matchingFilter._1.body)
      assertEquals(matchingFilter._3, 1)
      assertEquals(omittedWithFilteredCursor._1.code.code, 200, omittedWithFilteredCursor._1.body)
      assertEquals(omittedWithFilteredCursor._3, 1)
      assertEquals(omittedWithUnfilteredCursor._1.code.code, 200, omittedWithUnfilteredCursor._1.body)
      assertEquals(omittedWithUnfilteredCursor._3, 1)
    }
  }

  test("typed BrowseEvent.Failed logs under correlationId at error for 5xx and warn for 4xx") {
    def runTypedFailure(
        correlation: String,
        error: KuiError
    ): IO[(Response[Stream[IO, Byte]], String, List[LogEntry])] = {
      val failing: BrowseUseCase[IO] = new BrowseUseCase[IO] {
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
          Stream.emits(List(BrowseEvent.Phase("seeking"), BrowseEvent.Failed(error)))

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
        entries <- logger.entries
      } yield (response, wire, entries)
    }

    val err5xx = InfrastructureError.Unreachable("kafka", "broker secret-cause")
    val err4xx = ApplicationError.NotFound("topic", topic.value, ErrorCode.TopicNotFound)

    for {
      (resp5xx, wire5xx, logs5xx) <- runTypedFailure("corr-typed-5xx", err5xx)
      (resp4xx, wire4xx, logs4xx) <- runTypedFailure("corr-typed-4xx", err4xx)
    } yield {
      assertEquals(resp5xx.code.code, 200, wire5xx)
      assert(wire5xx.contains("event: error\n"), wire5xx)
      assert(wire5xx.contains(ErrorCode.UpstreamUnavailable.wire), wire5xx)
      assert(wire5xx.contains("corr-typed-5xx"), wire5xx)

      val fiveXxEntries =
        logs5xx.filter(e =>
          e.level != "debug" && e.context.get(ContextKeys.CorrelationId).contains("corr-typed-5xx")
        )
      assertEquals(fiveXxEntries.size, 1, logs5xx.mkString("\n"))
      assertEquals(fiveXxEntries.head.level, "error")
      assertEquals(fiveXxEntries.head.context.get("error.code"), Some(ErrorCode.UpstreamUnavailable.wire))
      assertEquals(fiveXxEntries.head.context.get(MetricNames.Attr.Stream), Some(MessageRoutes.StreamName))
      assert(!fiveXxEntries.head.message.contains("secret-cause"), fiveXxEntries.head.message)

      assertEquals(resp4xx.code.code, 200, wire4xx)
      assert(wire4xx.contains("event: error\n"), wire4xx)
      assert(wire4xx.contains(ErrorCode.TopicNotFound.wire), wire4xx)
      assert(wire4xx.contains("corr-typed-4xx"), wire4xx)

      val fourXxEntries =
        logs4xx.filter(e =>
          e.level != "debug" && e.context.get(ContextKeys.CorrelationId).contains("corr-typed-4xx")
        )
      assertEquals(fourXxEntries.size, 1, logs4xx.mkString("\n"))
      assertEquals(fourXxEntries.head.level, "warn")
      assertEquals(fourXxEntries.head.context.get("error.code"), Some(ErrorCode.TopicNotFound.wire))
      assertEquals(fourXxEntries.head.context.get(MetricNames.Attr.Stream), Some(MessageRoutes.StreamName))
    }
  }

  test("a failing logger never suppresses the terminal SSE error frame for BrowseEvent.Failed") {
    val correlation = "corr-broken-logger"
    val typedErr = InfrastructureError.Timeout("browse", 5000L)
    val failingBrowse: BrowseUseCase[IO] = new BrowseUseCase[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
        Stream.emit(BrowseEvent.Failed(typedErr))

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

    def brokenLogger(syncThrow: Boolean): org.typelevel.log4cats.StructuredLogger[IO] = {
      def failLog: IO[Unit] =
        if syncThrow then throw new RuntimeException("sync logger failure")
        else IO.raiseError(new RuntimeException("async logger failure"))

      new org.typelevel.log4cats.StructuredLogger[IO] {
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = failLog
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = failLog
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = failLog
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = failLog
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = failLog
        def error(t: Throwable)(message: => String): IO[Unit] = failLog
        def warn(message: => String): IO[Unit] = failLog
        def warn(t: Throwable)(message: => String): IO[Unit] = failLog
        def info(message: => String): IO[Unit] = IO.unit
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
    }

    List(false, true).traverse_ { syncThrow =>
      for {
        meter <- MeterProvider.noop[IO].get("kui.message")
        rejections <- PrincipalVerification.rejectionCounter[IO](meter)
        logger = brokenLogger(syncThrow)
        interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
        routes = MessageRoutes[IO](
          browse = failingBrowse,
          principals = codec,
          rejections = rejections,
          logger = logger,
          telemetry = Telemetry.noop[IO],
          guard = RbacGuard.allowAll[IO]
        )
        backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
          .whenServerEndpointsRunLogic(routes)
          .backend()
        principal <- principalFor(basePath)
        response <- basicRequest
          .get(uri"${s"http://message$basePath"}")
          .header(KuiEndpoint.PrincipalHeader, principal)
          .header(Correlation.HeaderName, correlation)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
        wire <- response.body.through(fs2.text.utf8.decode).compile.string
      } yield {
        assertEquals(response.code.code, 200, wire)
        assert(wire.contains("event: error\n"), wire)
        assert(wire.contains(ErrorCode.Timeout.wire), wire)
        assert(wire.contains(correlation), wire)
      }
    }
  }

  test("live browse with offset seek maps domain 'seek' field error to wire 'seekTo' name") {
    requestStream("live=true&seekTo=offset::10").map { response =>
      assertEquals(response.code.code, 400, response.body)
      val envelope = decode[ErrorEnvelope](response.body).fold(
        err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
        identity
      )
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      assertEquals(envelope.details.flatMap(_.field), List(MessageEndpoints.SeekParam))
    }
  }

  test(
    "MessageRoutes.normalizeWireFields remaps domain 'partitions' and 'seek' to public query param names"
  ) {
    val domainErr = DomainError.InvariantViolation(
      "invalid",
      List(
        FieldError.of("seek", "beginning or latest"),
        FieldError.of("partitions", "at least one"),
        FieldError.of("limit", "positive")
      )
    )
    val normalized = MessageRoutes.normalizeWireFields(domainErr)
    assertEquals(
      normalized.details.flatMap(_.field),
      List(MessageEndpoints.SeekParam, MessageEndpoints.PartitionParam, "limit")
    )

    val nonInvariant = ApplicationError.NotFound("topic", topic.value, ErrorCode.TopicNotFound)
    assertEquals(MessageRoutes.normalizeWireFields(nonInvariant), nonInvariant)
  }

  test("cursor cannot be combined with seekTo or live=true and rejects pre-stream without calling resume") {
    List("cursor=tok&seekTo=latest", "cursor=tok&live=true").traverse_ { query =>
      requestStream(query).map { response =>
        assertEquals(response.code.code, 400, s"query '$query': ${response.body}")
        val envelope = decode[ErrorEnvelope](response.body).fold(
          err => fail(s"expected ErrorEnvelope JSON for '$query', got ${response.body}: $err"),
          identity
        )
        assertEquals(envelope.code, ErrorCode.Validation.wire, s"query '$query'")
        assertEquals(
          envelope.details.flatMap(_.field),
          List(MessageEndpoints.CursorParam),
          s"query '$query'"
        )
      }
    }
  }

  test(
    "pre-stream browse.resume CursorExpired and CursorInvalid failures return 400 before opening a stream"
  ) {
    val cases = List(
      (
        ApplicationError.Refused(ErrorCode.CursorExpired, "cursor has expired"),
        ErrorCode.CursorExpired
      ),
      (
        ApplicationError.Refused(ErrorCode.CursorInvalid, "cursor signature mismatch"),
        ErrorCode.CursorInvalid
      )
    )

    cases.traverse_ { case (resumeError, expectedCode) =>
      for {
        browseCalls <- Ref.of[IO, Int](0)
        useCase = new BrowseUseCase[IO] {
          def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
            Stream.eval(browseCalls.update(_ + 1)) >>
              Stream.emit(BrowseEvent.Finished(BrowseEnd.Exhausted, None))

          def resume(
              cluster: ClusterId,
              topic: TopicName,
              cursor: String,
              stringFilter: Option[String],
              limits: BrowseLimits,
              filterSource: Option[String]
          ): IO[Either[KuiError, BrowseRequest]] =
            IO.pure(Left(resumeError))
        }
        logger <- FakeStructuredLogger[IO]
        backend <- backendFor(useCase, logger)
        principal <- principalFor(s"$basePath?cursor=tok")
        response <- basicRequest
          .get(uri"${s"http://message$basePath?cursor=tok"}")
          .header(KuiEndpoint.PrincipalHeader, principal)
          .response(asStringAlways)
          .send(backend)
        browses <- browseCalls.get
      } yield {
        assertEquals(response.code.code, expectedCode.httpStatus, response.body)
        assertEquals(browses, 0, "browse must never be invoked when cursor resume fails")
        val envelope = decode[ErrorEnvelope](response.body).fold(
          err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
          identity
        )
        assertEquals(envelope.code, expectedCode.wire)
      }
    }
  }

  test("contradictory per-partition seekTo and partition subset returns 400 naming partition") {
    List(
      "seekTo=0::10&partition=1",
      "seekTo=0::10&partition=0,1"
    ).traverse_ { query =>
      requestStream(query).map { response =>
        assertEquals(response.code.code, 400, s"query '$query': ${response.body}")
        val envelope = decode[ErrorEnvelope](response.body).fold(
          err => fail(s"expected ErrorEnvelope JSON for '$query', got ${response.body}: $err"),
          identity
        )
        assertEquals(envelope.code, ErrorCode.Validation.wire, s"query '$query'")
        assertEquals(
          envelope.details.flatMap(_.field),
          List(MessageEndpoints.PartitionParam),
          s"query '$query'"
        )
      }
    }
  }

  test("effectiveSse applies DefaultLiveRateLimit to live tails while keeping bounded browses unthrottled") {
    assertEquals(MessageRoutes.DefaultLiveRateLimit, 100)
    assertEquals(
      MessageRoutes.effectiveSse(SseConfig.default, live = true).rateLimit,
      Some(MessageRoutes.DefaultLiveRateLimit)
    )
    assertEquals(MessageRoutes.effectiveSse(SseConfig.default, live = false).rateLimit, None)
    val explicit = SseConfig.default.copy(rateLimit = Some(25))
    assertEquals(MessageRoutes.effectiveSse(explicit, live = true).rateLimit, Some(25))
    assertEquals(MessageRoutes.effectiveSse(explicit, live = false).rateLimit, Some(25))
  }

  test("live-tail browse streams are metered by default while non-live browses are unthrottled") {
    def burstBrowse(phaseEvents: Int): BrowseUseCase[IO] = new BrowseUseCase[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, BrowseEvent] =
        Stream.emits(
          List.fill(phaseEvents)(BrowseEvent.Phase("tick")) :+ BrowseEvent.Finished(BrowseEnd.Exhausted, None)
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

    def runElapsed(
        phaseEvents: Int,
        query: String,
        sse: SseConfig = SseConfig.default
    ): IO[(FiniteDuration, String)] =
      for {
        logger <- FakeStructuredLogger[IO]
        backend <- backendFor(burstBrowse(phaseEvents), logger, sse)
        pathWithQuery = if query.isEmpty then basePath else s"$basePath?$query"
        principal <- principalFor(pathWithQuery)
        started <- IO.monotonic
        response <- basicRequest
          .get(uri"${s"http://message$pathWithQuery"}")
          .header(KuiEndpoint.PrincipalHeader, principal)
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
          .send(backend)
        wire <- response.body.through(fs2.text.utf8.decode).compile.string
        finished <- IO.monotonic
      } yield (finished - started, wire)

    val program = for {
      nonLive <- runElapsed(phaseEvents = 25, query = "")
      liveDefault <- runElapsed(phaseEvents = 25, query = "live=true&seekTo=latest")
      liveCustom <- runElapsed(
        phaseEvents = 4,
        query = "live=true&seekTo=latest",
        sse = SseConfig.default.copy(rateLimit = Some(10))
      )
    } yield (nonLive, liveDefault, liveCustom)

    TestControl.executeEmbed(program).map { case (nonLive, liveDefault, liveCustom) =>
      // Unthrottled non-live browse completes in zero virtual time.
      assertEquals(nonLive._1, Duration.Zero)
      // 26 events metered at DefaultLiveRateLimit (100/sec => 10ms per event = 260ms).
      assertEquals(liveDefault._1, 260.millis)
      // 5 events metered at explicit 10/sec (100ms per event = 500ms).
      assertEquals(liveCustom._1, 500.millis)

      assertEquals(nonLive._2.linesIterator.count(_ == s"event: ${SseEventName.Phase}"), 25)
      assert(nonLive._2.contains(s"event: ${SseEventName.Done}\n"))
      assertEquals(liveDefault._2.linesIterator.count(_ == s"event: ${SseEventName.Phase}"), 25)
      assert(liveDefault._2.contains(s"event: ${SseEventName.Done}\n"))
      assertEquals(liveCustom._2.linesIterator.count(_ == s"event: ${SseEventName.Phase}"), 4)
      assert(liveCustom._2.contains(s"event: ${SseEventName.Done}\n"))
    }
  }
}
