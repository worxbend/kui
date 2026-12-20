package kui.message.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.Monad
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

import kui.contracts.{ErrorEnvelope, HttpHeaders, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.Sse
import kui.kernel.browse.PollBudget
import kui.kernel.error.{ApplicationError, DomainError, ErrorCode, FieldError, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, RoleName, Secret, TopicName, UserName}
import kui.message.application.produce.{ProduceUseCase, ResendBatchResult, ResendLimits, ResendUseCase}
import kui.message.application.purge.PurgeUseCase
import kui.message.application.{BrowseEvent, BrowseUseCase, FilterUseCase, TrackEvent, TrackUseCase}
import kui.message.contract.{OffsetRangeDto, ResendRequestDto, ResendResultDto}
import kui.message.domain.*
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Run the real endpoint, body binding and error mapping; only the application port is scripted. */
final class ResendRoutesSuite extends KuiIOSuite {
  private val destination = TopicName.unsafe("destination")
  private val path = "/internal/v1/clusters/local/topics/source/messages/resend"
  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

  private def run(
      outcomes: List[Either[KuiError, ResendResult]]
  ): IO[(Response[String], List[Int])] =
    runRequest(
      request = ResendRequestDto(
        destination,
        outcomes.indices.toList.map(index =>
          OffsetRangeDto(PartitionId.unsafe(index), Offset.unsafe(10), Offset.unsafe(13))
        )
      ),
      outcomes = outcomes
    )

  private def runRequest(
      request: ResendRequestDto,
      outcomes: List[Either[KuiError, ResendResult]],
      roles: Set[RoleName] = Set.empty,
      rbac: Option[RbacPolicy] = None,
      resendLimits: Option[ResendLimits] = None
  ): IO[(Response[String], List[Int])] =
    for {
      attempted <- Ref.of[IO, List[Int]](Nil)
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      resend = new ResendUseCase[IO] {
        def resend(principal: Principal, request: ResendRequest) =
          attempted.update(_ :+ request.source.partition.value).as(outcomes(request.source.partition.value))
      }
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest) =
          IO.raiseError(new AssertionError("produce"))
      }
      purge = new PurgeUseCase[IO] {
        def plan(cluster: ClusterId, topic: TopicName) = IO.raiseError(new AssertionError("plan"))
        def apply(principal: Principal, cluster: ClusterId, topic: TopicName, token: String) =
          IO.raiseError(new AssertionError("purge"))
      }
      guard = rbac.fold(RbacGuard.allowAll[IO])(policy =>
        RbacGuard.fromPolicy[IO](policy, _ => ClusterFlags.Writable, logger)
      )
      secured = MessageApi.Securing[IO](codec, rejections, logger, guard)
      routes = resendLimits.fold(MessageMutationRoutes[IO](produce, resend, purge, secured))(limits =>
        MessageMutationRoutes[IO](produce, resend, purge, secured, ProduceRequest.DefaultMaxCount, limits)
      )
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      body = request.asJson.noSpaces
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
          requestDigest = RequestDigests.of("POST", path, body.getBytes(StandardCharsets.UTF_8))
        )
      )
      response <- basicRequest
        .post(uri"${s"http://message$path"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(body)
        .response(asStringAlways)
        .send(backend)
      calls <- attempted.get
    } yield (response, calls)

  test("a wholly refused resend preserves the KuiError HTTP status and envelope") {
    val error = ApplicationError.Refused(ErrorCode.ReadOnly, "cluster is read-only")
    run(List(Left(error))).map { (response, calls) =>
      assertEquals(calls, List(0), response.body)
      assertEquals(response.code.code, error.code.httpStatus, response.body)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, error.code.wire)
      assertEquals(envelope.message, error.message)
    }
  }

  private val refusals: List[KuiError] = List(
    ApplicationError.Refused(ErrorCode.ReadOnly, "read-only cluster"),
    ApplicationError.NotFound("topic", destination.value, ErrorCode.TopicNotFound),
    ApplicationError.Refused(ErrorCode.InvalidState, "source scan did not finish; nothing sent"),
    ApplicationError.Invalid("resend exceeds limits", List(FieldError.of("ranges", "smaller range")))
  )

  for {
    error <- refusals
    count <- List(1, 3)
  } test(s"$count wholly refused ranges retain ${error.code.wire} and details") {
    val later = ApplicationError.Refused(ErrorCode.InvalidState, "later refusal")
    val expectedCalls =
      if error.code == ErrorCode.ReadOnly then List(0)
      else (0 until count).toList
    run(Left(error) :: List.fill(count - 1)(Left(later))).map { (response, calls) =>
      assertEquals(calls, expectedCalls)
      assertEquals(response.code.code, error.code.httpStatus, response.body)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, error.code.wire)
      assertEquals(envelope.message, error.message)
      assertEquals(
        envelope.details.map(d => (d.field, d.restrictions)),
        error.details.map(d => (d.field, d.restrictions))
      )
    }
  }

  for {
    error <- List(
      ApplicationError.Refused(ErrorCode.ReadOnly, "read-only cluster"),
      ApplicationError.NotFound("cluster", "local", ErrorCode.ClusterNotFound),
      ApplicationError.Forbidden("forbidden")
    )
  } test(
    s"cluster-wide terminal error ${error.code.wire} short-circuits remaining ranges before any receipt"
  ) {
    val later = ApplicationError.Refused(ErrorCode.InvalidState, "should not be reached")
    run(List(Left(error), Left(later), Left(later), Left(later))).map { (response, calls) =>
      assertEquals(calls, List(0))
      assertEquals(response.code.code, error.code.httpStatus, response.body)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, error.code.wire)
      assertEquals(envelope.message, error.message)
    }
  }

  test("cluster-wide terminal error after a completed range still preserves partial receipt for all ranges") {
    val readOnly = ApplicationError.Refused(ErrorCode.ReadOnly, "toggled read-only mid-request")
    val outcomes = List(
      Right(ResendResult(3L, 3L, Nil)),
      Left(readOnly),
      Left(readOnly)
    )
    run(outcomes).map { (response, calls) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(calls, List(0, 1, 2))
      val receipt = decode[ResendResultDto](response.body).toOption.get
      assertEquals(receipt.written, 3L)
      assertEquals(receipt.rangeFailures.map(_.range.partition.value), List(1, 2))
      assertEquals(receipt.rangeFailures.map(_.code), List(ErrorCode.ReadOnly.wire, ErrorCode.ReadOnly.wire))
    }
  }

  for (completedFirst <- List(true, false))
    test(s"partial receipt keeps committed writes and all failures; completedFirst=$completedFirst") {
      val failure = ApplicationError.Refused(ErrorCode.InvalidState, "record not acknowledged")
      val refusal = ApplicationError.NotFound("topic", destination.value, ErrorCode.TopicNotFound)
      val partial = Right(ResendResult(3L, 2L, List(ResendFailure(Offset.unsafe(11), failure))))
      val outcomes = if completedFirst then List(partial, Left(refusal), Right(ResendResult(3L, 3L, Nil)))
      else List(Left(refusal), partial, Right(ResendResult(3L, 3L, Nil)))
      run(outcomes).map { (response, calls) =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(calls, List(0, 1, 2))
        val receipt = decode[ResendResultDto](response.body).toOption.get
        assertEquals(receipt.toTopic, destination)
        assertEquals(receipt.read, 6L)
        assertEquals(receipt.written, 5L)
        val completedPartition = PartitionId.unsafe(if completedFirst then 0 else 1)
        val refusedPartition = PartitionId.unsafe(if completedFirst then 1 else 0)
        assertEquals(
          receipt.failures.map(f => (f.partition, f.offset, f.code, f.error)),
          List((completedPartition, Offset.unsafe(11), failure.code.wire, failure.message))
        )
        assertEquals(
          receipt.rangeFailures.map(f => (f.range, f.code, f.error)),
          List(
            (
              OffsetRangeDto(refusedPartition, Offset.unsafe(10), Offset.unsafe(13)),
              refusal.code.wire,
              refusal.message
            )
          )
        )
      }
    }

  for (empty <- List(true, false))
    test(s"zero written is not all-refused when a range returned a receipt; empty=$empty") {
      val error = ApplicationError.Refused(ErrorCode.InvalidState, "not written")
      val done = if empty then ResendResult(0L, 0L, Nil)
      else
        ResendResult(3L, 0L, List(10L, 11L, 12L).map(offset => ResendFailure(Offset.unsafe(offset), error)))
      run(List(Right(done), Left(error))).map { (response, calls) =>
        assertEquals(response.code.code, 200, response.body)
        assertEquals(calls, List(0, 1))
        val receipt = decode[ResendResultDto](response.body).toOption.get
        assertEquals(receipt.read, done.read)
        assertEquals(receipt.written, 0L)
        assertEquals(receipt.failures.map(_.offset), done.failures.map(_.sourceOffset))
        assertEquals(receipt.rangeFailures.map(_.code), List(error.code.wire))
      }
    }

  test("signed Long overflow in resend ranges is rejected with 400 and zero resend calls") {
    val overflowRequest = ResendRequestDto(
      destination,
      List(
        OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(6000L)),
        OffsetRangeDto(PartitionId.unsafe(1), Offset.unsafe(0L), Offset.unsafe(6000L)),
        OffsetRangeDto(PartitionId.unsafe(2), Offset.unsafe(0L), Offset.unsafe(Long.MaxValue))
      )
    )

    runRequest(overflowRequest, Nil).map { (response, calls) =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(calls, Nil)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, ErrorCode.Validation.wire)
    }
  }

  test("saturating Long sum rejects two large ranges whose sum would wrap signed 64-bit Long") {
    val halfMax = Long.MaxValue / 2L + 10L
    val request = ResendRequestDto(
      destination,
      List(
        OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(halfMax)),
        OffsetRangeDto(PartitionId.unsafe(1), Offset.unsafe(0L), Offset.unsafe(halfMax))
      )
    )
    val result = MessageMutationRoutes.resendRequests(
      ClusterId.unsafe("local"),
      TopicName.unsafe("source"),
      request,
      ResendLimits(maxRecords = halfMax + 100L)
    )

    assertEquals(result.left.map(_.code), Left(ErrorCode.Validation))
  }

  test("excessive partition range count is rejected upfront") {
    val ranges =
      List.tabulate(5)(i => OffsetRangeDto(PartitionId.unsafe(i), Offset.unsafe(0L), Offset.unsafe(0L)))
    val result = MessageMutationRoutes.resendRequests(
      ClusterId.unsafe("local"),
      TopicName.unsafe("source"),
      ResendRequestDto(destination, ranges),
      ResendLimits(maxRecords = 3L)
    )

    assertEquals(result.left.map(_.code), Left(ErrorCode.Validation))
  }

  test("DefaultMaxRanges caps partition range count even under default 10,000 maxRecords") {
    val atCap = List.tabulate(MessageMutationRoutes.DefaultMaxRanges)(i =>
      OffsetRangeDto(PartitionId.unsafe(i), Offset.unsafe(0L), Offset.unsafe(1L))
    )
    val overCap = List.tabulate(MessageMutationRoutes.DefaultMaxRanges + 1)(i =>
      OffsetRangeDto(PartitionId.unsafe(i), Offset.unsafe(0L), Offset.unsafe(1L))
    )

    val accepted = MessageMutationRoutes.resendRequests(
      ClusterId.unsafe("local"),
      TopicName.unsafe("source"),
      ResendRequestDto(destination, atCap),
      ResendLimits.Default
    )
    assertEquals(accepted.map(_.size), Right(MessageMutationRoutes.DefaultMaxRanges))

    runRequest(ResendRequestDto(destination, overCap), Nil).map { (response, calls) =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(calls, Nil)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      assertEquals(envelope.details.flatMap(_.field), List("ranges"))
    }
  }

  test("destination topic RBAC pattern is enforced on resendRoute before executing any resend") {
    val sandboxRole = RoleName.unsafe("sandbox-operator")
    val cluster = ClusterId.unsafe("local")
    val policy = RbacPolicy(
      roles = List(
        Role(
          name = sandboxRole,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile("source").getOrElse(fail("source regex"))),
              Set(Action.TopicMessagesRead)
            ),
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile("sandbox\\..*").getOrElse(fail("sandbox regex"))),
              Set(Action.TopicMessagesProduce)
            )
          )
        )
      ),
      defaultRole = None
    )

    val range = List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(13L)))
    val forbiddenRequest = ResendRequestDto(TopicName.unsafe("production.orders"), range)
    val allowedRequest = ResendRequestDto(TopicName.unsafe("sandbox.replay"), range)

    for {
      forbidden <- runRequest(
        forbiddenRequest,
        List(Right(ResendResult(3L, 3L, Nil))),
        roles = Set(sandboxRole),
        rbac = Some(policy)
      )
      allowed <- runRequest(
        allowedRequest,
        List(Right(ResendResult(3L, 3L, Nil))),
        roles = Set(sandboxRole),
        rbac = Some(policy)
      )
    } yield {
      assertEquals(forbidden._1.code.code, 403, forbidden._1.body)
      assert(forbidden._1.body.contains("KUI-FORBIDDEN"), forbidden._1.body)
      assertEquals(forbidden._2, Nil)

      assertEquals(allowed._1.code.code, 200, allowed._1.body)
      assertEquals(allowed._2, List(0))
    }
  }

  test("custom ResendLimits passed to MessageMutationRoutes is enforced at the route boundary") {
    val twoRecords = ResendRequestDto(
      destination,
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(12L)))
    )
    val threeRecords = ResendRequestDto(
      destination,
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(13L)))
    )
    val customLimits = ResendLimits(maxRecords = 2L)

    for {
      rejected <- runRequest(
        threeRecords,
        List(Right(ResendResult(3L, 3L, Nil))),
        resendLimits = Some(customLimits)
      )
      accepted <- runRequest(
        twoRecords,
        List(Right(ResendResult(2L, 2L, Nil))),
        resendLimits = Some(customLimits)
      )
    } yield {
      assertEquals(rejected._1.code.code, 400, rejected._1.body)
      assertEquals(rejected._2, Nil)
      val envelope = decode[ErrorEnvelope](rejected._1.body).toOption.get
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      assert(envelope.message.contains("at most 2 records"), envelope.message)

      assertEquals(accepted._1.code.code, 200, accepted._1.body)
      assertEquals(accepted._2, List(0))
    }
  }

  test("multi-range resend preserves exact order of per-record failures and range failures") {
    val count = 40
    val outcomes: List[Either[KuiError, ResendResult]] = (0 until count).toList.map { index =>
      if index % 2 == 0 then
        Right(
          ResendResult(
            read = 3L,
            produced = 1L,
            failures = List(
              ResendFailure(
                Offset.unsafe(10L),
                ApplicationError.Refused(ErrorCode.InvalidState, s"rec-$index-a")
              ),
              ResendFailure(
                Offset.unsafe(12L),
                ApplicationError.Refused(ErrorCode.InvalidState, s"rec-$index-b")
              )
            )
          )
        )
      else Left(ApplicationError.Refused(ErrorCode.InvalidState, s"range-$index"))
    }

    run(outcomes).map { (response, calls) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(calls, (0 until count).toList)
      val receipt = decode[ResendResultDto](response.body).toOption.get
      assertEquals(receipt.read, (count / 2) * 3L)
      assertEquals(receipt.written, (count / 2).toLong)
      val expectedRecordFailures = (0 until count by 2).toList.flatMap(index =>
        List(
          (PartitionId.unsafe(index), Offset.unsafe(10L), s"rec-$index-a"),
          (PartitionId.unsafe(index), Offset.unsafe(12L), s"rec-$index-b")
        )
      )
      assertEquals(
        receipt.failures.map(f => (f.partition, f.offset, f.error)),
        expectedRecordFailures
      )
      val expectedRangeFailures =
        (1 until count by 2).toList.map(index => (PartitionId.unsafe(index), s"range-$index"))
      assertEquals(
        receipt.rangeFailures.map(f => (f.range.partition, f.error)),
        expectedRangeFailures
      )
    }
  }

  test("MessageApi.routes enforces custom RouteLimits.resend and shares application DefaultBudget") {
    assertEquals(MessageRoutes.DefaultBudget, BrowseUseCase.DefaultBudget)
    assertEquals(TrackRoutes.DefaultBudget, BrowseUseCase.DefaultBudget)
    assertEquals(MessageApi.RouteLimits.Default.browseBudget, BrowseUseCase.DefaultBudget)
    assertEquals(MessageApi.RouteLimits.Default.trackBudget, BrowseUseCase.DefaultBudget)

    val threeRecords = ResendRequestDto(
      destination,
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(13L)))
    )
    val unusedBrowse = new BrowseUseCase[IO] {
      def browse(request: BrowseRequest, budget: PollBudget): fs2.Stream[IO, BrowseEvent] =
        fs2.Stream.raiseError[IO](new AssertionError("browse"))
      def resume(
          cluster: ClusterId,
          topic: TopicName,
          cursor: String,
          stringFilter: Option[String],
          limits: BrowseLimits,
          filterSource: Option[String]
      ) = IO.raiseError(new AssertionError("resume"))
    }
    val unusedFilters = new FilterUseCase[IO] {
      def register(cluster: ClusterId, source: String) = IO.raiseError(new AssertionError("register"))
      def test(cluster: ClusterId, source: String, record: kui.message.domain.ports.FilterSample) =
        IO.raiseError(new AssertionError("test"))
    }
    val unusedTrack = new TrackUseCase[IO] {
      def track(query: TrackQuery, budget: PollBudget): fs2.Stream[IO, TrackEvent] =
        fs2.Stream.raiseError[IO](new AssertionError("track"))
    }
    val unusedProduce = new ProduceUseCase[IO] {
      def produce(principal: Principal, request: ProduceRequest) =
        IO.raiseError(new AssertionError("produce"))
    }
    val unusedPurge = new PurgeUseCase[IO] {
      def plan(cluster: ClusterId, topic: TopicName) = IO.raiseError(new AssertionError("plan"))
      def apply(principal: Principal, cluster: ClusterId, topic: TopicName, token: String) =
        IO.raiseError(new AssertionError("purge"))
    }

    for {
      attempted <- Ref.of[IO, Int](0)
      resend = new ResendUseCase[IO] {
        def resend(principal: Principal, request: ResendRequest) =
          attempted.update(_ + 1).as(Right(ResendResult(3L, 3L, Nil)))
      }
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      instruments <- Sse.instruments[IO](Telemetry.noop[IO], MessageRoutes.StreamName)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      routes = MessageApi.routes[IO](
        browse = unusedBrowse,
        filters = unusedFilters,
        track = unusedTrack,
        produce = unusedProduce,
        resend = resend,
        purge = unusedPurge,
        clusters = List(ClusterId.unsafe("local")),
        readiness = Nil,
        principals = codec,
        rejections = rejections,
        logger = logger,
        browseInstruments = instruments,
        guard = RbacGuard.allowAll[IO],
        limits = MessageApi.RouteLimits(resend = ResendLimits(maxRecords = 2L))
      )
      backend = sttp.tapir.server.stub4
        .TapirStreamStubInterpreter(
          interceptors,
          sttp.client4.testing.StreamBackendStub[IO, sttp.capabilities.fs2.Fs2Streams[IO]](summon)
        )
        .whenServerEndpointsRunLogic(routes)
        .backend()
      body = threeRecords.asJson.noSpaces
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
          requestDigest = RequestDigests.of("POST", path, body.getBytes(StandardCharsets.UTF_8))
        )
      )
      response <- basicRequest
        .post(uri"${s"http://message$path"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(body)
        .response(asStringAlways)
        .send(backend)
      calls <- attempted.get
    } yield {
      assertEquals(response.code.code, 400, response.body)
      assertEquals(calls, 0)
      val envelope = decode[ErrorEnvelope](response.body).toOption.get
      assertEquals(envelope.code, ErrorCode.Validation.wire)
    }
  }

  test("empty offset range maps domain 'source.offsets' validation field to HTTP wire field 'ranges'") {
    val emptyRangeRequest = ResendRequestDto(
      destination,
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(10L)))
    )

    runRequest(emptyRangeRequest, Nil).map { (response, calls) =>
      assertEquals(response.code.code, 400, response.body)
      assertEquals(calls, Nil)
      val envelope = decode[ErrorEnvelope](response.body).fold(
        err => fail(s"expected ErrorEnvelope JSON, got ${response.body}: $err"),
        identity
      )
      assertEquals(envelope.code, ErrorCode.Validation.wire)
      assertEquals(envelope.details.flatMap(_.field), List("ranges"))
    }
  }

  test("normalizeResendFields maps domain 'source.offsets' to 'ranges' and 'destination' to 'toTopic'") {
    val domainErr = DomainError.InvariantViolation(
      "invalid resend",
      List(
        FieldError.of("source.offsets", "non-empty"),
        FieldError.of("destination", "distinct topic")
      )
    )
    val normalized = MessageMutationRoutes.normalizeResendFields(domainErr)
    assertEquals(normalized.details.flatMap(_.field), List("ranges", "toTopic"))
  }

  for {
    outage <- List(
      InfrastructureError.Timeout("produce", 30000L),
      InfrastructureError.Unreachable("kafka", "connection refused"),
      InfrastructureError.AuthFailed("kafka")
    )
  } test(s"pre-receipt broker outage ${outage.code.wire} fails fast without attempting remaining ranges") {
    val unreachable = ApplicationError.Refused(ErrorCode.InvalidState, "should not be reached")
    run(List(Left(outage), Left(unreachable), Left(unreachable), Left(unreachable))).map {
      (response, calls) =>
        assertEquals(calls, List(0), s"expected fail-fast after first outage ${outage.code.wire}")
        assertEquals(response.code.code, outage.code.httpStatus, response.body)
        val envelope = decode[ErrorEnvelope](response.body).toOption.get
        assertEquals(envelope.code, outage.code.wire)
        assertEquals(envelope.message, outage.message)
    }
  }

  for {
    outage <- List(
      InfrastructureError.Timeout("produce", 30000L),
      InfrastructureError.Unreachable("kafka", "connection refused"),
      InfrastructureError.AuthFailed("kafka")
    )
  } test(
    s"post-receipt broker outage ${outage.code.wire} fails fast and records every unattempted range in the 200 receipt"
  ) {
    val outcomes = List(
      Right(ResendResult(3L, 3L, Nil)),
      Left(outage),
      Right(ResendResult(3L, 3L, Nil)),
      Right(ResendResult(3L, 3L, Nil))
    )
    run(outcomes).map { (response, calls) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(calls, List(0, 1), s"remaining ranges 2 and 3 must not be attempted after ${outage.code}")
      val receipt = decode[ResendResultDto](response.body).toOption.get
      assertEquals(receipt.read, 3L)
      assertEquals(receipt.written, 3L)
      assertEquals(receipt.rangeFailures.map(_.range.partition.value), List(1, 2, 3))
      assertEquals(receipt.rangeFailures.map(_.code), List.fill(3)(outage.code.wire))
      assertEquals(receipt.rangeFailures.map(_.error), List.fill(3)(outage.message))
    }
  }

  test("resendRoute delegates multi-range batches directly to ResendUseCase.resendBatch") {
    val request = ResendRequestDto(
      destination,
      List(
        OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(10L), Offset.unsafe(12L)),
        OffsetRangeDto(PartitionId.unsafe(1), Offset.unsafe(20L), Offset.unsafe(22L)),
        OffsetRangeDto(PartitionId.unsafe(2), Offset.unsafe(30L), Offset.unsafe(32L))
      )
    )
    for {
      batchSizes <- Ref.of[IO, List[Int]](Nil)
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      resend = new ResendUseCase[IO] {
        def resend(principal: Principal, request: ResendRequest) =
          IO.raiseError(new AssertionError("resendRoute must call resendBatch instead of single resend"))
        override def resendBatch(
            principal: Principal,
            requests: NonEmptyList[ResendRequest]
        )(using Monad[IO]): IO[Either[KuiError, ResendBatchResult]] =
          batchSizes.update(_ :+ requests.size).as(Right(ResendBatchResult(6L, 6L, Nil, Nil)))
      }
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest) =
          IO.raiseError(new AssertionError("produce"))
      }
      purge = new PurgeUseCase[IO] {
        def plan(cluster: ClusterId, topic: TopicName) = IO.raiseError(new AssertionError("plan"))
        def apply(principal: Principal, cluster: ClusterId, topic: TopicName, token: String) =
          IO.raiseError(new AssertionError("purge"))
      }
      secured = MessageApi.Securing[IO](codec, rejections, logger, RbacGuard.allowAll[IO])
      routes = MessageMutationRoutes[IO](produce, resend, purge, secured)
      backend = TapirStubInterpreter(interceptors, BackendStub[IO](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      body = request.asJson.noSpaces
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
          requestDigest = RequestDigests.of("POST", path, body.getBytes(StandardCharsets.UTF_8))
        )
      )
      response <- basicRequest
        .post(uri"${s"http://message$path"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(body)
        .response(asStringAlways)
        .send(backend)
      batches <- batchSizes.get
    } yield {
      assertEquals(response.code.code, 200, response.body)
      assertEquals(batches, List(3))
      val receipt = decode[ResendResultDto](response.body).toOption.get
      assertEquals(receipt.read, 6L)
      assertEquals(receipt.written, 6L)
    }
  }
}
