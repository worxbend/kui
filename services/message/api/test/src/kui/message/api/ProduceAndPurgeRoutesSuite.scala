package kui.message.api

import java.nio.charset.StandardCharsets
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

import kui.contracts.message.HeaderDto
import kui.contracts.{ErrorEnvelope, HttpHeaders, KuiEndpoint}
import kui.http.principal.{PrincipalVerification, RbacGuard, SecuredRoutes}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.serde.SerdeName
import kui.kernel.{ClusterId, Offset, PartitionId, RoleName, Secret, TopicName, UserName}
import kui.message.application.produce.{ProduceUseCase, ResendUseCase}
import kui.message.application.purge.{PurgeOffer, PurgeUseCase}
import kui.message.contract.*
import kui.message.domain.*
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Route-level tests for `produceRoute`, `planPurgeRoute`, and `purgeRoute` through `TapirStubInterpreter`,
  * real `JwsPrincipalCodec`, and `RbacGuard`.
  */
final class ProduceAndPurgeRoutesSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("local")
  private val topic = TopicName.unsafe("orders.v1")
  private val producePath = s"/internal/v1/clusters/${cluster.value}/topics/${topic.value}/messages"
  private val planPurgePath = s"$producePath/purge/plan"
  private val purgePath = s"$producePath/purge"

  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

  private val unusedResend: ResendUseCase[IO] = new ResendUseCase[IO] {
    def resend(principal: Principal, request: ResendRequest): IO[Either[KuiError, ResendResult]] =
      IO.raiseError(new AssertionError("resend should not be called"))
  }

  private val unusedProduce: ProduceUseCase[IO] = new ProduceUseCase[IO] {
    def produce(principal: Principal, request: ProduceRequest): IO[Either[KuiError, List[ProducedAt]]] =
      IO.raiseError(new AssertionError("produce should not be called"))
  }

  private val unusedPurge: PurgeUseCase[IO] = new PurgeUseCase[IO] {
    def plan(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, PurgeOffer]] =
      IO.raiseError(new AssertionError("plan should not be called"))
    def apply(
        principal: Principal,
        cluster: ClusterId,
        topic: TopicName,
        token: String
    ): IO[Either[KuiError, (PurgePlan, PurgeResult)]] =
      IO.raiseError(new AssertionError("purge should not be called"))
  }

  private def backendFor(
      produce: ProduceUseCase[IO] = unusedProduce,
      purge: PurgeUseCase[IO] = unusedPurge,
      maxCount: Int = ProduceRequest.DefaultMaxCount,
      rbac: Option[RbacPolicy] = None,
      flags: ClusterId => ClusterFlags = _ => ClusterFlags.Writable
  ): IO[Backend[IO]] =
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      guard = rbac.fold(RbacGuard.allowAll[IO])(policy => RbacGuard.fromPolicy[IO](policy, flags, logger))
      secured = MessageApi.Securing[IO](codec, rejections, logger, guard)
      routes = MessageMutationRoutes[IO](produce, unusedResend, purge, secured, maxCount)
    } yield TapirStubInterpreter(interceptors, BackendStub[IO](summon))
      .whenServerEndpointsRunLogic(routes)
      .backend()

  private def sign(
      method: String,
      path: String,
      body: Array[Byte] = Array.emptyByteArray,
      roles: Set[RoleName] = Set.empty
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap { now =>
      codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60),
          audience = MessageApi.Id,
          requestDigest = RequestDigests.of(method, path, body)
        )
      )
    }

  private def policyGranting(role: RoleName, actions: Set[Action]): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = role,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(Resource.Topic, None, actions))
        )
      ),
      defaultRole = None
    )

  // --------------------------------------------------------------------------------------- produce

  test("produceRoute translates tombstones, empty strings, null headers, serdes, and returns 200 receipt") {
    val producedAt = Instant.parse("2026-09-06T12:00:00Z")
    val tombstoneDto = ProduceRequestDto(
      partition = Some(PartitionId.unsafe(2)),
      key = Some("order-1"),
      value = None,
      headers = List(HeaderDto("null-hdr", None), HeaderDto("empty-hdr", Some(""))),
      keySerde = Some("String"),
      valueSerde = Some(""),
      count = 2
    )
    val emptyValueDto = ProduceRequestDto(
      partition = None,
      key = None,
      value = Some(""),
      headers = Nil,
      keySerde = None,
      valueSerde = Some("Json"),
      count = 1
    )

    for {
      captured <- Ref.of[IO, List[(Principal, ProduceRequest)]](Nil)
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest): IO[Either[KuiError, List[ProducedAt]]] =
          captured
            .update(_ :+ (principal, request))
            .as(
              Right(
                List.tabulate(request.count)(i =>
                  ProducedAt(
                    request.partition.getOrElse(PartitionId.unsafe(0)),
                    Offset.unsafe(10L + i),
                    producedAt
                  )
                )
              )
            )
      }
      backend <- backendFor(produce = produce)
      signed1 <- sign("POST", producePath, SecuredRoutes.bodyBytes(tombstoneDto))
      resp1 <- basicRequest
        .post(uri"${s"http://message$producePath"}")
        .header(KuiEndpoint.PrincipalHeader, signed1.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(tombstoneDto.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      signed2 <- sign("POST", producePath, SecuredRoutes.bodyBytes(emptyValueDto))
      resp2 <- basicRequest
        .post(uri"${s"http://message$producePath"}")
        .header(KuiEndpoint.PrincipalHeader, signed2.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(emptyValueDto.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      seen <- captured.get
    } yield {
      assertEquals(resp1.code.code, 200, resp1.body)
      assertEquals(
        decode[ProduceResultDto](resp1.body),
        Right(
          ProduceResultDto(
            List(
              ProducedRecordDto(PartitionId.unsafe(2), Offset.unsafe(10L), producedAt),
              ProducedRecordDto(PartitionId.unsafe(2), Offset.unsafe(11L), producedAt)
            )
          )
        )
      )
      assertEquals(resp2.code.code, 200, resp2.body)
      assertEquals(seen.size, 2)

      val firstPrincipal = seen(0)._1
      val firstReq = seen(0)._2
      assertEquals(firstPrincipal.name, UserName.unsafe("alice"))
      assertEquals(firstReq.cluster, cluster)
      assertEquals(firstReq.topic, topic)
      assertEquals(firstReq.partition, Some(PartitionId.unsafe(2)))
      assertEquals(firstReq.key, Some("order-1"))
      assertEquals(firstReq.value, None)
      assertEquals(firstReq.headers, List("null-hdr" -> None, "empty-hdr" -> Some("")))
      assertEquals(firstReq.keySerde, Some(SerdeName.String))
      assertEquals(firstReq.valueSerde, None)
      assertEquals(firstReq.count, 2)

      val secondReq = seen(1)._2
      assertEquals(secondReq.value, Some(""))
      assertEquals(secondReq.valueSerde, Some(SerdeName.Json))
    }
  }

  test(
    "produceRoute rejects invalid keySerde, valueSerde, empty header name, and count above maxCount with 400"
  ) {
    val cases: List[(String, ProduceRequestDto, String)] = List(
      (
        "invalid keySerde",
        ProduceRequestDto(None, Some("k"), Some("v"), Nil, Some("bad serde!"), None, 1),
        "keySerde"
      ),
      (
        "invalid valueSerde",
        ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, Some("bad/serde"), 1),
        "valueSerde"
      ),
      (
        "empty header name",
        ProduceRequestDto(None, Some("k"), Some("v"), List(HeaderDto("", Some("v"))), None, None, 1),
        "headers"
      ),
      (
        "count exceeds maxCount",
        ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, None, 6),
        "count"
      ),
      (
        "count zero",
        ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, None, 0),
        "count"
      )
    )

    for {
      calls <- Ref.of[IO, Int](0)
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest): IO[Either[KuiError, List[ProducedAt]]] =
          calls.update(_ + 1).as(Right(Nil))
      }
      backend <- backendFor(produce = produce, maxCount = 5)
      results <- cases.foldLeft(IO.pure(List.empty[(String, Response[String], String)])) {
        case (accIO, (label, dto, expectedField)) =>
          for {
            acc <- accIO
            signed <- sign("POST", producePath, SecuredRoutes.bodyBytes(dto))
            resp <- basicRequest
              .post(uri"${s"http://message$producePath"}")
              .header(KuiEndpoint.PrincipalHeader, signed.value)
              .header(HttpHeaders.Csrf, "test-csrf")
              .contentType("application/json")
              .body(dto.asJson.noSpaces)
              .response(asStringAlways)
              .send(backend)
          } yield acc :+ (label, resp, expectedField)
      }
      totalCalls <- calls.get
    } yield {
      assertEquals(totalCalls, 0)
      results.foreach { case (label, resp, expectedField) =>
        assertEquals(resp.code.code, 400, s"$label: ${resp.body}")
        val envelope = decode[ErrorEnvelope](resp.body).fold(e => fail(s"$label: $e"), identity)
        assertEquals(envelope.code, ErrorCode.Validation.wire, label)
        assertEquals(envelope.details.flatMap(_.field), List(expectedField), label)
      }
    }
  }

  test("produceRoute rejects tampered request body with 401 before calling use case") {
    val signedDto = ProduceRequestDto(None, Some("k"), Some("original"), Nil, None, None, 1)
    val tamperedDto = signedDto.copy(value = Some("tampered"))

    for {
      calls <- Ref.of[IO, Int](0)
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest): IO[Either[KuiError, List[ProducedAt]]] =
          calls.update(_ + 1).as(Right(Nil))
      }
      backend <- backendFor(produce = produce)
      signed <- sign("POST", producePath, SecuredRoutes.bodyBytes(signedDto))
      resp <- basicRequest
        .post(uri"${s"http://message$producePath"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(tamperedDto.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      totalCalls <- calls.get
    } yield {
      assertEquals(resp.code.code, 401, resp.body)
      assertEquals(totalCalls, 0)
    }
  }

  test("produceRoute enforces RBAC and read-only cluster flags with 403 KUI-FORBIDDEN") {
    val readerRole = RoleName.unsafe("reader")
    val writerRole = RoleName.unsafe("writer")
    val dto = ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, None, 1)

    for {
      calls <- Ref.of[IO, Int](0)
      produce = new ProduceUseCase[IO] {
        def produce(principal: Principal, request: ProduceRequest): IO[Either[KuiError, List[ProducedAt]]] =
          calls.update(_ + 1).as(Right(Nil))
      }
      policy = RbacPolicy(
        roles = List(
          Role(
            readerRole,
            Set(cluster),
            Nil,
            List(RbacPolicy.permission(Resource.Topic, None, Set(Action.TopicMessagesRead)))
          ),
          Role(
            writerRole,
            Set(cluster),
            Nil,
            List(RbacPolicy.permission(Resource.Topic, None, Set(Action.TopicMessagesProduce)))
          )
        ),
        defaultRole = None
      )
      writableBackend <- backendFor(produce = produce, rbac = Some(policy))
      readOnlyBackend <- backendFor(
        produce = produce,
        rbac = Some(policy),
        flags = _ => ClusterFlags(readOnly = true)
      )
      signedReader <- sign("POST", producePath, SecuredRoutes.bodyBytes(dto), roles = Set(readerRole))
      forbiddenByRole <- basicRequest
        .post(uri"${s"http://message$producePath"}")
        .header(KuiEndpoint.PrincipalHeader, signedReader.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(dto.asJson.noSpaces)
        .response(asStringAlways)
        .send(writableBackend)
      signedWriter <- sign("POST", producePath, SecuredRoutes.bodyBytes(dto), roles = Set(writerRole))
      forbiddenByReadOnly <- basicRequest
        .post(uri"${s"http://message$producePath"}")
        .header(KuiEndpoint.PrincipalHeader, signedWriter.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(dto.asJson.noSpaces)
        .response(asStringAlways)
        .send(readOnlyBackend)
      totalCalls <- calls.get
    } yield {
      assertEquals(forbiddenByRole.code.code, 403, forbiddenByRole.body)
      assertEquals(decode[ErrorEnvelope](forbiddenByRole.body).map(_.code), Right(ErrorCode.Forbidden.wire))
      assertEquals(forbiddenByReadOnly.code.code, 403, forbiddenByReadOnly.body)
      assertEquals(
        decode[ErrorEnvelope](forbiddenByReadOnly.body).map(_.code),
        Right(ErrorCode.Forbidden.wire)
      )
      assertEquals(totalCalls, 0)
    }
  }

  // ------------------------------------------------------------------------------------- planPurge

  test("planPurgeRoute returns offer with token, expiresAt, partitions, and warnings") {
    val computedAt = Instant.parse("2026-09-06T12:00:00Z")
    val expiresAt = computedAt.plusSeconds(300)
    val plan = PurgePlan.of(
      topic,
      List(
        PlannedPurge(PartitionId.unsafe(2), Offset.unsafe(5L), Offset.unsafe(15L)),
        PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(10L))
      ),
      Some("compact"),
      computedAt
    )
    val offer = PurgeOffer(plan, "signed.purge.token", expiresAt)

    for {
      purge = new PurgeUseCase[IO] {
        def plan(c: ClusterId, t: TopicName): IO[Either[KuiError, PurgeOffer]] =
          IO.pure(if c == cluster && t == topic then Right(offer)
          else Left(ApplicationError.NotFound("topic", t.value, ErrorCode.TopicNotFound)))
        def apply(p: Principal, c: ClusterId, t: TopicName, tok: String) =
          IO.raiseError(new AssertionError("apply should not be called"))
      }
      backend <- backendFor(purge = purge)
      signed <- sign("POST", planPurgePath)
      resp <- basicRequest
        .post(uri"${s"http://message$planPurgePath"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .response(asStringAlways)
        .send(backend)
    } yield {
      assertEquals(resp.code.code, 200, resp.body)
      val dto = decode[PurgePlanDto](resp.body).fold(e => fail(s"expected PurgePlanDto: $e"), identity)
      assertEquals(dto.topic, topic)
      assertEquals(dto.token, Some("signed.purge.token"))
      assertEquals(dto.expiresAt, Some(expiresAt))
      assertEquals(dto.computedAt, computedAt)
      assertEquals(dto.partitions.map(_.partition.value), List(0, 2))
      assertEquals(dto.records, 20L)
      assert(dto.warnings.map(_.code).contains(PurgeWarning.Compacted))
    }
  }

  test("planPurgeRoute rejects mismatched digest with 401 and missing permission with 403") {
    val readerRole = RoleName.unsafe("reader")
    for {
      calls <- Ref.of[IO, Int](0)
      purge = new PurgeUseCase[IO] {
        def plan(c: ClusterId, t: TopicName): IO[Either[KuiError, PurgeOffer]] =
          calls.update(_ + 1).as(Left(ApplicationError.Refused(ErrorCode.ReadOnly, "ro")))
        def apply(p: Principal, c: ClusterId, t: TopicName, tok: String) =
          IO.raiseError(new AssertionError("apply should not be called"))
      }
      backend <- backendFor(
        purge = purge,
        rbac = Some(policyGranting(readerRole, Set(Action.TopicMessagesRead)))
      )
      wrongDigest <- sign("POST", producePath, roles = Set(readerRole))
      unauth <- basicRequest
        .post(uri"${s"http://message$planPurgePath"}")
        .header(KuiEndpoint.PrincipalHeader, wrongDigest.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .response(asStringAlways)
        .send(backend)
      validDigest <- sign("POST", planPurgePath, roles = Set(readerRole))
      forbidden <- basicRequest
        .post(uri"${s"http://message$planPurgePath"}")
        .header(KuiEndpoint.PrincipalHeader, validDigest.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .response(asStringAlways)
        .send(backend)
      totalCalls <- calls.get
    } yield {
      assertEquals(unauth.code.code, 401, unauth.body)
      assertEquals(forbidden.code.code, 403, forbidden.body)
      assertEquals(decode[ErrorEnvelope](forbidden.body).map(_.code), Right(ErrorCode.Forbidden.wire))
      assertEquals(totalCalls, 0)
    }
  }

  // ----------------------------------------------------------------------------------------- purge

  test("purgeRoute strips token/expiresAt on receipt and sorts purged and failed partitions ascending") {
    val computedAt = Instant.parse("2026-09-06T12:05:00Z")
    val expectedPlan = PurgePlan.of(
      topic,
      List(
        PlannedPurge(PartitionId.unsafe(3), Offset.unsafe(0L), Offset.unsafe(30L)),
        PlannedPurge(PartitionId.unsafe(1), Offset.unsafe(0L), Offset.unsafe(10L)),
        PlannedPurge(PartitionId.unsafe(2), Offset.unsafe(0L), Offset.unsafe(20L)),
        PlannedPurge(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(5L))
      ),
      Some("delete"),
      computedAt
    )
    // Intentionally unsorted input maps to verify route sorts output by partition id ascending.
    val result = PurgeResult(
      newLowWatermarks = Map(
        PartitionId.unsafe(3) -> Offset.unsafe(30L),
        PartitionId.unsafe(0) -> Offset.unsafe(5L)
      ),
      skipped = Map(
        PartitionId.unsafe(2) -> "PolicyViolation",
        PartitionId.unsafe(1) -> "Timeout"
      )
    )
    val confirm = PurgeConfirmRequest("signed.purge.token")

    for {
      seenToken <- Ref.of[IO, Option[(Principal, String)]](None)
      purge = new PurgeUseCase[IO] {
        def plan(c: ClusterId, t: TopicName) = IO.raiseError(new AssertionError("plan should not be called"))
        def apply(
            principal: Principal,
            c: ClusterId,
            t: TopicName,
            token: String
        ): IO[Either[KuiError, (PurgePlan, PurgeResult)]] =
          seenToken.set(Some((principal, token))).as(Right((expectedPlan, result)))
      }
      backend <- backendFor(purge = purge)
      signed <- sign("POST", purgePath, SecuredRoutes.bodyBytes(confirm))
      resp <- basicRequest
        .post(uri"${s"http://message$purgePath"}")
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(confirm.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      recorded <- seenToken.get
    } yield {
      assertEquals(resp.code.code, 200, resp.body)
      assertEquals(recorded.map(_._1.name), Some(UserName.unsafe("alice")))
      assertEquals(recorded.map(_._2), Some("signed.purge.token"))

      val receipt =
        decode[PurgeReceiptDto](resp.body).fold(e => fail(s"expected PurgeReceiptDto: $e"), identity)
      assertEquals(receipt.plan.token, None)
      assertEquals(receipt.plan.expiresAt, None)
      assertEquals(receipt.plan.topic, topic)
      assertEquals(
        receipt.result.purged,
        List(
          PurgedPartitionDto(PartitionId.unsafe(0), Offset.unsafe(5L)),
          PurgedPartitionDto(PartitionId.unsafe(3), Offset.unsafe(30L))
        )
      )
      assertEquals(
        receipt.result.failed,
        List(
          PurgeFailureDto(PartitionId.unsafe(1), "Timeout"),
          PurgeFailureDto(PartitionId.unsafe(2), "PolicyViolation")
        )
      )
    }
  }

  test("purgeRoute rejects tampered body with 401 and enforces RBAC 403") {
    val readerRole = RoleName.unsafe("reader")
    val signedBody = PurgeConfirmRequest("token-a")
    val tamperedBody = PurgeConfirmRequest("token-b")

    for {
      calls <- Ref.of[IO, Int](0)
      purge = new PurgeUseCase[IO] {
        def plan(c: ClusterId, t: TopicName) = IO.raiseError(new AssertionError("plan"))
        def apply(p: Principal, c: ClusterId, t: TopicName, tok: String) =
          calls.update(_ + 1).as(Left(ApplicationError.Refused(ErrorCode.InvalidState, "nope")))
      }
      backend <- backendFor(
        purge = purge,
        rbac = Some(policyGranting(readerRole, Set(Action.TopicMessagesRead)))
      )
      signedTampered <- sign(
        "POST",
        purgePath,
        signedBody.asJson.noSpaces.getBytes(StandardCharsets.UTF_8),
        Set(readerRole)
      )
      unauth <- basicRequest
        .post(uri"${s"http://message$purgePath"}")
        .header(KuiEndpoint.PrincipalHeader, signedTampered.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(tamperedBody.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      signedValid <- sign("POST", purgePath, SecuredRoutes.bodyBytes(signedBody), Set(readerRole))
      forbidden <- basicRequest
        .post(uri"${s"http://message$purgePath"}")
        .header(KuiEndpoint.PrincipalHeader, signedValid.value)
        .header(HttpHeaders.Csrf, "test-csrf")
        .contentType("application/json")
        .body(signedBody.asJson.noSpaces)
        .response(asStringAlways)
        .send(backend)
      totalCalls <- calls.get
    } yield {
      assertEquals(unauth.code.code, 401, unauth.body)
      assertEquals(forbidden.code.code, 403, forbidden.body)
      assertEquals(decode[ErrorEnvelope](forbidden.body).map(_.code), Right(ErrorCode.Forbidden.wire))
      assertEquals(totalCalls, 0)
    }
  }
}
