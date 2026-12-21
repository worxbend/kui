package kui.topic.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.collection.immutable.{ListMap, TreeMap}
import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import io.circe.parser.decode
import io.circe.{Decoder, Encoder}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.model.{Method, StatusCode}
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.capability.ReasonCode
import kui.contracts.rbac.EndpointAuthorization
import kui.contracts.{ErrorEnvelope, HttpHeaders, KuiEndpoint, Section}
import kui.http.principal.{RbacGuard, SecuredRoutes}
import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}
import kui.kernel.{ClusterId, RoleName, TopicName, UserName}
import kui.observability.Telemetry
import kui.security.rbac.*
import kui.security.{
  Principal,
  PrincipalClaims,
  PrincipalKind,
  RequestDigest,
  RequestDigests,
  SignedPrincipal
}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger
import kui.topic.application.{ConfigAlterResult, Planned, TopicAdminUseCase}
import kui.topic.contract.TopicAdminEndpoints
import kui.topic.contract.dto.*
import kui.topic.domain.*

/** HTTP route coverage for all six `TopicAdminRoutes` mutation endpoints. */
final class TopicAdminRoutesSuite extends KuiIOSuite {

  private val cluster: ClusterId = TopicTestServer.Cluster
  private val orders: TopicName = TopicName.unsafe("orders")
  private val computedAt: Instant = Instant.parse("2026-09-05T10:00:00Z")
  private val expiresAt: Instant = Instant.parse("2026-09-05T10:05:00Z")
  private val emptySnapshot = TopicTestServer.online(TopicSnapshot.empty(computedAt))

  private val samplePartitionPlan: PartitionPlan =
    PartitionPlan.of(orders, current = 3, target = 6, computedAt).fold(err => fail(err.message), identity)

  private val sampleDeletionPlan: DeletionPlan =
    DeletionPlan.of(orders, partitions = 3, records = Some(42L), autoCreateEnabled = Some(true), computedAt)

  private val sampleConfigView: TopicConfigView =
    TopicConfigView.of(
      List(
        TopicConfigEntry(
          name = "retention.ms",
          value = Some("604800000"),
          source = ConfigSource.DynamicTopic,
          isSensitive = false,
          isReadOnly = false,
          documentation = None,
          synonyms = Nil
        )
      )
    )

  private def signToken(
      digest: RequestDigest,
      roles: Set[RoleName]
  ): IO[SignedPrincipal] =
    IO.realTimeInstant.flatMap(now =>
      TopicTestServer.codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60.seconds.toSeconds),
          audience = TopicApi.Id,
          requestDigest = digest
        )
      )
    )

  private def bodyToken[A: Encoder](
      path: String,
      method: String,
      payload: A,
      roles: Set[RoleName] = Set.empty
  ): IO[SignedPrincipal] =
    signToken(
      RequestDigests.of(method, path.takeWhile(_ != '?'), SecuredRoutes.bodyBytes(payload)),
      roles
    )

  private def lineToken(
      path: String,
      method: String,
      roles: Set[RoleName] = Set.empty
  ): IO[SignedPrincipal] =
    signToken(RequestDigest.ofRequestLine(method, path.takeWhile(_ != '?')), roles)

  private def sendJson[A: Encoder](
      backend: Backend[IO],
      method: Method,
      path: String,
      payload: A,
      token: SignedPrincipal,
      csrf: Option[String] = Some("csrf-token")
  ): IO[Response[Either[String, String]]] = {
    val rawBody = new String(SecuredRoutes.bodyBytes(payload), StandardCharsets.UTF_8)
    val base = basicRequest
      .method(method, uri"${TopicTestServer.uri(path)}")
      .header(KuiEndpoint.PrincipalHeader, token.value)
      .contentType("application/json")
      .body(rawBody)

    csrf.fold(base)(value => base.header(HttpHeaders.Csrf, value)).send(backend)
  }

  private def sendNoBody(
      backend: Backend[IO],
      method: Method,
      path: String,
      token: SignedPrincipal,
      csrf: Option[String] = Some("csrf-token")
  ): IO[Response[Either[String, String]]] = {
    val base = basicRequest
      .method(method, uri"${TopicTestServer.uri(path)}")
      .header(KuiEndpoint.PrincipalHeader, token.value)

    csrf.fold(base)(value => base.header(HttpHeaders.Csrf, value)).send(backend)
  }

  private def decodeBody[A: Decoder](response: Response[Either[String, String]]): A = {
    val raw = response.body.fold(identity, identity)
    decode[A](raw)
      .fold(err => fail(s"failed to decode response body: ${err.getMessage}\nraw: $raw"), identity)
  }

  private def policyGranting(role: RoleName, pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = role,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              kui.security.rbac.Resource.Topic,
              Some(ResourcePattern.compile(pattern).getOrElse(fail(s"bad pattern $pattern"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  /** Minimal server backed by a counting `TopicAdminUseCase` to prove domain validation and RBAC
    * short-circuit before the use case is ever invoked.
    */
  private def spyBackend(
      calls: Ref[IO, Int],
      rbac: RbacPolicy = RbacPolicy.Disabled,
      created: Either[KuiError, CreatedTopic] = Left(TopicTestServer.NotConfigured)
  ): Resource[IO, Backend[IO]] =
    OtelJavaTestkit.inMemory[IO]().evalMap { testkit =>
      for {
        logger <- FakeStructuredLogger[IO]
        rejections <- TopicTestServer.rejectionCounter(testkit)
        refreshes <- Ref.of[IO, List[ClusterId]](Nil)
        telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
        interceptors <- TopicApi.interceptors[IO](telemetry, rejections, logger)
      } yield {
        val spy = new TopicAdminUseCase[IO] {
          def create(
              principal: Principal,
              cluster: ClusterId,
              spec: NewTopicSpec
          ): IO[Either[KuiError, CreatedTopic]] =
            calls.update(_ + 1).as(created)

          def alterConfig(
              principal: Principal,
              cluster: ClusterId,
              topic: TopicName,
              change: TopicConfigChange
          ): IO[Either[KuiError, TopicConfigView]] =
            calls.update(_ + 1).as(Left(TopicTestServer.NotConfigured))

          def planPartitions(
              cluster: ClusterId,
              topic: TopicName,
              target: Int
          ): IO[Either[KuiError, Planned[PartitionPlan]]] =
            calls.update(_ + 1).as(Left(TopicTestServer.NotConfigured))

          def applyPartitions(
              principal: Principal,
              cluster: ClusterId,
              topic: TopicName,
              token: String
          ): IO[Either[KuiError, PartitionPlan]] =
            calls.update(_ + 1).as(Left(TopicTestServer.NotConfigured))

          def planDelete(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, Planned[DeletionPlan]]] =
            calls.update(_ + 1).as(Left(TopicTestServer.NotConfigured))

          def applyDelete(
              principal: Principal,
              cluster: ClusterId,
              topic: TopicName,
              token: String
          ): IO[Either[KuiError, DeletionPlan]] =
            calls.update(_ + 1).as(Left(TopicTestServer.NotConfigured))
        }

        val catsMonadError: sttp.monad.MonadError[IO] = summon
        val routes = TopicApi.routes[IO](
          new TopicTestServer.StubSnapshots(emptySnapshot, refreshes),
          new TopicTestServer.StubDetail(Left(TopicError.NotFound(orders))),
          new TopicTestServer.StubConfig(Right(TopicConfigView.of(Nil))),
          spy,
          new TopicTestServer.StubCapabilities(Nil),
          Nil,
          TopicTestServer.codec,
          rejections,
          logger,
          RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
        )

        TapirStubInterpreter(interceptors, BackendStub[IO](catsMonadError))
          .whenServerEndpointsRunLogic(routes)
          .backend()
      }
    }

  // ------------------------------------------------------------------------------- happy paths

  test("create, updateConfig, plan/apply partitions, and plan/apply deletion all succeed and shape tokens") {
    val createReq = CreateTopicRequest(orders, Some(6), Some(3), Map("retention.ms" -> "604800000"))
    val configReq = UpdateTopicConfigRequest(Map("retention.ms" -> "604800000"), List("segment.bytes"))
    val planPartReq = PartitionIncreaseRequest(6)
    val confirmPartReq = ConfirmRequest("part-token-1")

    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val planPartPath = TopicTestServer.path("/topics/orders/partitions/plan")
    val applyPartPath = TopicTestServer.path("/topics/orders/partitions")
    val planDelPath = TopicTestServer.path("/topics/orders/deletion/plan")
    val applyDelPath = TopicTestServer.path("/topics/orders?token=del-token-1")

    TopicTestServer
      .resource(
        emptySnapshot,
        created = Right(CreatedTopic(cluster, orders, Some(6), Some(3))),
        configured = Right(sampleConfigView),
        partitionPlan = Right(Planned(samplePartitionPlan, "part-token-1", expiresAt)),
        partitionsApplied = Right(samplePartitionPlan),
        deletionPlan = Right(Planned(sampleDeletionPlan, "del-token-1", expiresAt)),
        deleted = Right(sampleDeletionPlan)
      )
      .use { server =>
        for {
          tCreate <- bodyToken(createPath, "POST", createReq)
          rCreate <- sendJson(server.backend, Method.POST, createPath, createReq, tCreate)

          tConfig <- bodyToken(configPath, "PATCH", configReq)
          rConfig <- sendJson(server.backend, Method.PATCH, configPath, configReq, tConfig)

          tPlanPart <- bodyToken(planPartPath, "POST", planPartReq)
          rPlanPart <- sendJson(server.backend, Method.POST, planPartPath, planPartReq, tPlanPart)

          tApplyPart <- bodyToken(applyPartPath, "POST", confirmPartReq)
          rApplyPart <- sendJson(server.backend, Method.POST, applyPartPath, confirmPartReq, tApplyPart)

          tPlanDel <- lineToken(planDelPath, "POST")
          rPlanDel <- sendNoBody(server.backend, Method.POST, planDelPath, tPlanDel)

          tApplyDel <- lineToken(applyDelPath, "DELETE")
          rApplyDel <- sendNoBody(server.backend, Method.DELETE, applyDelPath, tApplyDel)
        } yield {
          assertEquals(rCreate.code, StatusCode.Ok, rCreate.body.toString)
          assertEquals(
            decodeBody[CreatedTopicDto](rCreate),
            CreatedTopicDto(cluster, orders, Some(6), Some(3))
          )

          assertEquals(rConfig.code, StatusCode.Ok, rConfig.body.toString)
          val cfgResponse = decodeBody[TopicConfigResponse](rConfig)
          assertEquals(cfgResponse.config.toOption.map(_.status), Some("entries"))
          cfgResponse.config.toOption match {
            case Some(TopicConfigViewDto.Entries(entries)) =>
              assertEquals(entries.map(_.name), List("retention.ms"))
            case other =>
              fail(s"expected config entries, got $other")
          }

          // Plan emits token + expiresAt; receipt strips both to None.
          assertEquals(rPlanPart.code, StatusCode.Ok, rPlanPart.body.toString)
          val offeredPart = decodeBody[PartitionPlanDto](rPlanPart)
          assertEquals(offeredPart.token, Some("part-token-1"))
          assertEquals(offeredPart.expiresAt, Some(expiresAt))
          assertEquals(offeredPart.added, 3)

          assertEquals(rApplyPart.code, StatusCode.Ok, rApplyPart.body.toString)
          val receiptPart = decodeBody[PartitionPlanDto](rApplyPart)
          assertEquals(receiptPart.token, None)
          assertEquals(receiptPart.expiresAt, None)
          assertEquals(receiptPart.current, 3)
          assertEquals(receiptPart.target, 6)

          assertEquals(rPlanDel.code, StatusCode.Ok, rPlanDel.body.toString)
          val offeredDel = decodeBody[DeletionPlanDto](rPlanDel)
          assertEquals(offeredDel.token, Some("del-token-1"))
          assertEquals(offeredDel.expiresAt, Some(expiresAt))
          assertEquals(offeredDel.autoCreateEnabled, Some(true))

          assertEquals(rApplyDel.code, StatusCode.Ok, rApplyDel.body.toString)
          val receiptDel = decodeBody[DeletionPlanDto](rApplyDel)
          assertEquals(receiptDel.token, None)
          assertEquals(receiptDel.expiresAt, None)
          assertEquals(receiptDel.partitions, 3)
          assertEquals(receiptDel.records, Some(42L))
        }
      }
  }

  // ------------------------------------------------------------------ body-bound principal signing

  test("bodied mutation endpoints reject a tampered body or request-line-only digest with 401") {
    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val planPartPath = TopicTestServer.path("/topics/orders/partitions/plan")
    val applyPartPath = TopicTestServer.path("/topics/orders/partitions")

    val signedCreate = CreateTopicRequest(orders, Some(3), Some(1), Map.empty)
    val tamperedCreate = CreateTopicRequest(orders, Some(99), Some(1), Map.empty)
    val signedConfig = UpdateTopicConfigRequest(Map("retention.ms" -> "1"), Nil)
    val tamperedConfig = UpdateTopicConfigRequest(Map("retention.ms" -> "999"), Nil)
    val signedPlan = PartitionIncreaseRequest(6)
    val tamperedPlan = PartitionIncreaseRequest(12)
    val signedConfirm = ConfirmRequest("tok-a")
    val tamperedConfirm = ConfirmRequest("tok-b")

    TopicTestServer
      .resource(
        emptySnapshot,
        created = Right(CreatedTopic(cluster, orders, Some(3), Some(1))),
        configured = Right(sampleConfigView),
        partitionPlan = Right(Planned(samplePartitionPlan, "tok", expiresAt)),
        partitionsApplied = Right(samplePartitionPlan)
      )
      .use { server =>
        for {
          tCreate <- bodyToken(createPath, "POST", signedCreate)
          rCreateTampered <- sendJson(server.backend, Method.POST, createPath, tamperedCreate, tCreate)

          tCreateLine <- lineToken(createPath, "POST")
          rCreateLineOnly <- sendJson(server.backend, Method.POST, createPath, signedCreate, tCreateLine)

          tConfig <- bodyToken(configPath, "PATCH", signedConfig)
          rConfigTampered <- sendJson(server.backend, Method.PATCH, configPath, tamperedConfig, tConfig)

          tPlan <- bodyToken(planPartPath, "POST", signedPlan)
          rPlanTampered <- sendJson(server.backend, Method.POST, planPartPath, tamperedPlan, tPlan)

          tConfirm <- bodyToken(applyPartPath, "POST", signedConfirm)
          rConfirmTampered <- sendJson(server.backend, Method.POST, applyPartPath, tamperedConfirm, tConfirm)
        } yield List(rCreateTampered, rCreateLineOnly, rConfigTampered, rPlanTampered, rConfirmTampered)
          .foreach { resp =>
            assertEquals(resp.code, StatusCode.Unauthorized, resp.body.toString)
            assertEquals(decodeBody[ErrorEnvelope](resp).code, ErrorCode.Unauthenticated.wire)
          }
      }
  }

  test("bodiless and bodied 5+ entry TreeMap and ListMap payloads pass ADR-020 body-bound verification") {
    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val entries = List(
      "segment.ms" -> "86400000",
      "cleanup.policy" -> "compact",
      "retention.ms" -> "604800000",
      "min.insync.replicas" -> "2",
      "compression.type" -> "zstd",
      "max.message.bytes" -> "2097152"
    )
    val treeMap = TreeMap.from(entries)
    val listMap = ListMap.from(entries)
    val reversedListMap = ListMap.from(entries.reverse)

    TopicTestServer
      .resource(
        emptySnapshot,
        created = Right(CreatedTopic(cluster, orders, Some(6), Some(3))),
        configured = Right(sampleConfigView)
      )
      .use { server =>
        List(treeMap, listMap, reversedListMap).foldLeft(IO.unit) { (acc, cfg) =>
          acc *> {
            val createReq = CreateTopicRequest(orders, Some(6), Some(3), cfg)
            val updateReq = UpdateTopicConfigRequest(cfg, List("delete.retention.ms"))
            for {
              tCreate <- bodyToken(createPath, "POST", createReq)
              rCreate <- sendJson(server.backend, Method.POST, createPath, createReq, tCreate)
              tUpdate <- bodyToken(configPath, "PATCH", updateReq)
              rUpdate <- sendJson(server.backend, Method.PATCH, configPath, updateReq, tUpdate)
            } yield {
              assertEquals(rCreate.code, StatusCode.Ok, rCreate.body.toString)
              assertEquals(rUpdate.code, StatusCode.Ok, rUpdate.body.toString)
            }
          }
        }
      }
  }

  // ------------------------------------------------------------------------- missing CSRF header

  test("missing CSRF header on mutation endpoints returns 400 validation error") {
    val createPath = TopicTestServer.path("/topics")
    val planDelPath = TopicTestServer.path("/topics/orders/deletion/plan")
    val deletePath = TopicTestServer.path("/topics/orders?token=tok")
    val createReq = CreateTopicRequest(orders, None, None, Map.empty)

    TopicTestServer
      .resource(
        emptySnapshot,
        created = Right(CreatedTopic(cluster, orders, None, None)),
        deletionPlan = Right(Planned(sampleDeletionPlan, "tok", expiresAt)),
        deleted = Right(sampleDeletionPlan)
      )
      .use { server =>
        for {
          tCreate <- bodyToken(createPath, "POST", createReq)
          rCreate <- sendJson(server.backend, Method.POST, createPath, createReq, tCreate, csrf = None)

          tPlanDel <- lineToken(planDelPath, "POST")
          rPlanDel <- sendNoBody(server.backend, Method.POST, planDelPath, tPlanDel, csrf = None)

          tDel <- lineToken(deletePath, "DELETE")
          rDel <- sendNoBody(server.backend, Method.DELETE, deletePath, tDel, csrf = None)
        } yield List(rCreate, rPlanDel, rDel).foreach { resp =>
          assertEquals(resp.code, StatusCode.BadRequest, resp.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](resp).code, ErrorCode.Validation.wire)
        }
      }
  }

  // --------------------------------------------------- validation short-circuits before use case

  test("NewTopicSpec.of and TopicConfigChange.of validation refusals return 400 without invoking use case") {
    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val badCreate = CreateTopicRequest(orders, partitions = Some(0), replicationFactor = None, Map.empty)
    val emptyConfig = UpdateTopicConfigRequest(Map.empty, Nil)
    val overlapConfig = UpdateTopicConfigRequest(Map("retention.ms" -> "1"), List("retention.ms"))

    Ref.of[IO, Int](0).flatMap { calls =>
      spyBackend(calls).use { backend =>
        for {
          tBadCreate <- bodyToken(createPath, "POST", badCreate)
          rBadCreate <- sendJson(backend, Method.POST, createPath, badCreate, tBadCreate)

          tEmptyCfg <- bodyToken(configPath, "PATCH", emptyConfig)
          rEmptyCfg <- sendJson(backend, Method.PATCH, configPath, emptyConfig, tEmptyCfg)

          tOverlapCfg <- bodyToken(configPath, "PATCH", overlapConfig)
          rOverlapCfg <- sendJson(backend, Method.PATCH, configPath, overlapConfig, tOverlapCfg)

          invocations <- calls.get
        } yield {
          assertEquals(invocations, 0, "domain validation refusals must never reach TopicAdminUseCase")
          List(rBadCreate, rEmptyCfg, rOverlapCfg).foreach { resp =>
            assertEquals(resp.code, StatusCode.BadRequest, resp.body.toString)
            assertEquals(decodeBody[ErrorEnvelope](resp).code, ErrorCode.Validation.wire)
          }
          assertEquals(
            decodeBody[ErrorEnvelope](rBadCreate).details.flatMap(_.field),
            List("partitions")
          )
        }
      }
    }
  }

  test(
    "oversized config maps, remove lists, keys, values, or control chars return 400 without invoking use case"
  ) {
    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")

    val tooManyCreate = CreateTopicRequest(
      orders,
      None,
      None,
      (1 to (NewTopicSpec.MaxConfigEntries + 1)).map(i => s"k.$i" -> "v").toMap
    )
    val ctrlKeyCreate = CreateTopicRequest(orders, None, None, Map("bad\nkey" -> "v"))
    val duplicateTooManyRemove =
      UpdateTopicConfigRequest(Map.empty, List.fill(TopicConfigChange.MaxConfigEntries + 1)("retention.ms"))
    val combinedSetAndDuplicateRemove = UpdateTopicConfigRequest(
      (1 to 200).map(i => s"set.$i" -> "v").toMap,
      List.fill(3)((1 to 50).map(i => s"rem.$i").toList).flatten
    )
    val tooLongValueConfig = UpdateTopicConfigRequest(
      Map("retention.ms" -> ("v" * (TopicConfigChange.MaxConfigValueLength + 1))),
      Nil
    )

    Ref.of[IO, Int](0).flatMap { calls =>
      spyBackend(calls).use { backend =>
        for {
          tCreateMany <- bodyToken(createPath, "POST", tooManyCreate)
          rCreateMany <- sendJson(backend, Method.POST, createPath, tooManyCreate, tCreateMany)

          tCreateCtrl <- bodyToken(createPath, "POST", ctrlKeyCreate)
          rCreateCtrl <- sendJson(backend, Method.POST, createPath, ctrlKeyCreate, tCreateCtrl)

          tRemoveMany <- bodyToken(configPath, "PATCH", duplicateTooManyRemove)
          rRemoveMany <- sendJson(backend, Method.PATCH, configPath, duplicateTooManyRemove, tRemoveMany)

          tCombinedMany <- bodyToken(configPath, "PATCH", combinedSetAndDuplicateRemove)
          rCombinedMany <- sendJson(
            backend,
            Method.PATCH,
            configPath,
            combinedSetAndDuplicateRemove,
            tCombinedMany
          )

          tLongVal <- bodyToken(configPath, "PATCH", tooLongValueConfig)
          rLongVal <- sendJson(backend, Method.PATCH, configPath, tooLongValueConfig, tLongVal)

          invocations <- calls.get
        } yield {
          assertEquals(invocations, 0, "oversized config payloads must never reach TopicAdminUseCase")
          List(rCreateMany, rCreateCtrl, rRemoveMany, rCombinedMany, rLongVal).foreach { resp =>
            assertEquals(resp.code, StatusCode.BadRequest, resp.body.toString)
            val env = decodeBody[ErrorEnvelope](resp)
            assertEquals(env.code, ErrorCode.Validation.wire)
            assertEquals(env.details.flatMap(_.field), List("config"))
          }
        }
      }
    }
  }

  test("PATCH /config returns 200 Section.Unavailable when post-write read-back fails") {
    val configPath = TopicTestServer.path("/topics/orders/config")
    val configReq = UpdateTopicConfigRequest(Map("retention.ms" -> "1000"), Nil)
    val timeoutErr = TopicErrors.toKui(TopicError.Unreachable("timed out", retryable = true))
    val unreachableErr = TopicErrors.toKui(TopicError.Unreachable("connection refused", retryable = false))

    val timeoutCheck = TopicTestServer
      .resource(emptySnapshot, configuredReadBack = Some(Right(Left(timeoutErr))))
      .use { server =>
        for {
          token <- bodyToken(configPath, "PATCH", configReq)
          resp <- sendJson(server.backend, Method.PATCH, configPath, configReq, token)
        } yield {
          assertEquals(resp.code, StatusCode.Ok, resp.body.toString)
          decodeBody[TopicConfigResponse](resp).config match {
            case Section.Unavailable(reason, message, since) =>
              assertEquals(reason, ReasonCode.UpstreamTimeout)
              assertEquals(message, timeoutErr.message)
              assert(since.isDefined)
            case other =>
              fail(s"expected Section.Unavailable on read-back timeout, got $other")
          }
        }
      }

    val unreachableCheck = TopicTestServer
      .resource(emptySnapshot, configuredReadBack = Some(Right(Left(unreachableErr))))
      .use { server =>
        for {
          token <- bodyToken(configPath, "PATCH", configReq)
          resp <- sendJson(server.backend, Method.PATCH, configPath, configReq, token)
        } yield {
          assertEquals(resp.code, StatusCode.Ok, resp.body.toString)
          decodeBody[TopicConfigResponse](resp).config match {
            case Section.Unavailable(reason, message, since) =>
              assertEquals(reason, ReasonCode.UpstreamUnavailable)
              assertEquals(message, unreachableErr.message)
              assert(since.isDefined)
            case other =>
              fail(s"expected Section.Unavailable on read-back failure, got $other")
          }
        }
      }

    timeoutCheck *> unreachableCheck
  }

  test("PATCH /config consumes alterConfigResult directly for ReadBack and ReadBackUnavailable") {
    val configPath = TopicTestServer.path("/topics/orders/config")
    val configReq = UpdateTopicConfigRequest(Map("retention.ms" -> "1000"), Nil)
    val timeoutErr = TopicErrors.toKui(TopicError.Unreachable("timed out", retryable = true))

    def backendWithResult(result: Either[KuiError, ConfigAlterResult]): Resource[IO, Backend[IO]] =
      OtelJavaTestkit.inMemory[IO]().evalMap { testkit =>
        for {
          logger <- FakeStructuredLogger[IO]
          rejections <- TopicTestServer.rejectionCounter(testkit)
          refreshes <- Ref.of[IO, List[ClusterId]](Nil)
          telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
          interceptors <- TopicApi.interceptors[IO](telemetry, rejections, logger)
        } yield {
          val stub = new TopicAdminUseCase[IO] {
            def create(
                principal: Principal,
                cluster: ClusterId,
                spec: NewTopicSpec
            ): IO[Either[KuiError, CreatedTopic]] = IO.pure(Left(TopicTestServer.NotConfigured))

            def alterConfig(
                principal: Principal,
                cluster: ClusterId,
                topic: TopicName,
                change: TopicConfigChange
            ): IO[Either[KuiError, TopicConfigView]] = IO.pure(Left(TopicTestServer.NotConfigured))

            override def alterConfigResult(
                principal: Principal,
                cluster: ClusterId,
                topic: TopicName,
                change: TopicConfigChange
            )(using cats.Functor[IO]): IO[Either[KuiError, ConfigAlterResult]] = IO.pure(result)

            def planPartitions(
                cluster: ClusterId,
                topic: TopicName,
                target: Int
            ): IO[Either[KuiError, Planned[PartitionPlan]]] = IO.pure(Left(TopicTestServer.NotConfigured))

            def applyPartitions(
                principal: Principal,
                cluster: ClusterId,
                topic: TopicName,
                token: String
            ): IO[Either[KuiError, PartitionPlan]] = IO.pure(Left(TopicTestServer.NotConfigured))

            def planDelete(
                cluster: ClusterId,
                topic: TopicName
            ): IO[Either[KuiError, Planned[DeletionPlan]]] = IO.pure(Left(TopicTestServer.NotConfigured))

            def applyDelete(
                principal: Principal,
                cluster: ClusterId,
                topic: TopicName,
                token: String
            ): IO[Either[KuiError, DeletionPlan]] = IO.pure(Left(TopicTestServer.NotConfigured))
          }

          val catsMonadError: sttp.monad.MonadError[IO] = summon
          val routes = TopicApi.routes[IO](
            new TopicTestServer.StubSnapshots(emptySnapshot, refreshes),
            new TopicTestServer.StubDetail(Left(TopicError.NotFound(orders))),
            new TopicTestServer.StubConfig(Right(TopicConfigView.of(Nil))),
            stub,
            new TopicTestServer.StubCapabilities(Nil),
            Nil,
            TopicTestServer.codec,
            rejections,
            logger,
            RbacGuard.fromPolicy[IO](RbacPolicy.Disabled, _ => ClusterFlags.Writable, logger)
          )

          TapirStubInterpreter(interceptors, BackendStub[IO](catsMonadError))
            .whenServerEndpointsRunLogic(routes)
            .backend()
        }
      }

    val readBackCheck = backendWithResult(Right(ConfigAlterResult.ReadBack(sampleConfigView))).use { backend =>
      for {
        token <- bodyToken(configPath, "PATCH", configReq)
        resp <- sendJson(backend, Method.PATCH, configPath, configReq, token)
      } yield {
        assertEquals(resp.code, StatusCode.Ok, resp.body.toString)
        decodeBody[TopicConfigResponse](resp).config match {
          case Section.Ok(TopicConfigViewDto.Entries(entries), _) =>
            assertEquals(entries.map(_.name), List("retention.ms"))
          case other =>
            fail(s"expected Section.Ok entries, got $other")
        }
      }
    }

    val unavailableCheck =
      backendWithResult(Right(ConfigAlterResult.ReadBackUnavailable(timeoutErr))).use { backend =>
        for {
          token <- bodyToken(configPath, "PATCH", configReq)
          resp <- sendJson(backend, Method.PATCH, configPath, configReq, token)
        } yield {
          assertEquals(resp.code, StatusCode.Ok, resp.body.toString)
          decodeBody[TopicConfigResponse](resp).config match {
            case Section.Unavailable(reason, message, since) =>
              assertEquals(reason, ReasonCode.UpstreamTimeout)
              assertEquals(message, timeoutErr.message)
              assert(since.isDefined)
            case other =>
              fail(s"expected Section.Unavailable, got $other")
          }
        }
      }

    readBackCheck *> unavailableCheck
  }

  // ------------------------------------------------------------------ RBAC and read-only refusals

  test("RBAC and read-only cluster policies refuse mutation endpoints with 403 KUI-FORBIDDEN") {
    val viewerRole = RoleName.unsafe("viewer")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val planDelPath = TopicTestServer.path("/topics/orders/deletion/plan")
    val deletePath = TopicTestServer.path("/topics/orders?token=tok")
    val configReq = UpdateTopicConfigRequest(Map("retention.ms" -> "1000"), Nil)

    val rbacCheck = TopicTestServer
      .resource(
        emptySnapshot,
        configured = Right(sampleConfigView),
        deletionPlan = Right(Planned(sampleDeletionPlan, "tok", expiresAt)),
        deleted = Right(sampleDeletionPlan),
        rbac = policyGranting(viewerRole, ".*", Action.TopicView)
      )
      .use { server =>
        for {
          tCfg <- bodyToken(configPath, "PATCH", configReq, roles = Set(viewerRole))
          rCfg <- sendJson(server.backend, Method.PATCH, configPath, configReq, tCfg)
          tDel <- lineToken(deletePath, "DELETE", roles = Set(viewerRole))
          rDel <- sendNoBody(server.backend, Method.DELETE, deletePath, tDel)
        } yield {
          assertEquals(rCfg.code, StatusCode.Forbidden, rCfg.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rCfg).code, ErrorCode.Forbidden.wire)
          assertEquals(rDel.code, StatusCode.Forbidden, rDel.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rDel).code, ErrorCode.Forbidden.wire)
        }
      }

    val readOnlyCheck = TopicTestServer
      .resource(
        emptySnapshot,
        deletionPlan = Right(Planned(sampleDeletionPlan, "tok", expiresAt)),
        deleted = Right(sampleDeletionPlan),
        clusterFlags = Map(cluster -> ClusterFlags(readOnly = true))
      )
      .use { server =>
        for {
          tPlan <- lineToken(planDelPath, "POST")
          rPlan <- sendNoBody(server.backend, Method.POST, planDelPath, tPlan)
          tDel <- lineToken(deletePath, "DELETE")
          rDel <- sendNoBody(server.backend, Method.DELETE, deletePath, tDel)
        } yield {
          assertEquals(rPlan.code, StatusCode.Forbidden, rPlan.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rPlan).code, ErrorCode.Forbidden.wire)
          assertEquals(rDel.code, StatusCode.Forbidden, rDel.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rDel).code, ErrorCode.Forbidden.wire)
        }
      }

    rbacCheck *> readOnlyCheck
  }

  test("POST /topics enforces pattern-scoped body RBAC without invoking TopicAdminUseCase on denial") {
    val sandboxRole = RoleName.unsafe("sandbox-creator")
    val createPath = TopicTestServer.path("/topics")
    val allowedTopic = TopicName.unsafe("sandbox.events")
    val deniedTopic = TopicName.unsafe("prod.payments")
    val allowedReq = CreateTopicRequest(allowedTopic, Some(3), Some(1), Map.empty)
    val deniedReq = CreateTopicRequest(deniedTopic, Some(3), Some(1), Map.empty)
    val policy = policyGranting(sandboxRole, "sandbox\\..*", Action.TopicCreate)

    Ref.of[IO, Int](0).flatMap { calls =>
      spyBackend(
        calls,
        rbac = policy,
        created = Right(CreatedTopic(cluster, allowedTopic, Some(3), Some(1)))
      ).use { backend =>
        for {
          tDenied <- bodyToken(createPath, "POST", deniedReq, roles = Set(sandboxRole))
          rDenied <- sendJson(backend, Method.POST, createPath, deniedReq, tDenied)
          callsAfterDenied <- calls.get
          tAllowed <- bodyToken(createPath, "POST", allowedReq, roles = Set(sandboxRole))
          rAllowed <- sendJson(backend, Method.POST, createPath, allowedReq, tAllowed)
          callsAfterAllowed <- calls.get
        } yield {
          assertEquals(rDenied.code, StatusCode.Forbidden, rDenied.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rDenied).code, ErrorCode.Forbidden.wire)
          assertEquals(
            callsAfterDenied,
            0,
            "pattern-denied POST /topics must never invoke TopicAdminUseCase.create"
          )

          assertEquals(rAllowed.code, StatusCode.Ok, rAllowed.body.toString)
          assertEquals(
            decodeBody[CreatedTopicDto](rAllowed),
            CreatedTopicDto(cluster, allowedTopic, Some(3), Some(1))
          )
          assertEquals(callsAfterAllowed, 1)
        }
      }
    }
  }

  // ----------------------------------------------------------------------------- error envelopes

  test("TopicError and ReadOnly failures from TopicAdminUseCase map to their exact HTTP status and code") {
    val createPath = TopicTestServer.path("/topics")
    val configPath = TopicTestServer.path("/topics/orders/config")
    val planPartPath = TopicTestServer.path("/topics/orders/partitions/plan")
    val applyPartPath = TopicTestServer.path("/topics/orders/partitions")
    val deletePath = TopicTestServer.path("/topics/orders?token=tok")

    val createReq = CreateTopicRequest(orders, Some(3), Some(1), Map.empty)
    val configReq = UpdateTopicConfigRequest(Map("retention.ms" -> "1000"), Nil)
    val planPartReq = PartitionIncreaseRequest(6)
    val confirmPartReq = ConfirmRequest("tok")

    TopicTestServer
      .resource(
        emptySnapshot,
        created = Left(TopicErrors.toKui(TopicError.AlreadyExists(orders))),
        configured = Left(TopicErrors.toKui(TopicError.Rejected("unknown config key"))),
        partitionPlan = Left(TopicErrors.toKui(TopicError.NotFound(orders))),
        partitionsApplied = Left(TopicErrors.toKui(TopicError.Unreachable("timed out", retryable = true))),
        deleted = Left(ApplicationError.Refused(ErrorCode.ReadOnly, "cluster is read-only"))
      )
      .use { server =>
        for {
          tCreate <- bodyToken(createPath, "POST", createReq)
          rExists <- sendJson(server.backend, Method.POST, createPath, createReq, tCreate)

          tConfig <- bodyToken(configPath, "PATCH", configReq)
          rRejected <- sendJson(server.backend, Method.PATCH, configPath, configReq, tConfig)

          tPlan <- bodyToken(planPartPath, "POST", planPartReq)
          rNotFound <- sendJson(server.backend, Method.POST, planPartPath, planPartReq, tPlan)

          tApply <- bodyToken(applyPartPath, "POST", confirmPartReq)
          rTimeout <- sendJson(server.backend, Method.POST, applyPartPath, confirmPartReq, tApply)

          tDel <- lineToken(deletePath, "DELETE")
          rReadOnly <- sendNoBody(server.backend, Method.DELETE, deletePath, tDel)
        } yield {
          assertEquals(rExists.code, StatusCode.Conflict, rExists.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rExists).code, ErrorCode.InvalidState.wire)

          assertEquals(rRejected.code, StatusCode.BadRequest, rRejected.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rRejected).code, ErrorCode.Validation.wire)

          assertEquals(rNotFound.code, StatusCode.NotFound, rNotFound.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rNotFound).code, ErrorCode.TopicNotFound.wire)

          assertEquals(rTimeout.code, StatusCode.GatewayTimeout, rTimeout.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rTimeout).code, ErrorCode.Timeout.wire)

          assertEquals(rReadOnly.code, StatusCode.MethodNotAllowed, rReadOnly.body.toString)
          assertEquals(decodeBody[ErrorEnvelope](rReadOnly).code, ErrorCode.ReadOnly.wire)
        }
      }
  }

  // ------------------------------------------------------------------ contract-domain parity

  test(
    "TopicAdminEndpoints operation names, authorization keys, and destructive markers match TopicMutation"
  ) {
    val mutationOps = TopicAdminEndpoints.all
      .flatMap(_.attribute(KuiEndpoint.MutationKey))
      .map(_.operation)
      .distinct
      .sorted

    assertEquals(mutationOps, TopicMutation.All.map(_.operation).sorted)

    TopicAdminEndpoints.all.foreach { endpoint =>
      val label = endpoint.info.name.getOrElse(endpoint.showPathTemplate())
      val mutation = endpoint
        .attribute(KuiEndpoint.MutationKey)
        .getOrElse(fail(s"$label is missing KuiEndpoint.MutationKey"))
      val auth = endpoint
        .attribute(EndpointAuthorization.Key)
        .getOrElse(fail(s"$label is missing EndpointAuthorization.Key"))

      assertEquals(
        auth.operation,
        mutation.operation,
        s"$label EndpointAuthorization operation drifted from MutationKey operation"
      )
    }

    assertEquals(
      TopicAdminEndpoints.destructive.flatMap(_.attribute(KuiEndpoint.MutationKey)).map(_.operation).sorted,
      TopicMutation.All.filter(_.destructive).map(_.operation).sorted
    )
  }
}
