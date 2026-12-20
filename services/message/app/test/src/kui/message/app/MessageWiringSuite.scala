package kui.message.app

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.annotation.nowarn
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.kernel.Resource
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.circe.parser.decode
import io.circe.syntax.*
import io.opentelemetry.sdk.metrics.data.MetricData
import org.typelevel.otel4s.metrics.{Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.cache.CacheMetrics
import kui.config.{
  ClusterConfig,
  LiveClusterState,
  MaskingConfig,
  RegistryAuthConfig,
  SafeUrl,
  SchemaRegistrySettings,
  UrlPolicy
}
import kui.contracts.capability.ServiceCapabilities
import kui.contracts.message.DecodedPayloadDto
import kui.contracts.{ErrorEnvelope, HttpHeaders, KuiEndpoint}
import kui.http.principal.{RbacGuard, SecuredRoutes}
import kui.kernel.cluster.{AdminTuning, BootstrapServers, ClientProperties, ClusterSecurity}
import kui.kernel.error.ErrorCode
import kui.kernel.serde.{SerdeName, Target}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName, UserName}
import kui.message.api.MessageApi
import kui.message.application.produce.{MutationGuard, ResendLimits}
import kui.message.contract.{
  FilterIdDto,
  FilterRegistrationDto,
  FilterTestDto,
  FilterTestResultDto,
  MessageDto,
  MessageMutationEndpoints,
  OffsetRangeDto,
  ProduceRequestDto,
  ResendRequestDto
}
import kui.message.infrastructure.{BrowseTuning, ConfiguredClusterProfiles}
import kui.observability.{MetricNames, Telemetry}
import kui.security.audit.{AuditSink, MutationKind, MutationOutcome, MutationRecord}
import kui.security.masking.{KeepEnds, MaskingKind, MaskingRule}
import kui.security.rbac.{ClusterFlags, RbacPolicy}
import kui.security.{
  JwsPrincipalCodec,
  Principal,
  PrincipalClaims,
  PrincipalCodec,
  PrincipalKind,
  RequestDigests,
  SigningKey
}
import kui.serde.confluent.{
  AvroPayload,
  SchemaRegistry,
  SchemaRegistryAuth,
  SchemaRegistrySerde,
  SchemaRegistrySerdeFactory,
  WireFormat
}
import kui.serde.{DeserializeResult, SerdeProfile, SerdeRegistryMetrics}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The cursor-signing key, and the two numbers this composition root pins.
  *
  * `services/message/app` declared a test module in `build.mill` and shipped no test source, so the whole of
  * this file was ungated: a cursor is trusted precisely because it was signed, and a key that was a literal —
  * or sixteen bytes instead of thirty-two — would let anyone mint a cursor naming any cluster with every
  * suite in the repository green.
  */
final class MessageWiringSuite extends KuiIOSuite {

  test("each process's cursor key is freshly random, and never a literal") {
    // Two keys, taken the way the composition root takes one. Equal keys mean either a constant or a
    // seeded generator; both are the failure `newCursorKey`'s own docstring argues against.
    for {
      first <- MessageWiring.newCursorKey[IO]
      second <- MessageWiring.newCursorKey[IO]
    } yield {
      assertEquals(first.value.length, MessageWiring.CursorKeyBytes)
      assert(
        !java.util.Arrays.equals(first.value, second.value),
        "two cursor keys minted in one process were identical, so the key is predictable"
      )
      assert(
        first.value.exists(_ != 0.toByte),
        "the cursor key is all zeroes, which is a literal wearing a random's clothes"
      )
    }
  }

  test("the key is 256 bits, which is the block size HMAC-SHA256 wants") {
    // Written out rather than read from the constant, for the reason `SchemaWiringSuite` gives: a case
    // that reads the constant it is checking passes at every value of it.
    assertEquals(MessageWiring.CursorKeyBytes, 32)
  }

  test("cursorKeyFor rejects configured keys shorter than 32 bytes without logging the secret") {
    val shortSecret = "too-short-cursor-key"
    for {
      logger <- FakeStructuredLogger[IO]
      emptyAttempt <- MessageWiring.cursorKeyFor[IO](Some(Secret("")), logger).attempt
      shortAttempt <- MessageWiring.cursorKeyFor[IO](Some(Secret(shortSecret)), logger).attempt
      valid <- MessageWiring.cursorKeyFor[IO](Some(Secret("0123456789abcdef0123456789abcdef")), logger)
      entries <- logger.entries
    } yield {
      emptyAttempt match {
        case Left(error: IllegalArgumentException) =>
          assert(error.getMessage.contains("32"), error.getMessage)
        case other => fail(s"expected IllegalArgumentException for empty key, got $other")
      }
      shortAttempt match {
        case Left(error: IllegalArgumentException) =>
          assert(error.getMessage.contains("32"), error.getMessage)
          assert(!error.getMessage.contains(shortSecret), error.getMessage)
        case other => fail(s"expected IllegalArgumentException for short key, got $other")
      }
      assertEquals(valid.value.length, 32)
      assert(!entries.exists(_.message.contains(shortSecret)))
    }
  }

  test("makeWithLiveReadOnly fails fast when cursorKey is shorter than 32 bytes") {
    val shortSecret = "short-key-never-logged"
    FakeStructuredLogger[IO].flatMap { logger =>
      MessageWiring
        .makeWithLiveReadOnly[IO](
          clusters = List(registryCluster("bare", None)),
          policy = UrlPolicy.Dev,
          rbac = RbacPolicy.Disabled,
          cursorKey = Some(Secret(shortSecret)),
          telemetry = Telemetry.noop[IO],
          principals = testPrincipalCodec,
          logger = logger,
          readOnlyOf = IO.pure(_ => None)
        )
        .use(_ => IO.unit)
        .attempt
        .flatMap { outcome =>
          logger.entries.map { entries =>
            outcome match {
              case Left(error: IllegalArgumentException) =>
                assert(error.getMessage.contains("32"), error.getMessage)
                assert(!error.getMessage.contains(shortSecret), error.getMessage)
              case other => fail(s"expected startup IllegalArgumentException, got $other")
            }
            assert(!entries.exists(_.message.contains(shortSecret)))
          }
        }
    }
  }

  test("the service and its instrumentation are named the same thing everywhere") {
    // A dashboard filtering on the meter's scope and a log search filtering on `service.name` have to
    // agree; nothing else in this repository compares them.
    assertEquals(MessageWiring.Instrumentation, "kui.message")
    assertEquals(kui.message.api.MessageApi.Id.value, "message")
    assertEquals(ClusterSerdeFactories.Attribution.value, "message")
  }

  test("the serde profile version is one, because a restart is what changes a static profile") {
    // It keys the serde registry's caches. Moving it without moving the cache keys would serve a
    // decoded record from the previous profile; it starts mattering when profiles become editable.
    assertEquals(MessageWiring.ProfileVersion, 1L)
  }

  // ------------------------------------------------------------------ the start-up line about masking

  /** A cluster whose masking rules name the things an operator would least like printed. */
  private def masked(rules: List[MaskingRule]): ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe("prod"),
      name = "Production",
      bootstrapServers = BootstrapServers.unsafe("prod-broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      masking = MaskingConfig(rules)
    )

  private val twoRules: List[MaskingRule] = List(
    MaskingRule(
      MaskingKind.Mask("*", KeepEnds(0, 4)),
      Some(NonEmptyList.of("nationalInsuranceNumber")),
      None,
      None,
      Some("payments\\.settlements".r)
    ),
    MaskingRule(MaskingKind.Remove, None, Some(".*[Pp]assword.*".r), None, None)
  )

  test("the start-up line says how many masking rules are in force and names none of them") {
    // W9-06/F3. `MaskingConfig.toString` makes this choice and `MaskingConfigSuite` asserts it; this is the
    // SECOND place that prints the same fact, it is the one an operator reads in `docker logs`, and it had
    // no case anywhere. Changing `${cluster.masking.rules.size}` to `${cluster.masking.rules}` left the
    // scoped suite and `./scripts/run-tests.sh` green while printing every masked field name and topic
    // pattern into the log — a shortlist of exactly where this cluster's secrets are, published by the
    // process that exists to hide them.
    //
    // The assertion is over the rendered line rather than over a substring of the roster, because
    // `MaskingRule` is a case class and its own `toString` is what the mutation reaches for.
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring.describeMasking[IO](List(masked(twoRules)), logger)
      entries <- logger.entries
    } yield {
      assertEquals(entries.map(_.level), List("info"))

      val line = entries.head.message
      assert(line.contains("2 rule(s)"), clue = line)
      assert(line.contains("prod"), clue = line)
      assert(!line.contains("nationalInsuranceNumber"), clue = line)
      assert(!line.contains("payments"), clue = line)
      assert(!line.contains("[Pp]assword"), clue = line)
      // And no rule rendered as itself. `MaskingRule` is a case class, so the roster reaches the log
      // through its generated `toString` — which is what the one-word mutation prints. The kinds are as
      // telling as the field names: "this cluster removes something" is itself a fact about the data.
      assert(!line.contains("MaskingRule("), clue = line)
      assert(!line.contains("KeepEnds"), clue = line)
      // W10-04/F3, closed by W10-A2. The count and the absent roster were asserted and the *claim* was
      // not: inverting the sentence to "Masking is also applied on produce and resend" left this case, the
      // scoped suite and `./scripts/run-tests.sh` green. It is the half of the line an operator acts on —
      // the difference between "the topic still holds the real value" and "producing through KUI is safe"
      // — and the same sentence is published in `docs/operations/configuration.md`, so with nothing
      // reading either the two could disagree silently and both look authoritative.
      assert(line.contains("never applied on produce"), clue = line)
      assert(line.contains("resend"), clue = line)
    }
  }

  test("the mask this process browses through records kui.masking.applied to a real meter") {
    OtelJavaTestkit
      .inMemory[IO]()
      .use { testkit =>
        for {
          meter <- testkit.meterProvider.get(MessageWiring.Instrumentation)
          masking <- MessageWiring.maskingFor[IO](List(masked(twoRules)), meter)
          // `payments.settlements` is what `twoRules`' first rule scopes itself to, so this is a read on
          // which a rule really is in force — the only shape on which the series is written at all.
          _ <- masking.forTopic(ClusterId.unsafe("prod"), TopicName.unsafe("payments.settlements"))
          collected <- testkit.collectMetrics
        } yield {
          val points = metricPoints(collected.toList, MetricNames.MaskingApplied)

          assert(
            points.nonEmpty,
            "nothing recorded kui.masking.applied for a masked read, so this process holds a silent adapter"
          )
          // Both halves of the record, because `ConfiguredRecordMasking` decides them separately and the
          // second rule of `twoRules` is unscoped, so it reaches the keys as well as the values.
          assertEquals(
            points.map(_(MetricNames.Attr.Target)).sorted,
            List(Target.Key.label, Target.Value.label).sorted
          )
          points.foreach { attributes =>
            assertEquals(attributes(MetricNames.Attr.Cluster), "prod")
            assertEquals(attributes(MetricNames.Attr.Topic), "payments.settlements")
          }
        }
      }
  }

  test("makeWithLiveReadOnly wires CEL filter routes and records real filter, cache, and auth metrics") {
    val codec = testPrincipalCodec
    val registerPath = "/internal/v1/clusters/prod/messages/filters"
    val testPath = "/internal/v1/clusters/prod/messages/filters/test"
    val unknownRegisterPath = "/internal/v1/clusters/ghost/messages/filters"
    val unknownTestPath = "/internal/v1/clusters/ghost/messages/filters/test"
    val validFilter = FilterRegistrationDto("record.value.ok == true", Some("ok-only"))
    val invalidFilter = FilterRegistrationDto("record.value.==", None)
    val matchingSample = FilterTestDto(
      "record.value.ok == true",
      sampleMessage("""{"ok":true}""")
    )
    val nonMatchingSample = FilterTestDto(
      "record.value.ok == true",
      sampleMessage("""{"ok":false}""")
    )
    val runtimeErrorSample = FilterTestDto(
      "record.value.missing_field == 1",
      sampleMessage("""{"ok":true}""")
    )

    OtelJavaTestkit
      .inMemory[IO]()
      .use { testkit =>
        val telemetry = telemetryFrom(testkit)
        FakeStructuredLogger[IO].flatMap { logger =>
          MessageWiring
            .makeWithLiveReadOnly[IO](
              clusters = List(masked(twoRules)),
              policy = UrlPolicy.Dev,
              rbac = RbacPolicy.Disabled,
              cursorKey = Some(Secret("0123456789abcdef0123456789abcdef")),
              telemetry = telemetry,
              principals = codec,
              logger = logger,
              readOnlyOf = IO.pure(_ => None)
            )
            .use { server =>
              val backend = TapirStreamStubInterpreter(
                server.interceptors,
                StreamBackendStub[IO, Fs2Streams[IO]](summon)
              )
                .whenServerEndpointsRunLogic(server.routes)
                .backend()

              def postSigned(path: String, signedBody: Array[Byte], body: String): IO[Response[String]] =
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
                      requestDigest = RequestDigests.of("POST", path, signedBody)
                    )
                  )
                  resp <- basicRequest
                    .post(uri"${s"http://message$path"}")
                    .header(KuiEndpoint.PrincipalHeader, signed.value)
                    .contentType("application/json")
                    .body(body)
                    .response(asStringAlways)
                    .send(backend)
                } yield resp

              for {
                reg1 <- postSigned(
                  registerPath,
                  SecuredRoutes.bodyBytes(validFilter),
                  validFilter.asJson.noSpaces
                )
                reg2 <- postSigned(
                  registerPath,
                  SecuredRoutes.bodyBytes(validFilter),
                  validFilter.asJson.noSpaces
                )
                badReg <- postSigned(
                  registerPath,
                  SecuredRoutes.bodyBytes(invalidFilter),
                  invalidFilter.asJson.noSpaces
                )
                matched <- postSigned(
                  testPath,
                  SecuredRoutes.bodyBytes(matchingSample),
                  matchingSample.asJson.noSpaces
                )
                unmatched <- postSigned(
                  testPath,
                  SecuredRoutes.bodyBytes(nonMatchingSample),
                  nonMatchingSample.asJson.noSpaces
                )
                errored <- postSigned(
                  testPath,
                  SecuredRoutes.bodyBytes(runtimeErrorSample),
                  runtimeErrorSample.asJson.noSpaces
                )
                tampered <- postSigned(
                  registerPath,
                  SecuredRoutes.bodyBytes(validFilter),
                  invalidFilter.asJson.noSpaces
                )
                unknownReg <- postSigned(
                  unknownRegisterPath,
                  SecuredRoutes.bodyBytes(validFilter),
                  validFilter.asJson.noSpaces
                )
                unknownTest <- postSigned(
                  unknownTestPath,
                  SecuredRoutes.bodyBytes(matchingSample),
                  matchingSample.asJson.noSpaces
                )
                collected <- testkit.collectMetrics
              } yield {
                assertEquals(reg1.code.code, 200, reg1.body)
                assertEquals(reg2.code.code, 200, reg2.body)
                val id1 = decode[FilterIdDto](reg1.body).fold(e => fail(s"bad FilterIdDto: $e"), _.id)
                val id2 = decode[FilterIdDto](reg2.body).fold(e => fail(s"bad FilterIdDto: $e"), _.id)
                assertEquals(id1, id2)
                assert(id1.matches("^[0-9a-f]{16}$"), s"unexpected filter id: $id1")

                assertEquals(badReg.code.code, 400, badReg.body)
                val badRegEnv = decode[ErrorEnvelope](badReg.body)
                  .fold(e => fail(s"bad ErrorEnvelope: $e"), identity)
                assertEquals(badRegEnv.code, ErrorCode.FilterCompile.wire)
                assert(
                  badRegEnv.details.nonEmpty && badRegEnv.details.flatMap(_.field).forall(_ == "source"),
                  s"expected compile error fields to be 'source', got ${badRegEnv.details}"
                )

                assertEquals(unknownReg.code.code, 404, unknownReg.body)
                assertEquals(
                  decode[ErrorEnvelope](unknownReg.body).map(_.code),
                  Right(ErrorCode.ClusterNotFound.wire)
                )
                assertEquals(unknownTest.code.code, 404, unknownTest.body)
                assertEquals(
                  decode[ErrorEnvelope](unknownTest.body).map(_.code),
                  Right(ErrorCode.ClusterNotFound.wire)
                )

                assertEquals(matched.code.code, 200, matched.body)
                assertEquals(
                  decode[FilterTestResultDto](matched.body),
                  Right(FilterTestResultDto(matched = true, error = None))
                )
                assertEquals(unmatched.code.code, 200, unmatched.body)
                assertEquals(
                  decode[FilterTestResultDto](unmatched.body),
                  Right(FilterTestResultDto(matched = false, error = None))
                )
                assertEquals(errored.code.code, 200, errored.body)
                val errDto = decode[FilterTestResultDto](errored.body)
                  .fold(e => fail(s"bad FilterTestResultDto: $e"), identity)
                assertEquals(errDto.matched, false)
                assert(errDto.error.exists(_.nonEmpty), s"expected runtime error detail, got $errDto")

                assertEquals(tampered.code.code, 401, tampered.body)

                val metrics = collected.toList
                val compileOutcomes =
                  metricPoints(metrics, MetricNames.FilterCompile)
                    .flatMap(_.get(MetricNames.Attr.Outcome))
                    .toSet
                assertEquals(compileOutcomes, Set("success", "failure"))
                assert(
                  metricPoints(metrics, MetricNames.FilterErrors).nonEmpty,
                  "wired FilterMetrics must record runtime filter evaluation errors"
                )
                assert(
                  metricPoints(metrics, MetricNames.CacheMisses)
                    .exists(_.get(MetricNames.Attr.Cluster).contains("prod")),
                  "wired CacheMetrics must record filter cache misses"
                )
                assert(
                  metricPoints(metrics, MetricNames.CacheHits)
                    .exists(_.get(MetricNames.Attr.Cluster).contains("prod")),
                  "wired CacheMetrics must record filter cache hits"
                )
                assert(
                  metricPoints(metrics, MetricNames.PrincipalRejected).nonEmpty,
                  "wired principal verification must record rejections to the in-memory meter"
                )
              }
            }
        }
      }
  }

  test(
    "makeWithLiveReadOnly enforces static read-only, live read-only toggles, and fail-closed unknown clusters on wired produce routes"
  ) {
    val codec = testPrincipalCodec
    val prod = ClusterId.unsafe("prod")
    val archive = ClusterId.unsafe("archive")
    val ghost = ClusterId.unsafe("ghost")
    val clusters = List(
      registryCluster(prod.value, None).copy(readOnly = false),
      registryCluster(archive.value, None).copy(readOnly = true)
    )
    // count = 0 fails request validation inside MessageMutationRoutes AFTER RBAC passes, so it cleanly
    // distinguishes "allowed by RBAC (400)" from "refused by RBAC (403)" without opening a Kafka producer.
    val invalidProduce = ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, None, count = 0)

    OtelJavaTestkit
      .inMemory[IO]()
      .use { testkit =>
        for {
          live <- Ref.of[IO, Map[ClusterId, Boolean]](Map(ghost -> false))
          logger <- FakeStructuredLogger[IO]
          _ <- MessageWiring
            .makeWithLiveReadOnly[IO](
              clusters = clusters,
              policy = UrlPolicy.Dev,
              rbac = RbacPolicy.Disabled,
              cursorKey = Some(Secret("0123456789abcdef0123456789abcdef")),
              telemetry = telemetryFrom(testkit),
              principals = codec,
              logger = logger,
              readOnlyOf = live.get.map(_.get)
            )
            .use { server =>
              val backend = TapirStreamStubInterpreter(
                server.interceptors,
                StreamBackendStub[IO, Fs2Streams[IO]](summon)
              )
                .whenServerEndpointsRunLogic(server.routes)
                .backend()

              def postProduce(clusterId: ClusterId): IO[Response[String]] = {
                val path = s"/internal/v1/clusters/${clusterId.value}/topics/orders/messages"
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
                      requestDigest = RequestDigests.of("POST", path, SecuredRoutes.bodyBytes(invalidProduce))
                    )
                  )
                  resp <- basicRequest
                    .post(uri"${s"http://message$path"}")
                    .header(KuiEndpoint.PrincipalHeader, signed.value)
                    .header(HttpHeaders.Csrf, "test-csrf")
                    .contentType("application/json")
                    .body(invalidProduce.asJson.noSpaces)
                    .response(asStringAlways)
                    .send(backend)
                } yield resp
              }

              for {
                archiveResp <- postProduce(archive)
                ghostResp <- postProduce(ghost)
                prodWritableResp <- postProduce(prod)
                _ <- live.update(_.updated(prod, true))
                prodReadOnlyResp <- postProduce(prod)
              } yield {
                assertEquals(archiveResp.code.code, 403, archiveResp.body)
                assertEquals(
                  decode[ErrorEnvelope](archiveResp.body).map(_.code),
                  Right(ErrorCode.Forbidden.wire)
                )

                assertEquals(ghostResp.code.code, 403, ghostResp.body)
                assertEquals(
                  decode[ErrorEnvelope](ghostResp.body).map(_.code),
                  Right(ErrorCode.Forbidden.wire)
                )

                assertEquals(prodWritableResp.code.code, 400, prodWritableResp.body)
                assertEquals(
                  decode[ErrorEnvelope](prodWritableResp.body).map(_.code),
                  Right(ErrorCode.Validation.wire)
                )

                assertEquals(prodReadOnlyResp.code.code, 403, prodReadOnlyResp.body)
                assertEquals(
                  decode[ErrorEnvelope](prodReadOnlyResp.body).map(_.code),
                  Right(ErrorCode.Forbidden.wire)
                )
              }
            }
        } yield ()
      }
  }

  test("a cluster that configures no masking says nothing at all, rather than saying zero") {
    // One line per cluster that masks, and silence for the rest. A "0 rule(s)" line on every cluster of a
    // deployment that masks nothing is noise an operator learns to skip, which is how the line that
    // matters gets skipped too.
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring.describeMasking[IO](List(masked(Nil), masked(twoRules)), logger)
      entries <- logger.entries
    } yield assertEquals(entries.size, 1, clue = entries.map(_.message).mkString("\n"))
  }

  // ------------------------------------------------------------------- the service's own permission flags

  test("the permission check fails closed on a cluster this process does not configure") {
    val writable = masked(Nil)
    val readOnly = masked(Nil).copy(id = ClusterId.unsafe("archive"), readOnly = true)
    val flags = MessageWiring.clusterFlagsFor(List(writable, readOnly))

    assertEquals(flags(ClusterId.unsafe("prod")), ClusterFlags(readOnly = false))
    assertEquals(flags(ClusterId.unsafe("archive")), ClusterFlags(readOnly = true))
    assertEquals(
      flags(ClusterId.unsafe("nowhere")),
      ClusterFlags(readOnly = true),
      clue = "an unknown cluster was treated as writable, so an altering request against it fails open"
    )
    assertEquals(MessageWiring.clusterFlagsFor(Nil)(ClusterId.unsafe("prod")), ClusterFlags(readOnly = true))
  }

  // ----------------------------------------------------------------- per-cluster registry pool isolation

  test("the pool each registry gets matches SchemaWiring.TransportCapacity and the 16-slot bulkhead") {
    assertEquals(MessageWiring.TransportCapacity.finite, 16)
    assertEquals(MessageWiring.TransportCapacity.streaming, 1)
    assertEquals(MessageWiring.TransportCapacity.queuedPerPool, 4)
    assertEquals(MessageWiring.MaxQueuedPerRegistry, 4)
    assertEquals(
      MessageWiring.MaxConcurrentBrowseConsumersPerCluster,
      kui.message.infrastructure.KafkaBrowseConsumer.DefaultMaxConcurrentPerCluster
    )
    assertEquals(MessageWiring.MaxConcurrentBrowseConsumersPerCluster, 16)
    assertEquals(
      MessageWiring.MaxConcurrentProducersPerCluster,
      kui.message.infrastructure.KafkaRecordProducer.DefaultMaxConcurrentPerCluster
    )
    assertEquals(MessageWiring.MaxConcurrentProducersPerCluster, 8)
  }

  test(
    "a stalled Schema Registry on one cluster holds only its own pool, so a healthy cluster keeps decoding"
  ) {
    // Regression for a single shared HttpTls pool of 10 connections behind every cluster's
    // SchemaRegistrySerdeFactory: exhausting all 10 slots on Cluster A starved Cluster B until Cluster B
    // timed out and opened its own circuit breaker.
    val stalledId = ClusterId.unsafe("stalled")
    val healthyId = ClusterId.unsafe("healthy")
    val bareId = ClusterId.unsafe("bare")
    val topic = TopicName.unsafe("orders")
    val sharedPool = kui.http.upstream.HttpTls.Capacity().finite
    val stringSchema = AvroPayload.parse("\"string\"").fold(why => fail(why), identity)
    val encodedHello = AvroPayload.encode(stringSchema, "\"hello\"").fold(why => fail(why), identity)

    def framedPayload(schemaId: Int): Array[Byte] = WireFormat.frame(schemaId, encodedHello)

    (loopbackRegistry(stallLookups = true), loopbackRegistry(stallLookups = false)).tupled.use {
      (stalled, healthy) =>
        val clusters = List(
          registryCluster(stalledId.value, Some(loopbackSettings(stalled, 30.seconds))),
          registryCluster(healthyId.value, Some(loopbackSettings(healthy, 3.seconds))),
          registryCluster(bareId.value, None)
        )

        FakeStructuredLogger[IO].flatMap { logger =>
          MessageWiring
            .serdesFor[IO](clusters, UrlPolicy.Dev, Telemetry.noop[IO], logger, CacheMetrics.noop[IO])
            .use { serdesByCluster =>
              val stalledSerdes = serdesByCluster(stalledId)
              val healthySerdes = serdesByCluster(healthyId)
              val bareSerdes = serdesByCluster(bareId)

              for {
                stalledSerde <- stalledSerdes
                  .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                  .map(_.fold(err => fail(s"stalled cluster serde unavailable: $err"), identity))
                stalledDecoder <- stalledSerde.deserializer(topic, Target.Value)
                healthySerde <- healthySerdes
                  .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                  .map(_.fold(err => fail(s"healthy cluster serde unavailable: $err"), identity))
                healthyDecoder <- healthySerde.deserializer(topic, Target.Value)
                bareResolved <- bareSerdes.resolve(topic, Target.Value, None)
                // Hold more requests in flight against the stalled registry than the old shared pool had.
                hung <- (1 to (sharedPool + 2)).toList
                  .parTraverse_(id => stalledDecoder.deserialize(Nil, framedPayload(id)).void)
                  .start
                _ <- eventually(IO(stalled.arrived.get))(_ >= sharedPool)
                concurrent <- (1 to 4).toList
                  .parTraverse(id => healthyDecoder.deserialize(Nil, framedPayload(id)))
                // Sequential burst afterwards: a breaker opened by pool starvation would refuse these.
                sequential <- (5 to 10).toList
                  .traverse(id => healthyDecoder.deserialize(Nil, framedPayload(id)))
                _ <- hung.cancel
                entries <- logger.entries
              } yield {
                assert(bareResolved.isRight, s"bare cluster should keep built-in serdes: $bareResolved")
                (concurrent ++ sequential).foreach {
                  case Right(DeserializeResult(value, _, _)) => assertEquals(value, "\"hello\"")
                  case other => fail(s"healthy cluster decode failed under sibling stall: $other")
                }
                assert(
                  !entries.exists(_.message == s"circuit for ${SchemaRegistry.UpstreamName} is now open"),
                  clue = entries.map(_.message)
                )
              }
            }
        }
    }
  }

  test("serdesFor probes multiple Schema Registries in parallel while preserving startup log order") {
    val clusterAId = ClusterId.unsafe("alpha")
    val clusterBId = ClusterId.unsafe("beta")
    val topic = TopicName.unsafe("orders")
    val stringSchema = AvroPayload.parse("\"string\"").fold(why => fail(why), identity)
    val encodedOk = AvroPayload.encode(stringSchema, "\"parallel-ok\"").fold(why => fail(why), identity)
    val framedPayload = WireFormat.frame(1, encodedOk)

    def barrierRegistry(probeBarrier: CountDownLatch): Resource[IO, LoopbackRegistry] =
      for {
        pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
          IO.blocking(pool.shutdownNow()).void
        )
        arrived <- Resource.eval(IO.delay(new AtomicInteger(0)))
        server <- Resource.make(
          IO.blocking {
            val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            server.setExecutor(pool)
            server.createContext(
              "/",
              (exchange: HttpExchange) => {
                val _ = exchange.getRequestBody.readAllBytes()
                val path = exchange.getRequestURI.getPath
                val _ = arrived.incrementAndGet()
                if path.contains(SchemaRegistrySerdeFactory.ProbeSubject) then {
                  probeBarrier.countDown()
                  val bothArrived = probeBarrier.await(5L, TimeUnit.SECONDS)
                  if bothArrived then {
                    val body = """{"error_code":40401,"message":"Subject not found"}""".getBytes(
                      StandardCharsets.UTF_8
                    )
                    exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                    exchange.sendResponseHeaders(404, body.length.toLong)
                    exchange.getResponseBody.write(body)
                  } else {
                    val body = """{"error_code":50001,"message":"Sequential probe deadlock"}""".getBytes(
                      StandardCharsets.UTF_8
                    )
                    exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                    exchange.sendResponseHeaders(500, body.length.toLong)
                    exchange.getResponseBody.write(body)
                  }
                  exchange.close()
                } else {
                  val body =
                    """{"schema":"\"string\"","schemaType":"AVRO"}""".getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                  exchange.sendResponseHeaders(200, body.length.toLong)
                  exchange.getResponseBody.write(body)
                  exchange.close()
                }
              }
            )
            server.start()
            server
          }
        )(server => IO.blocking(server.stop(0)))
      } yield new LoopbackRegistry(SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}"), arrived)

    val probeBarrier = new CountDownLatch(2)
    (barrierRegistry(probeBarrier), barrierRegistry(probeBarrier)).tupled.use { (regA, regB) =>
      val clusters = List(
        registryCluster(clusterAId.value, Some(loopbackSettings(regA, 3.seconds))),
        registryCluster(clusterBId.value, Some(loopbackSettings(regB, 3.seconds)))
      )

      FakeStructuredLogger[IO].flatMap { logger =>
        MessageWiring
          .serdesFor[IO](clusters, UrlPolicy.Dev, Telemetry.noop[IO], logger, CacheMetrics.noop[IO])
          .use { serdesByCluster =>
            for {
              serdeA <- serdesByCluster(clusterAId)
                .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                .map(_.fold(err => fail(s"cluster alpha serde unavailable: $err"), identity))
              serdeB <- serdesByCluster(clusterBId)
                .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                .map(_.fold(err => fail(s"cluster beta serde unavailable: $err"), identity))
              decA <- serdeA.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, framedPayload))
              decB <- serdeB.deserializer(topic, Target.Value).flatMap(_.deserialize(Nil, framedPayload))
              entries <- logger.entries
            } yield {
              assertEquals(probeBarrier.getCount, 0L, "both registry startup probes must run concurrently")
              List(decA, decB).foreach {
                case Right(DeserializeResult(value, _, _)) => assertEquals(value, "\"parallel-ok\"")
                case other => fail(s"expected parallel Avro decode success, got: $other")
              }
              val describeLines = entries.filter(_.level == "info").map(_.message)
              val alphaIndex = describeLines.indexWhere(_.contains("cluster 'alpha'"))
              val betaIndex = describeLines.indexWhere(_.contains("cluster 'beta'"))
              assert(
                alphaIndex >= 0 && betaIndex > alphaIndex,
                s"expected deterministic startup log ordering (alpha before beta), got: $describeLines"
              )
            }
          }
      }
    }
  }

  test("MessageWiring.make allocates SSE browse instruments once at startup") {
    val codec: PrincipalCodec[IO] =
      JwsPrincipalCodec
        .make[IO](
          NonEmptyList.of(
            SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
          ),
          "kui-gateway"
        )
        .getOrElse(fail("test key too short"))

    for {
      streamMeterLookups <- Ref.of[IO, Int](0)
      telemetry = new Telemetry[IO] {
        def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
        def meter(name: String): IO[Meter[IO]] =
          IO.whenA(name == "kui.stream")(streamMeterLookups.update(_ + 1)) *>
            MeterProvider.noop[IO].get(name)
      }
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring
        .make[IO](
          clusters = List(registryCluster("bare", None)),
          rbac = RbacPolicy.Disabled,
          cursorKey = None,
          telemetry = telemetry,
          principals = codec,
          logger = logger
        )
        .use(_ => IO.unit)
      lookups <- streamMeterLookups.get
    } yield assertEquals(lookups, 1)
  }

  // ------------------------------------------------------------------- live readOnly and UrlPolicy DI

  test("liveReadOnlyProfiles overrides static readOnly dynamically and never fabricates unknown clusters") {
    val prod = ClusterId.unsafe("prod")
    val archive = ClusterId.unsafe("archive")
    val ghost = ClusterId.unsafe("ghost")
    val statics = List(
      registryCluster(prod.value, None).copy(readOnly = false),
      registryCluster(archive.value, None).copy(readOnly = true)
    )
    val configured = ConfiguredClusterProfiles.of[IO](statics)

    for {
      live <- Ref.of[IO, Map[ClusterId, Boolean]](Map.empty)
      profiles = MessageWiring.liveReadOnlyProfiles[IO](configured, live.get.map(m => m.get))
      beforeProd <- profiles.cluster(prod)
      beforeArchive <- profiles.cluster(archive)
      _ <- live.set(Map(prod -> true, archive -> false, ghost -> false))
      afterProd <- profiles.cluster(prod)
      afterArchive <- profiles.cluster(archive)
      afterGhost <- profiles.cluster(ghost)
    } yield {
      assertEquals(beforeProd.map(_.readOnly), Right(false))
      assertEquals(beforeArchive.map(_.readOnly), Right(true))
      assertEquals(afterProd.map(_.readOnly), Right(true))
      assertEquals(afterArchive.map(_.readOnly), Right(false))
      assertEquals(afterGhost.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  test("MutationGuard wired with liveReadOnlyProfiles refuses writes as soon as readOnly flips to true") {
    val prod = ClusterId.unsafe("prod")
    val configured = ConfiguredClusterProfiles.of[IO](List(registryCluster(prod.value, None)))

    for {
      live <- Ref.of[IO, Map[ClusterId, Boolean]](Map.empty)
      auditLog <- Ref.of[IO, List[MutationRecord]](Nil)
      runs <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      sink: AuditSink[IO] = entry => auditLog.update(_ :+ entry)
      guard = MutationGuard.make[IO](
        MessageWiring.liveReadOnlyProfiles[IO](configured, live.get.map(m => m.get)),
        sink,
        logger
      )
      write = guard.guard(Principal.Anonymous, prod, MutationKind.Produce, "orders")(
        runs.update(_ + 1).as(Right(()))
      )
      whileWritable <- write
      _ <- live.set(Map(prod -> true))
      onceReadOnly <- write
      totalRuns <- runs.get
      records <- auditLog.get
    } yield {
      assertEquals(whileWritable, Right(()))
      assertEquals(onceReadOnly.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(totalRuns, 1)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Refused))
    }
  }

  test("liveClusterFlags and RbacGuard.live follow live readOnly and keep unknown clusters fail-closed") {
    val prod = ClusterId.unsafe("prod")
    val archive = ClusterId.unsafe("archive")
    val ghost = ClusterId.unsafe("ghost")
    val statics = List(
      registryCluster(prod.value, None).copy(readOnly = false),
      registryCluster(archive.value, None).copy(readOnly = true)
    )
    val segments = List("internal", "v1", "clusters", prod.value, "topics", "orders", "messages")
    val path = segments.mkString("/", "/", "")
    val ghostSegments = List("internal", "v1", "clusters", ghost.value, "topics", "orders", "messages")
    val ghostPath = ghostSegments.mkString("/", "/", "")

    for {
      live <- Ref.of[IO, Map[ClusterId, Boolean]](Map.empty)
      logger <- FakeStructuredLogger[IO]
      flagsF = MessageWiring.liveClusterFlags[IO](statics, live.get.map(m => m.get))
      guard = RbacGuard.live[IO](RbacPolicy.Disabled, flagsF, logger)
      beforeFlags <- flagsF
      allowed <- guard.authorizeSegments(
        Principal.Anonymous,
        MessageMutationEndpoints.produce,
        path,
        segments
      )
      _ <- live.set(Map(prod -> true, archive -> false, ghost -> false))
      afterFlags <- flagsF
      refused <- guard.authorizeSegments(
        Principal.Anonymous,
        MessageMutationEndpoints.produce,
        path,
        segments
      )
      ghostRefused <- guard.authorizeSegments(
        Principal.Anonymous,
        MessageMutationEndpoints.produce,
        ghostPath,
        ghostSegments
      )
    } yield {
      assertEquals(beforeFlags(prod), ClusterFlags(readOnly = false))
      assertEquals(beforeFlags(archive), ClusterFlags(readOnly = true))
      assertEquals(beforeFlags(ghost), ClusterFlags(readOnly = true))

      assertEquals(afterFlags(prod), ClusterFlags(readOnly = true))
      assertEquals(afterFlags(archive), ClusterFlags(readOnly = false))
      assertEquals(
        afterFlags(ghost),
        ClusterFlags(readOnly = true),
        "unknown cluster must stay fail-closed even if live lookup reports readOnly=false"
      )
      assertEquals(allowed, Right(()))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.Forbidden))
      assertEquals(ghostRefused.left.map(_.code), Left(ErrorCode.Forbidden))
    }
  }

  test("makeWithLiveReadOnly, UrlPolicy-injected make, and legacy make expose the same routes") {
    def routeTemplates(build: FakeStructuredLogger[IO] => Resource[IO, MessageServer[IO]]): IO[List[String]] =
      FakeStructuredLogger[IO].flatMap(logger =>
        build(logger).use(server =>
          IO.pure(server.routes.map(_.endpoint.showPathTemplate(showQueryParam = None)).sorted)
        )
      )

    val clusters = List(registryCluster("bare", None))
    val key = Some(Secret("0123456789abcdef0123456789abcdef"))

    for {
      viaLegacy <- routeTemplates(logger =>
        MessageWiring.make[IO](
          clusters,
          RbacPolicy.Disabled,
          key,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
      )
      viaPolicy <- routeTemplates(logger =>
        MessageWiring.make[IO](
          clusters,
          UrlPolicy.Dev,
          RbacPolicy.Disabled,
          key,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger
        )
      )
      viaLive <- routeTemplates(logger =>
        MessageWiring.makeWithLiveReadOnly[IO](
          clusters,
          UrlPolicy.Dev,
          RbacPolicy.Disabled,
          key,
          Telemetry.noop[IO],
          PrincipalCodec.inProcess[IO],
          logger,
          readOnlyOf = IO.pure(_ => Some(true))
        )
      )
    } yield {
      assert(viaLegacy.nonEmpty)
      assertEquals(viaPolicy, viaLegacy)
      assertEquals(viaLive, viaLegacy)
    }
  }

  // ------------------------------------------------------------------- OAuth Schema Registry wiring

  test(
    "ClusterSerdeFactories tokenUpstreamConfig isolates the token endpoint and canAuthenticate supports OAuth"
  ) {
    val issuer = SafeUrl.unsafe("http://issuer.internal:9000/oauth/token")
    val registryUrl = SafeUrl.unsafe("http://registry.internal:8081")
    val oauth = RegistryAuthConfig.OAuth(issuer, "kui-client", Secret("s3cr3t"), Some("schema.read"))
    val settings = SchemaRegistrySettings(NonEmptyList.one(registryUrl), oauth, 5.seconds)
    val upstream = ClusterSerdeFactories.tokenUpstreamConfig(
      ClusterId.unsafe("prod"),
      settings,
      issuer,
      UrlPolicy.Dev
    )

    assertEquals(upstream.urls.toList.map(_.value), List(issuer.value))
    assert(!upstream.urls.toList.map(_.value).contains(registryUrl.value))
    assertEquals(upstream.callTimeout, 5.seconds)
    assertEquals(ClusterSerdeFactories.canAuthenticate(RegistryAuthConfig.Anonymous), true)
    assertEquals(
      ClusterSerdeFactories.canAuthenticate(RegistryAuthConfig.Basic("u", Secret("p"))),
      true
    )
    assertEquals(ClusterSerdeFactories.canAuthenticate(oauth), true)
    assertEquals(
      ClusterSerdeFactories.auth(RegistryAuthConfig.Basic("u", Secret("p"))),
      SchemaRegistryAuth.basic("u", Secret("p"))
    )
    assertEquals(ClusterSerdeFactories.auth(oauth), SchemaRegistryAuth.External)
    assertEquals(
      ClusterSerdeFactories
        .registryConfig(settings, registryCluster("prod", Some(settings)), UrlPolicy.Dev)
        .auth,
      SchemaRegistryAuth.External
    )
  }

  test(
    "deprecated ClusterSerdeFactories.forCluster disables SchemaRegistry under OAuth without anonymous calls"
  ) {
    @nowarn("cat=deprecation")
    def callForCluster(
        cluster: ClusterConfig,
        backend: Backend[IO],
        logger: FakeStructuredLogger[IO]
    ) =
      ClusterSerdeFactories.forCluster[IO](
        cluster,
        backend,
        Telemetry.noop[IO],
        logger,
        CacheMetrics.noop[IO],
        UrlPolicy.Dev
      )

    val issuer = SafeUrl.unsafe("http://issuer.internal:9000/oauth/token")
    val registryUrl = SafeUrl.unsafe("http://registry.internal:8081")
    val oauth = RegistryAuthConfig.OAuth(issuer, "kui-client", Secret("s3cr3t"), Some("schema.read"))
    val settings = SchemaRegistrySettings(NonEmptyList.one(registryUrl), oauth, 5.seconds)
    val cluster = registryCluster("oauth-legacy", Some(settings))

    for {
      calls <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      stubBackend = sttp.client4.testing.BackendStub[IO](summon).whenAnyRequest.thenRespondF { _ =>
        calls.update(_ + 1).as(sttp.client4.testing.ResponseStub.adjust("unexpected"))
      }
      factories = callForCluster(cluster, stubBackend, logger)
      built <- factories match {
        case single :: Nil =>
          assertEquals(single.name, SerdeName.SchemaRegistry)
          assertEquals(single.describe, SchemaRegistrySerde.Description)
          single.create(SerdeProfile.unconfigured(cluster.id, 1L)).use(IO.pure)
        case other => fail(s"expected single disabled SchemaRegistry factory, got $other")
      }
      httpCalls <- calls.get
      entries <- logger.entries
    } yield {
      built match {
        case Left(reason) =>
          assert(reason.contains("OAuth"), reason)
          assert(reason.contains("resourceForCluster"), reason)
        case Right(serde) => fail(s"expected disabled factory Left under OAuth, got $serde")
      }
      assertEquals(httpCalls, 0, "deprecated forCluster must never issue anonymous HTTP calls for OAuth")
      assert(
        entries.exists(e => e.level == "warn" && e.message.contains("resourceForCluster")),
        clue = entries.map(e => s"${e.level}: ${e.message}")
      )
      assert(!entries.exists(_.message.contains("s3cr3t")))
    }
  }

  test("OAuth-authenticated Schema Registry obtains a bearer token and decodes Avro payloads end to end") {
    val clusterId = ClusterId.unsafe("oauth-prod")
    val topic = TopicName.unsafe("orders")
    val clientId = "kui-msg"
    val clientSecret = "super-secret-oauth-value"
    val issuedToken = "live-oauth-bearer-token-123"
    val stringSchema = AvroPayload.parse("\"string\"").fold(why => fail(why), identity)
    val encodedHello = AvroPayload.encode(stringSchema, "\"hello-oauth\"").fold(why => fail(why), identity)
    val framedPayload = WireFormat.frame(1, encodedHello)

    (
      loopbackTokenIssuer(clientId, clientSecret, Some("schema.read"), issuedToken),
      loopbackBearerRegistry(issuedToken)
    ).tupled.use { (issuer, registry) =>
      val settings = SchemaRegistrySettings(
        urls = NonEmptyList.one(registry.url),
        auth = RegistryAuthConfig.OAuth(
          tokenEndpoint = issuer.tokenUrl,
          clientId = clientId,
          clientSecret = Secret(clientSecret),
          scope = Some("schema.read")
        ),
        callTimeout = 5.seconds
      )
      val cluster = registryCluster(clusterId.value, Some(settings))

      FakeStructuredLogger[IO].flatMap { logger =>
        MessageWiring
          .serdesFor[IO](List(cluster), UrlPolicy.Dev, Telemetry.noop[IO], logger, CacheMetrics.noop[IO])
          .use { serdesByCluster =>
            val serdes = serdesByCluster(clusterId)
            for {
              serde <- serdes
                .resolve(topic, Target.Value, Some(SerdeName.SchemaRegistry))
                .map(_.fold(err => fail(s"OAuth SchemaRegistry serde unavailable: $err"), identity))
              decoder <- serde.deserializer(topic, Target.Value)
              decoded <- decoder.deserialize(Nil, framedPayload)
              entries <- logger.entries
            } yield {
              decoded match {
                case Right(DeserializeResult(value, _, _)) => assertEquals(value, "\"hello-oauth\"")
                case other => fail(s"expected OAuth Avro decode success, got: $other")
              }
              assertEquals(
                issuer.tokenRequests.get(),
                1,
                "token should be fetched once and cached across probe and schema lookup"
              )
              assert(
                registry.authorizedRequests.get() >= 2,
                "probe and schema lookup both ran with bearer auth"
              )
              assertEquals(entries.filter(_.level == "warn"), Nil, clue = entries.map(_.message))
              assert(
                !entries.exists(_.message.contains(clientSecret)),
                "OAuth client secret must never appear in startup logs"
              )
            }
          }
      }
    }
  }

  test(
    "serdesFor wires SerdeRegistry.dynamic, emits kui.serde.registry.built, and isolates failing registry metrics"
  ) {
    val clusters = List(registryCluster("prod", None), registryCluster("staging", None))

    OtelJavaTestkit
      .inMemory[IO]()
      .use { testkit =>
        for {
          logger <- FakeStructuredLogger[IO]
          _ <- MessageWiring
            .serdesFor[IO](
              clusters,
              UrlPolicy.Dev,
              telemetryFrom(testkit),
              logger,
              CacheMetrics.noop[IO]
            )
            .use(_ => IO.unit)
          collected <- testkit.collectMetrics
          entries <- logger.entries
          failingMetrics = new SerdeRegistryMetrics[IO] {
            def registryBuilt(profile: SerdeProfile): IO[Unit] =
              IO.raiseError(new IllegalStateException("registry metrics failed"))
          }
          failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("logger failed"))
          builtUnderFailure <- MessageWiring
            .serdesFor[IO](
              clusters,
              UrlPolicy.Dev,
              Telemetry.noop[IO],
              failingLogger,
              CacheMetrics.noop[IO],
              failingMetrics
            )
            .use(byCluster => IO.pure(byCluster.keySet))
        } yield {
          val points = metricPoints(collected.toList, MetricNames.SerdeRegistryBuilt)
          assertEquals(
            points.map(attrs => attrs(MetricNames.Attr.Cluster) -> attrs(MetricNames.Attr.Reason)).toSet,
            Set(
              "prod" -> SerdeRegistryMetrics.StartupReason,
              "staging" -> SerdeRegistryMetrics.StartupReason
            ),
            s"expected kui.serde.registry.built points for both clusters, got $points"
          )
          assert(
            entries
              .exists(e => e.level == "info" && e.message.contains("serdes for cluster 'prod' version 1")),
            s"expected SerdeRegistry resolution-order log, got $entries"
          )
          assertEquals(
            builtUnderFailure,
            Set(ClusterId.unsafe("prod"), ClusterId.unsafe("staging"))
          )
        }
      }
  }

  test(
    "makeWithLiveClusterState prunes Removed clusters from both GET /capabilities and MessageServer.capabilities"
  ) {
    val codec = testPrincipalCodec
    val prod = ClusterId.unsafe("prod")
    val staging = ClusterId.unsafe("staging")
    val clusters = List(registryCluster(prod.value, None), registryCluster(staging.value, None))

    for {
      states <- Ref.of[IO, Map[ClusterId, LiveClusterState]](
        Map(prod -> LiveClusterState.Present(readOnly = false), staging -> LiveClusterState.Unloaded)
      )
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring
        .makeWithLiveClusterState[IO](
          clusters = clusters,
          policy = UrlPolicy.Dev,
          rbac = RbacPolicy.Disabled,
          cursorKey = Some(Secret("0123456789abcdef0123456789abcdef")),
          telemetry = Telemetry.noop[IO],
          principals = codec,
          logger = logger,
          clusterStateOf =
            states.get.map(map => (id: ClusterId) => map.getOrElse(id, LiveClusterState.Unloaded))
        )
        .use { server =>
          val backend = TapirStreamStubInterpreter(
            server.interceptors,
            StreamBackendStub[IO, Fs2Streams[IO]](summon)
          )
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          def fetchCapabilities: IO[ServiceCapabilities] =
            basicRequest
              .get(uri"http://message/capabilities")
              .response(asStringAlways)
              .send(backend)
              .map { resp =>
                assertEquals(resp.code.code, 200, resp.body)
                decode[ServiceCapabilities](resp.body).fold(
                  err => fail(s"bad capabilities JSON: $err (${resp.body})"),
                  identity
                )
              }

          for {
            beforeHttp <- fetchCapabilities
            beforeDirect <- server.capabilities
            _ <- states.update(_.updated(staging, LiveClusterState.Removed))
            afterHttp <- fetchCapabilities
            afterDirect <- server.capabilities
          } yield {
            assertEquals(beforeHttp.clusters.keySet, Set(prod, staging))
            assertEquals(beforeDirect.clusters.keySet, Set(prod, staging))
            assertEquals(afterHttp.clusters.keySet, Set(prod))
            assertEquals(afterDirect.clusters.keySet, Set(prod))
          }
        }
    } yield ()
  }

  test("makeWithLiveClusterState threads custom RouteLimits coherently into routes and use cases") {
    val codec = testPrincipalCodec
    val prod = ClusterId.unsafe("prod")
    val clusters = List(registryCluster(prod.value, None))
    val customLimits = MessageApi.RouteLimits(
      produceMaxCount = 2,
      resend = ResendLimits(maxRecords = 2L)
    )
    val produceOverCap = ProduceRequestDto(None, Some("k"), Some("v"), Nil, None, None, count = 3)
    val resendOverCap = ResendRequestDto(
      TopicName.unsafe("replay"),
      List(OffsetRangeDto(PartitionId.unsafe(0), Offset.unsafe(0L), Offset.unsafe(3L)))
    )

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- MessageWiring
        .makeWithLiveClusterState[IO](
          clusters = clusters,
          policy = UrlPolicy.Dev,
          rbac = RbacPolicy.Disabled,
          cursorKey = Some(Secret("0123456789abcdef0123456789abcdef")),
          telemetry = Telemetry.noop[IO],
          principals = codec,
          logger = logger,
          clusterStateOf = IO.pure(_ => LiveClusterState.Unloaded),
          tuning = BrowseTuning.Default,
          limits = customLimits
        )
        .use { server =>
          val backend = TapirStreamStubInterpreter(
            server.interceptors,
            StreamBackendStub[IO, Fs2Streams[IO]](summon)
          )
            .whenServerEndpointsRunLogic(server.routes)
            .backend()

          def postMutation(path: String, signedBody: Array[Byte], body: String): IO[Response[String]] =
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
                  requestDigest = RequestDigests.of("POST", path, signedBody)
                )
              )
              resp <- basicRequest
                .post(uri"${s"http://message$path"}")
                .header(KuiEndpoint.PrincipalHeader, signed.value)
                .header(HttpHeaders.Csrf, "test-csrf")
                .contentType("application/json")
                .body(body)
                .response(asStringAlways)
                .send(backend)
            } yield resp

          val producePath = "/internal/v1/clusters/prod/topics/orders/messages"
          val resendPath = "/internal/v1/clusters/prod/topics/orders/messages/resend"

          for {
            produceResp <- postMutation(
              producePath,
              SecuredRoutes.bodyBytes(produceOverCap),
              produceOverCap.asJson.noSpaces
            )
            resendResp <- postMutation(
              resendPath,
              SecuredRoutes.bodyBytes(resendOverCap),
              resendOverCap.asJson.noSpaces
            )
          } yield {
            assertEquals(produceResp.code.code, 400, produceResp.body)
            val produceEnv = decode[ErrorEnvelope](produceResp.body).toOption.get
            assertEquals(produceEnv.code, ErrorCode.Validation.wire)
            assert(produceEnv.message.contains("between 1 and 2"), produceEnv.message)

            assertEquals(resendResp.code.code, 400, resendResp.body)
            val resendEnv = decode[ErrorEnvelope](resendResp.body).toOption.get
            assertEquals(resendEnv.code, ErrorCode.Validation.wire)
            assert(resendEnv.message.contains("at most 2 records"), resendEnv.message)
          }
        }
    } yield ()
  }

  private def registryCluster(id: String, registry: Option[SchemaRegistrySettings]): ClusterConfig =
    ClusterConfig(
      id = ClusterId.unsafe(id),
      name = id,
      bootstrapServers = BootstrapServers.unsafe("broker:9092"),
      security = ClusterSecurity.Plaintext,
      properties = ClientProperties.empty,
      readOnly = false,
      admin = AdminTuning.default,
      schemaRegistry = registry
    )

  private def loopbackSettings(at: LoopbackRegistry, callTimeout: FiniteDuration): SchemaRegistrySettings =
    SchemaRegistrySettings(
      urls = NonEmptyList.one(at.url),
      auth = RegistryAuthConfig.Anonymous,
      callTimeout = callTimeout
    )

  final private class LoopbackTokenIssuer(val tokenUrl: SafeUrl, val tokenRequests: AtomicInteger)

  /** A loopback OAuth 2.0 client-credentials token endpoint mounted strictly at `/oauth/token`.
    *
    * Mounting only `/oauth/token` (and rejecting any other path with 404) guarantees `Failover.rebase` did
    * not duplicate the path into `/oauth/token/oauth/token`.
    */
  private def loopbackTokenIssuer(
      expectedClientId: String,
      expectedClientSecret: String,
      expectedScope: Option[String],
      issuedToken: String
  ): Resource[IO, LoopbackTokenIssuer] = {
    val expectedBasic =
      "Basic " + Base64.getEncoder.encodeToString(
        s"$expectedClientId:$expectedClientSecret".getBytes(StandardCharsets.UTF_8)
      )
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
        IO.blocking(pool.shutdownNow()).void
      )
      requests <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          server.setExecutor(pool)
          server.createContext(
            "/",
            (exchange: HttpExchange) => {
              val body = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
              val path = exchange.getRequestURI.getPath
              val authHeader = Option(exchange.getRequestHeaders.getFirst("Authorization"))
              val methodOk = exchange.getRequestMethod == "POST"
              val pathOk = path == "/oauth/token"
              val authOk = authHeader.contains(expectedBasic)
              val grantOk = body.contains("grant_type=client_credentials")
              val scopeOk = expectedScope.forall(s => body.contains(s"scope=$s"))

              if !pathOk then {
                val msg = s"unexpected path $path".getBytes(StandardCharsets.UTF_8)
                exchange.sendResponseHeaders(404, msg.length.toLong)
                exchange.getResponseBody.write(msg)
                exchange.close()
              } else if !methodOk || !authOk || !grantOk || !scopeOk then {
                val msg = "unauthorized".getBytes(StandardCharsets.UTF_8)
                exchange.sendResponseHeaders(401, msg.length.toLong)
                exchange.getResponseBody.write(msg)
                exchange.close()
              } else {
                val _ = requests.incrementAndGet()
                val json = s"""{"access_token":"$issuedToken","token_type":"Bearer","expires_in":3600}"""
                  .getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, json.length.toLong)
                exchange.getResponseBody.write(json)
                exchange.close()
              }
            }
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
    } yield new LoopbackTokenIssuer(
      SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/oauth/token"),
      requests
    )
  }

  final private class LoopbackBearerRegistry(val url: SafeUrl, val authorizedRequests: AtomicInteger)

  /** A loopback Schema Registry that requires `Authorization: Bearer <expectedToken>` on every request. */
  private def loopbackBearerRegistry(expectedToken: String): Resource[IO, LoopbackBearerRegistry] =
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
        IO.blocking(pool.shutdownNow()).void
      )
      authorized <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          server.setExecutor(pool)
          server.createContext(
            "/",
            (exchange: HttpExchange) => {
              val _ = exchange.getRequestBody.readAllBytes()
              val authHeader = Option(exchange.getRequestHeaders.getFirst("Authorization"))
              val path = exchange.getRequestURI.getPath
              if !authHeader.contains(s"Bearer $expectedToken") then {
                val body =
                  """{"error_code":40101,"message":"Unauthorized"}""".getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                exchange.sendResponseHeaders(401, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              } else {
                val _ = authorized.incrementAndGet()
                if path.contains(SchemaRegistrySerdeFactory.ProbeSubject) then {
                  val body = """{"error_code":40401,"message":"Subject not found"}""".getBytes(
                    StandardCharsets.UTF_8
                  )
                  exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                  exchange.sendResponseHeaders(404, body.length.toLong)
                  exchange.getResponseBody.write(body)
                  exchange.close()
                } else {
                  val body =
                    """{"schema":"\"string\"","schemaType":"AVRO"}""".getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                  exchange.sendResponseHeaders(200, body.length.toLong)
                  exchange.getResponseBody.write(body)
                  exchange.close()
                }
              }
            }
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
    } yield new LoopbackBearerRegistry(
      SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}"),
      authorized
    )

  /** A loopback Schema Registry: always answers the startup probe subject with 404 so the serde builds, and
    * on `/schemas/ids/<id>` either stalls forever (holding a connection) or answers with Avro `"string"`.
    */
  final private class LoopbackRegistry(val url: SafeUrl, val arrived: AtomicInteger)

  private def loopbackRegistry(stallLookups: Boolean): Resource[IO, LoopbackRegistry] =
    for {
      pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
        IO.blocking(pool.shutdownNow()).void
      )
      release <- Resource.eval(IO.delay(new CountDownLatch(1)))
      arrived <- Resource.eval(IO.delay(new AtomicInteger(0)))
      server <- Resource.make(
        IO.blocking {
          val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          server.setExecutor(pool)
          server.createContext(
            "/",
            (exchange: HttpExchange) => {
              val _ = exchange.getRequestBody.readAllBytes()
              val path = exchange.getRequestURI.getPath
              if path.contains(SchemaRegistrySerdeFactory.ProbeSubject) then {
                val body = """{"error_code":40401,"message":"Subject not found"}""".getBytes(
                  StandardCharsets.UTF_8
                )
                exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                exchange.sendResponseHeaders(404, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              } else if stallLookups then {
                val _ = arrived.incrementAndGet()
                val _ = release.await(60L, TimeUnit.SECONDS)
                exchange.close()
              } else {
                val _ = arrived.incrementAndGet()
                val body = """{"schema":"\"string\"","schemaType":"AVRO"}""".getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/vnd.schemaregistry.v1+json")
                exchange.sendResponseHeaders(200, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              }
            }
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
      _ <- Resource.onFinalize(IO.delay(release.countDown()))
    } yield new LoopbackRegistry(SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}"), arrived)

  private def eventually[A](read: IO[A])(holds: A => Boolean): IO[A] =
    read
      .flatMap(value =>
        if holds(value) then IO.pure(value) else IO.sleep(10.millis) >> eventually(read)(holds)
      )
      .timeout(10.seconds)

  private def testPrincipalCodec: PrincipalCodec[IO] =
    JwsPrincipalCodec
      .make[IO](
        NonEmptyList.of(
          SigningKey("test-1", Secret(Array.fill[Byte](32)(7)), Instant.parse("2020-01-01T00:00:00Z"))
        ),
        "kui-gateway"
      )
      .getOrElse(fail("test key too short"))

  private def telemetryFrom(testkit: OtelJavaTestkit[IO]): Telemetry[IO] =
    new Telemetry[IO] {
      def tracer(name: String): IO[Tracer[IO]] = testkit.tracerProvider.get(name)
      def meter(name: String): IO[Meter[IO]] = testkit.meterProvider.get(name)
    }

  private def sampleMessage(valueJson: String): MessageDto =
    MessageDto(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(1L),
      timestamp = Instant.parse("2026-09-06T10:00:00Z"),
      timestampType = MessageDto.TimestampType.CreateTime,
      key = DecodedPayloadDto("k", DecodedPayloadDto.Kind.Text, "String", Map.empty),
      value = DecodedPayloadDto(valueJson, DecodedPayloadDto.Kind.Json, "Json", Map.empty),
      headers = Map.empty,
      keySize = 1,
      valueSize = valueJson.length,
      headersSize = 0,
      deserializeErrors = Nil
    )

  /** The attributes of every recorded point of a long-sum metric. */
  private def metricPoints(metrics: List[MetricData], name: String): List[Map[String, String]] =
    metrics
      .filter(_.getName == name)
      .flatMap(_.getLongSumData.getPoints.asScala.toList)
      .map(point => point.getAttributes.asMap.asScala.map((key, value) => key.getKey -> value.toString).toMap)
}
