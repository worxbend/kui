package kui.topic.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Encoder
import munit.CatsEffectSuite
import sttp.client4.*
import sttp.model.Method

import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.http.principal.SecuredRoutes
import kui.kernel.{BrokerId, PartitionId, TopicName, UserName}
import kui.security.{PrincipalClaims, PrincipalKind, RequestDigests}
import kui.topic.application.{Fresh, TopicCapability}
import kui.topic.contract.dto.{
  ConfirmRequest,
  CreateTopicRequest,
  DeletionPlanDto,
  PartitionPlanDto,
  UpdateTopicConfigRequest
}
import kui.topic.domain.*

/** That nothing a topic response touches can carry a credential out of the process.
  *
  * The topic service holds real Kafka credentials: it fetches them over `/internal/v1` from the cluster
  * service and builds admin clients from them. It must never put one on the wire, in a log line, or in a span
  * attribute. This suite says so about every endpoint at once.
  *
  * The sentinel is planted where a secret KUI *holds* really travels: in the value of a sensitive
  * `describeConfigs` key and in that key's synonym chain, which is what a broker returns for a topic with an
  * `ssl.key.password` override. Every endpoint is then called and the string must appear nowhere.
  *
  * The assertion is deliberately blunt — nowhere in any body, any log entry or any span attribute. That
  * bluntness is the point: it keeps holding when somebody later adds a diagnostic field to a response, which
  * is exactly when a targeted assertion would have stopped covering it.
  *
  * ==What this suite does not claim==
  *
  * It does not claim that arbitrary text from a broker is safe. A section's `message` and a capability's
  * `reason` are `KuiError.message` passed through, deliberately, because an operator needs to read why a
  * scrape failed — and a KUI error message that embedded a credential would therefore reach a browser. That
  * boundary is `libs/kafka`'s: it is the module that turns a Kafka exception into a `KuiError`, and it is
  * where the equivalent assertion belongs. Repeating it here would test this suite's own fixture rather than
  * anything this module decides.
  */
final class SecretLeakSuite extends CatsEffectSuite {

  private val Sentinel = "SENTINEL-c0ffee"

  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val since = Instant.parse("2026-09-03T10:10:00Z")

  private def path(rest: String): String =
    s"/internal/v1/clusters/${TopicTestServer.Cluster.value}/topics$rest"

  private val summary =
    TopicSummary(
      name = TopicName.unsafe("orders"),
      isInternal = false,
      partitionCount = 1,
      replicationFactor = Some(1),
      outOfSyncReplicas = 0,
      offlinePartitions = 0,
      messageCount = Some(1L),
      sizeBytes = Some(1L)
    )

  private val snapshot = TopicSnapshot.of(Vector(summary), at)

  private val partition =
    PartitionView
      .from(
        PartitionId.unsafe(0),
        Some(BrokerId.unsafe(1)),
        replicas = List(BrokerId.unsafe(1)),
        inSync = List(BrokerId.unsafe(1)),
        earliestOffset = Some(0L),
        latestOffset = Some(1L),
        sizeBytes = Some(1L)
      )
      .fold(error => fail(error.message), identity)

  private val detail =
    TopicDetail.of(
      TopicName.unsafe("orders"),
      isInternal = false,
      List(partition),
      cleanupPolicy = Some("delete")
    )

  /** A sensitive configuration key whose value and default both hold the sentinel.
    *
    * This is the realistic shape: `describeConfigs` on a topic with a `ssl.key.password` override returns the
    * key, marked sensitive, and — on some brokers — a synonym chain that still carries a value.
    */
  private val config = TopicConfigView.of(
    List(
      TopicConfigEntry(
        name = "ssl.key.password",
        value = Some(Sentinel),
        source = ConfigSource.DynamicTopic,
        isSensitive = true,
        isReadOnly = true,
        documentation = None,
        synonyms = List(ConfigSynonym("ssl.key.password", Some(Sentinel), ConfigSource.Default))
      )
    )
  )

  private val scrapeFailed =
    kui.kernel.error.InfrastructureError.Unreachable("kafka", "connection refused")

  private def request(server: TopicTestServer, requestPath: String, method: String = "GET"): IO[String] =
    TopicTestServer
      .token(requestPath, method = method)
      .flatMap { token =>
        val base =
          if method == "POST" then basicRequest.post(uri"${TopicTestServer.uri(requestPath)}")
          else basicRequest.get(uri"${TopicTestServer.uri(requestPath)}")

        base
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
          .send(server.backend)
          .map(_.body.fold(identity, identity))
      }

  private def sendAdminJson[A: Encoder](
      server: TopicTestServer,
      requestPath: String,
      method: Method,
      payload: A
  ): IO[String] = {
    val bodyBytes = SecuredRoutes.bodyBytes(payload)
    val rawBody = new String(bodyBytes, StandardCharsets.UTF_8)
    for {
      now <- IO.realTimeInstant
      token <- TopicTestServer.codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60L),
          audience = TopicApi.Id,
          requestDigest = RequestDigests.of(method.method, requestPath.takeWhile(_ != '?'), bodyBytes)
        )
      )
      response <- basicRequest
        .method(method, uri"${TopicTestServer.uri(requestPath)}")
        .header(KuiEndpoint.PrincipalHeader, token.value)
        .header(HttpHeaders.Csrf, "csrf-token")
        .contentType("application/json")
        .body(rawBody)
        .send(server.backend)
    } yield response.body.fold(identity, identity)
  }

  test("the sentinel appears in no response body, no log line and no span attribute") {
    TopicTestServer
      .resource(
        // A stale snapshot, so the list, the detail and the settings tab are all exercised in the state
        // where a screen renders the most: data plus a reason.
        TopicTestServer.stale(snapshot, scrapeFailed, since),
        detail = Right(Fresh.FromSnapshot(detail, at, "the describe timed out")),
        config = Right(config),
        capabilities =
          List(TopicTestServer.Cluster -> TopicCapability.Degraded("the scrape timed out", since, Some(at)))
      )
      .use { server =>
        for {
          bodies <- List(
            path(""),
            path("/orders"),
            path("/orders/config"),
            path("/orders/partitions")
          ).traverse(request(server, _))
          refresh <- request(server, path("/refresh"), method = "POST")
          capabilities <- basicRequest
            .get(uri"${TopicTestServer.uri("/capabilities")}")
            .send(server.backend)
            .map(_.body.fold(identity, identity))
          entries <- server.logger.entries
          spans <- server.telemetry.finishedSpans
        } yield {
          val responses = bodies :+ refresh :+ capabilities

          responses.zipWithIndex.foreach((text, index) =>
            assert(!text.contains(Sentinel), s"response $index leaked the sentinel: $text")
          )

          val logged = entries.map(entry => entry.message + entry.context.mkString(",")).mkString("\n")
          assert(!logged.contains(Sentinel), s"a log line leaked the sentinel: $logged")

          val attributes = spans
            .flatMap(span => span.getAttributes.asMap().values().toArray.toList.map(_.toString))
            .mkString("\n")
          assert(!attributes.contains(Sentinel), s"a span attribute leaked the sentinel: $attributes")
        }
      }
  }

  test("a sensitive setting still tells the screen that the key exists") {
    // The point of dropping the value rather than the row: an operator must be able to see that
    // `ssl.key.password` is set without being shown what it is set to.
    TopicTestServer
      .resource(TopicTestServer.online(snapshot), config = Right(config))
      .use { server =>
        request(server, path("/orders/config")).map { text =>
          assert(text.contains("ssl.key.password"), text)
          assert(!text.contains(Sentinel), text)
        }
      }
  }

  test("sensitive domain entries and mapped DTOs never expose the sentinel via fields or toString") {
    config.entries.foreach { entry =>
      assert(!entry.toString.contains(Sentinel), s"TopicConfigEntry.toString leaked sentinel: $entry")
      val dto = TopicMapping.configEntry(entry)
      assertEquals(dto.value, None)
      assertEquals(dto.defaultValue, None)
      assert(!dto.toString.contains(Sentinel), s"TopicConfigEntryDto.toString leaked sentinel: $dto")
    }

    val orders = TopicName.unsafe("orders")
    val adminDtos: List[Any] = List(
      CreateTopicRequest(orders, Some(3), Some(1), Map("ssl.key.password" -> Sentinel)),
      UpdateTopicConfigRequest(Map("ssl.key.password" -> Sentinel), List("retention.ms")),
      PartitionPlanDto(orders, 3, 6, Nil, Some(Sentinel), Some(at), at),
      DeletionPlanDto(orders, 3, Some(1L), Some(false), Nil, Some(Sentinel), Some(at), at),
      ConfirmRequest(Sentinel)
    )
    adminDtos.foreach { dto =>
      assert(!dto.toString.contains(Sentinel), s"admin DTO toString leaked sentinel: $dto")
    }
  }

  test("POST /topics and PATCH /topics/{topic}/config never leak a sentinel secret config value") {
    val orders = TopicName.unsafe("orders")
    val createReq = CreateTopicRequest(
      name = orders,
      partitions = Some(3),
      replicationFactor = Some(1),
      config = Map("ssl.key.password" -> Sentinel)
    )
    val updateReq = UpdateTopicConfigRequest(
      set = Map("ssl.key.password" -> Sentinel),
      remove = Nil
    )

    TopicTestServer
      .resource(
        TopicTestServer.online(snapshot),
        config = Right(config),
        created = Right(CreatedTopic(TopicTestServer.Cluster, orders, Some(3), Some(1))),
        configured = Right(config)
      )
      .use { server =>
        for {
          createBody <- sendAdminJson(server, path(""), Method.POST, createReq)
          updateBody <- sendAdminJson(server, path("/orders/config"), Method.PATCH, updateReq)
          entries <- server.logger.entries
          spans <- server.telemetry.finishedSpans
        } yield {
          List(createBody, updateBody).zipWithIndex.foreach { (text, index) =>
            assert(!text.contains(Sentinel), s"admin response $index leaked the sentinel: $text")
          }

          val logged = entries
            .map(entry => entry.message + entry.context.mkString(",") + entry.throwable.fold("")(_.toString))
            .mkString("\n")
          assert(!logged.contains(Sentinel), s"admin log line leaked the sentinel: $logged")

          val attributes = spans
            .flatMap(span => span.getAttributes.asMap().values().toArray.toList.map(_.toString))
            .mkString("\n")
          assert(!attributes.contains(Sentinel), s"admin span attribute leaked the sentinel: $attributes")
        }
      }
  }
}
