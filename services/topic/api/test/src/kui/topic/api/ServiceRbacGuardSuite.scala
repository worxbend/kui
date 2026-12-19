package kui.topic.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import io.circe.parser.parse
import io.circe.{Encoder, Json}
import munit.CatsEffectSuite
import sttp.client4.*

import kui.cache.Snapshot
import kui.contracts.{HttpHeaders, KuiEndpoint}
import kui.http.principal.SecuredRoutes
import kui.kernel.{ClusterId, RoleName, TopicName, UserName}
import kui.security.rbac.*
import kui.security.{PrincipalClaims, PrincipalKind, RequestDigests}
import kui.topic.application.Fresh
import kui.topic.contract.dto.CreateTopicRequest
import kui.topic.domain.{CreatedTopic, TopicDetail, TopicSnapshot, TopicSummary}

/** The service refusing on its own account.
  *
  * ==Why this suite exists at all==
  *
  * The gateway already checks permissions, and it does so on the same declaration this service reads, so it
  * is fair to ask what a second check buys. The answer is the case this suite constructs: a request that
  * never went through the gateway. A KUI service listens on its own port and verifies a signed principal;
  * anything on the same network that can reach the port and hold a signing key can call it. If the only check
  * lived at the edge, the topic service would be open to whatever else runs beside it.
  *
  * So every request below goes straight to the service's own routes, with a valid principal and no gateway
  * anywhere, which is exactly the shape of the attack the second check exists for.
  */
final class ServiceRbacGuardSuite extends CatsEffectSuite {

  import TopicTestServer.{path, uri}

  private val cluster: ClusterId = TopicTestServer.Cluster
  private val reader: RoleName = RoleName.unsafe("reader")

  private def summaryOf(name: String): TopicSummary =
    TopicSummary(
      name = TopicName.unsafe(name),
      isInternal = false,
      partitionCount = 1,
      replicationFactor = Some(1),
      outOfSyncReplicas = 0,
      offlinePartitions = 0,
      messageCount = Some(0L),
      sizeBytes = Some(0L)
    )

  private def snapshot: Snapshot[TopicSnapshot] =
    TopicTestServer.online(
      TopicSnapshot.of(
        Vector(summaryOf("payments.orders"), summaryOf("secrets")),
        Instant.parse("2026-09-04T09:00:00Z"),
        incomplete = Map(
          TopicName.unsafe("payments.incomplete") -> "unreadable",
          TopicName.unsafe("secrets.incomplete") -> "unreadable"
        )
      )
    )

  private def body(response: Response[Either[String, String]]): Json =
    parse(response.body.fold(identity, identity))
      .fold(failure => fail(s"the response is not JSON: ${failure.message}"), identity)

  private def field(json: Json, path: String*): Option[Json] =
    path.foldLeft(Option(json))((current, key) => current.flatMap(_.hcursor.downField(key).focus))

  /** A policy granting `reader` the named actions over topics matching `pattern`, on this cluster only. */
  private def policy(pattern: String, actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = reader,
          clusters = Set(cluster),
          subjects = Nil,
          permissions = List(
            RbacPolicy.permission(
              Resource.Topic,
              Some(ResourcePattern.compile(pattern).getOrElse(fail(s"'$pattern' does not compile"))),
              actions.toSet
            )
          )
        )
      ),
      defaultRole = None
    )

  private def get(
      server: TopicTestServer,
      at: String,
      roles: Set[RoleName]
  ): IO[Response[Either[String, String]]] =
    TopicTestServer
      .token(at, roles = roles)
      .flatMap(token =>
        basicRequest
          .get(uri"${uri(at)}")
          .header(kui.contracts.KuiEndpoint.PrincipalHeader, token.value)
          .send(server.backend)
      )

  private def postJson[A: Encoder](
      server: TopicTestServer,
      at: String,
      payload: A,
      roles: Set[RoleName]
  ): IO[Response[Either[String, String]]] =
    for {
      now <- IO.realTimeInstant
      bytes = SecuredRoutes.bodyBytes(payload)
      token <- TopicTestServer.codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe("alice"),
          roles = roles,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60.seconds.toSeconds),
          audience = TopicApi.Id,
          requestDigest = RequestDigests.of("POST", at.takeWhile(_ != '?'), bytes)
        )
      )
      response <- basicRequest
        .post(uri"${uri(at)}")
        .header(KuiEndpoint.PrincipalHeader, token.value)
        .header(HttpHeaders.Csrf, "csrf-token")
        .contentType("application/json")
        .body(new String(bytes, StandardCharsets.UTF_8))
        .send(server.backend)
    } yield response

  test("a topic the caller's pattern does not match is refused by the service itself") {
    TopicTestServer
      .resource(
        snapshot,
        detail = Right(
          Fresh.Live(TopicDetail.of(TopicName.unsafe("secrets"), isInternal = false, partitions = Nil))
        ),
        rbac = policy("payments\\..*", Action.TopicView)
      )
      .use { server =>
        get(server, path("/topics/secrets"), Set(reader)).map { response =>
          assertEquals(response.code.code, 403, response.body.fold(identity, identity))
          // The refusal says nothing about which permission was missing or which pattern was checked.
          val body = response.body.fold(identity, identity)
          assert(body.contains("KUI-FORBIDDEN"), body)
          assert(!body.contains("payments"), s"the refusal leaked the pattern: $body")
        }
      }
  }

  test("a topic the caller's pattern does match is served") {
    TopicTestServer
      .resource(
        snapshot,
        detail = Right(
          Fresh.Live(
            TopicDetail.of(TopicName.unsafe("payments.orders"), isInternal = false, partitions = Nil)
          )
        ),
        rbac = policy("payments\\..*", Action.TopicView)
      )
      .use { server =>
        get(server, path("/topics/payments.orders"), Set(reader)).map { response =>
          assertEquals(response.code.code, 200, response.body.fold(identity, identity))
        }
      }
  }

  test("a valid principal holding no role at all is refused, however it reached this port") {
    TopicTestServer
      .resource(
        snapshot,
        detail = Right(
          Fresh.Live(
            TopicDetail.of(TopicName.unsafe("payments.orders"), isInternal = false, partitions = Nil)
          )
        ),
        rbac = policy("payments\\..*", Action.TopicView)
      )
      .use { server =>
        get(server, path("/topics/payments.orders"), Set.empty).map { response =>
          assertEquals(response.code.code, 403, response.body.fold(identity, identity))
        }
      }
  }

  test("a list endpoint is reachable by anyone who may reach the cluster, and filters instead of refusing") {
    // ADR-021's rule, and the reason a list declares cluster scope rather than a per-topic permission:
    // a 403 here would tell a caller that topics they may not see exist.
    TopicTestServer
      .resource(snapshot, rbac = policy("payments\\..*", Action.TopicView))
      .use { server =>
        for {
          listResponse <- get(server, path("/topics"), Set(reader))
          namesResponse <- get(server, path("/topics/names"), Set(reader))
        } yield {
          assertEquals(listResponse.code.code, 200, listResponse.body.fold(identity, identity))
          val listJson = body(listResponse)
          val itemNames = field(listJson, "topics", "data", "items")
            .flatMap(_.asArray)
            .map(_.flatMap(row => field(row, "name").flatMap(_.asString)).toList)

          assertEquals(itemNames, Some(List("payments.orders")))
          assertEquals(field(listJson, "topics", "data", "page", "totalItems"), Some(Json.fromInt(1)))
          assertEquals(field(listJson, "incompleteTopics"), Some(Json.fromInt(1)))
          assert(!listJson.noSpaces.contains("secrets"), s"unauthorized topic leaked in /topics: $listJson")

          assertEquals(namesResponse.code.code, 200, namesResponse.body.fold(identity, identity))
          val namesJson = body(namesResponse)
          val returnedNames = field(namesJson, "names", "data")
            .flatMap(_.asArray)
            .map(_.flatMap(_.asString).toList)

          assertEquals(returnedNames, Some(List("payments.incomplete", "payments.orders")))
          assert(
            !namesJson.noSpaces.contains("secrets"),
            s"unauthorized topic leaked in /topics/names: $namesJson"
          )
        }
      }
  }

  /** A snapshot whose totals differ by role: two payments topics, one large topic outside the role, and one
    * undescribed topic outside the role that would withhold every sum if it were counted.
    */
  private def statisticsSnapshot: Snapshot[TopicSnapshot] =
    TopicTestServer.online(
      TopicSnapshot.of(
        Vector(
          summaryOf("payments.orders").copy(partitionCount = 3, sizeBytes = Some(30L)),
          summaryOf("payments.refunds").copy(partitionCount = 2, sizeBytes = Some(20L)),
          summaryOf("secrets").copy(partitionCount = 12, sizeBytes = Some(1_000L))
        ),
        Instant.parse("2026-09-04T09:00:00Z"),
        incomplete = Map(TopicName.unsafe("secrets.incomplete") -> "unreadable")
      )
    )

  test("the statistics count only the topics the caller may see") {
    // The list and the names index already filter; a total that did not would tell a restricted caller
    // how many topics they cannot see, how many partitions they hold and how much disk they use.
    TopicTestServer
      .resource(statisticsSnapshot, rbac = policy("payments\\..*", Action.TopicView))
      .use { server =>
        for {
          statisticsResponse <- get(server, path("/topics/statistics"), Set(reader))
          namesResponse <- get(server, path("/topics/names"), Set(reader))
        } yield {
          assertEquals(statisticsResponse.code.code, 200, statisticsResponse.body.fold(identity, identity))
          val statistics = body(statisticsResponse)
          val names = field(body(namesResponse), "names", "data").flatMap(_.asArray).map(_.size)

          assertEquals(field(statistics, "statistics", "status"), Some(Json.fromString("ok")))
          assertEquals(field(statistics, "statistics", "data", "topicCount"), Some(Json.fromInt(2)))
          // The count the statistics region prints is the count of names the caller's tree shows.
          assertEquals(names, Some(2))
          assertEquals(field(statistics, "statistics", "data", "partitionCount"), Some(Json.fromLong(5L)))
          assertEquals(field(statistics, "statistics", "data", "sizeBytes"), Some(Json.fromLong(50L)))
          // `secrets.incomplete` is invisible, so it neither counts nor takes the sums away.
          assertEquals(field(statistics, "statistics", "data", "incompleteTopics"), Some(Json.fromInt(0)))
        }
      }
  }

  test("the statistics of a deployment with no roles configured are the whole cluster's") {
    TopicTestServer.resource(statisticsSnapshot).use { server =>
      get(server, path("/topics/statistics"), Set.empty).map { response =>
        assertEquals(response.code.code, 200, response.body.fold(identity, identity))
        val statistics = body(response)

        assertEquals(field(statistics, "statistics", "data", "topicCount"), Some(Json.fromInt(4)))
        assertEquals(field(statistics, "statistics", "data", "partitionCount"), Some(Json.Null))
        assertEquals(field(statistics, "statistics", "data", "sizeBytes"), Some(Json.Null))
        assertEquals(field(statistics, "statistics", "data", "incompleteTopics"), Some(Json.fromInt(1)))
      }
    }
  }

  test("a deployment with no roles configured is unaffected") {
    TopicTestServer
      .resource(
        snapshot,
        detail =
          Right(Fresh.Live(TopicDetail.of(TopicName.unsafe("secrets"), isInternal = false, partitions = Nil)))
      )
      .use { server =>
        for {
          detailResponse <- get(server, path("/topics/secrets"), Set.empty)
          listResponse <- get(server, path("/topics"), Set.empty)
          namesResponse <- get(server, path("/topics/names"), Set.empty)
        } yield {
          assertEquals(detailResponse.code.code, 200, detailResponse.body.fold(identity, identity))
          assertEquals(
            field(body(listResponse), "topics", "data", "page", "totalItems"),
            Some(Json.fromInt(2))
          )
          assertEquals(field(body(listResponse), "incompleteTopics"), Some(Json.fromInt(2)))
          assertEquals(
            field(body(namesResponse), "names", "data").flatMap(_.asArray).map(_.size),
            Some(4)
          )
        }
      }
  }

  test("POST /topics enforces pattern-scoped TopicCreate on the request body topic name") {
    val sandboxTopic = TopicName.unsafe("sandbox.events")
    val prodTopic = TopicName.unsafe("prod.payments")
    val createPath = path("/topics")

    TopicTestServer
      .resource(
        snapshot,
        created = Right(CreatedTopic(cluster, sandboxTopic, Some(3), Some(1))),
        rbac = policy("sandbox\\..*", Action.TopicCreate)
      )
      .use { server =>
        for {
          allowed <- postJson(
            server,
            createPath,
            CreateTopicRequest(sandboxTopic, Some(3), Some(1), Map.empty),
            Set(reader)
          )
          denied <- postJson(
            server,
            createPath,
            CreateTopicRequest(prodTopic, Some(3), Some(1), Map.empty),
            Set(reader)
          )
        } yield {
          assertEquals(allowed.code.code, 200, allowed.body.fold(identity, identity))
          assertEquals(denied.code.code, 403, denied.body.fold(identity, identity))
          val raw = denied.body.fold(identity, identity)
          assert(raw.contains("KUI-FORBIDDEN"), raw)
          assert(!raw.contains("sandbox"), s"the refusal leaked the pattern: $raw")
        }
      }
  }
}
