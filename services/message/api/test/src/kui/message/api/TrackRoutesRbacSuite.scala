package kui.message.api

import java.nio.charset.StandardCharsets
import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Ref
import fs2.Stream
import io.circe.syntax.*
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.BackendStub
import sttp.tapir.server.stub4.TapirStubInterpreter

import kui.contracts.KuiEndpoint
import kui.contracts.rbac.EndpointDecision
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.kernel.browse.PollBudget
import kui.kernel.{ClusterId, RoleName, Secret, TopicName, UserName}
import kui.message.application.{TrackEvent, TrackUseCase}
import kui.message.contract.{TrackEndpoints, TrackMatchDto, TrackQueryDto}
import kui.message.domain.TrackQuery
import kui.observability.Telemetry
import kui.security.*
import kui.security.rbac.*
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** Per-topic RBAC enforcement on `POST /internal/v1/clusters/{clusterId}/messages/track`.
  *
  * `TrackEndpoints.track` declares `ResourceRequirement.inBody(Resource.Topic, "topics",
  * Action.TopicMessagesRead)` so both the edge gateway and `TrackRoutes` reject principals lacking any
  * `TopicMessagesRead` permission before entering the handler (even when `topics` is empty), and
  * `TrackRoutes` then enforces exact per-topic pattern matching on every topic named in
  * `TrackQueryDto.topics` before opening any Kafka scan.
  */
final class TrackRoutesRbacSuite extends KuiIOSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val reader: RoleName = RoleName.unsafe("reader")
  private val path: String = s"/internal/v1/clusters/${cluster.value}/messages/track"

  private val codec = JwsPrincipalCodec
    .make[IO](
      NonEmptyList.of(SigningKey("test", Secret(Array.fill[Byte](32)(7)), Instant.EPOCH)),
      "kui-gateway"
    )
    .toOption
    .get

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

  private def send(
      rbac: RbacPolicy,
      roles: Set[RoleName],
      topics: List[String]
  ): IO[(Response[String], Int)] =
    for {
      scans <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.message")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- MessageApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      track = new TrackUseCase[IO] {
        def track(query: TrackQuery, budget: PollBudget): Stream[IO, TrackEvent] =
          Stream.eval(scans.update(_ + 1)) >> Stream.emit(TrackEvent.Finished(0L, 0L, truncated = false))
      }
      guard = RbacGuard.fromPolicy[IO](rbac, _ => ClusterFlags.Writable, logger)
      secured = MessageApi.Securing[IO](codec, rejections, logger, guard)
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
        from = now.minusSeconds(300),
        to = now,
        limit = Some(10)
      )
      body = dto.asJson.noSpaces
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
        .contentType("application/json")
        .body(body)
        .response(asStringAlways)
        .send(backend)
      count <- scans.get
    } yield (response, count)

  test("tracking topics permitted by the caller's pattern succeeds") {
    send(
      policy("payments\\..*", Action.TopicMessagesRead),
      Set(reader),
      List("payments.orders", "payments.refunds")
    ).map { (response, scans) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(scans, 1)
    }
  }

  test("tracking an unauthorized topic beside an authorized one is refused with 403 and zero scans") {
    send(
      policy("payments\\..*", Action.TopicMessagesRead),
      Set(reader),
      List("payments.orders", "secrets.audit")
    ).map { (response, scans) =>
      assertEquals(response.code.code, 403, response.body)
      assert(response.body.contains("KUI-FORBIDDEN"), response.body)
      assert(!response.body.contains("payments"), s"refusal leaked pattern: ${response.body}")
      assertEquals(scans, 0)
    }
  }

  test("holding TopicView without TopicMessagesRead is refused with 403 and zero scans") {
    send(
      policy("payments\\..*", Action.TopicView),
      Set(reader),
      List("payments.orders")
    ).map { (response, scans) =>
      assertEquals(response.code.code, 403, response.body)
      assert(response.body.contains("KUI-FORBIDDEN"), response.body)
      assertEquals(scans, 0)
    }
  }

  test("a principal with no role is refused with 403 and zero scans") {
    send(
      policy("payments\\..*", Action.TopicMessagesRead),
      Set.empty,
      List("payments.orders")
    ).map { (response, scans) =>
      assertEquals(response.code.code, 403, response.body)
      assertEquals(scans, 0)
    }
  }

  test("a deployment with RBAC disabled still allows track") {
    send(RbacPolicy.Disabled, Set.empty, List("payments.orders")).map { (response, scans) =>
      assertEquals(response.code.code, 200, response.body)
      assertEquals(scans, 1)
    }
  }

  test("unauthorized principal sending empty topics is refused with 403 rather than 400 validation") {
    for {
      viewOnly <- send(policy("payments\\..*", Action.TopicView), Set(reader), Nil)
      noRoles <- send(policy("payments\\..*", Action.TopicMessagesRead), Set.empty, Nil)
    } yield {
      assertEquals(viewOnly._1.code.code, 403, viewOnly._1.body)
      assert(viewOnly._1.body.contains("KUI-FORBIDDEN"), viewOnly._1.body)
      assertEquals(viewOnly._2, 0)

      assertEquals(noRoles._1.code.code, 403, noRoles._1.body)
      assert(noRoles._1.body.contains("KUI-FORBIDDEN"), noRoles._1.body)
      assertEquals(noRoles._2, 0)
    }
  }

  test("authorized principal sending empty topics still receives 400 KUI-VALIDATION") {
    send(policy("payments\\..*", Action.TopicMessagesRead), Set(reader), Nil).map { (response, scans) =>
      assertEquals(response.code.code, 400, response.body)
      assert(response.body.contains("KUI-VALIDATION"), response.body)
      assertEquals(scans, 0)
    }
  }

  test("edge EndpointDecision rejects callers without any TopicMessagesRead permission on track") {
    val segments = List("api", "v1", "clusters", cluster.value, "messages", "track")
    val principal = Principal(UserName.unsafe("alice"), Set(reader), PrincipalKind.Session)
    val viewOnly = policy("payments\\..*", Action.TopicView)
    val canRead = policy("payments\\..*", Action.TopicMessagesRead)

    val denied = EndpointDecision.decide(
      viewOnly,
      principal,
      ClusterFlags.Writable,
      TrackEndpoints.track,
      Some(cluster),
      segments
    )
    val allowed = EndpointDecision.decide(
      canRead,
      principal,
      ClusterFlags.Writable,
      TrackEndpoints.track,
      Some(cluster),
      segments
    )

    assert(denied.exists(!_.isAllowed), s"expected edge refusal for TopicView-only caller, got $denied")
    assertEquals(allowed, Right(Decision.Allowed))
  }
}
