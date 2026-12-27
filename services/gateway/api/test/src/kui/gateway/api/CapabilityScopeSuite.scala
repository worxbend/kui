package kui.gateway.api

import cats.effect.kernel.Ref
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import io.circe.parser.decode
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*

import kui.contracts.ErrorEnvelope
import kui.contracts.capability.{CapabilityKey, CapabilityState}
import kui.gateway.api.auth.SessionMiddleware
import kui.gateway.application.capability.{FakeCapabilityRegistry, Trigger}
import kui.kernel.{ClusterId, RoleName, ServiceId, UserName}
import kui.security.rbac.{DefaultRole, RbacPolicy, Role}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.fakes.FakeStructuredLogger

final class CapabilityScopeSuite extends munit.CatsEffectSuite {
  private val allowed = ClusterId.unsafe("allowed")
  private val hidden = ClusterId.unsafe("secret-cluster")
  private val role = RoleName.unsafe("reader")
  private val policy = RbacPolicy(List(Role(role, Set(allowed), Nil, Nil)), None)
  private val reader = Principal(UserName.unsafe("alice"), Set(role), PrincipalKind.Session)
  private val service = ServiceId.unsafe("cluster")

  private def fixture = for {
    registry <- Resource.eval(FakeCapabilityRegistry[IO])
    _ <- Resource.eval(
      List(allowed, hidden).traverse_(id =>
        registry.report(CapabilityKey(service, Some(id)), CapabilityState.NotConfigured, Some(id.value))
      )
    )
    logger <- Resource.eval(FakeStructuredLogger[IO])
    trigger = new Trigger[IO] { def probe(id: ServiceId): IO[Unit] = IO.unit }
    routes = CapabilityRoutes[IO](registry, trigger, GatewayTestServer.noTelemetry, logger, rbac = policy)
    server <- GatewayTestServer.resource(extraRoutes = routes, rbac = policy)
  } yield server

  List(reader, Principal.Anonymous).foreach { principal =>
    test(s"snapshot and SSE snapshot/deltas filter clusters for ${principal.name.value}") {
      fixture.use { server =>
        for {
          now <- IO.realTimeInstant
          session <- server.sessions.create(principal, now)
          cookie = s"kui_session=${session.id.value}"
          snapshot <- server.get("/api/v1/capabilities", Map("Cookie" -> cookie))
          response <- basicRequest
            .get(server.at("/api/v1/capabilities/stream"))
            .header("Cookie", cookie)
            .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
            .send(server.backend)
          stream <- response.body.through(fs2.text.utf8.decode).compile.string
        } yield {
          assertEquals(snapshot.code.code, 200)
          assert(!snapshot.body.contains(hidden.value), snapshot.body)
          assert(!stream.contains(hidden.value), stream)
          if principal == reader then {
            assert(snapshot.body.contains(allowed.value), snapshot.body)
            // One opening snapshot and one visible delta from the fake's history.
            assertEquals(stream.sliding("event: capabilities".length).count(_ == "event: capabilities"), 2)
          } else {
            assert(!snapshot.body.contains(allowed.value), snapshot.body)
            assert(!stream.contains(allowed.value), stream)
          }
        }
      }
    }
  }

  /** The same gateway, with the probes the trigger was asked for recorded. */
  private def probing(rbac: RbacPolicy) = for {
    registry <- Resource.eval(FakeCapabilityRegistry[IO])
    _ <- Resource.eval(registry.report(CapabilityKey(service, None), CapabilityState.Available, None))
    probed <- Resource.eval(Ref.of[IO, List[ServiceId]](Nil))
    logger <- Resource.eval(FakeStructuredLogger[IO])
    trigger = new Trigger[IO] { def probe(id: ServiceId): IO[Unit] = probed.update(_ :+ id) }
    routes = CapabilityRoutes[IO](registry, trigger, GatewayTestServer.noTelemetry, logger, rbac = rbac)
    server <- GatewayTestServer.resource(extraRoutes = routes, rbac = rbac)
  } yield (server, probed)

  private def probeAs(server: GatewayTestServer.Running, principal: Principal): IO[Response[String]] =
    for {
      now <- IO.realTimeInstant
      session <- server.sessions.create(principal, now)
      response <- server.post(
        s"/api/v1/capabilities/${service.value}/probe",
        Map(
          "Cookie" -> s"${SessionMiddleware.CookieName}=${session.id.value}",
          SessionMiddleware.CsrfHeaderName -> session.csrfSecret.value
        )
      )
    } yield response

  test("a principal the deployment's roles do not admit cannot make the gateway probe an upstream") {
    // The probe is a synchronous outbound call made on the caller's behalf, and its answer describes the
    // upstream. A principal who may do nothing else in this deployment must not be able to cause either.
    probing(policy).use { (server, probed) =>
      for {
        refused <- probeAs(server, Principal.Anonymous)
        asked <- probed.get
      } yield {
        assertEquals(refused.code.code, 403, refused.body)
        assertEquals(decode[ErrorEnvelope](refused.body).map(_.code), Right("KUI-FORBIDDEN"))
        assert(!refused.body.contains(service.value), s"the refusal named the service: ${refused.body}")
        assertEquals(asked, Nil, "the upstream was probed for a principal the policy does not admit")
      }
    }
  }

  test("a principal holding a role may probe") {
    probing(policy).use { (server, probed) =>
      for {
        accepted <- probeAs(server, reader)
        asked <- probed.get
      } yield {
        assertEquals(accepted.code.code, 202, accepted.body)
        assertEquals(asked, List(service))
      }
    }
  }

  test("a default role admits everybody to the probe, and so does a deployment with RBAC off") {
    val withDefault = policy.copy(defaultRole = Some(DefaultRole(Nil)))
    (probing(withDefault), probing(RbacPolicy.Disabled)).tupled.use { case ((byDefault, _), (open, _)) =>
      for {
        defaulted <- probeAs(byDefault, Principal.Anonymous)
        unrestricted <- probeAs(open, Principal.Anonymous)
      } yield {
        assertEquals(defaulted.code.code, 202, defaulted.body)
        assertEquals(unrestricted.code.code, 202, unrestricted.body)
      }
    }
  }

  test("an unknown service is still a 400, and still causes no probe") {
    probing(policy).use { (server, probed) =>
      for {
        now <- IO.realTimeInstant
        session <- server.sessions.create(reader, now)
        response <- server.post(
          "/api/v1/capabilities/not-a-service/probe",
          Map(
            "Cookie" -> s"${SessionMiddleware.CookieName}=${session.id.value}",
            SessionMiddleware.CsrfHeaderName -> session.csrfSecret.value
          )
        )
        asked <- probed.get
      } yield {
        assertEquals(response.code.code, 400, response.body)
        assertEquals(decode[ErrorEnvelope](response.body).map(_.code), Right("KUI-VALIDATION"))
        assertEquals(asked, Nil)
      }
    }
  }

  test("mayProbe admits exactly the principals the policy admits") {
    assert(CapabilityRoutes.mayProbe(RbacPolicy.Disabled, Principal.Anonymous))
    assert(CapabilityRoutes.mayProbe(policy, reader))
    assert(!CapabilityRoutes.mayProbe(policy, Principal.Anonymous))
    assert(
      !CapabilityRoutes.mayProbe(
        policy,
        Principal(UserName.unsafe("mallory"), Set(RoleName.unsafe("not-configured")), PrincipalKind.Session)
      )
    )
    assert(CapabilityRoutes.mayProbe(policy.copy(defaultRole = Some(DefaultRole(Nil))), Principal.Anonymous))
  }

  test("SEC-15: service-level capability entries are hidden from zero-role principals when RBAC is enabled") {
    val serviceKey = CapabilityKey(service, None)
    assert(CapabilityRoutes.visible(RbacPolicy.Disabled, Principal.Anonymous)(serviceKey))
    assert(CapabilityRoutes.visible(policy, reader)(serviceKey))
    assert(!CapabilityRoutes.visible(policy, Principal.Anonymous)(serviceKey))
    assert(
      !CapabilityRoutes.visible(
        policy,
        Principal(UserName.unsafe("mallory"), Set(RoleName.unsafe("unmapped")), PrincipalKind.Session)
      )(serviceKey)
    )
  }

  test("SEC-15: capability probe endpoint rate-limits excessive requests per principal") {
    probing(policy).use { (server, probed) =>
      for {
        responses <- (1 to (CapabilityRoutes.MaxProbesPerPrincipalPerWindow + 1)).toList
          .traverse(_ => probeAs(server, reader))
        asked <- probed.get
      } yield {
        assertEquals(
          responses.take(CapabilityRoutes.MaxProbesPerPrincipalPerWindow).map(_.code.code),
          List.fill(CapabilityRoutes.MaxProbesPerPrincipalPerWindow)(202)
        )
        assertEquals(responses.last.code.code, 429, responses.last.body)
        assertEquals(decode[ErrorEnvelope](responses.last.body).map(_.code), Right("KUI-AUTH-RATE-LIMITED"))
        assertEquals(asked.size, CapabilityRoutes.MaxProbesPerPrincipalPerWindow)
      }
    }
  }
}
