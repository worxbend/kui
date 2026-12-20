package kui.alerts.api

import cats.effect.{IO, Ref}
import fs2.Stream
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.MeterProvider
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.StreamBackendStub
import sttp.tapir.server.stub4.TapirStreamStubInterpreter

import kui.alerts.application.{AcknowledgedAlert, AlertChange, AlertFeed, AlertUseCases}
import kui.alerts.contract.AlertsEndpoints
import kui.alerts.domain.{AlertEventId, AlertRule, RuleOutcome, RuleReport}
import kui.contracts.KuiEndpoint
import kui.http.principal.{PrincipalVerification, RbacGuard}
import kui.http.sse.SseConfig
import kui.kernel.error.{ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, RoleName}
import kui.observability.Telemetry
import kui.security.Principal
import kui.security.rbac.*
import kui.testkit.fakes.FakeStructuredLogger

/** The two routes, answered end to end: the interceptor chain, the principal check, the permission guard, the
  * use case, the store and the mapping onto the wire.
  */
final class AlertsRoutesSuite extends CatsEffectSuite {

  import AlertsTestServer.*

  /** A policy granting `operator` the named alerts actions on both clusters. */
  private def policy(actions: Action*): RbacPolicy =
    RbacPolicy(
      roles = List(
        Role(
          name = operator,
          clusters = Set(cluster, readOnly),
          subjects = Nil,
          permissions = List(RbacPolicy.permission(Resource.Alerts, None, actions.toSet))
        )
      ),
      defaultRole = None
    )

  test("a feed with no events answers ok with an empty list") {
    resource().use(get(_, feedPath(cluster))).map { response =>
      val section = body(response).hcursor.downField("events")

      assertEquals(response.code.code, 200, response.body)
      assertEquals(section.get[String]("status"), Right("ok"))
      assertEquals(section.downField("data").get[List[String]]("items"), Right(Nil))
      assertEquals(section.downField("data").get[Int]("openCount"), Right(0))
    }
  }

  test(
    "an acknowledgement by a principal without ALERTS:ACKNOWLEDGE is refused before the store is written"
  ) {
    // The order is the claim. `SecuredRoutes` runs the guard between "who is this" and "do the work", so a
    // caller holding only `VIEW` never reaches `AlertStore.acknowledge` at all — which is why the fixture
    // counts the calls the store was asked to make rather than reading the events back.
    val open = event(AlertRule.OfflinePartitions, "")

    resource(rbac = policy(Action.AlertsView), events = List(open)).use { rig =>
      for {
        response <- post(rig, acknowledgePath(cluster, open.id.value), Set(operator))
        attempts <- rig.store.attempts.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assert(response.body.contains("KUI-FORBIDDEN"), response.body)
        assertEquals(attempts, Nil, clue = "the store was asked to write despite the refusal")
      }
    }
  }

  test("an acknowledgement by a principal holding ALERTS:ACKNOWLEDGE closes the event") {
    val open = event(AlertRule.OfflinePartitions, "")

    resource(rbac = policy(Action.AlertsAcknowledge, Action.AlertsView), events = List(open)).use { rig =>
      for {
        response <- post(rig, acknowledgePath(cluster, open.id.value), Set(operator))
        attempts <- rig.store.attempts.get
      } yield {
        assertEquals(response.code.code, 200, response.body)
        val event = body(response).hcursor.downField("event")
        assertEquals(event.downField("resolution").get[String]("kind"), Right("acknowledged"))
        assertEquals(body(response).hcursor.get[Int]("openCount"), Right(0))
        assertEquals(attempts.size, 1)
      }
    }
  }

  test("an acknowledgement on a read-only cluster is refused at the guard and writes nothing") {
    // Two layers refuse this and the outer one wins. `RbacGuard.fromPolicy` is given the deployment's
    // read-only flags and refuses an *altering* action on a read-only cluster before the route's logic
    // runs at all, so the caller sees `KUI-FORBIDDEN`; `MutationGuard`'s `KUI-READ-ONLY` is the refusal
    // behind it, asserted in `AcknowledgementSuite` where no permission guard stands in front. Both are
    // the same decision `Action.AlertsAcknowledge.isAlter` encodes (ADR-053 §1), and what matters here is
    // that neither of them reaches the store.
    val open = event(AlertRule.OfflinePartitions, "")

    resource(rbac = policy(Action.AlertsAcknowledge, Action.AlertsView), events = List(open)).use { rig =>
      for {
        response <- post(rig, acknowledgePath(readOnly, open.id.value), Set(operator))
        attempts <- rig.store.attempts.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assertEquals(attempts, Nil)
      }
    }
  }

  test("an acknowledgement of an event that is already closed is a 409") {
    val open = event(AlertRule.OfflinePartitions, "")

    resource(rbac = policy(Action.AlertsAcknowledge, Action.AlertsView), events = List(open)).use { rig =>
      for {
        _ <- post(rig, acknowledgePath(cluster, open.id.value), Set(operator))
        again <- post(rig, acknowledgePath(cluster, open.id.value), Set(operator))
      } yield {
        assertEquals(again.code.code, 409, again.body)
        assert(again.body.contains("KUI-INVALID-STATE"), again.body)
      }
    }
  }

  test("an event id the service could never have issued is a 400 naming the parameter, not a 409") {
    resource(rbac = policy(Action.AlertsAcknowledge, Action.AlertsView)).use { rig =>
      for {
        response <- post(rig, acknowledgePath(cluster, "bad~id"), Set(operator))
        attempts <- rig.store.attempts.get
      } yield {
        assertEquals(response.code.code, 400, response.body)
        assert(response.body.contains(AlertsEndpoints.EventIdParam), response.body)
        assertEquals(attempts, Nil)
      }
    }
  }

  test("a cluster KUI has never heard of is a 404, because the caller followed a broken link") {
    resource().use(get(_, feedPath(unknown))).map { response =>
      assertEquals(response.code.code, 404, response.body)
      assert(response.body.contains("KUI-CLUSTER-NOT-FOUND"), response.body)
    }
  }

  test("a rule whose facts could not be read is an unavailable section, never a zero") {
    // The product's central promise, applied to its own alerting: "no offline partitions" and "KUI could
    // not count the partitions" are different sentences, and a card that drew a zero for the second would
    // be telling an operator that a cluster it cannot see is well.
    val blind = List(
      RuleReport(
        AlertRule.OfflinePartitions,
        RuleOutcome.NotEvaluated(InfrastructureError.Unreachable("kafka-admin", "connection refused"))
      )
    )

    resource(reports = blind).use(get(_, feedPath(cluster))).map { response =>
      val rules = body(response).hcursor.downField("events").downField("data").downField("rules")
      val offline = rules.downN(0)

      assertEquals(response.code.code, 200, response.body)
      assertEquals(offline.get[String]("rule"), Right("offline-partitions"))
      assertEquals(offline.downField("evaluation").get[String]("status"), Right("unavailable"))
      assertEquals(
        offline.downField("evaluation").get[String]("reason"),
        Right("UPSTREAM_UNAVAILABLE")
      )
    }
  }

  test("a rule the last pass never reported is starting, not ok with nothing found") {
    // Every rule has a row on every pass, so a rule that is missing from the report is a cluster that has
    // not been evaluated. `ok` with zero would be a clean bill of health nothing established.
    resource(reports = Nil, evaluatedAt = None).use(get(_, feedPath(cluster))).map { response =>
      val rules = body(response).hcursor.downField("events").downField("data").downField("rules")

      assertEquals(rules.downN(0).downField("evaluation").get[String]("status"), Right("unavailable"))
      assertEquals(rules.downN(0).downField("evaluation").get[String]("reason"), Right("STARTING"))
      assertEquals(
        body(response).hcursor.downField("events").downField("data").get[Option[String]]("evaluatedAt"),
        Right(None)
      )
    }
  }

  test("every rule has a row, in the order the vocabulary declares them") {
    resource().use(get(_, feedPath(cluster))).map { response =>
      val rules = body(response).hcursor
        .downField("events")
        .downField("data")
        .get[List[io.circe.Json]]("rules")
        .getOrElse(Nil)

      assertEquals(
        rules.flatMap(_.hcursor.get[String]("rule").toOption),
        AlertRule.All.map(_.wire)
      )
    }
  }

  test("a limit above the published maximum is refused rather than clamped") {
    // A request for a thousand that quietly answered two hundred would look like a cluster with fewer
    // events than it has, and an alerts feed that under-reports is the one screen that must not.
    resource().use(get(_, s"${feedPath(cluster)}?limit=${AlertsEndpoints.MaxLimit + 1}")).map { response =>
      assertEquals(response.code.code, 400, response.body)
    }
  }

  test("the published maximum is 200 and the default is 50") {
    // Literals, so that widening either is a change to this line rather than a silent change of behaviour.
    assertEquals(AlertsEndpoints.MaxLimit, 200)
    assertEquals(AlertsEndpoints.DefaultLimit, 50)
  }

  test("a limit smaller than the feed pages the rows and leaves the counts alone") {
    val events = List(
      event(AlertRule.OfflinePartitions, "", at),
      event(AlertRule.UnderReplicatedPartitions, "", at.plusSeconds(1)),
      event(AlertRule.DiskUsage, "broker-1:/var", at.plusSeconds(2))
    )

    resource(events = events).use(get(_, s"${feedPath(cluster)}?limit=1")).map { response =>
      val data = body(response).hcursor.downField("events").downField("data")

      assertEquals(data.get[List[io.circe.Json]]("items").map(_.size), Right(1))
      assertEquals(data.get[Int]("total"), Right(3))
      assertEquals(data.get[Int]("openCount"), Right(3))
    }
  }

  test("a markRead=true query reaches the store rather than being decoded and thrown away") {
    // ADR-053 §6's whole argument is that this parameter *is* the read marker: there is no second
    // endpoint and no second RBAC action for it. Dropping it between the route and the use case leaves
    // every case green — the response is byte-identical, because what `markRead` changes is the *next*
    // read — so the claim has to be made against what the store was handed.
    resource().use { rig =>
      for {
        marked <- get(rig, s"${feedPath(cluster)}?markRead=true")
        plain <- get(rig, feedPath(cluster))
        asked <- rig.store.reads.get
      } yield {
        assertEquals(marked.code.code, 200, marked.body)
        assertEquals(plain.code.code, 200, plain.body)
        assertEquals(asked.size, 2, clue = "one read per request reached the store")
        assert(asked.head.isDefined, clue = "markRead=true did not reach the store")
        // And the default is not "mark read": the dashboard's card polls this endpoint, and a poll that
        // moved the marker would mean the bell never lit up on any screen that also draws the card.
        assertEquals(asked(1), None)
      }
    }
  }

  test("a request with no principal header is refused before any route runs") {
    resource()
      .use(rig =>
        sttp.client4.basicRequest
          .get(address(feedPath(cluster)))
          .response(sttp.client4.asStringAlways)
          .send(rig.backend)
      )
      .map(response => assertEquals(response.code.code, 401, response.body))
  }

  test("a principal holding no role at all is refused, however it reached this port") {
    val open = event(AlertRule.OfflinePartitions, "")

    resource(rbac = policy(Action.AlertsAcknowledge, Action.AlertsView), events = List(open)).use { rig =>
      post(rig, acknowledgePath(cluster, open.id.value), Set.empty[RoleName]).map { response =>
        assertEquals(response.code.code, 403, response.body)
      }
    }
  }

  test(
    "AlertsRoutes.stream delegates SSE notifications through AlertUseCases.changeStream without AlertStore"
  ) {
    val streamPath = s"/internal/v1/clusters/${cluster.value}/alerts/stream"
    for {
      logger <- FakeStructuredLogger[IO]
      meter <- MeterProvider.noop[IO].get("kui.alerts")
      rejections <- PrincipalVerification.rejectionCounter[IO](meter)
      interceptors <- AlertsApi.interceptors[IO](Telemetry.noop[IO], rejections, logger)
      seenCalls <- Ref.of[IO, List[(Principal, ClusterId)]](Nil)
      useCases = new AlertUseCases[IO] {
        def feed(
            principal: Principal,
            id: ClusterId,
            limit: Int,
            markRead: Boolean
        ): IO[Either[KuiError, AlertFeed]] =
          IO.raiseError(new IllegalStateException("not under test"))

        def acknowledge(
            principal: Principal,
            id: ClusterId,
            eventId: AlertEventId
        ): IO[Either[KuiError, AcknowledgedAlert]] =
          IO.raiseError(new IllegalStateException("not under test"))

        override def changeStream(principal: Principal, id: ClusterId)(using
            applicative: cats.Applicative[IO]
        ): IO[Either[KuiError, Stream[IO, Either[KuiError, AlertChange]]]] = {
          val _ = applicative
          seenCalls
            .update(_ :+ (principal, id))
            .as(
              Right(
                Stream.emits(
                  List(
                    Right(AlertChange(id, 4, at)),
                    Left(InfrastructureError.Remote(ErrorCode.StoreEnvelope, "corrupt", Nil))
                  )
                )
              )
            )
        }
      }
      routes = AlertsApi.routes[IO](
        useCases,
        Nil,
        AlertsCapabilities.make[IO](new AlertsTestServer.Profiles),
        codec,
        rejections,
        Telemetry.noop[IO],
        logger,
        RbacGuard.allowAll[IO],
        SseConfig.default
      )
      backend = TapirStreamStubInterpreter(interceptors, StreamBackendStub[IO, Fs2Streams[IO]](summon))
        .whenServerEndpointsRunLogic(routes)
        .backend()
      signed <- token("GET", streamPath)
      response <- basicRequest
        .get(address(streamPath))
        .header(KuiEndpoint.PrincipalHeader, signed.value)
        .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
        .send(backend)
      wire <- response.body.through(fs2.text.utf8.decode).compile.string
      calls <- seenCalls.get
    } yield {
      assertEquals(response.code.code, 200, wire)
      assertEquals(calls.map(_._2), List(cluster))
      assert(clue(wire).contains("event: alerts\n"), wire)
      assert(clue(wire).contains("\"openCount\":4"), wire)
      assert(clue(wire).contains("event: error\n"), wire)
      assert(clue(wire).contains("KUI-STORE-ENVELOPE"), wire)
    }
  }
}
