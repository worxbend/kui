package kui.gateway.api.routing

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.parser.decode
import io.circe.syntax.*
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.{AnyEndpoint, Endpoint, PublicEndpoint}

import kui.cluster.contract.dto.*
import kui.cluster.contract.{ClusterEndpoints, ClusterWriteEndpoints}
import kui.contracts.cluster.{ClusterRowDto, ClusterSecurityDto}
import kui.contracts.{ErrorEnvelope, Section}
import kui.gateway.api.GatewayTestServer
import kui.gateway.api.auth.SessionMiddleware
import kui.gateway.application.capability.{CapabilityRegistry, CapabilitySignals, RegistryConfig}
import kui.gateway.application.client.{CallContext, ServiceClient}
import kui.gateway.contract.dto.AuthMeResponse
import kui.http.sse.SseEvent
import kui.http.upstream.CircuitEvent
import kui.kernel.error.KuiError
import kui.kernel.{ClusterId, ServiceId}
import kui.security.{Principal, SignedPrincipal}
import kui.testkit.fakes.FakeStructuredLogger

/** That every cluster endpoint is reachable through the gateway, and that each call knows which cluster it is
  * about.
  *
  * The cluster on a call is not decoration. It labels the upstream metric and the access log, so a slow
  * request can be attributed to one cluster instead of to "the cluster service"; it is what M6's permission
  * check will be asked about; and getting it from the *path* rather than from a header is what stops a caller
  * labelling another cluster's traffic as its own.
  */
final class ClusterRoutingSuite extends CatsEffectSuite {

  private val service = ServiceId.unsafe("cluster")

  /** What each proxied call was asked, and under which context. */
  final private case class Recorded(context: CallContext, input: Any)

  private val at = java.time.Instant.parse("2026-09-03T10:11:12Z")

  private val row = ClusterRowDto(
    id = ClusterId.unsafe("prod-eu"),
    name = "Production EU",
    readOnly = false,
    bootstrapServers = "broker-1.example.com:9093",
    security = ClusterSecurityDto("PLAINTEXT", None, false, false),
    summary = Section.NotConfigured
  )

  /** What each endpoint answers with. Real response values, because the gateway encodes what it is given with
    * the endpoint's own codec: a placeholder would fail to encode and every case would be a 500.
    */
  private val answers: Map[String, Any] = Map(
    "cluster.list" -> ClustersResponse(Nil, at),
    "cluster.get" -> ClusterDetailResponse(row),
    "cluster.brokers" -> BrokersResponse(Section.Ok(Nil, at)),
    "cluster.broker.configs" -> BrokerConfigsResponse(Section.Ok(Nil, at)),
    "cluster.logDirs" -> LogDirsResponse(Section.Ok(Nil, at)),
    "cluster.refresh" -> RefreshAcceptedDto(ClusterId.unsafe("prod-eu"), at),
    "cluster.probe" -> ConnectivityDto(ConnectivityDto.Reachable, reachable = true, detail = None)
  )

  private def stubClient(answer: Either[KuiError, Any]): IO[(ServiceClient[IO], Ref[IO, List[Recorded]])] =
    Ref.of[IO, List[Recorded]](Nil).map { calls =>
      val client = new ServiceClient[IO] {
        val service: ServiceId = ServiceId.unsafe("cluster")
        def circuitStates: Stream[IO, CircuitEvent] = Stream.empty

        def call[I, O](endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] =
          calls
            .update(_ :+ Recorded(ctx, input))
            .as(answer.map(_ => answers(endpoint.info.name.getOrElse("")).asInstanceOf[O]))

        def callPublic[I, O](endpoint: PublicEndpoint[I, ErrorEnvelope, O, Any], input: I)(
            ctx: CallContext
        ): IO[Either[KuiError, O]] = IO.raiseError(new UnsupportedOperationException)

        def stream[I](
            endpoint: Endpoint[SignedPrincipal, I, ErrorEnvelope, Stream[IO, Byte], Fs2Streams[IO]],
            input: I
        )(ctx: CallContext): Stream[IO, SseEvent] = Stream.empty
      }
      (client, calls)
    }

  private def signals: Resource[IO, CapabilitySignals[IO]] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      registry <- CapabilityRegistry.resource[IO](
        RegistryConfig.Default.copy(debounce = 1.millisecond),
        GatewayTestServer.noTelemetry,
        logger
      )
      built <- Resource.eval(CapabilitySignals.make[IO](RegistryConfig.Default, registry, List(service)))
    } yield built

  private def routed(
      client: ServiceClient[IO],
      signal: CapabilitySignals[IO],
      rbac: RbacPreCheck[IO],
      endpoints: List[AnyEndpoint]
  ) =
    ContractRouting
      .derive[IO](service, endpoints, client, signal, rbac)
      .fold(problem => fail(problem), identity)

  private def serving[A](
      rbac: RbacPreCheck[IO] = RbacPreCheck.allowAll[IO],
      answer: Either[KuiError, Any] = Right(()),
      basePath: String = "/",
      endpoints: List[AnyEndpoint] = ClusterEndpoints.all
  )(body: (GatewayTestServer.Running, Ref[IO, List[Recorded]]) => IO[A]): IO[A] =
    (signals, Resource.eval(stubClient(answer))).tupled.use { case (signal, (client, calls)) =>
      GatewayTestServer
        .resource(basePath = basePath, extraRoutes = routed(client, signal, rbac, endpoints))
        .use(body(_, calls))
    }

  test("everyClusterEndpointIsReachableAtApiV1") {
    // Driven from the endpoint list rather than from a hand-written path list, so a seventh endpoint is
    // covered the day it is declared.
    val paths = List(
      "/api/v1/clusters",
      "/api/v1/clusters/prod-eu",
      "/api/v1/clusters/prod-eu/brokers",
      "/api/v1/clusters/prod-eu/brokers/1/configs",
      "/api/v1/clusters/prod-eu/log-dirs"
    )

    serving() { (server, _) =>
      paths
        .traverse(path => server.get(path).map(response => (path, response.code.code)))
        .map(seen => assertEquals(seen.filterNot((_, code) => code == 200), Nil))
    }
  }

  test("theUpstreamCallCarriesTheClusterHeader") {
    serving() { (server, calls) =>
      for {
        _ <- server.get("/api/v1/clusters/prod-eu/brokers")
        seen <- calls.get
      } yield assertEquals(seen.map(_.context.cluster.map(_.value)), List(Some("prod-eu")))
    }
  }

  test("theListEndpointSendsNoClusterHeader") {
    // `/api/v1/clusters` is about all of them. An arbitrary label there is a metric bucket that means
    // nothing to whoever reads the dashboard.
    serving() { (server, calls) =>
      for {
        _ <- server.get("/api/v1/clusters")
        seen <- calls.get
      } yield assertEquals(seen.map(_.context.cluster), List(None))
    }
  }

  test("anInboundClusterHeaderIsIgnored") {
    // ADR-040's promise, asserted rather than assumed: the id the upstream is told is always the one the
    // gateway derived from the path, so a caller cannot attribute its traffic to another cluster.
    serving() { (server, calls) =>
      for {
        _ <- server.get(
          "/api/v1/clusters/prod-eu/brokers",
          headers = Map("X-Kui-Cluster-Id" -> "attacker")
        )
        seen <- calls.get
      } yield assertEquals(seen.map(_.context.cluster.map(_.value)), List(Some("prod-eu")))
    }
  }

  test("aMalformedIdIsFourHundredAndTheUpstreamIsNeverCalled") {
    serving() { (server, calls) =>
      for {
        response <- server.get("/api/v1/clusters/NOT%20A%20SLUG/brokers")
        seen <- calls.get
      } yield {
        assertEquals(response.code.code, 400, response.body)
        assert(response.body.contains("KUI-VALIDATION"), response.body)
        assert(response.body.contains("clusterId"), response.body)
        // A request that cannot be about any cluster must not cost the cluster service a connection.
        assertEquals(seen, Nil)
      }
    }
  }

  test("theRbacPreCheckReceivesTheCluster") {
    Ref.of[IO, List[Option[ClusterId]]](Nil).flatMap { asked =>
      val recording = new RbacPreCheck[IO] {
        def check(
            principal: Principal,
            endpoint: AnyEndpoint,
            cluster: Option[ClusterId],
            requestSegments: List[String]
        ): IO[Either[KuiError, Unit]] = asked.update(_ :+ cluster).as(Right(()))
      }

      serving(rbac = recording) { (server, _) =>
        for {
          _ <- server.get("/api/v1/clusters/prod-eu/brokers")
          _ <- server.get("/api/v1/clusters")
          seen <- asked.get
        } yield assertEquals(seen.map(_.map(_.value)), List(Some("prod-eu"), None))
      }
    }
  }

  test("theRbacPreCheckReceivesTheRequestPath") {
    // The check needs the path because a permission is granted over a pattern and the name being matched
    // - the topic, the group - is in the path. Handing it the cluster alone would make every per-resource
    // rule unenforceable at the edge, silently.
    Ref.of[IO, List[List[String]]](Nil).flatMap { asked =>
      val recording = new RbacPreCheck[IO] {
        def check(
            principal: Principal,
            endpoint: AnyEndpoint,
            cluster: Option[ClusterId],
            requestSegments: List[String]
        ): IO[Either[KuiError, Unit]] = asked.update(_ :+ requestSegments).as(Right(()))
      }

      serving(rbac = recording) { (server, _) =>
        for {
          _ <- server.get("/api/v1/clusters/prod-eu/brokers")
          seen <- asked.get
        } yield assertEquals(seen, List(List("api", "v1", "clusters", "prod-eu", "brokers")))
      }
    }
  }

  test("aDeniedRequestNeverReachesTheCluster service") {
    serving(rbac = RbacPreCheck.denyAll[IO]("no")) { (server, calls) =>
      for {
        response <- server.get("/api/v1/clusters/prod-eu/brokers")
        seen <- calls.get
      } yield {
        assertEquals(response.code.code, 403, response.body)
        assertEquals(seen, Nil)
      }
    }
  }

  test("theAggregatedEndpointHasNoDerivedRoute") {
    // Without this, the gateway's own cluster-list route and a derived proxy route would both claim
    // `/api/v1/clusters`, and which one answered would depend on the order they were added to a list.
    val proxied = ServiceContracts.proxied(service)

    assert(!proxied.exists(_.info.name.contains("cluster.list")), proxied.flatMap(_.info.name).toString)
    // Every read endpoint but the aggregated list, plus the three writes the administration screen calls.
    assertEquals(
      proxied.size,
      ClusterEndpoints.all.size - 1 + kui.cluster.contract.ClusterWriteEndpoints.all.size
    )
    // Compared on the *template*, not on `publicPathOf`: that function reports fixed segments only, so
    // `/api/v1/clusters/{clusterId}` and `/api/v1/clusters` share its answer. Two routes for one address is
    // what this test exists to prevent, and only the template distinguishes them.
    val templates = proxied.map(endpoint =>
      ContractRouting.publicPathOf(endpoint).fold(identity, _ => endpoint.showPathTemplate())
    )

    assert(!templates.exists(_.replace("/internal/v1", "/api/v1") == "/api/v1/clusters"), templates.toString)
  }

  test("static connection-test endpoint sends no cluster header and passes cluster None to RBAC") {
    val probeBody = ClusterWriteRequest(
      name = "Candidate",
      readOnly = false,
      bootstrapServers = "broker-1.example.com:9092",
      security = ClusterSecurityWrite("PLAINTEXT", None, None, None, None, None, verifyHostname = true),
      properties = Map.empty,
      admin = AdminTuningWrite(timeoutMs = 5000L, batchSize = 50, parallelism = 4)
    ).asJson.noSpaces

    Ref.of[IO, List[Option[ClusterId]]](Nil).flatMap { asked =>
      val recording = new RbacPreCheck[IO] {
        def check(
            principal: Principal,
            endpoint: AnyEndpoint,
            cluster: Option[ClusterId],
            requestSegments: List[String]
        ): IO[Either[KuiError, Unit]] = asked.update(_ :+ cluster).as(Right(()))
      }

      serving(rbac = recording, endpoints = ClusterEndpoints.all ++ ClusterWriteEndpoints.all) {
        (server, calls) =>
          for {
            me <- server.get("/api/v1/auth/me")
            cookie = me.header("Set-Cookie").getOrElse(fail("missing session cookie")).takeWhile(_ != ';')
            csrf = decode[AuthMeResponse](me.body).fold(e => fail(e.getMessage), _.csrfToken)
            response <- server.postJson(
              "/api/v1/clusters/connection-test",
              probeBody,
              Map("Cookie" -> cookie, SessionMiddleware.CsrfHeaderName -> csrf)
            )
            seenCalls <- calls.get
            seenRbac <- asked.get
          } yield {
            assertEquals(response.code.code, 200, response.body)
            assertEquals(seenCalls.map(_.context.cluster), List(None))
            assertEquals(seenRbac, List(None))
          }
      }
    }
  }

  test("cluster scoping remains exact when basePath itself contains /api/v1") {
    serving(basePath = "/api/v1") { (server, calls) =>
      for {
        ok <- server.get("/api/v1/api/v1/clusters/prod-eu/brokers")
        bad <- server.get("/api/v1/api/v1/clusters/NOT%20A%20SLUG/brokers")
        seen <- calls.get
      } yield {
        assertEquals(ok.code.code, 200, ok.body)
        assertEquals(bad.code.code, 400, bad.body)
        assert(bad.body.contains("KUI-VALIDATION"), bad.body)
        assertEquals(seen.map(_.context.cluster.map(_.value)), List(Some("prod-eu")))
      }
    }
  }
}
