package kui.allinone

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import io.circe.parser.decode
import sttp.client4.{asStringAlways, basicRequest}
import sttp.model.Uri

import kui.cluster.api.ClusterApi
import kui.cluster.application.{CapabilityReport, CapabilityReportUseCase}
import kui.contracts.capability.{CapabilityKey, CapabilitySnapshot}
import kui.contracts.health.ReadinessReport
import kui.gateway.application.capability.{
  CapabilityRegistry,
  CapabilitySignals,
  ReadinessPoller,
  RegistryConfig
}
import kui.gateway.application.client.{ServiceClient, ServiceClients}
import kui.gateway.contract.dto.AppInfo
import kui.http.health.ReadinessCheck
import kui.http.principal.PrincipalVerification
import kui.kernel.error.InfrastructureError
import kui.observability.Telemetry
import kui.security.PrincipalCodec
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** That a broken service degrades the product rather than breaking it — and that this is reproducible on a
  * laptop without Docker.
  *
  * ADR-005 is explicit that the all-in-one process is a single failure domain, and nobody should read this
  * suite and conclude otherwise: one JVM dies and everything in it dies. What the ADR does promise is that
  * fault isolation still holds at the level of the *code* — a use case that fails is a `KuiError`, the
  * registry records it, and the UI dims one feature instead of blacking out — and that a developer can
  * exercise that degraded experience in seconds instead of starting containers and stopping one.
  *
  * That promise is only worth what the evidence for it is worth, because the failure it prevents is a quiet
  * one. A path that let a service's `InfrastructureError` escape as a gateway 500 would look perfect in every
  * happy path and would take the whole UI down the first time a broker went away.
  */
final class FaultIsolationSuite extends KuiIOSuite {

  /** The poller jitters its first poll across the interval, so a short interval is what makes the suite
    * quick, and a generous ceiling is what stops it being flaky on a loaded machine.
    */
  private val PollInterval: FiniteDuration = 20.millis
  private val SettleWithin: FiniteDuration = 15.seconds

  private val ClusterKey: CapabilityKey = CapabilityKey(ClusterApi.Id, None)

  /** The gateway's capability pipeline over one in-process service: registry, signals and readiness poller,
    * assembled exactly as `GatewayWiring.over` assembles them.
    *
    * This is the part of the gateway the assertion is about, and building only it — rather than the whole
    * route list — is what lets the suite read the registry's verdict directly instead of parsing it back out
    * of an HTTP response. Every component in it is the production one.
    */
  private def registryOver(
      service: Resource[IO, ServiceClient[IO]]
  ): Resource[IO, CapabilityRegistry[IO]] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      client <- service
      clients = ServiceClients.of[IO](List(client))
      registry <- CapabilityRegistry.resource[IO](RegistryConfig.Default, Telemetry.noop[IO], logger)
      signals <- Resource.eval(
        CapabilitySignals.make[IO](RegistryConfig.Default, registry, clients.all.map(_.service))
      )
      _ <- ReadinessPoller.resource[IO](clients, signals, PollInterval, logger)
    } yield registry

  /** The cluster service, in process, either working or with its infrastructure gone.
    *
    * It is assembled from `ClusterApi.routes` rather than through `ClusterWiring.make`, because the failure
    * has to be injected into a use case and a composition root that let a caller swap its use cases would not
    * be a composition root. Everything else — the routes, the interceptors, the error mapping, the in-process
    * client — is the production assembly.
    */
  private def clusterService(healthy: Boolean): Resource[IO, ServiceClient[IO]] = {
    val principals = PrincipalCodec.inProcess[IO]
    val telemetry = Telemetry.noop[IO]

    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      meter <- Resource.eval(telemetry.meter(ClusterWiringInstrumentation))
      rejections <- Resource.eval(PrincipalVerification.rejectionCounter[IO](meter))
      interceptors <- Resource.eval(ClusterApi.interceptors[IO](telemetry, rejections, logger))
    } yield InProcessServiceClient.make[IO](
      ClusterApi.Id,
      ClusterApi.routes[IO](
        EmptyClusterUseCases.registry,
        EmptyClusterUseCases.topology,
        EmptyClusterUseCases.brokers,
        EmptyClusterUseCases.writes,
        EmptyClusterUseCases.probe,
        EmptyClusterUseCases.uiSettings,
        if healthy then workingCapabilities else brokenCapabilities,
        List(if healthy then ReadinessCheck.always[IO]("process") else brokenReadiness),
        principals,
        rejections,
        telemetry,
        logger,
        kui.http.principal.RbacGuard.allowAll[IO]
      ),
      interceptors,
      principals
    )
  }

  /** Waits until the registry reports the service in the expected state, then answers with the status string
    * the browser would see.
    *
    * Subscribes before reading the snapshot so a transition cannot land in the gap between the check and the
    * stream, avoiding both fixed sleeps and tight CPU polling loops.
    */
  private def settledStatusOf(registry: CapabilityRegistry[IO], expected: String): IO[String] = {
    val read: IO[String] =
      registry.snapshot.map(_.get(ClusterKey).fold("absent")(_.status))

    registry.subscribe
      .use { changes =>
        read.flatMap { status =>
          if status == expected then IO.pure(status)
          else
            changes
              .collectFirst {
                case change if change.entry.key == ClusterKey && change.entry.state.status == expected =>
                  change.entry.state.status
              }
              .compile
              .lastOrError
        }
      }
      .timeoutTo(SettleWithin, read)
  }

  test("anInfrastructureErrorFromAnInProcessUseCaseMarksTheCapabilityUnavailable") {
    TestControl
      .executeEmbed(
        registryOver(clusterService(healthy = false)).use(settledStatusOf(_, "unavailable"))
      )
      .map(status =>
        assertEquals(
          status,
          "unavailable",
          "a service whose infrastructure has gone away must be reported as unavailable, so the " +
            "browser dims its feature instead of showing an error page"
        )
      )
  }

  test("aHealthyInProcessServiceIsReportedAvailable") {
    // The control case. Without it, an assertion that a broken service reports `unavailable` would also
    // pass against a registry that reported everything as unavailable all the time.
    TestControl
      .executeEmbed(
        registryOver(clusterService(healthy = true)).use(settledStatusOf(_, "available"))
      )
      .map(status => assertEquals(status, "available"))
  }

  test("aFailingServiceDoesNotAffectTheGatewaysOwnEndpoints") {
    // The gateway's own routes are assembled without consulting any service, and its readiness depends on
    // no upstream. That is what keeps `/api/v1/info`, `/api/v1/capabilities`, and `/api/v1/health/ready`
    // answering while a service is down — which is precisely when a browser most needs them, because the
    // capability document is how the UI finds out what to dim.
    val product =
      Resource.eval(FakeStructuredLogger[IO]).flatMap { logger =>
        clusterService(healthy = false).flatMap(client =>
          kui.gateway.app.GatewayWiring
            .over[IO](
              AllInOneConfig.Default.gatewayView,
              Telemetry.noop[IO],
              logger,
              Resource.pure[IO, ServiceClients[IO]](ServiceClients.of[IO](List(client)))
            )
        )
      }

    val program = product.use { gateway =>
      val backend = InProcessServiceClient.stubBackend[IO](gateway.routes, gateway.interceptors)
      val base = "http://gateway.in-process"
      for {
        // Advance virtual time so the gateway's ReadinessPoller observes the broken cluster service
        // and the registry publishes its unavailable state before querying the gateway's own endpoints.
        _ <- IO.sleep(25.seconds)
        infoResp <- basicRequest
          .get(Uri.unsafeParse(s"$base/api/v1/info"))
          .response(asStringAlways)
          .send(backend)
        capsResp <- basicRequest
          .get(Uri.unsafeParse(s"$base/api/v1/capabilities"))
          .response(asStringAlways)
          .send(backend)
        readyResp <- basicRequest
          .get(Uri.unsafeParse(s"$base/api/v1/health/ready"))
          .response(asStringAlways)
          .send(backend)
        readinessResults <- gateway.readiness.traverse(_.run)
      } yield (gateway.readiness.map(_.name), readinessResults, infoResp, capsResp, readyResp)
    }

    TestControl.executeEmbed(program).map {
      case (checkNames, readinessResults, infoResp, capsResp, readyResp) =>
        assertEquals(
          checkNames,
          List("process"),
          "the gateway's readiness must not depend on a service, or one outage becomes a total one"
        )
        assert(
          readinessResults.nonEmpty && readinessResults.forall(_.healthy),
          s"all gateway readiness checks must pass while a service is failing: $readinessResults"
        )

        assertEquals(infoResp.code.code, 200, infoResp.body)
        val info = decode[AppInfo](infoResp.body)
          .fold(err => fail(s"failed to decode AppInfo: $err (${infoResp.body})"), identity)
        assert(info.services.contains(ClusterApi.Id.value), s"expected cluster service in AppInfo: $info")

        assertEquals(capsResp.code.code, 200, capsResp.body)
        val snapshot = decode[CapabilitySnapshot](capsResp.body)
          .fold(err => fail(s"failed to decode CapabilitySnapshot: $err (${capsResp.body})"), identity)
        val clusterEntry = snapshot.entries
          .find(_.key == ClusterKey)
          .getOrElse(fail(s"expected cluster capability entry in snapshot: $snapshot"))
        assertEquals(
          clusterEntry.state.status,
          "unavailable",
          s"failing cluster service should be reported unavailable in /api/v1/capabilities: $clusterEntry"
        )

        assertEquals(readyResp.code.code, 200, readyResp.body)
        val report = decode[ReadinessReport](readyResp.body)
          .fold(err => fail(s"failed to decode ReadinessReport: $err (${readyResp.body})"), identity)
        assert(report.ready, s"gateway /api/v1/health/ready must stay ready while a service fails: $report")
        assert(
          report.checks.nonEmpty && report.checks.forall(_.healthy),
          s"all readiness checks in /api/v1/health/ready must be healthy: $report"
        )
    }
  }

  private val ClusterWiringInstrumentation: String = "kui.cluster"

  private def workingCapabilities: CapabilityReportUseCase[IO] =
    CapabilityReportUseCase.constant[IO](Set.empty)

  /** A use case whose infrastructure has gone away — in M1 terms, a broker that stopped answering.
    *
    * It fails rather than returning an empty report, because those are different things and the gateway has
    * to tell them apart: an empty report is "this deployment has no clusters configured", and a failure is "I
    * cannot find out". Only the second one dims a feature.
    */
  private def brokenCapabilities: CapabilityReportUseCase[IO] =
    new CapabilityReportUseCase[IO] {
      def report: IO[CapabilityReport] =
        IO.raiseError(new RuntimeException(InfrastructureError.Unreachable("kafka", "no answer").message))
    }

  private def brokenReadiness: ReadinessCheck[IO] =
    ReadinessCheck.boolean[IO]("kafka", IO.pure(false), "the broker did not answer")
}
