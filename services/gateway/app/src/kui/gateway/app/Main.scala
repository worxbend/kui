package kui.gateway.app

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Clock, Resource}
import cats.effect.{ExitCode, IO, IOApp}
import org.typelevel.log4cats.StructuredLogger

import kui.config.{ConfigErrors, KuiConfig, KuiConfigSource, UrlPolicy}
import kui.gateway.api.GatewayApi
import kui.http.{KuiServer, ServiceMain}
import kui.observability.{KuiLogger, LogbackSelection, Telemetry}
import kui.security.PrincipalCodec

/** The gateway process.
  *
  * `IO` appears here and nowhere else in the gateway (ADR-010). Every layer beneath is written against an
  * abstract `F[_]`, which is not an aesthetic preference: it is what lets a suite run the same code on a
  * deterministic clock, and what lets AIO-001 run the same wiring inside a different process.
  *
  * The program is four steps, and each failure mode is deliberate:
  *
  *   1. **Load and validate the configuration.** A bad configuration stops the process with every problem
  *      listed at once and a non-zero exit code. Starting with a silently defaulted value is how a deployment
  *      ends up listening on the wrong port for a week (CFG-001).
  *   1. **Choose the log format.** Before any logger exists, because Logback configures itself on first use
  *      (`LogbackSelection`).
  *   1. **Decide the principal codec.** A gateway that routes to services and has no signing keys stops, with
  *      one sentence and a non-zero exit, unless `KUI_ALLOW_UNSIGNED=true` asks for unsigned tokens on
  *      purpose (`GatewayWiring.processPrincipals`). Every service process already refuses the same thing;
  *      the gateway is the process that would otherwise mint the forgeable tokens they refuse.
  *   1. **Start telemetry.** This one never stops the process: an unreachable collector is a monitoring
  *      outage, and turning it into a KUI outage would mean a Friday-evening collector restart takes the
  *      product down (`Telemetry.resource`).
  *   1. **Wire the gateway.** No upstream is contacted and none is required (`GatewayWiring.make`).
  *   1. **Bind the port.** A port already in use stops the process with a message naming the port. KUI never
  *      quietly moves to another one: a server nothing can reach, whose health check passes, is far worse to
  *      diagnose than one that refused to start and said why.
  */
object Main extends IOApp {

  def run(args: List[String]): IO[ExitCode] =
    IO.delay(sys.env).flatMap { env =>
      serviceConfig(args, env).flatMap {
        case Left(errors) => reportConfigProblems(errors)
        case Right(config) => serve(config, env)
      }
    }

  /** The configuration, with the URL policy chosen from the environment.
    *
    * Every URL an operator configures is a URL the gateway's own network position will fetch, so the default
    * refuses addresses that are not routable on the public internet -- loopback, the private ranges, and the
    * cloud metadata address inside the link-local range. That default used to be the only possibility, which
    * made three legitimate deployments impossible to configure: a developer running the gateway and a service
    * as two local processes, an OTLP collector running beside the gateway on `http://localhost:4317`, and a
    * Kubernetes ClusterIP address. `KUI_ALLOW_PRIVATE_UPSTREAMS=true` is the one deliberate way to relax it,
    * and `UrlPolicy.fromEnv` is where that decision lives so the gateway, the services and the all-in-one
    * image cannot answer it differently.
    *
    * Taking the environment as an argument, rather than reading `sys.env` here, is what makes the choice
    * testable without setting a variable for the whole test process.
    */
  private[app] def loadConfig(
      args: List[String],
      env: Map[String, String]
  ): IO[Either[ConfigErrors, KuiConfig]] =
    KuiConfigSource.loadFrom[IO](args, files = Nil, env, UrlPolicy.fromEnv(env))

  /** The configuration this process will actually run on, policy included.
    *
    * The policy is derived **once** and travels with the configuration, because it is applied twice: the
    * loader decides whether an upstream address may be configured at all, and `ResilientBackend` re-applies
    * it to every request and every redirect. Deriving it a second time further down is what made those two
    * disagree — a gateway with `KUI_ALLOW_PRIVATE_UPSTREAMS=true` accepted `http://localhost:8081` here and
    * then refused every call to it as `KUI-UPSTREAM-UNAVAILABLE`, with no connection ever attempted, because
    * the client fell back to `UpstreamConfig`'s strict default. `run` is one line over this so that the whole
    * path an operator's environment variable travels is exercisable without setting one for the test process.
    */
  private[app] def serviceConfig(
      args: List[String],
      env: Map[String, String]
  ): IO[Either[ConfigErrors, GatewayServiceConfig]] =
    loadConfig(args, env).map(_.map(GatewayServiceConfig.from(_, UrlPolicy.fromEnv(env))))

  /** Runs until the process is asked to stop. `IO.never` is what holds it open: the server is a `Resource`,
    * so the shutdown hook that cancels this fiber is also what closes the listener gracefully.
    *
    * The principal codec is decided before anything is started, so a gateway that must not run says so in one
    * sentence and exits rather than failing half-way through acquiring a listener.
    */
  private def serve(config: GatewayServiceConfig, env: Map[String, String]): IO[ExitCode] =
    for {
      // Before any logger exists, because Logback configures itself on first use and cannot be moved
      // afterwards. Nothing between this line and `KuiLogger.make` may log.
      _ <- LogbackSelection[IO](config.telemetry.logFormat)
      logger <- KuiLogger.make[IO](GatewayApi.ServiceName)
      exit <- GatewayWiring.processPrincipals[IO](config, env, logger) match {
        case Left(problem) => refuseToStart(s"${GatewayApi.ServiceName} cannot start; $problem")
        case Right(principals) => server(config, logger, principals).useForever.as(ExitCode.Success)
      }
    } yield exit

  private def server(
      config: GatewayServiceConfig,
      logger: StructuredLogger[IO],
      principals: Resource[IO, PrincipalCodec[IO]]
  ): Resource[IO, KuiServer.ServerBinding] =
    for {
      startedAt <- Resource.eval(Clock[IO].realTimeInstant)
      _ <- Resource.eval(GatewayWiring.startupLog[IO](logger, config, startedAt))
      codec <- principals
      telemetry <- Telemetry.resource[IO](GatewayApi.ServiceName, config.telemetry, logger)
      binding <- serverWithTelemetry(config, telemetry, logger, codec)
    } yield binding

  private[app] def serverWithTelemetry(
      config: GatewayServiceConfig,
      telemetry: Telemetry[IO],
      logger: StructuredLogger[IO],
      codec: PrincipalCodec[IO],
      drainTimeout: FiniteDuration = ServiceMain.DrainTimeout
  ): Resource[IO, KuiServer.ServerBinding] =
    ServiceMain.serveWithTelemetry(
      GatewayApi.ServiceName,
      config.server,
      telemetry,
      logger,
      drainTimeout
    ) { (tel, tracedLogger) =>
      GatewayWiring
        .make[IO](config, tel, tracedLogger, codec)
        .map(gateway => ServiceMain.Serving(gateway.routes, gateway.interceptors))
    }

  /** Every problem at once, on standard error, with a non-zero exit.
    *
    * All of them rather than the first, because fixing configuration one message per restart is miserable and
    * slow. Standard error rather than the logger, because a configuration failure can happen before there is
    * a logger — and because an operator watching `docker logs` needs to see it whatever the configured log
    * format was going to be.
    */
  private def reportConfigProblems(errors: ConfigErrors): IO[ExitCode] =
    ServiceMain.refuseToStart(ServiceMain.configProblems(GatewayApi.ServiceName, errors))

  private def refuseToStart(message: String): IO[ExitCode] =
    ServiceMain.refuseToStart(message)
}
