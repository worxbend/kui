package kui.allinone

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Clock
import cats.effect.{ExitCode, IO, IOApp, Resource}
import org.typelevel.log4cats.StructuredLogger

import kui.config.{ConfigErrors, KuiConfig, KuiConfigSource, UrlPolicy}
import kui.http.{KuiServer, ServiceMain}
import kui.observability.Telemetry

/** The all-in-one process: the whole product on one port.
  *
  * `IO` appears here and nowhere else in this module (ADR-010). Everything beneath is written against an
  * abstract `F[_]`, which is what lets `AllInOneWiringSuite` start and stop the entire product three times in
  * a few milliseconds on a deterministic runtime.
  *
  * The program is five steps and each failure mode is deliberate:
  *
  *   1. **Load and validate the configuration.** A bad configuration stops the process with every problem
  *      listed at once and a non-zero exit code. Starting with a silently defaulted value is how a deployment
  *      ends up listening on the wrong port for a week (CFG-001). Unlike a single service, a *missing*
  *      configuration is fine here: this shape has nothing it must be told before it can serve, which is what
  *      makes `./mill apps.allinone.run` work on a fresh clone.
  *   1. **Choose the log format.** Before any logger exists, because Logback configures itself on first use
  *      (`LogbackSelection`).
  *   1. **Start telemetry.** One provider for the whole process. This step never stops the process: an
  *      unreachable collector is a monitoring outage, and turning it into a KUI outage would mean a
  *      Friday-evening collector restart takes the product down.
  *   1. **Wire the gateway and every service.** Nothing is contacted and nothing is required
  *      (`AllInOneWiring.resource`).
  *   1. **Bind the one port.** A port already in use stops the process with a message naming the port. KUI
  *      never quietly moves to another one: a server nothing can reach, whose health check passes, is far
  *      worse to diagnose than one that refused to start and said why.
  *
  * ==One listener, and only the gateway's==
  *
  * The services wired into this process bind nothing and are mounted on nothing. They are reachable only
  * through the gateway's proxied routes, which is precisely the rule a distributed deployment enforces with a
  * network policy. `curl localhost:8081/health/live` is therefore refused in both shapes, for the same
  * reason, and a habit learned locally stays correct in production.
  */
object AllInOne extends IOApp {

  /** The process's name, as it appears in `service.name` on every log line, span and metric this process
    * writes on its own behalf. The services inside it keep their own names on the lines they write, so a log
    * filter that works against the distributed deployment works against this one too.
    */
  val ServiceName: String = "kui-allinone"

  /** How long a stopping process waits for the requests already in flight.
    *
    * Fifteen seconds, matching `kui-cluster`'s own drain. A request being served here is being served by the
    * gateway *and* by a service at the same time, so cutting it off strands the same work two layers of the
    * product were in the middle of, and the number should not be the smaller of the two.
    */
  val DrainTimeout: FiniteDuration = ServiceMain.DrainTimeout

  def run(args: List[String]): IO[ExitCode] =
    IO.delay(sys.env).flatMap { environment =>
      val policy = UrlPolicy.fromEnv(environment)
      loadConfig(args, environment, policy).flatMap {
        case Left(errors) => refuseToStart(configProblems(errors))
        case Right(loaded) => serve(AllInOneConfig.from(loaded), policy)
      }
    }

  /** Loads and validates configuration with the URL policy chosen from the environment.
    *
    * Matches `ServiceMain.run` and `gateway.app.Main.loadConfig` so `KUI_ALLOW_PRIVATE_UPSTREAMS=true` allows
    * loopback and private-network upstreams in all-in-one mode while leaving it unset preserves
    * `UrlPolicy.Strict`. Taking the environment as an argument keeps the choice testable without mutating
    * process environment variables.
    */
  private[allinone] def loadConfig(
      args: List[String],
      environment: Map[String, String]
  ): IO[Either[ConfigErrors, KuiConfig]] =
    loadConfig(args, environment, UrlPolicy.fromEnv(environment))

  private[allinone] def loadConfig(
      args: List[String],
      environment: Map[String, String],
      policy: UrlPolicy
  ): IO[Either[ConfigErrors, KuiConfig]] =
    KuiConfigSource.loadFrom[IO](args, files = Nil, environment, policy)

  /** Runs until the process is asked to stop.
    *
    * `useForever` is what holds it open: the server is a `Resource`, so the shutdown that cancels this fiber
    * on SIGTERM or SIGINT is also what closes the listener, and closing the listener is what drains the
    * requests still in flight.
    */
  private def serve(config: AllInOneConfig, policy: UrlPolicy): IO[ExitCode] =
    server(config, policy).useForever.as(ExitCode.Success)

  private def server(config: AllInOneConfig, policy: UrlPolicy): Resource[IO, KuiServer.ServerBinding] =
    ServiceMain.serve(ServiceName, config.server, config.telemetry, DrainTimeout) {
      (telemetry, tracedLogger) =>
        wireServing(config, policy, telemetry, tracedLogger)
    }

  private[allinone] def serverWithTelemetry(
      config: AllInOneConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[IO],
      logger: StructuredLogger[IO],
      drainTimeout: FiniteDuration = DrainTimeout
  ): Resource[IO, KuiServer.ServerBinding] =
    ServiceMain.serveWithTelemetry(ServiceName, config.server, telemetry, logger, drainTimeout) {
      (tel, tracedLogger) =>
        wireServing(config, policy, tel, tracedLogger)
    }

  private def wireServing(
      config: AllInOneConfig,
      policy: UrlPolicy,
      telemetry: Telemetry[IO],
      tracedLogger: StructuredLogger[IO]
  ): Resource[IO, ServiceMain.Serving] =
    for {
      startedAt <- Resource.eval(Clock[IO].realTimeInstant)
      gateway <- AllInOneWiring.resource[IO](config, telemetry, tracedLogger, Some(policy))
      // Logged after wiring rather than before it, because the list of services this build actually
      // contains is a property of the wiring and not of the configuration — in this shape there is no
      // configured list to read, which is the whole point.
      _ <- Resource.eval(AllInOneWiring.startupLog[IO](tracedLogger, config, startedAt))
    } yield ServiceMain.Serving(gateway.routes, gateway.interceptors)

  /** Every problem at once, on standard error, with a non-zero exit.
    *
    * All of them rather than the first, because fixing configuration one message per restart is miserable and
    * slow. Standard error rather than the logger, because a configuration failure can happen before there is
    * a logger — and because an operator watching `docker logs` needs to see it whatever the configured log
    * format was going to be.
    */
  private def configProblems(errors: ConfigErrors): String =
    ServiceMain.configProblems(ServiceName, errors)

  private def refuseToStart(message: String): IO[ExitCode] =
    ServiceMain.refuseToStart(message)
}
