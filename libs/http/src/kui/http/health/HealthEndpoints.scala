package kui.http.health

import scala.compiletime.asMatchable

import cats.Parallel
import cats.effect.kernel.{Clock, Ref, Temporal}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.json.circe.{circeCodec, jsonBody}
import sttp.tapir.server.ServerEndpoint

import kui.contracts.ErrorEnvelope.given
import kui.contracts.capability.ServiceCapabilities
import kui.contracts.health.{CheckResult, LivenessReport, ReadinessReport}
import kui.contracts.{ErrorDetail, ErrorEnvelope}
import kui.kernel.error.ErrorCode

/** The three endpoints every KUI service exposes, implemented once.
  *
  * Kubernetes, Docker Compose and the gateway's capability registry all learn about a service through these,
  * so getting them subtly wrong in one service is a class of bug that surfaces as "why does that one pod keep
  * restarting". They live in `libs/http` rather than in each service's contract because they are
  * infrastructure: nothing about them is specific to topics or clusters.
  *
  * ==Liveness and readiness are not the same question==
  *
  * This distinction is the whole point of having two endpoints, and it is the one most often got wrong:
  *
  *   - **`/health/live` asks "should this process be restarted".** It never depends on an upstream. A service
  *     whose schema registry is down is not broken — it is a service with a broken dependency, and restarting
  *     it will not fix the registry. Making liveness depend on an upstream turns one outage into two, because
  *     every replica restart-loops while the upstream is down.
  *   - **`/health/ready` asks "can this serve requests now".** It does depend on upstreams, and a `false`
  *     answer means "take me out of rotation", not "restart me".
  *
  * ==They are unauthenticated==
  *
  * A probe has no credentials and cannot be given any (`ARCHITECTURE.md` §13). These three endpoints are
  * allow-listed and carry no principal requirement, even in a service that is otherwise configured with a
  * principal codec.
  */
object HealthEndpoints {

  val LivePath: String = "/health/live"
  val ReadyPath: String = "/health/ready"
  val CapabilitiesPath: String = "/capabilities"

  /** The three endpoints, ready to be served.
    *
    * @param checks
    *   what this service considers a prerequisite for serving. They run in parallel, each inside its own
    *   timeout, inside a total budget.
    * @param capabilities
    *   what this service can currently do, per cluster. Recomputed per request rather than cached, because
    *   the gateway polls it precisely to learn when the answer changes.
    */
  def make[F[_]: {Temporal, Parallel}](
      checks: List[ReadinessCheck[F]],
      capabilities: F[ServiceCapabilities]
  ): List[ServerEndpoint[Any, F]] =
    probes[F](checks) :+ capabilitiesRoute[F](capabilities)

  /** Liveness and readiness only, without the self-report.
    *
    * The gateway needs exactly this. Every other service publishes `/capabilities` to say what it can do per
    * cluster, and the gateway aggregates all of those into one document it serves at `/api/v1/capabilities`
    * (GW-005). Serving its own near-empty self-report at that same path as well would put two different
    * documents behind one URL, with whichever route was registered first winning -- a collision that is
    * invisible in a route list and obvious in a bug report.
    */
  def probes[F[_]: {Temporal, Parallel}](checks: List[ReadinessCheck[F]]): List[ServerEndpoint[Any, F]] =
    List(liveRoute[F], readyRoute[F](checks))

  // ---------------------------------------------------------------------------------------------

  /** The endpoint descriptions, without server logic.
    *
    * They are public so that a *caller* can be derived from the same value the server is derived from. The
    * gateway polls every service's readiness and capabilities (GW-004), and if it built those requests from
    * its own copy of the paths, the two copies could drift and nothing would notice until a deployment
    * reported every service as down. ADR-003's rule -- routes are derived from endpoint metadata,
    * hand-written path lists are forbidden -- applies to the client side just as much.
    */
  val live: PublicEndpoint[Unit, ErrorEnvelope, LivenessReport, Any] =
    endpoint.get
      .in("health" / "live")
      .out(jsonBody[LivenessReport])
      .errorOut(jsonBody[ErrorEnvelope])
      .name("health.live")
      .description("Whether the process should be restarted. Never depends on an upstream.")

  private val readinessReportJsonCodec: Codec.JsonCodec[ReadinessReport] =
    circeCodec[ReadinessReport]

  private val errorEnvelopeJsonCodec: Codec.JsonCodec[ErrorEnvelope] =
    circeCodec[ErrorEnvelope]

  private[health] def envelopeFromReport(report: ReadinessReport): ErrorEnvelope = {
    val failing = report.checks.filterNot(_.healthy)
    val message =
      if failing.isEmpty then "service is not ready"
      else s"service is not ready: ${failing.map(_.name).mkString(", ")}"
    val details = failing.map { check =>
      ErrorDetail(
        field = Some(check.name),
        restrictions = List(check.detail.filter(_.nonEmpty).getOrElse("unhealthy"))
      )
    }
    ErrorEnvelope(
      code = ErrorCode.UpstreamUnavailable.wire,
      message = message,
      details = details,
      correlationId = "",
      timestamp = report.at,
      retryable = ErrorCode.UpstreamUnavailable.retryable
    )
  }

  private val unreadyPayloadJsonCodec: Codec.JsonCodec[Either[ReadinessReport, ErrorEnvelope]] = {
    given Schema[Either[ReadinessReport, ErrorEnvelope]] =
      summon[Schema[ReadinessReport]].as[Either[ReadinessReport, ErrorEnvelope]]

    Codec.json[Either[ReadinessReport, ErrorEnvelope]] { raw =>
      readinessReportJsonCodec.decode(raw) match {
        case DecodeResult.Value(report) => DecodeResult.Value(Left(report))
        case reportFailure =>
          errorEnvelopeJsonCodec.decode(raw) match {
            case DecodeResult.Value(envelope) => DecodeResult.Value(Right(envelope))
            case _ => reportFailure.map(Left(_))
          }
      }
    } {
      case Left(report) => readinessReportJsonCodec.encode(report)
      case Right(envelope) => errorEnvelopeJsonCodec.encode(envelope)
    }
  }

  private val unreadyEnvelopeJsonCodec: Codec.JsonCodec[ErrorEnvelope] = {
    given Schema[ErrorEnvelope] = summon[Schema[ReadinessReport]].as[ErrorEnvelope]

    Codec.json[ErrorEnvelope] { raw =>
      unreadyPayloadJsonCodec.decode(raw).map(_.fold(envelopeFromReport, identity))
    }(errorEnvelopeJsonCodec.encode)
  }

  private val unreadyPayloadBody: EndpointIO.Body[String, Either[ReadinessReport, ErrorEnvelope]] =
    customCodecJsonBody[Either[ReadinessReport, ErrorEnvelope]](using unreadyPayloadJsonCodec)

  private val unreadyEnvelopeBody: EndpointIO.Body[String, ErrorEnvelope] =
    customCodecJsonBody[ErrorEnvelope](using unreadyEnvelopeJsonCodec)

  val ready: PublicEndpoint[Unit, ErrorEnvelope, ReadinessReport, Any] =
    endpoint.get
      .in("health" / "ready")
      .out(jsonBody[ReadinessReport])
      .errorOut(
        oneOf[ErrorEnvelope](
          oneOfVariantValueMatcher(
            StatusCode.ServiceUnavailable,
            unreadyEnvelopeBody
              .description("Service is not ready; body is a ReadinessReport (or an ErrorEnvelope).")
          ) { case value =>
            value.asMatchable match {
              case envelope: ErrorEnvelope => envelope.code == ErrorCode.UpstreamUnavailable.wire
              case _ => false
            }
          },
          oneOfDefaultVariant(jsonBody[ErrorEnvelope])
        )
      )
      .name("health.ready")
      .description("Whether the service can serve requests now, and which checks say otherwise.")

  /** The same readiness endpoint, preserving the structured 503 [[ReadinessReport]] in `Left(report)` for
    * callers that want individual check results without flattening them into an [[ErrorEnvelope]].
    *
    * A 503 response carrying a proxy-generated [[ErrorEnvelope]] falls back to `Right(envelope)`, as do all
    * other non-2xx error responses.
    */
  val readyStatus: PublicEndpoint[Unit, Either[ReadinessReport, ErrorEnvelope], ReadinessReport, Any] =
    endpoint.get
      .in("health" / "ready")
      .out(jsonBody[ReadinessReport])
      .errorOut(
        oneOf[Either[ReadinessReport, ErrorEnvelope]](
          oneOfVariantValueMatcher(
            StatusCode.ServiceUnavailable,
            unreadyPayloadBody
              .description("Service is not ready; body is a ReadinessReport (or an ErrorEnvelope).")
          ) { case value =>
            value.asMatchable match {
              case Left(_) => true
              case Right(inner) =>
                inner.asMatchable match {
                  case envelope: ErrorEnvelope => envelope.code == ErrorCode.UpstreamUnavailable.wire
                  case _ => false
                }
              case _ => false
            }
          },
          oneOfDefaultVariant(
            jsonBody[ErrorEnvelope].map[Either[ReadinessReport, ErrorEnvelope]](Right(_)) {
              case Right(envelope) => envelope
              case Left(report) => envelopeFromReport(report)
            }
          )
        )
      )
      .name("health.ready")
      .description("Whether the service can serve requests now, and which checks say otherwise.")

  val capabilities: PublicEndpoint[Unit, ErrorEnvelope, ServiceCapabilities, Any] =
    endpoint.get
      .in("capabilities")
      .out(jsonBody[ServiceCapabilities])
      .errorOut(jsonBody[ErrorEnvelope])
      .name("capabilities")
      .description("What this service can currently do, per cluster.")

  private def liveRoute[F[_]: Temporal]: ServerEndpoint[Any, F] =
    live.serverLogicSuccess[F](_ => Clock[F].realTimeInstant.map(LivenessReport.at))

  /** The served readiness route answers 200 when ready and 503 when not, both with a [[ReadinessReport]] JSON
    * body, so load balancers can read the status without parsing JSON and callers using [[ready]] or
    * [[readyStatus]] decode the 503 body without failing.
    */
  private def readyRoute[F[_]: {Temporal, Parallel}](
      checks: List[ReadinessCheck[F]]
  ): ServerEndpoint[Any, F] =
    readyStatus.serverLogic[F](_ =>
      report(checks).map(r => if statusOf(r) == StatusCode.Ok then Right(r) else Left(Left(r)))
    )

  private def capabilitiesRoute[F[_]](reported: F[ServiceCapabilities]): ServerEndpoint[Any, F] =
    capabilities.serverLogicSuccess[F](_ => reported)

  // ---------------------------------------------------------------------------------------------

  /** Runs every check at once, inside the total budget, and reports what came back.
    *
    * Parallel and not sequential, because three checks of a second each would otherwise take three seconds
    * and a probe with a two-second deadline would call the service dead. The total budget exists on top of
    * the per-check timeouts as a backstop: a check whose timeout was configured to something absurd still
    * cannot hold the endpoint open indefinitely, and the checks that did answer are reported rather than
    * lost.
    */
  def report[F[_]: {Temporal, Parallel}](checks: List[ReadinessCheck[F]]): F[ReadinessReport] =
    for {
      completed <- Ref.of[F, Map[Int, CheckResult]](Map.empty)
      indexed = checks.zipWithIndex
      _ <- indexed
        .parTraverse_ { (check, index) =>
          val effective = check.withTimeout(check.timeout.min(ReadinessCheck.TotalBudget))
          Temporal[F].uncancelable { poll =>
            poll(effective.bounded).flatMap(result => completed.update(_.updated(index, result)))
          }
        }
        .timeoutTo(ReadinessCheck.TotalBudget, Temporal[F].unit)
      finished <- completed.get
      results = indexed.map { (check, index) =>
        finished.getOrElse(index, CheckResult.timedOut(check.name))
      }
      now <- Clock[F].realTimeInstant
    } yield ReadinessReport.of(results, now)

  /** 200 when every check passed, 503 otherwise.
    *
    * 503 and not 500: "I am working but cannot serve you right now" is what a load balancer and an
    * orchestrator both know how to act on, and 500 would suggest a fault in the request.
    */
  def statusOf(report: ReadinessReport): StatusCode =
    if report.ready then StatusCode.Ok else StatusCode.ServiceUnavailable

  /** The paths a server should exclude from request metrics and request logging.
    *
    * A liveness probe every second would dominate the duration histogram and drown the log, and neither would
    * have told anyone anything.
    */
  val paths: Set[String] = Set(LivePath, ReadyPath, CapabilitiesPath)
}
