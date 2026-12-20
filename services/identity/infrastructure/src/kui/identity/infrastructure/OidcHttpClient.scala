package kui.identity.infrastructure

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec
import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.client4.{asStringAlways, basicRequest, Backend, Request}
import sttp.model.{MediaType, StatusCode, Uri}

import kui.kernel.error.{InfrastructureError, KuiError}

/** Bounded HTTP client for outbound OpenID Connect provider requests (discovery, JWKS, and token exchange).
  *
  * Every request explicitly disables HTTP redirects (`followRedirects(false)`) as defense-in-depth alongside
  * `HttpTls`, so `client_secret` and PKCE `code_verifier` are never redirected even when a custom
  * `Backend[F]` is injected directly into `OidcRelyingParty.resource`.
  */
final private[infrastructure] class OidcHttpClient[F[_]: Async](
    providerLabel: String,
    backend: Backend[F],
    callTimeout: FiniteDuration,
    logger: StructuredLogger[F]
) {

  def get(url: String, maxBytes: Long, what: String): F[Either[KuiError, String]] =
    Uri.parse(url) match {
      case Left(_) =>
        malformed("the provider published an address KUI cannot parse").asLeft[String].pure[F]
      case Right(uri) =>
        sendBounded(
          request = basicRequest.get(uri).header("Accept", MediaType.ApplicationJson.toString),
          maxBytes = maxBytes,
          what = what,
          failureLog = s"identity: reading the OIDC $what failed",
          timeoutLog = s"identity: reading the OIDC $what timed out",
          onErrorStatus = (status, _) => InfrastructureError.Upstream(providerLabel, status.code)
        )
    }

  def postForm(
      url: String,
      form: Map[String, String],
      maxBytes: Long,
      what: String,
      invalidUrlMessage: String,
      failureLog: String,
      timeoutLog: String,
      onErrorStatus: (StatusCode, String) => KuiError
  ): F[Either[KuiError, String]] =
    Uri.parse(url) match {
      case Left(_) => malformed(invalidUrlMessage).asLeft[String].pure[F]
      case Right(uri) =>
        sendBounded(
          request = basicRequest
            .post(uri)
            .body(form)
            .contentType(MediaType.ApplicationXWwwFormUrlencoded)
            .header("Accept", MediaType.ApplicationJson.toString),
          maxBytes = maxBytes,
          what = what,
          failureLog = failureLog,
          timeoutLog = timeoutLog,
          onErrorStatus = onErrorStatus
        )
    }

  private def sendBounded(
      request: Request[Either[String, String]],
      maxBytes: Long,
      what: String,
      failureLog: String,
      timeoutLog: String,
      onErrorStatus: (StatusCode, String) => KuiError
  ): F[Either[KuiError, String]] =
    request
      .followRedirects(false)
      .readTimeout(callTimeout)
      .maxResponseBodyLength(maxBytes)
      .response(asStringAlways)
      .send(backend)
      .map { response =>
        if OidcHttpClient.exceedsLimit(response.body, maxBytes) then
          malformed(s"the provider's $what exceeded the $maxBytes-byte limit").asLeft[String]
        else if !response.code.isSuccess then
          // The provider's error body is deliberately not copied into the answer: it routinely
          // echoes the request, client id included, and this string reaches a browser.
          onErrorStatus(response.code, response.body).asLeft[String]
        else response.body.asRight[KuiError]
      }
      .handleErrorWith {
        case error if OidcHttpClient.isResponseLimitCause(error) =>
          logger
            .warn(Map("limit.bytes" -> maxBytes.toString))(
              s"identity: the OIDC $what exceeded the configured size limit"
            )
            .as(malformed(s"the provider's $what exceeded the $maxBytes-byte limit").asLeft[String])
        case error =>
          logger
            .error(
              Map(
                "error.class" -> OidcHttpClient.safeFailureCause(error),
                "oidc.operation" -> what
              )
            )(failureLog)
            .as(unreachable.asLeft[String])
      }
      .timeoutTo(
        callTimeout,
        logger
          .warn(Map("timeout" -> callTimeout.toString))(timeoutLog)
          .as(unreachable.asLeft[String])
      )

  private def malformed(what: String): KuiError =
    InfrastructureError.Unreachable(providerLabel, what)

  private def unreachable: KuiError =
    InfrastructureError.Unreachable(providerLabel, "the provider could not be reached")
}

private[infrastructure] object OidcHttpClient {

  /** A stable transport diagnostic that cannot copy URLs, query parameters, or credentials from an exception
    * message into logs.
    */
  private[infrastructure] def safeFailureCause(error: Throwable): String =
    Option(error.getClass.getSimpleName).filter(_.nonEmpty).getOrElse("transport failure")

  def exceedsLimit(body: String, maxBytes: Long): Boolean =
    if body.length.toLong > maxBytes then true
    else if body.length.toLong * 3L <= maxBytes then false
    else body.getBytes(StandardCharsets.UTF_8).length.toLong > maxBytes

  def isResponseLimitCause(error: Throwable): Boolean = {
    @tailrec
    def loop(current: Throwable, remaining: Int): Boolean =
      current match {
        case _: StreamMaxLengthExceededException => true
        case _ if remaining <= 0 => false
        case _ =>
          Option(current.getCause) match {
            case Some(cause) if cause ne current => loop(cause, remaining - 1)
            case _ => false
          }
      }

    loop(error, 16)
  }
}
