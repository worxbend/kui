package kui.http

import java.time.Instant

import scala.annotation.tailrec

import cats.effect.kernel.{Clock, Sync}
import cats.syntax.all.*
import io.circe.{CursorOp, DecodingFailure, Error as CirceError, Errors as CirceErrors, ParsingFailure}
import org.typelevel.log4cats.StructuredLogger
import sttp.model.StatusCode
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.interceptor.Interceptor
import sttp.tapir.server.interceptor.decodefailure.{
  DecodeFailureHandler,
  DecodeFailureInterceptor,
  DefaultDecodeFailureHandler
}
import sttp.tapir.server.interceptor.exception.{ExceptionHandler, ExceptionInterceptor}
import sttp.tapir.server.interceptor.reject.{RejectHandler, RejectInterceptor}
import sttp.tapir.server.model.ValuedEndpointOutput
import sttp.tapir.{
  header,
  statusCode,
  DecodeResult,
  EndpointIO,
  EndpointInput,
  EndpointOutput,
  ValidationError,
  Validator
}

import kui.contracts.ErrorEnvelope.given
import kui.contracts.{ErrorDetail, ErrorEnvelope, KernelDecodeFailure}
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{CorrelationId, ValidationError as KernelValidationError}
import kui.observability.{ContextKeys, Correlation}

/** The one place a failure becomes an HTTP response.
  *
  * Every KUI process answers a failure with the same body, in the same shape, whatever went wrong: a route
  * that does not exist, a path segment that will not parse, a body that does not decode, an error the
  * endpoint's own logic returned, or an exception nobody expected. `ARCHITECTURE.md` §15 calls this "the
  * single mapping point", and the value of that is not tidiness — it is that the browser and every API client
  * can be written against one error shape and one set of codes, and that adding an endpoint cannot
  * accidentally introduce a sixth way of failing.
  *
  * Two rules are absolute here (ADR-034):
  *
  *   - **A stack trace never leaves the process.** An uncaught exception becomes `KUI-INTERNAL` with the
  *     fixed message `Internal error`; the trace goes to the log, tied to the response by the correlation id.
  *     A stack trace in a response body tells an attacker the framework versions, the package layout and
  *     often the file paths.
  *   - **An upstream's response body is never echoed.** It may contain another system's internal detail, or
  *     its credentials.
  */
object ErrorInterceptor {

  /** The fixed message an uncaught exception produces. It says nothing, deliberately: the correlation id is
    * what leads to the log entry that says everything.
    */
  val InternalMessage: String = "Internal error"

  /** The interceptors that together cover every failure path, in the order a server applies them.
    *
    * Three are needed rather than one because Tapir routes the three kinds of failure to three different
    * extension points, and there is no single `Interceptor` that sees all of them: an exception is caught
    * around the endpoint's logic, a decode failure happens before the logic runs, and "no endpoint matched"
    * happens before any endpoint is chosen at all.
    */
  def interceptors[F[_]: Sync](logger: StructuredLogger[F]): List[Interceptor[F]] =
    List(
      new RejectInterceptor[F](rejectHandler[F](logger)),
      new ExceptionInterceptor[F](exceptionHandler[F](logger)),
      new DecodeFailureInterceptor[F](decodeFailureHandler[F](logger))
    )

  /** The status and the body for a `KuiError`, with no server involved.
    *
    * This is what a service's `api` layer calls to turn the `Either[KuiError, A]` its application layer
    * returned into a response, and it is pure so that the mapping can be tested as a table rather than by
    * starting a server.
    */
  def render(error: KuiError, correlationId: CorrelationId, at: Instant): (Int, ErrorEnvelope) =
    (ErrorEnvelope.statusOf(error), ErrorEnvelope.of(error, correlationId, at))

  /** The envelope for a failure that has no `KuiError` to come from.
    *
    * `KUI-ROUTE-NOT-FOUND` and `KUI-INTERNAL` are both like this: neither is something a domain or an
    * application layer can return, so neither has a case in the `KuiError` hierarchy. The status still comes
    * from `ErrorCode.httpStatus`, which is the same mapping `ErrorEnvelope.statusOf` uses, so there is still
    * exactly one code-to-status table.
    */
  def envelope(
      code: ErrorCode,
      message: String,
      details: List[ErrorDetail],
      correlationId: CorrelationId,
      at: Instant
  ): ErrorEnvelope =
    ErrorEnvelope(code.wire, message, details, correlationId.value, at, code.retryable)

  // -----------------------------------------------------------------------------------------------
  // The three handlers
  // -----------------------------------------------------------------------------------------------

  private def rejectHandler[F[_]: Sync](logger: StructuredLogger[F]): RejectHandler[F] =
    new RejectHandler[F] {
      def apply(ctx: sttp.tapir.server.interceptor.reject.RejectContext)(using
          monad: sttp.monad.MonadError[F]
      ): F[Option[ValuedEndpointOutput[?]]] = {
        val method = sanitizeLogValue(ctx.request.method.method)
        val path = sanitizeLogValue(ctx.request.uri.path.mkString("/", "/", ""))
        val message = s"No route for $method $path"

        respond[F](
          logger,
          ctx.request,
          ErrorCode.RouteNotFound,
          message,
          Nil,
          route = s"$method $path",
          cause = None
        )
      }
    }

  private def exceptionHandler[F[_]: Sync](logger: StructuredLogger[F]): ExceptionHandler[F] =
    new ExceptionHandler[F] {
      def apply(ctx: sttp.tapir.server.interceptor.exception.ExceptionContext)(using
          monad: sttp.monad.MonadError[F]
      ): F[Option[ValuedEndpointOutput[?]]] =
        respond[F](
          logger,
          ctx.request,
          ErrorCode.Internal,
          InternalMessage,
          Nil,
          route = routeOf(ctx.endpoint),
          // The only place the throwable is passed on. It reaches the log and stops there.
          cause = Some(ctx.e)
        )
    }

  private def decodeFailureHandler[F[_]: Sync](logger: StructuredLogger[F]): DecodeFailureHandler[F] =
    new DecodeFailureHandler[F] {
      def apply(ctx: sttp.tapir.server.interceptor.DecodeFailureContext)(using
          monad: sttp.monad.MonadError[F]
      ): F[Option[ValuedEndpointOutput[?]]] =
        if !shouldRespond(ctx) then monad.unit(None)
        else {
          val detail = detailOf(ctx)
          respond[F](
            logger,
            ctx.request,
            ErrorCode.Validation,
            detail.restrictions.headOption.getOrElse("the request is not valid"),
            List(detail),
            route = routeOf(ctx.endpoint),
            cause = None
          )
        }
    }

  /** Whether a decode failure should answer, or let the router try the next endpoint.
    *
    * This is Tapir's own rule and it matters for routing rather than for error reporting. Two endpoints can
    * share a path shape — `/topics/{name}` and `/topics/summary` — and the router distinguishes them by
    * *trying* the first and moving on when its path does not decode. If a path mismatch answered 400, the
    * second endpoint would become unreachable.
    *
    * A path segment that is present and *malformed* is different: nothing else could have matched it, so
    * answering `KUI-VALIDATION` is both correct and far more useful than a bare 404.
    *
    * The **method** is the same routing question as the path, and it used to be treated as the second kind.
    * An endpoint declared for `GET` that was asked for `HEAD` answered `400 KUI-VALIDATION` immediately, so
    * no later endpoint — including one declared for `HEAD` on the very same path — was ever tried.
    * `HEAD /ui/main.js` came back `400` while `GET /ui/main.js` came back `200`: nothing a browser does,
    * because a browser fetches a script with `GET`, but a wrong answer to every health checker, uptime
    * monitor and link checker, which ask with `HEAD` precisely because it is cheap. Letting the router move
    * on means a path served for one method and not another now falls through to the reject handler and
    * answers `404`, and a path served for both reaches the endpoint that serves it.
    */
  private def shouldRespond(ctx: sttp.tapir.server.interceptor.DecodeFailureContext): Boolean =
    answersDecodeFailure(ctx)

  /** Whether this decode failure means "this endpoint matched and the request is malformed" — which KUI
    * answers — rather than "this endpoint is not the one", which lets the router try the next.
    *
    * Published so that an interceptor sitting *outside* this one can tell the two apart without a second copy
    * of the rule: the gateway's authentication and CSRF boundary has to answer a malformed request to a
    * protected endpoint with `401`/`403` rather than with a `400` that describes the endpoint's schema, while
    * still leaving every routing miss to fall through to `404` exactly as it does here.
    */
  def answersDecodeFailure(ctx: sttp.tapir.server.interceptor.DecodeFailureContext): Boolean =
    ctx.failingInput match {
      case _: EndpointInput.FixedMethod[?] | _: EndpointInput.FixedPath[?] => false
      case _: EndpointInput.PathCapture[?] | _: EndpointInput.PathsCapture[?] =>
        ctx.failure match {
          case _: DecodeResult.Error | _: DecodeResult.InvalidValue => true
          case _ => false
        }
      case _ => true
    }

  // -----------------------------------------------------------------------------------------------
  // Building the response
  // -----------------------------------------------------------------------------------------------

  /** The output shape of every error response: the status, the envelope as JSON, and the correlation id as a
    * header.
    *
    * The header exists so that a client which cannot read the body — a browser looking at an opaque response,
    * a proxy writing an access log — can still record the id that leads to the server-side log entry.
    */
  private val errorOutput: EndpointOutput[(StatusCode, ErrorEnvelope, String)] =
    statusCode.and(jsonBody[ErrorEnvelope]).and(header[String](Correlation.HeaderName))

  private def respond[F[_]: Sync](
      logger: StructuredLogger[F],
      request: sttp.tapir.model.ServerRequest,
      code: ErrorCode,
      message: String,
      details: List[ErrorDetail],
      route: String,
      cause: Option[Throwable]
  ): F[Option[ValuedEndpointOutput[?]]] =
    for {
      correlationId <- correlationIdOf[F](request)
      now <- Clock[F].realTimeInstant
      body = envelope(code, message, details, correlationId, now)
      _ <- Sync[F].defer(log(logger, code, correlationId, route, cause)).handleError(_ => ())
    } yield Some(
      ValuedEndpointOutput(errorOutput, (StatusCode(code.httpStatus), body, correlationId.value))
    )

  /** The id in the request when the caller supplied a usable one, and a fresh one otherwise.
    *
    * Echoing the caller's id means a client that logged "I sent request X" can find X in KUI's logs. It is
    * validated first, because it goes straight back out in a header: an unchecked header value is how a
    * newline, or four kilobytes of someone else's choosing, gets into a log file.
    */
  def correlationIdOf[F[_]: Sync](request: sttp.tapir.model.ServerRequest): F[CorrelationId] =
    request.header(Correlation.HeaderName).flatMap(Correlation.accept) match {
      case Some(id) => Sync[F].pure(id)
      case None => Correlation.newRandom[F]
    }

  /** One entry per error, and none for a success — successful requests are the metrics' job (OBS-002), and
    * logging them as well would double the volume for no extra information.
    */
  private def log[F[_]](
      logger: StructuredLogger[F],
      code: ErrorCode,
      correlationId: CorrelationId,
      route: String,
      cause: Option[Throwable]
  ): F[Unit] = {
    val context = Map(
      "error.code" -> code.wire,
      ContextKeys.CorrelationId -> correlationId.value,
      ContextKeys.Operation -> route,
      "route" -> route
    )
    val message = s"${code.wire} on $route"

    cause match {
      // A server fault, and the only path on which a stack trace is recorded. It goes here and
      // nowhere else: the response carries the correlation id, which is how the two are joined.
      case Some(throwable) => logger.error(context, throwable)(message)
      case None if code.httpStatus >= 500 => logger.error(context)(message)
      case None => logger.warn(context)(message)
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Naming the field that failed
  // -----------------------------------------------------------------------------------------------

  /** What was wrong, and with which field.
    *
    * Naming the field is the whole value of a 400 to whoever has to fix the request. The best case is a
    * kernel type's own rejection — `ClusterId.from` failing, say — which arrives wrapped in
    * `KernelDecodeFailure` and already knows both the field name and the rule it broke; for URL inputs its
    * message is passed through, while for sensitive inputs the rejected value is omitted and only the field
    * name and rule are rendered.
    *
    * ==What a body, header or cookie failure may say==
    *
    * Never the decoder's own message. Those inputs carry passwords, tokens and session ids, and a decoder
    * describes a failure by quoting what it was given: circe's wrong-type failure reads `Got value '12345678'
    * with wrong type, expecting string`, and a JSON parse failure quotes the text around the error. A login
    * that sent its password as a number would get the password back in the `400`, and in whatever logs or
    * screenshots that response reaches. So a JSON body failure is re-described from its structure instead —
    * one restriction per failure, from the JSON path and the kind of failure:
    *
    *   - a value of the wrong type is `<path>: expected <type>`;
    *   - a missing field is `<path>: is required`;
    *   - a decoder's own refusal is `<path>: <reason>`, because that reason is written by whoever wrote the
    *     decoder — for KUI's types, the kernel's validation message;
    *   - text that is not JSON at all is `is not valid JSON`.
    *
    * Any other failure of those inputs is `could not be decoded`. A query parameter or a path segment keeps
    * the decoder's message: it is in the URL, so it is already in every access log it passed through.
    */
  def detailOf(ctx: sttp.tapir.server.interceptor.DecodeFailureContext): ErrorDetail =
    ctx.failure match {
      case DecodeResult.Error(_, KernelDecodeFailure(error)) =>
        val rendered =
          if isSensitiveInput(ctx.failingInput) then describeKernelValidationError(error)
          else error.message
        ErrorDetail(Some(error.fieldName), List(sanitizeLogValue(rendered)))

      case DecodeResult.Error(_, cause) if isSensitiveInput(ctx.failingInput) =>
        ErrorDetail(fieldOf(ctx.failingInput), redactedRestrictions(cause))

      case DecodeResult.Error(_, cause) =>
        ErrorDetail(
          fieldOf(ctx.failingInput),
          List(
            Option(cause)
              .flatMap(c => Option(c.getMessage))
              .filter(_.nonEmpty)
              .map(sanitizeLogValue)
              .getOrElse(CouldNotBeDecoded)
          )
        )

      case DecodeResult.Missing =>
        ErrorDetail(fieldOf(ctx.failingInput), List("is required"))

      case DecodeResult.InvalidValue(errors) =>
        val restrictions =
          if isSensitiveInput(ctx.failingInput) then errors.map(describeValidationFailure)
          else errors.map(DefaultDecodeFailureHandler.ValidationMessages.validationErrorMessage)
        ErrorDetail(
          fieldOf(ctx.failingInput),
          boundedRestrictions(restrictions, fallback = IsNotAValidValue)
        )

      case DecodeResult.Mismatch(expected, actual) =>
        val message =
          if isSensitiveInput(ctx.failingInput) then sanitizeLogValue(s"expected '$expected'")
          else sanitizeLogValue(s"expected '$expected', got '$actual'")
        ErrorDetail(fieldOf(ctx.failingInput), List(message))

      case DecodeResult.Multiple(values) =>
        ErrorDetail(fieldOf(ctx.failingInput), List(s"expected one value, got ${values.size}"))
    }

  /** The name a caller would recognise for the input that failed.
    *
    * A body has no name of its own, so it is called `body`: `"field": "body"` is what tells a caller the
    * problem is in what they sent rather than in the URL.
    */
  def fieldOf(input: EndpointInput[?]): Option[String] = {
    @tailrec
    def loop(worklist: List[EndpointInput[?]], found: Option[String]): Option[String] =
      worklist match {
        case Nil => found
        case head :: tail =>
          head match {
            case EndpointInput.Auth(wrapped, _, _, _) => loop(wrapped :: tail, found)
            case EndpointInput.MappedPair(wrapped, _) => loop(wrapped :: tail, found)
            case EndpointIO.MappedPair(wrapped, _) => loop(wrapped :: tail, found)
            case EndpointInput.Pair(left, right, _, _) => loop(left :: right :: tail, found)
            case EndpointIO.Pair(left, right, _, _) => loop(left :: right :: tail, found)
            case _: EndpointIO.Empty[?] => loop(tail, found)
            case leaf =>
              leafFieldOf(leaf) match {
                case Some(name) =>
                  found match {
                    case None => loop(tail, Some(name))
                    case Some(_) => None
                  }
                case None => loop(tail, found)
              }
          }
      }

    input match {
      case EndpointInput.Auth(wrapped, _, _, _) => fieldOf(wrapped)
      case EndpointInput.MappedPair(wrapped, _) => loop(List(wrapped), None)
      case EndpointIO.MappedPair(wrapped, _) => loop(List(wrapped), None)
      case EndpointInput.Pair(left, right, _, _) => loop(List(left, right), None)
      case EndpointIO.Pair(left, right, _, _) => loop(List(left, right), None)
      case leaf => leafFieldOf(leaf)
    }
  }

  private def leafFieldOf(input: EndpointInput[?]): Option[String] =
    input match {
      case EndpointInput.PathCapture(name, _, _) => name.orElse(Some("path"))
      case EndpointInput.PathsCapture(_, _) => Some("path")
      case query: EndpointInput.Query[?] => Some(query.name)
      case cookie: EndpointInput.Cookie[?] => Some(cookie.name)
      case headerInput: EndpointIO.Header[?] => Some(headerInput.name)
      case EndpointIO.FixedHeader(h, _, _) => Some(h.name)
      case _: EndpointIO.Body[?, ?] => Some("body")
      case _: EndpointIO.StreamBodyWrapper[?, ?] => Some("body")
      case _: EndpointIO.OneOfBody[?, ?] => Some("body")
      case _ => None
    }

  private val CouldNotBeDecoded: String = "could not be decoded"
  private val IsNotAValidValue: String = "is not a valid value"

  /** How many restrictions a body failure lists before it summarises the rest. An accumulating decoder
    * reports every bad element of an array, and a ten-thousand-element array of the wrong type is not a
    * reason to answer with ten thousand lines.
    */
  private val MaxBodyRestrictions: Int = 20

  /** What a body, header or cookie decode failure may say. See [[detailOf]] for why the cause's own message
    * is never part of it.
    */
  private def redactedRestrictions(cause: Throwable): List[String] =
    cause match {
      case DecodeResult.Error.JsonDecodeException(_, underlying) =>
        val restrictions = underlying match {
          case errors: CirceErrors => errors.toList.map(describeJsonFailure)
          case single: CirceError => List(describeJsonFailure(single))
          case _ => Nil
        }
        boundedRestrictions(restrictions.distinct)
      case _ => List(CouldNotBeDecoded)
    }

  /** One circe failure, described from its structure: where it is, and what kind of failure it is. Neither of
    * the two values that quote the input — a wrong-typed value and a parser's snippet — is ever read.
    */
  private def describeJsonFailure(failure: CirceError): String =
    failure match {
      case _: ParsingFailure => "is not valid JSON"
      case decoding: DecodingFailure =>
        val what = decoding.reason match {
          case DecodingFailure.Reason.WrongTypeExpectation(expected, _) => s"expected $expected"
          case DecodingFailure.Reason.MissingField => "is required"
          case DecodingFailure.Reason.CustomReason(reason) => reason
        }
        val at = decoding.pathToRootString
          .getOrElse(CursorOp.opsToPath(decoding.history))
          .stripPrefix(".")
        if at.isEmpty then what else s"$at: $what"
    }

  /** One kernel validation error on a sensitive input, described from its rule without ever reading `got`. */
  private def describeKernelValidationError(error: KernelValidationError): String =
    error match {
      case KernelValidationError.Format(field, expected, _) =>
        s"$field must be $expected"
      case KernelValidationError.Range(field, min, max, _) =>
        val bounds = (min, max) match {
          case (Some(low), Some(high)) => s"between $low and $high"
          case (Some(low), None) => s"at least $low"
          case (None, Some(high)) => s"at most $high"
          case (None, None) => "a valid number"
        }
        s"$field must be $bounds"
      case KernelValidationError.Invariant(field, rule) =>
        s"$field is invalid: $rule"
    }

  /** One validation failure on a sensitive input, described from its path and validator rule without ever
    * reading `error.invalidValue`.
    */
  private def describeValidationFailure(error: ValidationError[?]): String = {
    val what = error.validator match {
      case min: Validator.Min[?] =>
        if min.exclusive then s"expected to be greater than ${min.value}"
        else s"expected to be greater than or equal to ${min.value}"
      case max: Validator.Max[?] =>
        if max.exclusive then s"expected to be less than ${max.value}"
        else s"expected to be less than or equal to ${max.value}"
      case pat: Validator.Pattern[?] =>
        s"expected to match pattern ${pat.value}"
      case minLen: Validator.MinLength[?] =>
        s"expected length to be greater than or equal to ${minLen.value}"
      case maxLen: Validator.MaxLength[?] =>
        s"expected length to be less than or equal to ${maxLen.value}"
      case minSize: Validator.MinSize[?, ?] =>
        s"expected size to be greater than or equal to ${minSize.value}"
      case maxSize: Validator.MaxSize[?, ?] =>
        s"expected size to be less than or equal to ${maxSize.value}"
      case enumVal: Validator.Enumeration[?] =>
        val rendered = enumVal.possibleValues.flatMap(v =>
          enumVal.encode.fold(Some(v.toString))(f => f(v).map(_.toString))
        )
        if rendered.isEmpty then IsNotAValidValue
        else s"expected to be one of: ${rendered.mkString(", ")}"
      case custom: Validator.Custom[?] =>
        custom.showMessage.filter(_.nonEmpty).getOrElse(IsNotAValidValue)
    }
    val at = error.path.map(_.encodedName).mkString(".")
    if at.isEmpty then what else s"$at: $what"
  }

  /** At most [[MaxBodyRestrictions]] restrictions, each one line of bounded length, and never none. */
  private def boundedRestrictions(
      restrictions: List[String],
      fallback: String = CouldNotBeDecoded
  ): List[String] =
    if restrictions.isEmpty then List(fallback)
    else {
      val shown = restrictions.take(MaxBodyRestrictions).map(sanitizeLogValue)
      val hidden = restrictions.size - MaxBodyRestrictions
      if hidden > 0 then shown :+ s"and $hidden more" else shown
    }

  private val MaxRenderedPathLength: Int = 512

  private def isForbiddenLogChar(c: Char): Boolean =
    Character.isISOControl(c) || c == '\u2028' || c == '\u2029'

  private def sanitizeLogValue(raw: String): String = {
    val truncated = raw.length > MaxRenderedPathLength
    val needsSanitize = truncated || raw.exists(isForbiddenLogChar)
    if !needsSanitize then raw
    else {
      val rawLimit = if truncated then MaxRenderedPathLength - 3 else raw.length
      val limit =
        if truncated && rawLimit > 0 && Character.isHighSurrogate(raw.charAt(rawLimit - 1)) then rawLimit - 1
        else rawLimit
      val sb = new java.lang.StringBuilder(if truncated then MaxRenderedPathLength else raw.length)
      0.until(limit).foreach { i =>
        val c = raw.charAt(i)
        val _ = sb.append(if isForbiddenLogChar(c) then '?' else c)
      }
      if truncated then {
        val _ = sb.append("...")
      }
      sb.toString
    }
  }

  private def isSensitiveInput(input: EndpointInput[?]): Boolean = {
    @tailrec
    def loop(worklist: List[EndpointInput[?]]): Boolean =
      worklist match {
        case Nil => false
        case head :: tail =>
          head match {
            case _: EndpointInput.FixedMethod[?] | _: EndpointInput.FixedPath[?] |
                _: EndpointInput.PathCapture[?] | _: EndpointInput.PathsCapture[?] |
                _: EndpointInput.Query[?] | _: EndpointInput.QueryParams[?] | _: EndpointIO.Empty[?] =>
              loop(tail)
            case _: EndpointInput.Auth[?, ?] => true
            case EndpointInput.MappedPair(wrapped, _) => loop(wrapped :: tail)
            case EndpointIO.MappedPair(wrapped, _) => loop(wrapped :: tail)
            case EndpointInput.Pair(left, right, _, _) => loop(left :: right :: tail)
            case EndpointIO.Pair(left, right, _, _) => loop(left :: right :: tail)
            case _ => true
          }
      }

    loop(List(input))
  }

  private def routeOf(endpoint: sttp.tapir.AnyEndpoint): String =
    s"${endpoint.method.map(_.method).getOrElse("*")} ${endpoint.showPathTemplate()}"
}
