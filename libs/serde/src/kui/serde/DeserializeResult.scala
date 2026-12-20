package kui.serde

import java.util.Arrays

import scala.compiletime.asMatchable

import io.circe.Json

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}

/** One header exactly as Kafka carries it: a name and bytes that may be absent.
  *
  * `value` is an `Option` because a Kafka header value is genuinely nullable, and a serde that has to
  * distinguish "the header was set to nothing" from "the header was not there" is a serde that would
  * otherwise have to invent a sentinel.
  *
  * **Seam note.** `libs/kafka` declares a structurally identical `kui.kafka.consume.RawHeader` for the
  * records it polls. The two cannot be one type today: `libs/serde` must not depend on `libs/kafka` (a serde
  * knows nothing about a consumer), `libs/kafka` must not depend on `libs/serde` (decoding happens above the
  * port), and `libs/kernel` deliberately holds no record shapes so that the browser build does not carry
  * them. The one module that sees both — a service's `infrastructure` layer — converts, and that conversion
  * is two lines. If a third consumer appears, the right fix is a single home in `libs/kernel`, not a third
  * copy.
  */
final case class RawHeader(key: String, value: Option[Array[Byte]]) {

  override def equals(other: Any): Boolean =
    other.asMatchable match {
      case that: RawHeader =>
        (this eq that) || (key == that.key && RawHeader.sameBytes(value, that.value))
      case _ => false
    }

  override def hashCode(): Int =
    (key, RawHeader.bytesHash(value)).##

  override def toString: String = {
    val renderedValue = value match {
      case None => "None"
      case Some(bytes) => s"Some(${bytes.length} bytes)"
    }
    s"RawHeader($key, $renderedValue)"
  }
}

object RawHeader {

  given CanEqual[RawHeader, RawHeader] = CanEqual.derived

  private def sameBytes(left: Option[Array[Byte]], right: Option[Array[Byte]]): Boolean =
    (left, right) match {
      case (None, None) => true
      case (Some(a), Some(b)) => Arrays.equals(a, b)
      case _ => false
    }

  private def bytesHash(bytes: Option[Array[Byte]]): Int =
    bytes match {
      case None => 0
      case Some(arr) => 31 + Arrays.hashCode(arr)
    }

  /** Structural equality on the bytes, kept for source and binary compatibility now that `==` compares bytes
    * structurally.
    */
  extension (header: RawHeader) {
    def sameAs(other: RawHeader): Boolean =
      header == other
  }
}

/** A payload, decoded.
  *
  * @param text
  *   what the user reads. Always a `String`: every rendering in KUI, including the table view's, starts from
  *   text, and a decoded value that were sometimes a number and sometimes a string would need a second
  *   representation on the wire for no gain.
  * @param kind
  *   whether `text` is JSON. Decided by the serde that produced it, not guessed downstream.
  * @param properties
  *   whatever else the serde knows and the browser can use: for the registry serdes, `{type, id, subjects}`,
  *   which is what lets a record link to its subject. Empty for every built-in.
  */
final case class DeserializeResult(text: String, kind: PayloadKind, properties: Map[String, Json])

object DeserializeResult {

  /** The overwhelmingly common shape: some text, nothing else known about it. */
  def text(value: String): DeserializeResult = DeserializeResult(value, PayloadKind.Text, Map.empty)

  def json(value: String): DeserializeResult = DeserializeResult(value, PayloadKind.Json, Map.empty)

  given CanEqual[DeserializeResult, DeserializeResult] = CanEqual.derived
}

/** Why one record's intended decoder did not work.
  *
  * It is a value and not an exception because it is not a failure of the browse: the record is still shown,
  * through the fallback, with this attached (ADR-035). A stream that ended here would hide the one record the
  * user opened the screen to find.
  *
  * `cause` is display text and follows `KuiError`'s rule: no stack trace, no upstream response body, no
  * credential. A decoder handed a registry URL with a password in it must not put it here.
  */
final case class DeserializeFailure(serde: SerdeName, cause: String)

object DeserializeFailure {
  given CanEqual[DeserializeFailure, DeserializeFailure] = CanEqual.derived
}

/** Why what the user typed could not become bytes.
  *
  * Unlike a decode failure this one *is* terminal for its request: producing a record KUI could not encode
  * would put bytes in a topic that outlive the mistake. `cause` names the offending field where the serde can
  * tell (ADR-034), because "invalid payload" sends a user back to guess.
  *
  * `reason` and `error` preserve the algebraic distinction between user validation errors, missing subjects,
  * unsupported write formats, and Schema Registry infrastructure outages so service boundaries do not flatten
  * an outage into an HTTP 400.
  */
final case class SerializeFailure(
    serde: SerdeName,
    cause: String,
    reason: SerializeFailureReason = SerializeFailureReason.Validation,
    error: Option[KuiError] = None
) {

  def this(serde: SerdeName, cause: String) =
    this(serde, cause, SerializeFailureReason.Validation, None)

  /** Turns this failure into the typed `KuiError` the service boundary returns.
    *
    * When the serializer classified the failure — an unreachable Schema Registry, a missing subject, an
    * unsupported write format — that `KuiError` survives verbatim so infrastructure outages keep their
    * 502/503/504 status and report to capability tracking instead of turning into HTTP 400 validation errors.
    * When no explicit `KuiError` was attached, `reason` determines the algebraic classification so encode
    * failures and registry outages are never flattened into HTTP 400 validation errors.
    */
  def toKuiError: KuiError =
    error.getOrElse {
      reason match {
        case SerializeFailureReason.Validation => ApplicationError.Invalid(cause, Nil)
        case SerializeFailureReason.Encode => ApplicationError.InvalidState(cause)
        case SerializeFailureReason.Registry =>
          InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, cause, Nil)
      }
    }
}

object SerializeFailure {

  def validation(serde: SerdeName, cause: String): SerializeFailure =
    SerializeFailure(serde, cause, SerializeFailureReason.Validation, None)

  def encode(serde: SerdeName, cause: String): SerializeFailure =
    SerializeFailure(serde, cause, SerializeFailureReason.Encode, None)

  def notFound(
      serde: SerdeName,
      cause: String,
      code: ErrorCode = ErrorCode.SchemaNotFound
  ): SerializeFailure =
    SerializeFailure(
      serde,
      cause,
      SerializeFailureReason.Validation,
      Some(ApplicationError.Refused(code, cause))
    )

  def unsupported(serde: SerdeName, cause: String): SerializeFailure =
    SerializeFailure(
      serde,
      cause,
      SerializeFailureReason.Encode,
      Some(ApplicationError.Refused(ErrorCode.Unsupported, cause))
    )

  def registry(serde: SerdeName, error: KuiError): SerializeFailure = {
    val reason = error match {
      case _: InfrastructureError => SerializeFailureReason.Registry
      case _ => SerializeFailureReason.Validation
    }
    SerializeFailure(serde, error.message, reason, Some(error))
  }

  given CanEqual[SerializeFailure, SerializeFailure] = CanEqual.derived
}
