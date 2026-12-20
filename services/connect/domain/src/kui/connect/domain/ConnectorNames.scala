package kui.connect.domain

import kui.kernel.error.{DomainError, FieldError}
import kui.kernel.{ConnectName, ConnectorName, ValidationError}

/** Single-boundary validation for Kafka Connect cluster and connector names used as HTTP path segments.
  *
  * Combines `ConnectorName`/`ConnectName`'s length bounds (`1..255`) with path-segment safety rules
  * (rejecting blank strings, `.` / `..`, path/query/fragment delimiters `/ \ ? #`, full ISO control
  * characters C0/DEL/C1, and Unicode line/paragraph separators `U+2028`/`U+2029`) so that the API boundary,
  * the Kafka Connect HTTP client's operations, and both expanded and legacy connector listings enforce one
  * identical contract without reflecting arbitrary invalid inputs into 400 responses.
  */
object ConnectorNames {

  val DefaultField: String = "connectorName"
  val DefaultConnectField: String = "connectName"

  def parseSegment(raw: String, field: String = DefaultField): Either[DomainError, ConnectorName] =
    ConnectorName
      .from(raw)
      .left
      .map(_ =>
        DomainError.fromValidation(
          ValidationError.Format(
            field,
            "a connector name, as the Connect cluster reported it",
            describeOutOfBounds(raw)
          )
        )
      )
      .flatMap(connector => validatePathSegment(connector.value, field, "connector name").map(_ => connector))

  def parseConnectName(
      raw: String,
      field: String = DefaultConnectField
  ): Either[DomainError, ConnectName] =
    ConnectName
      .from(raw)
      .left
      .map(_ =>
        DomainError.fromValidation(
          ValidationError.Format(
            field,
            "a Kafka Connect cluster name, as kui.clusters.<n>.connect[].name gives it",
            describeOutOfBounds(raw)
          )
        )
      )
      .flatMap(connect => validatePathSegment(connect.value, field, "Connect cluster name").map(_ => connect))

  private def describeOutOfBounds(raw: String): String =
    if raw.isEmpty then "an empty string"
    else s"${raw.length} characters"

  private def isForbiddenControl(ch: Char): Boolean =
    Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029'

  private def validatePathSegment(
      raw: String,
      field: String,
      label: String
  ): Either[DomainError, Unit] = {
    val trimmed = raw.trim

    if trimmed.isEmpty then
      Left(
        DomainError.InvariantViolation(
          s"$label must not be blank",
          List(FieldError.of(field, "must not be blank"))
        )
      )
    else if raw == "." || raw == ".." || trimmed == "." || trimmed == ".." then
      Left(
        DomainError.InvariantViolation(
          s"$label must not be a dot path segment",
          List(FieldError.of(field, "must not be '.' or '..'"))
        )
      )
    else if raw.exists(ch => ch == '/' || ch == '\\' || ch == '?' || ch == '#') then
      Left(
        DomainError.InvariantViolation(
          s"$label must not contain '/', '\\', '?' or '#'",
          List(FieldError.of(field, "must not contain '/', '\\', '?' or '#'"))
        )
      )
    else if raw.exists(isForbiddenControl) then
      Left(
        DomainError.InvariantViolation(
          s"$label must not contain control characters",
          List(FieldError.of(field, "must not contain control characters"))
        )
      )
    else Right(())
  }
}
