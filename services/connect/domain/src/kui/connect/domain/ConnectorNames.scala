package kui.connect.domain

import kui.kernel.error.{DomainError, FieldError}
import kui.kernel.{ConnectorName, ValidationError}

/** Single-boundary validation for Kafka Connect connector names used as HTTP path segments.
  *
  * Combines `ConnectorName`'s length bounds (`1..255`) with path-segment safety rules (rejecting blank
  * strings, `.` / `..`, path/query/fragment delimiters `/ \ ? #`, and ASCII control characters) so that the
  * API boundary, the Kafka Connect HTTP client's operations, and both expanded and legacy connector listings
  * enforce one identical contract.
  */
object ConnectorNames {

  val DefaultField: String = "connectorName"

  def parseSegment(raw: String, field: String = DefaultField): Either[DomainError, ConnectorName] =
    ConnectorName
      .from(raw)
      .left
      .map(_ =>
        DomainError.fromValidation(
          ValidationError.Format(
            field,
            "a connector name, as the Connect cluster reported it",
            raw
          )
        )
      )
      .flatMap(validateSegment(_, field))

  private def validateSegment(
      connector: ConnectorName,
      field: String
  ): Either[DomainError, ConnectorName] = {
    val raw = connector.value
    val trimmed = raw.trim

    if trimmed.isEmpty then
      Left(
        DomainError.InvariantViolation(
          "connector name must not be blank",
          List(FieldError.of(field, "must not be blank"))
        )
      )
    else if raw == "." || raw == ".." || trimmed == "." || trimmed == ".." then
      Left(
        DomainError.InvariantViolation(
          "connector name must not be a dot path segment",
          List(FieldError.of(field, "must not be '.' or '..'"))
        )
      )
    else if raw.exists(ch => ch == '/' || ch == '\\' || ch == '?' || ch == '#') then
      Left(
        DomainError.InvariantViolation(
          "connector name must not contain '/', '\\', '?' or '#'",
          List(FieldError.of(field, "must not contain '/', '\\', '?' or '#'"))
        )
      )
    else if raw.exists(ch => ch <= 0x1f || ch == 0x7f) then
      Left(
        DomainError.InvariantViolation(
          "connector name must not contain control characters",
          List(FieldError.of(field, "must not contain control characters"))
        )
      )
    else Right(connector)
  }
}
