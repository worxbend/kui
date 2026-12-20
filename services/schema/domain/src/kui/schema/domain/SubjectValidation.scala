package kui.schema.domain

import kui.kernel.Subject
import kui.kernel.error.{ApplicationError, FieldError}

/** Pure validation rules for Schema Registry subject path segments and reference names.
  *
  * Centralised in the domain layer so both the HTTP API boundary (`SchemaMapping`) and the outbound registry
  * client (`RegistryHttp`) enforce the exact same path-segment and control-character constraints.
  */
object SubjectValidation {

  /** True for all ISO control characters (C0 `0x00..0x1f`, DEL `0x7f`, C1 `0x80..0x9f`) plus Unicode line and
    * paragraph separators (`U+2028`, `U+2029`).
    */
  def isControlChar(ch: Char): Boolean =
    Character.isISOControl(ch) || ch == '\u2028' || ch == '\u2029'

  /** Validates that a subject name cannot alter upstream Schema Registry path resolution or inject query,
    * fragment, or control characters when interpolated as a single path segment.
    */
  def validate(subject: Subject): Either[ApplicationError.Invalid, Subject] = {
    val raw = subject.value
    val trimmed = raw.trim

    if trimmed.isEmpty then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not be blank",
          List(FieldError.of("subject", "must not be blank"))
        )
      )
    else if raw == "." || raw == ".." || trimmed == "." || trimmed == ".." then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not be a dot path segment",
          List(FieldError.of("subject", "must not be '.' or '..'"))
        )
      )
    else if raw.exists(ch => ch == '/' || ch == '\\' || ch == '?' || ch == '#') then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not contain '/', '\\', '?' or '#'",
          List(FieldError.of("subject", "must not contain '/', '\\', '?' or '#'"))
        )
      )
    else if raw.exists(isControlChar) then
      Left(
        ApplicationError.Invalid(
          "schema registry subject must not contain control characters",
          List(FieldError.of("subject", "must not contain control characters"))
        )
      )
    else Right(subject)
  }
}
