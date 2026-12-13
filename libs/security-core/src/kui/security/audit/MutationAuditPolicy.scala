package kui.security.audit

import kui.kernel.error.{ApplicationError, ErrorCode, KuiError}

/** Shared ADR-047 / ADR-023 classification and sanitization rules for mutation audit guards.
  *
  * Every service's `MutationGuard` delegates here so copy-pasted guards cannot drift on outcome semantics or
  * leak raw exception messages (credentials, URLs, SASL principals) into audit records or error logs.
  */
object MutationAuditPolicy {

  /** Sanitized label for an uncaught throwable, derived from its class name and never its message.
    *
    * Kafka, HTTP, and infrastructure exceptions routinely carry bootstrap addresses, credentials, or rejected
    * configuration values in `getMessage`; writing raw exception messages into the audit trail or error logs
    * violates ADR-023.
    */
  def describeThrowable(failure: Throwable): String =
    Option(failure.getClass.getSimpleName).filter(_.nonEmpty).getOrElse(failure.getClass.getName)

  /** Maps a typed `KuiError` onto its ADR-047 audit outcome: 4xx is a refusal, 5xx is a failure. */
  def outcomeFor(error: KuiError): MutationOutcome =
    if error.code.httpStatus < 500 then MutationOutcome.Refused else MutationOutcome.Failed

  /** Canonical read-only refusal shared across mutation guards. */
  def readOnlyRefusal(clusterName: String, operation: String): KuiError =
    ApplicationError.Refused(
      ErrorCode.ReadOnly,
      s"cluster $clusterName is configured read-only, so $operation is not accepted"
    )
}
