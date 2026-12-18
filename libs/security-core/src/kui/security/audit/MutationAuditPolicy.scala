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

  /** Maps a typed `KuiError` onto its ADR-047 audit outcome.
    *
    *   - `KUI-TIMEOUT` is [[MutationOutcome.Unknown]]. A timeout is reported once the request has already
    *     gone to the broker or upstream -- a `deleteTopics` that did not answer in time, an offset reset, a
    *     Connect or ksqlDB call past its budget -- and nothing guarantees that it was *not* applied.
    *     Recording it as `failed` would tell an auditor that an irreversible delete did not happen when it
    *     may well have; `unknown` tells them to go and look. This covers `InfrastructureError.Timeout` raised
    *     here and a `Remote` timeout proxied from another KUI process alike, because both carry the code.
    *   - Any other 4xx is [[MutationOutcome.Refused]]: the request was turned down before anything changed.
    *   - Any other 5xx is [[MutationOutcome.Failed]].
    */
  def outcomeFor(error: KuiError): MutationOutcome =
    if error.code == ErrorCode.Timeout then MutationOutcome.Unknown
    else if error.code.httpStatus < 500 then MutationOutcome.Refused
    else MutationOutcome.Failed

  /** Canonical read-only refusal shared across mutation guards. */
  def readOnlyRefusal(clusterName: String, operation: String): KuiError =
    ApplicationError.Refused(
      ErrorCode.ReadOnly,
      s"cluster $clusterName is configured read-only, so $operation is not accepted"
    )
}
