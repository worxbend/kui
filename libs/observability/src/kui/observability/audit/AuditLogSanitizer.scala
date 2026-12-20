package kui.observability.audit

import kui.kernel.LogTextSanitizer

/** Sanitizes untrusted strings before writing them to audit log messages or MDC fields.
  *
  * In text log mode (`logback-text.xml` renders `%msg%n`), unescaped CR/LF or ANSI escape sequences inside an
  * unauthenticated login subject or a Kafka resource name can split lines and forge arbitrary audit log
  * entries. Normal single-line strings within the length bound pass through unchanged.
  */
private[audit] object AuditLogSanitizer {

  private[audit] val MaxFieldLength: Int = LogTextSanitizer.MaxFieldLength

  def sanitize(raw: String): String =
    LogTextSanitizer.sanitize(raw)

  def sanitize(raw: String, maxLength: Int): String =
    LogTextSanitizer.sanitize(raw, maxLength)
}
