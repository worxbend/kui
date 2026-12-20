package kui.schema.application

import kui.kernel.LogTextSanitizer

/** Sanitizes untrusted strings before writing them to operational log messages or MDC context fields.
  *
  * Delegates to [[LogTextSanitizer]] in `libs/kernel` so control-character escaping and UTF-16 surrogate-safe
  * truncation stay uniform without introducing a cross-layer dependency on `libs/observability`.
  */
private[application] object SchemaLogSanitizer {

  private[application] val MaxFieldLength: Int = LogTextSanitizer.MaxFieldLength

  def sanitize(raw: String): String =
    LogTextSanitizer.sanitize(raw)

  def sanitize(raw: String, maxLength: Int): String =
    LogTextSanitizer.sanitize(raw, maxLength)
}
