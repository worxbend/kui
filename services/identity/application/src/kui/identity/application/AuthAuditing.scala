package kui.identity.application

import cats.effect.kernel.Sync
import cats.syntax.all.*

import kui.security.audit.{AuthAuditSink, AuthenticationRecord}

/** Shared ADR-047 best-effort audit boundary for identity authentication and credential flows.
  *
  * An audit sink failure or a fiber cancellation after an authentication decision has been reached must never
  * convert a valid sign-in or typed refusal into a 500 or drop the security audit record.
  */
private[application] object AuthAuditing {

  def recordBestEffort[F[_]: Sync](
      audit: AuthAuditSink[F],
      entry: AuthenticationRecord
  ): F[Unit] =
    Sync[F].uncancelable { _ =>
      Sync[F].defer(audit.record(entry)).handleError(_ => ())
    }
}
