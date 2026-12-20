package kui.alerts.infrastructure

import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.alerts.application.{AcknowledgementRecord, AcknowledgementSink}
import kui.observability.audit.LoggingAuditSink
import kui.security.audit.AuditSink

/** One structured log line per acknowledgement, delegating directly to [[LoggingAuditSink]] via
  * [[AcknowledgementRecord.toMutationRecord]] so acknowledgements share the exact same audit trail,
  * structured field vocabulary, sanitization, and `Sync[F].defer` fault isolation as every other mutation.
  */
object LoggingAcknowledgementSink {

  /** Adapts any shared [[AuditSink]] into an [[AcknowledgementSink]], isolating synchronous throws inside
    * `Sync[F].defer` and swallowing sink failures so audit I/O never aborts an acknowledgement.
    */
  def fromAuditSink[F[_]: Sync](sink: AuditSink[F]): AcknowledgementSink[F] =
    new AcknowledgementSink[F] {
      def record(entry: AcknowledgementRecord): F[Unit] =
        Sync[F].defer(sink.record(entry.toMutationRecord)).handleError(_ => ())
    }

  def make[F[_]: Sync](logger: StructuredLogger[F]): AcknowledgementSink[F] =
    fromAuditSink[F](LoggingAuditSink.make[F](logger))
}
