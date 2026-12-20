package kui.connect.infrastructure

import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.connect.application.{ConnectorOperationRecord, ConnectorOperationSink}
import kui.observability.audit.LoggingAuditSink
import kui.security.audit.AuditSink

/** One structured log line per connector operation, delegating directly to [[LoggingAuditSink]] via
  * [[ConnectorOperationRecord.toMutationRecord]] so connector mutations share the exact same audit trail,
  * structured field vocabulary, sanitization, and `Sync[F].defer` fault isolation as every other mutation.
  */
object LoggingConnectorOperationSink {

  /** Adapts any shared [[AuditSink]] into a [[ConnectorOperationSink]], isolating synchronous throws inside
    * `Sync[F].defer` and swallowing sink failures so audit I/O never aborts a connector operation.
    */
  def fromAuditSink[F[_]: Sync](sink: AuditSink[F]): ConnectorOperationSink[F] =
    new ConnectorOperationSink[F] {
      def record(entry: ConnectorOperationRecord): F[Unit] =
        Sync[F].defer(sink.record(entry.toMutationRecord)).handleError(_ => ())
    }

  def make[F[_]: Sync](logger: StructuredLogger[F]): ConnectorOperationSink[F] =
    fromAuditSink[F](LoggingAuditSink.make[F](logger))
}
