package kui.ksql.infrastructure

import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.ksql.application.{KsqlStatementRecord, KsqlStatementSink}
import kui.observability.audit.LoggingAuditSink
import kui.security.audit.{AuditSink, MutationKind, MutationRecord}

/** One structured log line per ksqlDB statement, delegating directly to [[LoggingAuditSink]] via
  * [[toMutationRecord]] so statements share KUI's exact audit trail, structured field vocabulary,
  * sanitization, and `Sync[F].defer` fault isolation while preserving inline SQL secret redaction and the
  * `statement`, `shape`, and `destructive` detail fields.
  */
object LoggingKsqlStatementSink {

  /** The detail keys this sink adds, named once so that a case can assert them rather than a copy of them. */
  val StatementDetail: String = "statement"
  val DestructiveDetail: String = "destructive"
  val ShapeDetail: String = "shape"

  /** Projects a [[KsqlStatementRecord]] onto KUI's shared [[MutationRecord]] with
    * [[MutationKind.RunKsqlStatement]], redacting inline SQL credentials before the record enters the audit
    * sink.
    */
  def toMutationRecord(entry: KsqlStatementRecord): MutationRecord =
    MutationRecord(
      at = entry.at,
      principal = entry.principal,
      cluster = entry.cluster,
      kind = MutationKind.RunKsqlStatement,
      resource = entry.resource,
      before = None,
      after = None,
      outcome = entry.outcome,
      detail = Map(
        StatementDetail -> KsqlStatementRedactor.redact(entry.statement),
        ShapeDetail -> entry.shape.wire,
        DestructiveDetail -> entry.destructive.toString
      ) ++ entry.detail
    )

  /** Adapts any shared [[AuditSink]] into a [[KsqlStatementSink]], isolating synchronous throws inside
    * `Sync[F].defer` and swallowing sink failures so audit I/O never aborts a ksqlDB statement.
    */
  def fromAuditSink[F[_]: Sync](sink: AuditSink[F]): KsqlStatementSink[F] =
    new KsqlStatementSink[F] {
      def record(entry: KsqlStatementRecord): F[Unit] =
        Sync[F].defer(sink.record(toMutationRecord(entry))).handleError(_ => ())
    }

  def make[F[_]: Sync](logger: StructuredLogger[F]): KsqlStatementSink[F] =
    fromAuditSink[F](LoggingAuditSink.make[F](logger))
}
