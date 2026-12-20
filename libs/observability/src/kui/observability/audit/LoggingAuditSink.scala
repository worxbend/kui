package kui.observability.audit

import cats.effect.kernel.Sync
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.security.audit.{AuditPrincipal, AuditSink, MutationRecord}

/** One structured log line per mutation, for every service that mutates (ADR-047).
  *
  * ==Why there is one of these and not three==
  *
  * There were three: the message, topic and consumer services each carried their own copy, two of them
  * character-for-character identical and the third writing different field names for the same facts. That is
  * a failure with a shape worth naming: an audit trail assembled from three implementations of one idea
  * cannot answer "everything that changed this cluster today", because the answer depends on which service
  * happened to do it.
  *
  * It lives in `libs/observability` rather than in `libs/security-core` for a mechanical reason: the record
  * and the port are cross-compiled for the browser, and log4cats is not. `security-core` states what an audit
  * record *is*; this module knows how one is written to a log.
  *
  * ==The two properties, both tested==
  *
  * It never fails the operation it is recording. Every failure inside it is caught and dropped, because a
  * sink that could refuse would one day refuse a topic delete because a log disk was full, and an operator's
  * cluster matters more than KUI's bookkeeping.
  *
  * It writes structured fields rather than a rendered sentence, so that the `__kui_audit` Kafka sink (AD-001)
  * is a second implementation of the same record rather than a parser of this one's prose.
  */
object LoggingAuditSink {

  /** The log field names.
    *
    * Fixed here so that the Kafka sink, an E2E that greps the log and any dashboard built on it all read the
    * same keys. Renaming one of these is a breaking change for whatever is reading the trail.
    */
  object Field {
    val Operation: String = "audit.operation"
    val Cluster: String = "audit.cluster"
    val Resource: String = "audit.resource"

    /** Who did it, rendered by `AuditPrincipal.render`. */
    val Principal: String = "audit.principal"

    /** How KUI came to believe that identity: `anonymous`, `session`, `bearer`, `system`. It is a separate
      * field from the name because "nobody was signed in" is a different fact from "somebody called anonymous
      * was", and a reader filtering the trail needs to tell them apart without parsing prose.
      */
    val PrincipalKind: String = "audit.principal_kind"

    val Outcome: String = "audit.outcome"
    val Before: String = "audit.before"
    val After: String = "audit.after"
  }

  /** Detail keys are prefixed so that a record's own fields and the operation's cannot collide — a create
    * whose detail happened to be called `resource` would otherwise silently overwrite the resource.
    */
  val DetailPrefix: String = "audit.detail."

  /** `raw` made safe to write into an audit log message or field, by the same rule this sink applies to every
    * resource, principal, before/after and detail value it writes.
    *
    * An audit sink that lives outside this package -- a service's own operation log, a Kafka sink -- writes
    * strings a user chose: a topic, a connector name, a login subject. In the text log layout a CR or LF
    * inside one of them ends the line and lets the rest forge an audit entry of its own, and an ANSI escape
    * can rewrite what a terminal shows. This is the one public entry point to that rule, so that every audit
    * trail neutralizes the same characters in the same way:
    *
    *   - C0 and C1 control characters, `DEL`, and the Unicode line and paragraph separators (U+2028, U+2029)
    *     are escaped as visible text (`\r`, `\n`, `\t`, `\u001b`, ...) rather than dropped, so a reader can
    *     still see that they were there;
    *   - a value longer than 512 characters is cut and marked `...(truncated)`;
    *   - anything else -- an ordinary single-line string within the bound -- is returned unchanged.
    *
    * Pure and total: it never fails, so calling it cannot make a sink refuse the operation it records.
    */
  def sanitize(raw: String): String = AuditLogSanitizer.sanitize(raw)

  def make[F[_]: Sync](logger: StructuredLogger[F]): AuditSink[F] = new AuditSink[F] {

    def record(entry: MutationRecord): F[Unit] =
      Sync[F]
        .defer {
          val resource = AuditLogSanitizer.sanitize(entry.resource)
          val principal = AuditLogSanitizer.sanitize(AuditPrincipal.render(entry.principal))
          val fields =
            Map(
              Field.Operation -> entry.kind.operation,
              Field.Cluster -> entry.cluster.value,
              Field.Resource -> resource,
              Field.Principal -> principal,
              Field.PrincipalKind -> AuditPrincipal.kindOf(entry.principal),
              Field.Outcome -> entry.outcome.label
            ) ++
              entry.before.map(value => Field.Before -> AuditLogSanitizer.sanitize(value)) ++
              entry.after.map(value => Field.After -> AuditLogSanitizer.sanitize(value)) ++
              entry.detail.map((key, value) =>
                s"$DetailPrefix${AuditLogSanitizer.sanitize(key)}" -> AuditLogSanitizer.sanitize(value)
              )

          logger.info(fields)(s"${entry.kind.operation} on $resource: ${entry.outcome.label}")
        }
        .handleError(_ => ())
  }
}
