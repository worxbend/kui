package kui.ksql.infrastructure

import java.time.Instant

import cats.effect.IO
import munit.CatsEffectSuite

import kui.kernel.{ClusterId, UserName}
import kui.ksql.application.KsqlStatementRecord
import kui.ksql.domain.StatementShape
import kui.observability.audit.LoggingAuditSink
import kui.security.audit.MutationOutcome
import kui.security.{Principal, PrincipalKind}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** Verifies that `LoggingKsqlStatementSink` writes KUI's shared audit vocabulary and sanitizes untrusted
  * statement text, principal names, resources, and detail keys/values against log forging and ANSI injection.
  */
final class LoggingKsqlStatementSinkSuite extends CatsEffectSuite {

  private val sample = KsqlStatementRecord(
    at = Instant.parse("2026-09-07T12:00:00Z"),
    principal = Principal(UserName.unsafe("ada"), Set.empty, PrincipalKind.Session),
    cluster = ClusterId.unsafe("prod-eu"),
    statement = "CREATE STREAM ORDERS (ID STRING);",
    shape = StatementShape.Statement,
    destructive = false,
    operation = "ksql.statement.execute",
    outcome = MutationOutcome.Succeeded,
    detail = Map("reason" -> "operator request")
  )

  private def written(entry: KsqlStatementRecord): IO[(Map[String, String], String)] =
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingKsqlStatementSink.make[IO](logger).record(entry)
      entries <- logger.entries
    } yield entries.headOption.map(e => (e.context, e.message)).getOrElse((Map.empty, ""))

  test("writes KUI's shared audit field vocabulary and ksql detail keys") {
    written(sample).map { case (fields, message) =>
      assertEquals(fields.get(LoggingAuditSink.Field.Operation), Some("ksql.statement.execute"))
      assertEquals(fields.get(LoggingAuditSink.Field.Cluster), Some("prod-eu"))
      assertEquals(fields.get(LoggingAuditSink.Field.Resource), Some("ksql/prod-eu"))
      assertEquals(fields.get(LoggingAuditSink.Field.Principal), Some("ada"))
      assertEquals(fields.get(LoggingAuditSink.Field.PrincipalKind), Some("session"))
      assertEquals(fields.get(LoggingAuditSink.Field.Outcome), Some("succeeded"))
      assertEquals(
        fields.get(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}"),
        Some(sample.statement)
      )
      assertEquals(
        fields.get(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.ShapeDetail}"),
        Some("statement")
      )
      assertEquals(
        fields.get(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.DestructiveDetail}"),
        Some("false")
      )
      assertEquals(fields.get(s"${LoggingAuditSink.DetailPrefix}reason"), Some("operator request"))
      assertEquals(fields.get(LoggingAuditSink.Field.Before), None)
      assertEquals(fields.get(LoggingAuditSink.Field.After), None)
      assert(fields.keySet.forall(_.startsWith("audit.")), clue = fields.keySet)
      assertEquals(message, "ksql.statement.execute on ksql/prod-eu: succeeded")
    }
  }

  test("sanitizes CR/LF, control characters, ANSI escapes, and oversized SQL statements") {
    val forgedSql = "SELECT * FROM ORDERS\r\n-- \u001b[31mforged\u001b[0m\u2028line\u007f"
    val forgedPrincipal =
      Principal(UserName.unsafe("alice\nforged\u001b[31m"), Set.empty, PrincipalKind.Session)
    val forgedDetailKey = "note\r\nkey"
    val forgedDetailVal = "val\nline\u001b[2J"
    val entry = sample.copy(
      principal = forgedPrincipal,
      statement = forgedSql,
      detail = Map(forgedDetailKey -> forgedDetailVal)
    )

    written(entry).map { case (fields, _) =>
      val stmt = fields(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}")
      val principal = fields(LoggingAuditSink.Field.Principal)
      val sanitizedKey = s"${LoggingAuditSink.DetailPrefix}${LoggingAuditSink.sanitize(forgedDetailKey)}"
      val detailVal = fields(sanitizedKey)

      assertEquals(stmt, LoggingAuditSink.sanitize(forgedSql))
      assert(
        !stmt.contains('\n') && !stmt.contains('\r') && !stmt.contains('\u001b') && !stmt.contains('\u2028')
      )
      assert(stmt.contains("\\r\\n") && stmt.contains("\\u001b"))

      assertEquals(principal, LoggingAuditSink.sanitize("alice\nforged\u001b[31m"))
      assert(!principal.contains('\n') && !principal.contains('\u001b'))

      assertEquals(detailVal, LoggingAuditSink.sanitize(forgedDetailVal))
      assert(!sanitizedKey.contains('\n') && !sanitizedKey.contains('\r'))
      assert(!detailVal.contains('\n') && !detailVal.contains('\u001b'))
    }
  }

  test("truncates oversized statements using LoggingAuditSink.sanitize and swallows logger errors") {
    val hugeSql = "SELECT " + ("A" * 1024) + " FROM ORDERS;"
    val failing = new FailingStructuredLogger[IO](new IllegalStateException("disk full"))

    for {
      recorded <- written(sample.copy(statement = hugeSql))
      _ <- LoggingKsqlStatementSink.make[IO](failing).record(sample)
    } yield {
      val stmt = recorded._1(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}")
      assertEquals(stmt, LoggingAuditSink.sanitize(hugeSql))
      assert(stmt.endsWith("...(truncated)"), stmt)
    }
  }
}
