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
    operation = "ksql.statement",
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
      assertEquals(fields.get(LoggingAuditSink.Field.Operation), Some("ksql.statement"))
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
      assertEquals(message, "ksql.statement on ksql/prod-eu: succeeded")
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

  test("redacts connector secrets, sasl.jaas.config, and escaped quotes inside WITH clauses") {
    val connectorSql =
      """CREATE SOURCE CONNECTOR pg_orders WITH (
        |  'connector.class' = 'io.debezium.connector.postgresql.PostgresConnector',
        |  'connection.url' = 'jdbc:postgresql://db:5432/orders',
        |  'connection.password' = 'p''w''super-secret',
        |  'sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="jaas-secret";',
        |  'aws.secret.access.key' = 'AKIA_SECRET_CANARY',
        |  'ssl.key.passphrase' = 'passphrase-canary',
        |  "api.token" = 'bearer-token-canary',
        |  connection.passwd = 'unquoted-key-canary'
        |);""".stripMargin

    written(sample.copy(statement = connectorSql)).map { case (fields, _) =>
      val logged = fields(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}")
      val redacted = KsqlStatementRedactor.redact(connectorSql)

      assertEquals(logged, LoggingAuditSink.sanitize(redacted))
      List(
        "super-secret",
        "jaas-secret",
        "AKIA_SECRET_CANARY",
        "passphrase-canary",
        "bearer-token-canary",
        "unquoted-key-canary"
      ).foreach(canary => assert(!redacted.contains(canary), s"leaked $canary in $redacted"))

      assert(redacted.contains("'connector.class' = 'io.debezium.connector.postgresql.PostgresConnector'"))
      assert(redacted.contains("'connection.url' = 'jdbc:postgresql://db:5432/orders'"))
      assert(redacted.contains("'connection.password' = '***'"))
      assert(redacted.contains("'sasl.jaas.config' = '***'"))
      assert(redacted.contains("'aws.secret.access.key' = '***'"))
      assert(redacted.contains("'ssl.key.passphrase' = '***'"))
      assert(redacted.contains("\"api.token\" = '***'"))
      assert(redacted.contains("connection.passwd = '***'"))
    }
  }

  test("redacts SET session credentials while preserving non-secret SET statements and literals") {
    val secretSet = "SET 'ksql.schema.registry.basic.auth.user.info' = 'user:sr-secret-canary';"
    val unquotedSecretSet = "set /* inline */ ssl.keystore.password = 'ks''secret';"
    val benignSet = "SET 'auto.offset.reset' = 'earliest';"
    val literalWith = "SELECT * FROM ORDERS WHERE NOTE = 'WITH (password = ''stay-verbatim'')';"
    val unterminated = "CREATE SINK CONNECTOR c WITH ('connection.password' = 'unterminated-secret"

    for {
      secretWritten <- written(sample.copy(statement = secretSet))
      benignWritten <- written(sample.copy(statement = benignSet))
    } yield {
      val loggedSecret =
        secretWritten._1(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}")
      val loggedBenign =
        benignWritten._1(s"${LoggingAuditSink.DetailPrefix}${LoggingKsqlStatementSink.StatementDetail}")

      assertEquals(loggedSecret, "SET 'ksql.schema.registry.basic.auth.user.info' = '***';")
      assert(!loggedSecret.contains("sr-secret-canary"), loggedSecret)
      assertEquals(
        KsqlStatementRedactor.redact(unquotedSecretSet),
        "set /* inline */ ssl.keystore.password = '***';"
      )
      assertEquals(loggedBenign, benignSet)
      assertEquals(KsqlStatementRedactor.redact(literalWith), literalWith)
      assertEquals(
        KsqlStatementRedactor.redact(unterminated),
        "CREATE SINK CONNECTOR c WITH ('connection.password' = '***'"
      )
    }
  }

  test("redacts secrets when SQL line comments immediately follow WITH, SET, or property names") {
    val withComment =
      "CREATE SOURCE CONNECTOR c WITH--comment\n('connection.password' = 'top-secret', sasl-password = 'hyphen-secret');"
    val setComment =
      "SET--comment\n'ssl.keystore.password' = 'ks-top-secret';"
    val keyComment =
      "SET ssl.keystore.password--comment\n = 'unquoted-key-secret';"

    val redactedWith = KsqlStatementRedactor.redact(withComment)
    val redactedSet = KsqlStatementRedactor.redact(setComment)
    val redactedKey = KsqlStatementRedactor.redact(keyComment)

    assertEquals(
      redactedWith,
      "CREATE SOURCE CONNECTOR c WITH--comment\n('connection.password' = '***', sasl-password = '***');"
    )
    assert(!redactedWith.contains("top-secret"), redactedWith)
    assert(!redactedWith.contains("hyphen-secret"), redactedWith)

    assertEquals(redactedSet, "SET--comment\n'ssl.keystore.password' = '***';")
    assert(!redactedSet.contains("ks-top-secret"), redactedSet)

    assertEquals(redactedKey, "SET ssl.keystore.password--comment\n = '***';")
    assert(!redactedKey.contains("unquoted-key-secret"), redactedKey)
  }

  test("fromAuditSink maps to MutationKind.RunKsqlStatement, redacts secrets, and isolates sync throws") {
    import cats.effect.Ref
    import kui.security.audit.{AuditSink, MutationKind, MutationRecord}

    val throwingSink = new AuditSink[IO] {
      def record(entry: MutationRecord): IO[Unit] = throw new RuntimeException("sync sink blowup")
    }

    for {
      recorded <- Ref.of[IO, List[MutationRecord]](Nil)
      capturing = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = recorded.update(_ :+ entry)
      }
      _ <- LoggingKsqlStatementSink
        .fromAuditSink[IO](capturing)
        .record(sample.copy(statement = "SET 'ssl.keystore.password' = 'top-secret';"))
      _ <- LoggingKsqlStatementSink.fromAuditSink[IO](throwingSink).record(sample)
      entries <- recorded.get
    } yield {
      assertEquals(entries.size, 1)
      assertEquals(entries.head.kind, MutationKind.RunKsqlStatement)
      assertEquals(
        entries.head.detail.get(LoggingKsqlStatementSink.StatementDetail),
        Some("SET 'ssl.keystore.password' = '***';")
      )
      assertEquals(entries.head.detail.get(LoggingKsqlStatementSink.ShapeDetail), Some("statement"))
      assertEquals(entries.head.detail.get(LoggingKsqlStatementSink.DestructiveDetail), Some("false"))
    }
  }

  test("redacts DEFINE secret variables and embedded JDBC/URL credentials in WITH clauses (SEC-19)") {
    val defineSql = "DEFINE db_password = 'define-secret-canary';"
    val jdbcSql =
      "CREATE SOURCE CONNECTOR pg WITH ('connection.url' = 'jdbc:postgresql://admin:jdbc-pass-canary@db.internal:5432/orders');"

    val redactedDefine = KsqlStatementRedactor.redact(defineSql)
    assertEquals(redactedDefine, "DEFINE db_password = '***';")
    assert(!redactedDefine.contains("define-secret-canary"), redactedDefine)

    val redactedJdbc = KsqlStatementRedactor.redact(jdbcSql)
    assert(!redactedJdbc.contains("jdbc-pass-canary"), redactedJdbc)
    assert(redactedJdbc.contains("jdbc:postgresql://***@db.internal:5432/orders"), redactedJdbc)
  }
}
