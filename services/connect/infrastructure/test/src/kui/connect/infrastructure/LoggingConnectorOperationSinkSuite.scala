package kui.connect.infrastructure

import java.time.Instant

import cats.effect.IO
import cats.syntax.all.*

import kui.connect.application.ConnectorOperationRecord
import kui.connect.domain.ConnectorOperation
import kui.kernel.{ClusterId, ConnectName, ConnectorName, UserName}
import kui.observability.audit.LoggingAuditSink
import kui.security.audit.MutationOutcome
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** What one connector operation leaves in the audit trail.
  *
  * The keys are the assertion. A second record type that wrote `connector.who` instead of `audit.principal`
  * would be a second audit trail, which is the thing nobody can query — so this suite reads
  * `LoggingAuditSink.Field` and compares against the same object the sink writes from, and the case fails the
  * day somebody retypes a key here or there.
  */
final class LoggingConnectorOperationSinkSuite extends KuiIOSuite {

  private val record = ConnectorOperationRecord(
    at = Instant.parse("2026-09-03T10:11:12Z"),
    principal = Principal.Anonymous,
    cluster = ClusterId.unsafe("prod-eu"),
    connect = ConnectName.unsafe("payments"),
    connector = ConnectorName.unsafe("elastic-sink"),
    operation = ConnectorOperation.Restart,
    outcome = MutationOutcome.Succeeded,
    detail = Map.empty
  )

  test("one line carries the trail's own six keys, and the resource is <connect>/<connector>") {
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink.make[IO](logger).record(record)
      entries <- logger.entries
    } yield {
      assertEquals(entries.size, 1)

      val context = entries.head.context

      assertEquals(context.get(LoggingAuditSink.Field.Operation), Some("connect.connector.restart"))
      assertEquals(context.get(LoggingAuditSink.Field.Cluster), Some("prod-eu"))
      assertEquals(context.get(LoggingAuditSink.Field.Resource), Some("payments/elastic-sink"))
      assertEquals(context.get(LoggingAuditSink.Field.Outcome), Some("succeeded"))
      assert(context.contains(LoggingAuditSink.Field.Principal))
      assert(context.contains(LoggingAuditSink.Field.PrincipalKind))
    }
  }

  test("before and after are absent, because none of these three moves a scalar") {
    // The two fields hold a value the operation moved, and Connect answers `202 Accepted` and applies the
    // change later — so the state after this line was written is not a state KUI knows. Writing the state
    // *before* into `audit.after` would put a wrong value in the field a reader diffs.
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink.make[IO](logger).record(record)
      entries <- logger.entries
    } yield {
      assert(!entries.head.context.keys.exists(_.endsWith(".before")), clue = entries.head.context)
      assert(!entries.head.context.keys.exists(_.endsWith(".after")), clue = entries.head.context)
    }
  }

  test("a refusal's reason is carried under the trail's detail prefix rather than in the message alone") {
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink
        .make[IO](logger)
        .record(
          record.copy(
            outcome = MutationOutcome.Refused,
            detail = Map("reason" -> "KUI-READ-ONLY: cluster Production US is configured read-only")
          )
        )
      entries <- logger.entries
    } yield {
      assertEquals(
        entries.head.context.get(s"${LoggingAuditSink.DetailPrefix}reason"),
        Some("KUI-READ-ONLY: cluster Production US is configured read-only")
      )
      assertEquals(entries.head.context.get(LoggingAuditSink.Field.Outcome), Some("refused"))
    }
  }

  test("the outcome word is the shared enum's own label, so one trail has one vocabulary") {
    for {
      logger <- FakeStructuredLogger[IO]
      sink = LoggingConnectorOperationSink.make[IO](logger)
      _ <- MutationOutcome.values.toList.traverse(outcome => sink.record(record.copy(outcome = outcome)))
      entries <- logger.entries
    } yield assertEquals(
      entries.flatMap(_.context.get(LoggingAuditSink.Field.Outcome)),
      MutationOutcome.values.toList.map(_.label)
    )
  }

  // -----------------------------------------------------------------------------------------------
  // Log injection: the connector name is the caller's, and it must not end the line
  // -----------------------------------------------------------------------------------------------

  /** Every character that can end a text-layout log line or rewrite what a terminal shows. */
  private val lineBreakers: List[Char] = List('\r', '\n', '\u001b', '\u2028', '\u2029', '\u0085')

  private def assertSingleLine(where: String, value: String): Unit =
    lineBreakers.foreach { c =>
      assert(!value.contains(c), clue = f"$where carries a raw U+${c.toInt}%04X: $value")
    }

  test("a connector name carrying a forged audit line cannot break out of its own line") {
    // `ConnectorName.from` bounds the length and nothing else, and the text layout is `%msg%n`: before the
    // fix this name wrote two audit lines, the second of them a success nobody performed.
    val forged = "x\n12:00:00.000 INFO forged - connect.connector.restart on p/y: succeeded"

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink
        .make[IO](logger)
        .record(record.copy(connector = ConnectorName.unsafe(forged), outcome = MutationOutcome.Refused))
      entries <- logger.entries
    } yield {
      assertEquals(entries.size, 1)

      val entry = entries.head
      val resource = entry.context.get(LoggingAuditSink.Field.Resource)

      assertSingleLine("the message", entry.message)
      entry.context.foreach((key, value) => assertSingleLine(s"field $key", value))

      // Escaped as visible text rather than dropped, so a reader can still see what was attempted, and the
      // message says exactly what the field says.
      assertEquals(resource, Some(LoggingAuditSink.sanitize(s"payments/$forged")))
      assert(resource.exists(_.contains("x\\n12:00:00.000")), clue = resource)
      assertEquals(
        entry.message,
        s"connect.connector.restart on ${LoggingAuditSink.sanitize(s"payments/$forged")}: refused"
      )
    }
  }

  test("CR, ANSI escapes and the Unicode line separators in a connector name are all neutralised") {
    val hostile = List(
      "a\rb",
      "a\r\nb",
      "\u001b[31mred\u001b[0m",
      "a\u2028b",
      "a\u2029b",
      "a\u0085b"
    )

    for {
      logger <- FakeStructuredLogger[IO]
      sink = LoggingConnectorOperationSink.make[IO](logger)
      _ <- hostile.traverse(name => sink.record(record.copy(connector = ConnectorName.unsafe(name))))
      entries <- logger.entries
    } yield {
      assertEquals(entries.size, hostile.size)
      entries.zip(hostile).foreach { (entry, name) =>
        assertSingleLine(s"the message for ${name.toList.map(_.toInt)}", entry.message)
        assertEquals(
          entry.context.get(LoggingAuditSink.Field.Resource),
          Some(LoggingAuditSink.sanitize(s"payments/$name"))
        )
      }
    }
  }

  test("the principal and every detail key and value are sanitized by the same rule") {
    val principal = Principal(UserName.unsafe("eve\nforged"), Set.empty, PrincipalKind.Session)

    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink
        .make[IO](logger)
        .record(
          record.copy(
            principal = principal,
            outcome = MutationOutcome.Failed,
            detail = Map("reason\r\nforged" -> "worker said\n12:00 INFO forged")
          )
        )
      entries <- logger.entries
    } yield {
      val context = entries.head.context

      context.foreach((key, value) => assertSingleLine(s"field $key", value))
      assertEquals(context.get(LoggingAuditSink.Field.Principal), Some("eve\\nforged"))
      assertEquals(
        context.get(s"${LoggingAuditSink.DetailPrefix}${LoggingAuditSink.sanitize("reason\r\nforged")}"),
        Some(LoggingAuditSink.sanitize("worker said\n12:00 INFO forged"))
      )
    }
  }

  test("an ordinary connector name is written exactly as it was, so the trail stays greppable") {
    for {
      logger <- FakeStructuredLogger[IO]
      _ <- LoggingConnectorOperationSink.make[IO](logger).record(record)
      entries <- logger.entries
    } yield {
      assertEquals(entries.head.message, "connect.connector.restart on payments/elastic-sink: succeeded")
      assertEquals(
        entries.head.context.get(LoggingAuditSink.Field.Principal),
        Some("anonymous (authentication is not enabled)")
      )
    }
  }

  test("fromAuditSink maps every ConnectorOperation to its MutationKind and isolates synchronous throws") {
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
      sink = LoggingConnectorOperationSink.fromAuditSink[IO](capturing)
      _ <- ConnectorOperation.values.toList.traverse(op => sink.record(record.copy(operation = op)))
      _ <- LoggingConnectorOperationSink.fromAuditSink[IO](throwingSink).record(record)
      entries <- recorded.get
    } yield {
      assertEquals(
        entries.map(_.kind),
        List(MutationKind.PauseConnector, MutationKind.ResumeConnector, MutationKind.RestartConnector)
      )
      assertEquals(entries.map(_.resource).distinct, List("payments/elastic-sink"))
    }
  }
}
