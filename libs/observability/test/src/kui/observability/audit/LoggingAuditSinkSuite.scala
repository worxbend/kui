package kui.observability.audit

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import cats.effect.IO
import cats.effect.kernel.Ref
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger

import kui.kernel.{ClusterId, UserName}
import kui.security.audit.{MutationKind, MutationOutcome, MutationRecord}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.fakes.FakeStructuredLogger

/** The sink's own scaladoc says *"the two properties, both tested"*. Neither was.
  *
  * `LoggingAuditSink` is constructed by four services' wirings and by no suite in this module, so both of the
  * properties it names were executed by nothing here: deleting `.handleError(_ => ())` left every module in
  * `./mill libs.__.test + services.*` green while making a full log disk able to fail the topic delete it was
  * describing. This file is the missing half.
  *
  * The field names are pinned in the same place, because the scaladoc calls renaming one *"a breaking change
  * for whatever is reading the trail"* and the `__kui_audit` Kafka sink (AD-001) is written against them.
  */
final class LoggingAuditSinkSuite extends CatsEffectSuite {

  private val record: MutationRecord = MutationRecord(
    at = Instant.parse("2026-02-01T10:00:00Z"),
    principal = Principal.Anonymous,
    cluster = ClusterId.unsafe("local"),
    kind = MutationKind.DeleteTopic,
    resource = "payments.orders",
    before = Some("12 partitions"),
    after = None,
    outcome = MutationOutcome.Succeeded,
    detail = Map("resource" -> "a detail key that collides with a field name")
  )

  /** A logger whose every write fails, which is what a full disk or a broken appender looks like from here.
    */
  private def failingLogger(attempts: Ref[IO, Int]): StructuredLogger[IO] =
    new StructuredLogger[IO] {
      private def boom: IO[Unit] =
        attempts.update(_ + 1) >> IO.raiseError(new RuntimeException("no space left on device"))

      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom

      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom

      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom

      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

  /** A logger whose every method throws synchronously before returning an `IO`, catching any sink that
    * constructs the log effect outside `Sync.defer`.
    */
  private def eagerThrowingLogger(attempts: AtomicInteger): StructuredLogger[IO] =
    new StructuredLogger[IO] {
      private def boom: IO[Unit] = {
        val _ = attempts.incrementAndGet()
        throw new RuntimeException("eager logger boom")
      }

      def trace(message: => String): IO[Unit] = boom
      def debug(message: => String): IO[Unit] = boom
      def info(message: => String): IO[Unit] = boom
      def warn(message: => String): IO[Unit] = boom
      def error(message: => String): IO[Unit] = boom

      def trace(t: Throwable)(message: => String): IO[Unit] = boom
      def debug(t: Throwable)(message: => String): IO[Unit] = boom
      def info(t: Throwable)(message: => String): IO[Unit] = boom
      def warn(t: Throwable)(message: => String): IO[Unit] = boom
      def error(t: Throwable)(message: => String): IO[Unit] = boom

      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = boom

      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = boom
    }

  test("a sink whose log write fails does not fail the mutation it is recording") {
    Ref.of[IO, Int](0).flatMap { attempts =>
      LoggingAuditSink
        .make[IO](failingLogger(attempts))
        .record(record)
        .attempt
        .flatMap(outcome => attempts.get.map(tried => (outcome, tried)))
        .map { case (outcome, tried) =>
          // The write was attempted — otherwise this passes for a sink that records nothing — and its
          // failure did not reach the caller.
          assertEquals(tried, 1)
          assert(outcome.isRight, s"the sink propagated a failure: $outcome")
        }
    }
  }

  test("a sink whose logger throws synchronously does not throw on construction or fail the mutation") {
    val attempts = new AtomicInteger(0)
    val effect = LoggingAuditSink.make[IO](eagerThrowingLogger(attempts)).record(record)
    assertEquals(attempts.get(), 0, "record must defer logger invocation until the effect runs")

    effect.attempt.map { outcome =>
      assertEquals(attempts.get(), 1)
      assert(outcome.isRight, s"the sink propagated a synchronous logger throw: $outcome")
    }
  }

  test("a mutation is one INFO line carrying every field the trail is queried by") {
    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(record) >> logger.entries.map { entries =>
        assertEquals(entries.map(_.level), List("info"))
        val fields = entries.head.context

        assertEquals(fields.get(LoggingAuditSink.Field.Operation), Some("topic.delete"))
        assertEquals(fields.get(LoggingAuditSink.Field.Cluster), Some("local"))
        assertEquals(fields.get(LoggingAuditSink.Field.Resource), Some("payments.orders"))
        assertEquals(fields.get(LoggingAuditSink.Field.Outcome), Some("succeeded"))
        assertEquals(fields.get(LoggingAuditSink.Field.Before), Some("12 partitions"))
        // `after` was `None` on this record, and an absent value is an absent field rather than an
        // empty string: a reader filtering on it must not find every delete.
        assertEquals(fields.get(LoggingAuditSink.Field.After), None)
      }
    }
  }

  test("a detail key that collides with a field name cannot overwrite the field") {
    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(record) >> logger.entries.map { entries =>
        val fields = entries.head.context

        assertEquals(fields.get(LoggingAuditSink.Field.Resource), Some("payments.orders"))
        assertEquals(
          fields.get(s"${LoggingAuditSink.DetailPrefix}resource"),
          Some("a detail key that collides with a field name")
        )
      }
    }
  }

  test("an anonymous principal is written with the one spelling, beside its kind") {
    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(record) >> logger.entries.map { entries =>
        val fields = entries.head.context

        assertEquals(
          fields.get(LoggingAuditSink.Field.Principal),
          Some("anonymous (authentication is not enabled)")
        )
        assertEquals(fields.get(LoggingAuditSink.Field.PrincipalKind), Some("anonymous"))
      }
    }
  }

  test("a named principal is written as the name alone, and the kind is what tells them apart") {
    val session = Principal(UserName.unsafe("anonymous"), Set.empty, PrincipalKind.Session)

    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(record.copy(principal = session)) >> logger.entries.map {
        entries =>
          val fields = entries.head.context

          // A person really called `anonymous` and nobody-was-signed-in are two different facts, and the
          // trail has to answer "who changed this cluster" without them collapsing into one row.
          assertEquals(fields.get(LoggingAuditSink.Field.Principal), Some("anonymous"))
          assertEquals(fields.get(LoggingAuditSink.Field.PrincipalKind), Some("session"))
      }
    }
  }

  /** The public entry point that audit sinks outside this package use, pinned to the same escapes the sink
    * itself writes. Before it existed the rule was `private[audit]`, and a sink elsewhere wrote a user-chosen
    * connector name into the log raw.
    */
  test("sanitize neutralizes CR, LF, ESC and the Unicode line separators for sinks outside this package") {
    val forged = "orders\r\nINFO topic.delete on payments: succeeded\u001b[2J\u2028next\u2029para\u0085nel"

    val sanitized = LoggingAuditSink.sanitize(forged)

    List('\r', '\n', '\u001b', '\u2028', '\u2029', '\u0085').foreach { unsafe =>
      assert(!sanitized.contains(unsafe), s"U+${unsafe.toInt.toHexString} survived in: $sanitized")
    }
    assertEquals(
      sanitized,
      "orders\\r\\nINFO topic.delete on payments: succeeded\\u001b[2J\\u2028next\\u2029para\\u0085nel"
    )
  }

  test("sanitize leaves an ordinary value alone and bounds an oversized one") {
    assertEquals(LoggingAuditSink.sanitize("payments.orders-v2_üñï"), "payments.orders-v2_üñï")

    val oversized = "a" * (AuditLogSanitizer.MaxFieldLength + 1)
    assertEquals(
      LoggingAuditSink.sanitize(oversized),
      s"${"a" * AuditLogSanitizer.MaxFieldLength}...(truncated)"
    )
  }

  test("sanitize does not split a UTF-16 surrogate pair at the truncation boundary") {
    val emoji = "\uD83D\uDE00"
    val straddling = ("a" * (AuditLogSanitizer.MaxFieldLength - 1)) + emoji
    val sanitized = LoggingAuditSink.sanitize(straddling)
    assertEquals(sanitized, s"${"a" * (AuditLogSanitizer.MaxFieldLength - 1)}...(truncated)")
    assert(!sanitized.exists(Character.isSurrogate), s"unpaired surrogate survived in: $sanitized")

    val fittingBeforeCut = ("a" * (AuditLogSanitizer.MaxFieldLength - 2)) + emoji + "z"
    assertEquals(
      LoggingAuditSink.sanitize(fittingBeforeCut),
      s"${"a" * (AuditLogSanitizer.MaxFieldLength - 2)}$emoji...(truncated)"
    )

    assertEquals(AuditLogSanitizer.sanitize(emoji, maxLength = 1), "...(truncated)")
    assertEquals(AuditLogSanitizer.sanitize("abc", maxLength = 0), "...(truncated)")
  }

  test("sanitize is exactly the rule the sink applies to the fields it writes") {
    val crafted = record.copy(resource = "orders\r\n\u001b[31mforged\u2028")

    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(crafted) >> logger.entries.map { entries =>
        assertEquals(
          entries.head.context.get(LoggingAuditSink.Field.Resource),
          Some(LoggingAuditSink.sanitize(crafted.resource))
        )
      }
    }
  }

  test("control characters and ANSI escapes in resource, before/after, and detail cannot split log lines") {
    val crafted = record.copy(
      resource = "orders\r\nINFO topic.delete on forged: succeeded\u001b[2J",
      before = Some("12 partitions\nforged"),
      after = Some("24 partitions\r\u007f"),
      detail = Map("reason" -> "cleanup\u001b[0m\nnext-line")
    )

    FakeStructuredLogger[IO].flatMap { logger =>
      LoggingAuditSink.make[IO](logger).record(crafted) >> logger.entries.map { entries =>
        val entry = entries.head
        val allText = entry.message :: entry.context.values.toList

        allText.foreach { text =>
          assert(!text.contains('\r'), text)
          assert(!text.contains('\n'), text)
          assert(!text.contains('\u001b'), text)
          assert(!text.contains('\u007f'), text)
        }
        assert(entry.context(LoggingAuditSink.Field.Resource).contains("\\r\\n"))
        assert(entry.context(LoggingAuditSink.Field.Resource).contains("\\u001b"))
        assertEquals(entry.context(LoggingAuditSink.Field.Before), "12 partitions\\nforged")
        assertEquals(entry.context(LoggingAuditSink.Field.After), "24 partitions\\r\\u007f")
        assertEquals(
          entry.context(s"${LoggingAuditSink.DetailPrefix}reason"),
          "cleanup\\u001b[0m\\nnext-line"
        )
      }
    }
  }
}
