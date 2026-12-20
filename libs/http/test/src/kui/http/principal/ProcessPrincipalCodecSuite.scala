package kui.http.principal

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger

import kui.config.PrincipalKeyConfig
import kui.kernel.{Secret, ServiceId, UserName}
import kui.security.{Principal, PrincipalClaims, PrincipalCodec, PrincipalKind, RequestDigest}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

/** The three answers a starting service process can give about who it will believe, and the refusal.
  *
  * Every case here is a failure path, and failure paths are the ones that go untested and then turn out, on
  * the day they matter, to print a stack trace or — far worse — to start anyway. These lived in the cluster
  * service's own suite while the code did; both moved to `libs/http` when the topic, message and consumer
  * services grew processes of their own and stopped being able to share it by copying.
  */
final class ProcessPrincipalCodecSuite extends CatsEffectSuite {

  test("missingPrincipalKeysInDistributedModeIsAStartupFailure") {
    FakeStructuredLogger[IO].map { logger =>
      // No keys and no escape hatch. A service that started here would trust an identity header
      // from anyone who could reach its port, silently.
      val built = ProcessPrincipalCodec.make[IO](Nil, Map.empty, logger)
      assertEquals(built.left.toOption, Some(ProcessPrincipalCodec.MissingKeys))
    }
  }

  test("aKeyTooShortForHs256IsAStartupFailure") {
    FakeStructuredLogger[IO].map { logger =>
      // Sixteen bytes is 128 bits. HS256 accepts it and produces a weaker signature, which is the
      // failure worth refusing: nothing would look wrong afterwards.
      val short = PrincipalKeyConfig("short", Secret("x" * 16), Instant.EPOCH)
      val built = ProcessPrincipalCodec.make[IO](List(short), Map.empty, logger)
      assert(built.left.toOption.exists(_.contains("128 bits")), built.left.toOption.toString)
    }
  }

  test("a blank key id is a startup failure") {
    FakeStructuredLogger[IO].map { logger =>
      val blank = PrincipalKeyConfig("   ", Secret("x" * 32), Instant.EPOCH)
      val built = ProcessPrincipalCodec.make[IO](List(blank), Map.empty, logger)
      assert(built.left.toOption.exists(_.contains("key id")), built.left.toOption.toString)
    }
  }

  private def roundTrip(codec: PrincipalCodec[IO], at: Instant): IO[Principal] = {
    val service = ServiceId.unsafe("topic")
    val digest = RequestDigest.ofRequestLine("GET", "/internal/v1/topics")
    val claims = PrincipalClaims(
      subject = UserName.unsafe("operator"),
      roles = Set.empty,
      kind = PrincipalKind.Session,
      sessionRef = None,
      issuedAt = at,
      expiresAt = at.plusSeconds(60L),
      audience = service,
      requestDigest = digest
    )
    for {
      token <- codec.sign(claims)
      verified <- codec.verify(token, service, digest, at)
    } yield verified.fold(err => fail(s"expected verified principal, got $err"), identity)
  }

  test("aLongEnoughKeyBuildsACodec") {
    val expected = Principal(UserName.unsafe("operator"), Set.empty, PrincipalKind.Session)
    FakeStructuredLogger[IO].flatMap { logger =>
      val key = PrincipalKeyConfig("ok", Secret("x" * 32), Instant.EPOCH)
      val codecResource = ProcessPrincipalCodec
        .make[IO](List(key), Map.empty, logger)
        .fold(err => fail(s"expected signed codec, got refusal: $err"), identity)

      codecResource.use(roundTrip(_, Instant.EPOCH)).map(assertEquals(_, expected))
    }
  }

  test("a key id configured twice is a startup failure, even when both keys are strong") {
    // Two strong secrets under one id: signing picks by `notBefore` and verification can only pick by
    // id, so the two sides disagree from 2027 onwards. Refused now, not discovered then.
    FakeStructuredLogger[IO].map { logger =>
      val keys = List(
        PrincipalKeyConfig("k1", Secret("a" * 32), Instant.EPOCH),
        PrincipalKeyConfig("k1", Secret("b" * 32), Instant.parse("2027-01-01T00:00:00Z"))
      )
      val built = ProcessPrincipalCodec.make[IO](keys, Map.empty, logger)

      assertEquals(
        built.left.toOption,
        Some(ProcessPrincipalCodec.duplicateKeyIdsRefusal(NonEmptyList.one("k1")))
      )
      val problem = built.left.toOption.getOrElse(fail("a repeated key id was accepted"))
      assert(problem.contains("principal key id 'k1' is configured more than once"), problem)
      // The refusal names the key, never its secret.
      assert(!problem.contains("a" * 32) && !problem.contains("b" * 32), problem)
      // The gateway prefixes the setting itself, as it does for a weak key; a prefix here would repeat it.
      assert(!problem.contains("kui.gateway.principalKeys"), problem)
    }
  }

  test("every repeated key id is named once, in configuration order") {
    FakeStructuredLogger[IO].map { logger =>
      val keys = List("k2", "k1", "k3", "k1", "k2", "k2").zipWithIndex.map { (kid, i) =>
        PrincipalKeyConfig(kid, Secret(s"$i" * 32), Instant.EPOCH.plusSeconds(i.toLong))
      }
      val built = ProcessPrincipalCodec.make[IO](keys, Map.empty, logger)

      assertEquals(
        built.left.toOption,
        Some(ProcessPrincipalCodec.duplicateKeyIdsRefusal(NonEmptyList.of("k2", "k1")))
      )
      assert(
        built.left.toOption
          .exists(_.contains("principal key ids 'k2', 'k1' are each configured more than once")),
        built.left.toOption.toString
      )
    }
  }

  test("a repeated key id is refused even when the unsigned escape hatch is set") {
    // The hatch is for *no* keys. A deployment that configured keys asked for signatures, and a
    // broken key set must not quietly become an unsigned one.
    FakeStructuredLogger[IO].map { logger =>
      val keys = List(
        PrincipalKeyConfig("k1", Secret("a" * 32), Instant.EPOCH),
        PrincipalKeyConfig("k1", Secret("b" * 32), Instant.EPOCH.plusSeconds(60L))
      )
      val hatch = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")
      val built = ProcessPrincipalCodec.make[IO](keys, hatch, logger)
      assertEquals(
        built.left.toOption,
        Some(ProcessPrincipalCodec.duplicateKeyIdsRefusal(NonEmptyList.one("k1")))
      )
    }
  }

  test("distinct key ids across a rotation build a codec") {
    val expected = Principal(UserName.unsafe("operator"), Set.empty, PrincipalKind.Session)
    FakeStructuredLogger[IO].flatMap { logger =>
      val keys = List(
        PrincipalKeyConfig("k-2025", Secret("a" * 32), Instant.EPOCH),
        PrincipalKeyConfig("k-2026", Secret("b" * 32), Instant.parse("2026-01-01T00:00:00Z"))
      )
      val codecResource = ProcessPrincipalCodec
        .make[IO](keys, Map.empty, logger)
        .fold(err => fail(s"expected rotation codec, got refusal: $err"), identity)

      codecResource.use { codec =>
        for {
          beforeRotation <- roundTrip(codec, Instant.EPOCH)
          afterRotation <- roundTrip(codec, Instant.parse("2026-06-01T00:00:00Z"))
        } yield {
          assertEquals(beforeRotation, expected)
          assertEquals(afterRotation, expected)
        }
      }
    }
  }

  test("theUnsignedEscapeHatchLogsAWarning") {
    val hatch = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")

    TestControl.executeEmbed {
      FakeStructuredLogger[IO].flatMap { logger =>
        ProcessPrincipalCodec.make[IO](Nil, hatch, logger) match {
          case Left(problem) => IO(fail(s"the escape hatch should have been accepted: $problem"))
          case Right(codec) =>
            codec
              .use(_ => IO.sleep(ProcessPrincipalCodec.WarningInterval * 2 + 1.second))
              .flatMap(_ => logger.entries)
              .map { entries =>
                val warnings = entries.filter(entry =>
                  entry.level == "warn" && entry.message == ProcessPrincipalCodec.UnsignedWarning
                )

                // One as the process starts, so it is on the first screen of the log, and one per
                // minute afterwards for as long as the setting is in effect. A single line at
                // startup scrolls away; a line every minute does not.
                assertEquals(warnings.size, 3, entries.toString)
              }
        }
      }
    }
  }

  test("building unsigned Resource emits no stderr or log output until acquired") {
    val hatch = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")

    FakeStructuredLogger[IO].flatMap { logger =>
      val captured = new ByteArrayOutputStream()
      val resource = Console.withErr(new PrintStream(captured, true, StandardCharsets.UTF_8)) {
        ProcessPrincipalCodec.make[IO](Nil, hatch, logger)
      }
      val stderrOutput = captured.toString(StandardCharsets.UTF_8)

      for {
        entriesBeforeUse <- logger.entries
        codecResource <- IO.fromEither(resource.left.map(new IllegalStateException(_)))
        verified <- codecResource.use { codec =>
          for {
            now <- IO.realTimeInstant
            service = ServiceId.unsafe("topic")
            digest = RequestDigest.ofRequestLine("GET", "/internal/v1/topics")
            claims = PrincipalClaims(
              subject = UserName.unsafe("operator"),
              roles = Set.empty,
              kind = PrincipalKind.Session,
              sessionRef = None,
              issuedAt = now,
              expiresAt = now.plusSeconds(60L),
              audience = service,
              requestDigest = digest
            )
            token <- codec.sign(claims)
            out <- codec.verify(token, service, digest, now)
          } yield out
        }
        entriesAfterUse <- logger.entries
      } yield {
        assertEquals(stderrOutput, "", "constructing unsigned Resource must not write to Console.err")
        assertEquals(entriesBeforeUse, Nil, "constructing unsigned Resource must not log until acquired")
        assertEquals(
          verified,
          Right(Principal(UserName.unsafe("operator"), Set.empty, PrincipalKind.Session))
        )
        assertEquals(
          entriesAfterUse.count(e => e.level == "warn" && e.message == ProcessPrincipalCodec.UnsignedWarning),
          1
        )
      }
    }
  }

  test("unsigned codec survives transient and persistent logger failures without killing the warning fiber") {
    val hatch = Map(ProcessPrincipalCodec.AllowUnsignedVariable -> "true")

    val persistentProgram = {
      val failing = new FailingStructuredLogger[IO](new IllegalStateException("appender down"))
      ProcessPrincipalCodec.make[IO](Nil, hatch, failing) match {
        case Left(problem) => IO(fail(s"unexpected refusal: $problem"))
        case Right(codecResource) =>
          codecResource.use(codec =>
            IO.sleep(ProcessPrincipalCodec.WarningInterval * 2 + 1.second) *>
              roundTrip(codec, Instant.EPOCH)
          )
      }
    }

    val transientProgram = for {
      delegate <- FakeStructuredLogger[IO]
      attempts <- Ref.of[IO, Int](0)
      flakyLogger = new StructuredLogger[IO] {
        private def nextWarn(message: => String): IO[Unit] =
          attempts.updateAndGet(_ + 1).flatMap {
            case 1 => IO.raiseError(new IllegalStateException("startup appender error"))
            case 2 => throw new IllegalStateException("periodic appender threw synchronously")
            case _ => delegate.warn(message)
          }

        def trace(message: => String): IO[Unit] = delegate.trace(message)
        def debug(message: => String): IO[Unit] = delegate.debug(message)
        def info(message: => String): IO[Unit] = delegate.info(message)
        def warn(message: => String): IO[Unit] = nextWarn(message)
        def error(message: => String): IO[Unit] = delegate.error(message)
        def trace(t: Throwable)(message: => String): IO[Unit] = delegate.trace(t)(message)
        def debug(t: Throwable)(message: => String): IO[Unit] = delegate.debug(t)(message)
        def info(t: Throwable)(message: => String): IO[Unit] = delegate.info(t)(message)
        def warn(t: Throwable)(message: => String): IO[Unit] = delegate.warn(t)(message)
        def error(t: Throwable)(message: => String): IO[Unit] = delegate.error(t)(message)
        def trace(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.trace(ctx)(message)
        def debug(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.debug(ctx)(message)
        def info(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.info(ctx)(message)
        def warn(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.warn(ctx)(message)
        def error(ctx: Map[String, String])(message: => String): IO[Unit] = delegate.error(ctx)(message)
        def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.trace(ctx, t)(message)
        def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.debug(ctx, t)(message)
        def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.info(ctx, t)(message)
        def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.warn(ctx, t)(message)
        def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] =
          delegate.error(ctx, t)(message)
      }
      observed <- ProcessPrincipalCodec.unsigned[IO](flakyLogger).use { codec =>
        IO.sleep(ProcessPrincipalCodec.WarningInterval * 3 + 1.second) *>
          roundTrip(codec, Instant.EPOCH)
      }
      totalAttempts <- attempts.get
      entries <- delegate.entries
    } yield (observed, totalAttempts, entries)

    val expectedPrincipal = Principal(UserName.unsafe("operator"), Set.empty, PrincipalKind.Session)

    for {
      fromPersistent <- TestControl.executeEmbed(persistentProgram)
      (fromTransient, totalAttempts, entries) <- TestControl.executeEmbed(transientProgram)
    } yield {
      assertEquals(fromPersistent, expectedPrincipal)
      assertEquals(fromTransient, expectedPrincipal)
      // Startup (attempt 1, failed) + 3 periodic ticks (attempt 2 threw, attempts 3 & 4 succeeded).
      assertEquals(totalAttempts, 4)
      val warnings =
        entries.filter(e => e.level == "warn" && e.message == ProcessPrincipalCodec.UnsignedWarning)
      assertEquals(warnings.size, 2, entries.toString)
    }
  }
}
