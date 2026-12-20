package kui.http.principal

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

import cats.effect.{IO, Ref}
import munit.CatsEffectSuite
import org.typelevel.log4cats.SelfAwareStructuredLogger
import org.typelevel.otel4s.metrics.Counter

import kui.kernel.{CorrelationId, ServiceId, UserName}
import kui.observability.ContextKeys
import kui.security.{
  Principal,
  PrincipalClaims,
  PrincipalCodec,
  PrincipalKind,
  RequestDigest,
  SignedPrincipal
}
import kui.testkit.fakes.FakeStructuredLogger

/** The identity a log line may carry, pinned against a digest this file computes for itself.
  *
  * There is a case for this rule already — `services/cluster/api`'s `PrincipalVerificationSuite` drives a
  * real request and reads `user.id` off the line — but it builds its expectation by *calling `hashedUserId`*,
  * so it passes at every value of the truncation: `.take(16)` made `.take(48)` left `libs.http.test` and
  * `services.cluster.api.test` at 259 of 259 green. That case is still the better test of the seam; this one
  * is the test of the figure, and the expectation is computed here from the algorithm the scaladoc names
  * rather than from the function under test.
  *
  * Sixteen is not arbitrary. It is eight bytes of the digest — far more than enough to tell the users of one
  * deployment apart, and short enough to read — and the reason the log carries a hash at all is that a log
  * file is read by more people, kept for longer and exported more often than any other store in the system.
  */
final class PrincipalIdentitySuite extends CatsEffectSuite {

  private val service: ServiceId = ServiceId.unsafe("cluster")
  private val digest: RequestDigest = RequestDigest.ofRequestLine("GET", "/internal/v1/clusters")
  private val requestContext: RequestContext =
    RequestContext(digest, Some(CorrelationId.unsafe("corr-123")))

  private def principal(name: String): Principal =
    Principal(UserName.unsafe(name), Set.empty, PrincipalKind.Session)

  /** SHA-256 as hex, computed here so that the expectation does not come from the code being checked. */
  private def sha256Hex(text: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString

  private def signedToken(codec: PrincipalCodec[IO], user: String): IO[kui.security.SignedPrincipal] =
    IO.realTimeInstant.flatMap { now =>
      codec.sign(
        PrincipalClaims(
          subject = UserName.unsafe(user),
          roles = Set.empty,
          kind = PrincipalKind.Session,
          sessionRef = None,
          issuedAt = now,
          expiresAt = now.plusSeconds(60L),
          audience = service,
          requestDigest = digest
        )
      )
    }

  private def selfAwareLogger(
      debugEnabled: Boolean,
      recorded: Ref[IO, List[(Map[String, String], String)]]
  ): SelfAwareStructuredLogger[IO] =
    new SelfAwareStructuredLogger[IO] {
      def isTraceEnabled: IO[Boolean] = IO.pure(false)
      def isDebugEnabled: IO[Boolean] = IO.pure(debugEnabled)
      def isInfoEnabled: IO[Boolean] = IO.pure(true)
      def isWarnEnabled: IO[Boolean] = IO.pure(true)
      def isErrorEnabled: IO[Boolean] = IO.pure(true)

      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] =
        recorded.update(_ :+ (ctx -> msg))
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit

      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] =
        recorded.update(_ :+ (ctx -> msg))
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit

      def trace(msg: => String): IO[Unit] = IO.unit
      def debug(msg: => String): IO[Unit] = recorded.update(_ :+ (Map.empty[String, String] -> msg))
      def info(msg: => String): IO[Unit] = IO.unit
      def warn(msg: => String): IO[Unit] = IO.unit
      def error(msg: => String): IO[Unit] = IO.unit

      def trace(t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def debug(t: Throwable)(msg: => String): IO[Unit] =
        recorded.update(_ :+ (Map.empty[String, String] -> msg))
      def info(t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def warn(t: Throwable)(msg: => String): IO[Unit] = IO.unit
      def error(t: Throwable)(msg: => String): IO[Unit] = IO.unit
    }

  test("a hashed user id is the first sixteen hex characters of the SHA-256 of the login name") {
    val hashed = PrincipalVerification.hashedUserId(principal("alice"))

    assertEquals(hashed, sha256Hex("alice").take(16))
    assertEquals(hashed.length, 16)
  }

  test("the login name itself never appears in the hash") {
    // The property the truncation is in service of, stated so that a "hash" that prefixed the name
    // would fail here rather than only in a service's route suite.
    val hashed = PrincipalVerification.hashedUserId(principal("alice"))

    assert(!hashed.contains("alice"), hashed)
    assert(hashed.forall(character => "0123456789abcdef".contains(character)), hashed)
  }

  test("two people hash differently and one person hashes the same way twice") {
    // The whole question an operator has of this field — "are these two entries the same person?" —
    // and the only two answers it must get right.
    assertEquals(
      PrincipalVerification.hashedUserId(principal("alice")),
      PrincipalVerification.hashedUserId(principal("alice"))
    )
    assertNotEquals(
      PrincipalVerification.hashedUserId(principal("alice")),
      PrincipalVerification.hashedUserId(principal("bob"))
    )
  }

  test("verify skips debug emission on a SelfAwareStructuredLogger when debug is disabled") {
    val codec = PrincipalCodec.inProcess[IO]

    for {
      recorded <- Ref.of[IO, List[(Map[String, String], String)]](Nil)
      logger = selfAwareLogger(debugEnabled = false, recorded)
      token <- signedToken(codec, "alice")
      outcome <- PrincipalVerification.verify[IO](codec, service, logger, Counter.noop[IO, Long])(
        token,
        requestContext
      )
      debugLogs <- recorded.get
    } yield {
      assertEquals(outcome.map(_.name.value), Right("alice"))
      assertEquals(debugLogs, Nil)
    }
  }

  test("verify emits user.id debug entry when debug is enabled on a SelfAwareStructuredLogger") {
    val codec = PrincipalCodec.inProcess[IO]

    for {
      recorded <- Ref.of[IO, List[(Map[String, String], String)]](Nil)
      logger = selfAwareLogger(debugEnabled = true, recorded)
      token <- signedToken(codec, "alice")
      outcome <- PrincipalVerification.verify[IO](codec, service, logger, Counter.noop[IO, Long])(
        token,
        requestContext
      )
      debugLogs <- recorded.get
    } yield {
      assertEquals(outcome.map(_.name.value), Right("alice"))
      assertEquals(debugLogs.size, 1)
      val (ctx, message) = debugLogs.head
      assertEquals(ctx.get(ContextKeys.UserId), Some(sha256Hex("alice").take(16)))
      assertEquals(ctx.get(ContextKeys.ServiceName), Some(service.value))
      assertEquals(ctx.get(ContextKeys.Operation), Some("GET /internal/v1/clusters"))
      assertEquals(ctx.get(ContextKeys.CorrelationId), Some("corr-123"))
      assertEquals(message, "verified a session principal")
    }
  }

  test("verify still emits debug entry for plain non-self-aware StructuredLogger test doubles") {
    val codec = PrincipalCodec.inProcess[IO]

    for {
      logger <- FakeStructuredLogger[IO]
      token <- signedToken(codec, "alice")
      outcome <- PrincipalVerification.verify[IO](codec, service, logger, Counter.noop[IO, Long])(
        token,
        requestContext
      )
      entries <- logger.entries
    } yield {
      assertEquals(outcome.map(_.name.value), Right("alice"))
      assertEquals(entries.size, 1)
      assertEquals(entries.head.level, "debug")
      assertEquals(entries.head.context.get(ContextKeys.UserId), Some(sha256Hex("alice").take(16)))
    }
  }

  test("verify sanitizes control characters and bounds overlong request paths in MDC operation") {
    val codec = PrincipalCodec.unsigned[IO]
    val injectedPath = "/internal/v1/topics/a\r\nFAKE\tLOG\u001b[31m\u2028\u2029\u007fend"
    val injectedCtx = RequestContext(
      RequestDigest.ofRequestLine("GET", injectedPath),
      Some(CorrelationId.unsafe("corr-inject"))
    )
    val overlongPath = "/internal/v1/topics/" + ("x" * 1024)
    val overlongCtx = RequestContext(
      RequestDigest.ofRequestLine("POST", overlongPath),
      None
    )

    for {
      logger <- FakeStructuredLogger[IO]
      forged = SignedPrincipal.unsafe("not-a-valid-token")
      r1 <- PrincipalVerification.verify[IO](codec, service, logger, Counter.noop[IO, Long])(
        forged,
        injectedCtx
      )
      r2 <- PrincipalVerification.verify[IO](codec, service, logger, Counter.noop[IO, Long])(
        forged,
        overlongCtx
      )
      entries <- logger.entries
    } yield {
      assert(r1.isLeft)
      assert(r2.isLeft)
      assertEquals(entries.size, 2)

      val injectedOp = entries.head.context.getOrElse(ContextKeys.Operation, fail("missing operation"))
      assert(!injectedOp.exists(c => c < 0x20 || c == 0x7f || c == '\u2028' || c == '\u2029'), injectedOp)
      assert(injectedOp.contains("\\r\\n"), injectedOp)
      assert(injectedOp.contains("\\t"), injectedOp)
      assert(injectedOp.contains("\\u001b"), injectedOp)
      assert(injectedOp.contains("\\u2028"), injectedOp)
      assert(injectedOp.contains("\\u2029"), injectedOp)
      assert(injectedOp.contains("\\u007f"), injectedOp)

      val overlongOp = entries(1).context.getOrElse(ContextKeys.Operation, fail("missing operation"))
      assert(overlongOp.endsWith("...(truncated)"), overlongOp)
      assertEquals(overlongOp.length, 512 + "...(truncated)".length)
    }
  }
}
