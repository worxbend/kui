package kui.security

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import cats.data.EitherT
import cats.{Eval, Id, Monad}
import munit.FunSuite

import kui.kernel.{RoleName, ServiceId, UserName}

/** The rules a principal token is checked against, exercised through the unsigned in-process codec.
  *
  * They are asserted here rather than only in the JVM suite on purpose: the checks are shared code, so the
  * all-in-one deployment and the distributed one cannot disagree about what a valid token is, and this suite
  * runs on both platforms.
  */
final class PrincipalCodecSuite extends FunSuite {

  private val now: Instant = Instant.parse("2026-09-03T10:00:00Z")
  private val service = ServiceId.unsafe("topic")
  private val digest = RequestDigest.ofRequestLine("get", "/internal/v1/topics")
  private val codec = PrincipalCodec.inProcess[Id]

  private def claims(
      audience: ServiceId = service,
      expiresAt: Instant = now.plusSeconds(60),
      request: RequestDigest = digest
  ): PrincipalClaims =
    PrincipalClaims(
      subject = UserName.unsafe("ada"),
      roles = Set(RoleName.unsafe("viewer"), RoleName.unsafe("operator")),
      kind = PrincipalKind.Session,
      sessionRef = Some(SessionRef("f00d")),
      issuedAt = now,
      expiresAt = expiresAt,
      audience = audience,
      requestDigest = request
    )

  test("a token the in-process codec minted verifies back to the principal it asserts") {
    val token = codec.sign(claims())
    val result = codec.verify(token, service, digest, now)

    assertEquals(
      result,
      Right(
        Principal(
          UserName.unsafe("ada"),
          Set(RoleName.unsafe("viewer"), RoleName.unsafe("operator")),
          PrincipalKind.Session
        )
      )
    )
  }

  test("a token minted for another service is refused, and the reason says so") {
    val token = codec.sign(claims(audience = ServiceId.unsafe("cluster")))
    assertEquals(
      codec.verify(token, service, digest, now),
      Left(PrincipalError.WrongAudience(service, ServiceId.unsafe("cluster")))
    )
  }

  test("a token that has expired is refused") {
    val expiry = now.minusSeconds(60)
    val token = codec.sign(claims(expiresAt = expiry))
    assertEquals(codec.verify(token, service, digest, now), Left(PrincipalError.Expired(expiry)))
  }

  test("a token is still accepted five seconds past its expiry, and refused six") {
    val expiry = now.minusSeconds(5)
    val token = codec.sign(claims(expiresAt = expiry))

    assert(codec.verify(token, service, digest, now).isRight, "five seconds of skew is allowed")
    assert(
      codec.verify(token, service, digest, now.plusSeconds(1)).isLeft,
      "six seconds of skew is not"
    )
  }

  test("checkClaims handles expiresAt near Instant.MAX without DateTimeException overflow") {
    // Security (SEC-10): Instant.MAX and near-Instant.MAX expiries must fail closed as Expired without
    // throwing DateTimeException on clock-skew arithmetic.
    val atMax = claims(expiresAt = Instant.MAX)
    assertEquals(
      PrincipalCodec.checkClaims(atMax, service, digest, Instant.MAX),
      Left(PrincipalError.Expired(atMax.expiresAt))
    )

    val nearMax = claims(expiresAt = Instant.MAX.minusSeconds(2))
    assertEquals(
      PrincipalCodec.checkClaims(nearMax, service, digest, Instant.MAX),
      Left(PrincipalError.Expired(nearMax.expiresAt))
    )

    val token = codec.sign(atMax)
    assertEquals(
      codec.verify(token, service, digest, Instant.MAX),
      Left(PrincipalError.Expired(Instant.ofEpochSecond(Instant.MAX.getEpochSecond)))
    )

    val expiredBeforeMax = claims(expiresAt = Instant.MAX.minusSeconds(6))
    assertEquals(
      PrincipalCodec.checkClaims(expiredBeforeMax, service, digest, Instant.MAX),
      Left(PrincipalError.Expired(expiredBeforeMax.expiresAt))
    )
  }

  test("a token minted for another call is refused even though everything else matches") {
    val token = codec.sign(claims(request = RequestDigest.ofRequestLine("DELETE", "/topics/orders")))
    assertEquals(codec.verify(token, service, digest, now), Left(PrincipalError.RequestMismatch))
  }

  test("claim verification enforces documented precedence: audience, then expiry, then request binding") {
    val otherService = ServiceId.unsafe("cluster")
    val expiredAt = now.minusSeconds(60)
    val otherRequest = RequestDigest.ofRequestLine("DELETE", "/topics/orders")

    val allThreeWrong = claims(audience = otherService, expiresAt = expiredAt, request = otherRequest)
    assertEquals(
      PrincipalCodec.checkClaims(allThreeWrong, service, digest, now),
      Left(PrincipalError.WrongAudience(service, otherService))
    )
    assertEquals(
      codec.verify(codec.sign(allThreeWrong), service, digest, now),
      Left(PrincipalError.WrongAudience(service, otherService))
    )

    val expiredAndWrongRequest = claims(audience = service, expiresAt = expiredAt, request = otherRequest)
    assertEquals(
      PrincipalCodec.checkClaims(expiredAndWrongRequest, service, digest, now),
      Left(PrincipalError.Expired(expiredAt))
    )
    assertEquals(
      codec.verify(codec.sign(expiredAndWrongRequest), service, digest, now),
      Left(PrincipalError.Expired(expiredAt))
    )
  }

  test("something that is not a token at all is refused as malformed, not as a bad signature") {
    codec.verify(SignedPrincipal.unsafe("not json"), service, digest, now) match {
      case Left(PrincipalError.Malformed(_)) => ()
      case other => fail(s"expected a malformed token, got $other")
    }
  }

  test("claims with invalid opaque identifiers or out-of-range timestamps fail as malformed") {
    val validJson = io.circe.syntax.EncoderOps(claims()).asJson

    def mutate(field: String, value: io.circe.Json): SignedPrincipal =
      SignedPrincipal.unsafe(validJson.mapObject(_.add(field, value)).noSpaces)

    val invalidPayloads = List(
      "empty sub" -> mutate("sub", io.circe.Json.fromString("")),
      "blank sub" -> mutate("sub", io.circe.Json.fromString("   ")),
      "crlf sub" -> mutate("sub", io.circe.Json.fromString("ada\r\nadmin")),
      "nul sub" -> mutate("sub", io.circe.Json.fromString("ada\u0000admin")),
      "ansi sub" -> mutate("sub", io.circe.Json.fromString("\u001b[31mada")),
      "line-sep sub" -> mutate("sub", io.circe.Json.fromString("ada\u2028admin")),
      "over-long sub" -> mutate("sub", io.circe.Json.fromString("a" * 256)),
      "invalid aud" -> mutate("aud", io.circe.Json.fromString("Not A Valid Slug")),
      "empty aud" -> mutate("aud", io.circe.Json.fromString("")),
      "empty role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString(""))),
      "blank role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString("  \t "))),
      "crlf role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString("ops\r\nadmin"))),
      "nul role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString("ops\u0000"))),
      "ansi role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString("\u001b[31mops"))),
      "over-long role" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString("r" * 256))),
      "overflow iat" -> mutate("iat", io.circe.Json.fromLong(Long.MaxValue)),
      "underflow iat" -> mutate("iat", io.circe.Json.fromLong(Long.MinValue)),
      "overflow exp" -> mutate("exp", io.circe.Json.fromLong(Long.MaxValue)),
      "underflow exp" -> mutate("exp", io.circe.Json.fromLong(Long.MinValue))
    )

    invalidPayloads.foreach { case (label, token) =>
      assert(
        io.circe.parser.decode[PrincipalClaims](token.value).isLeft,
        s"expected decode failure for $label"
      )
      codec.verify(token, service, digest, now) match {
        case Left(PrincipalError.Malformed(_)) => ()
        case other => fail(s"expected PrincipalError.Malformed for $label, got $other")
      }
    }

    val oversizedKind = "k" * 4096
    io.circe.parser.decode[PrincipalClaims](
      mutate("kind", io.circe.Json.fromString(oversizedKind)).value
    ) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, s"'${"k" * 128}... (4096 chars)' is not a principal kind")
      case other => fail(s"expected DecodingFailure for oversized kind, got $other")
    }

    val controlKind = "bad\r\n\u001bkind"
    io.circe.parser.decode[PrincipalClaims](
      mutate("kind", io.circe.Json.fromString(controlKind)).value
    ) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(failure.message, "'bad\\r\\n\\u001bkind' is not a principal kind")
      case other => fail(s"expected DecodingFailure for control-char kind, got $other")
    }

    val fieldHistoryCases = List(
      "sub" -> mutate("sub", io.circe.Json.fromString("")),
      "roles" -> mutate("roles", io.circe.Json.arr(io.circe.Json.fromString(""))),
      "iat" -> mutate("iat", io.circe.Json.fromLong(Long.MaxValue)),
      "exp" -> mutate("exp", io.circe.Json.fromLong(Long.MinValue)),
      "aud" -> mutate("aud", io.circe.Json.fromString("Invalid Aud"))
    )
    fieldHistoryCases.foreach { case (field, token) =>
      io.circe.parser.decode[PrincipalClaims](token.value) match {
        case Left(failure: io.circe.DecodingFailure) =>
          assertEquals(failure.history, List(io.circe.CursorOp.DownField(field)), clue = field)
        case other => fail(s"expected DecodingFailure with DownField($field), got $other")
      }
    }

    val missingReqBody = SignedPrincipal.unsafe(
      validJson
        .mapObject(
          _.add(
            "req",
            io.circe.Json.obj("m" -> io.circe.Json.fromString("GET"), "p" -> io.circe.Json.fromString("/x"))
          )
        )
        .noSpaces
    )
    io.circe.parser.decode[PrincipalClaims](missingReqBody.value) match {
      case Left(failure: io.circe.DecodingFailure) =>
        assertEquals(
          failure.history,
          List(io.circe.CursorOp.DownField("b"), io.circe.CursorOp.DownField("req"))
        )
      case other => fail(s"expected DecodingFailure for req.b, got $other")
    }
  }

  test("an empty header is not a token") {
    assertEquals(SignedPrincipal.from(""), Left(PrincipalError.Missing))
    assertEquals(SignedPrincipal.from("   "), Left(PrincipalError.Missing))
    assertEquals(SignedPrincipal.from("abc").map(_.value), Right("abc"))
  }

  test("the claims round-trip through their JSON with every field intact") {
    val original = claims()
    val json = io.circe.syntax.EncoderOps(original).asJson.noSpaces
    assertEquals(io.circe.parser.decode[PrincipalClaims](json), Right(original))
  }

  test("the claim names on the wire are the short ones ADR-020 fixes") {
    val json = io.circe.syntax.EncoderOps(claims()).asJson
    assertEquals(
      json.hcursor.keys.map(_.toList.sorted),
      Some(List("aud", "exp", "iat", "kind", "req", "roles", "sid", "sub"))
    )
    assertEquals(json.hcursor.downField("req").keys.map(_.toList.sorted), Some(List("b", "m", "p")))
  }

  test("a request-line digest normalises the method and stands in a body hash of nothing") {
    val digestOfGet = RequestDigest.ofRequestLine("get", "/topics")
    assertEquals(digestOfGet.method, "GET")
    assertEquals(digestOfGet.bodySha256, RequestDigest.EmptyBodySha256)
    assertEquals(digestOfGet, RequestDigest.ofRequestLine("GET", "/topics"))
  }

  test("request-line normalisation does not depend on the host locale") {
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(RequestDigest.ofRequestLine("options", "/topics").method, "OPTIONS")
    }
  }

  test("two different calls never share a digest") {
    assertNotEquals(
      RequestDigest.ofRequestLine("GET", "/topics"),
      RequestDigest.ofRequestLine("GET", "/topics/orders")
    )
    assertNotEquals(
      RequestDigest.ofRequestLine("GET", "/topics"),
      RequestDigest.ofRequestLine("DELETE", "/topics")
    )
  }

  test("the anonymous principal holds no roles") {
    assertEquals(Principal.Anonymous.roles, Set.empty[RoleName])
    assertEquals(Principal.Anonymous.kind, PrincipalKind.Anonymous)
    assertEquals(Principal.Anonymous.name.value, "anonymous")
  }

  test("every rejection reason has a distinct lowercase metric label") {
    val reasons = List(
      PrincipalError.Missing,
      PrincipalError.Malformed("x"),
      PrincipalError.BadSignature,
      PrincipalError.UnknownKeyId("k1"),
      PrincipalError.Expired(now),
      PrincipalError.WrongAudience(service, service),
      PrincipalError.RequestMismatch
    ).map(_.metricLabel)

    assertEquals(reasons.distinct.size, reasons.size)
    reasons.foreach(reason => assertEquals(reason, reason.toLowerCase(Locale.ROOT)))
  }

  test("unsigned emits no stderr output and matches inProcess verification semantics") {
    type LazyAttempt[A] = EitherT[Eval, Throwable, A]

    val unsignedErr = new ByteArrayOutputStream()
    val unsignedResult = Console.withErr(new PrintStream(unsignedErr, true, StandardCharsets.UTF_8)) {
      val unsignedCodec = PrincipalCodec.unsigned[LazyAttempt]
      val token = unsignedCodec.sign(claims()).value.value.fold(error => fail(error.toString), identity)
      unsignedCodec.verify(token, service, digest, now).value.value
    }

    assertEquals(unsignedErr.toString(StandardCharsets.UTF_8), "")
    assertEquals(unsignedResult, Right(Right(claims().principal)))

    val inProcessErr = new ByteArrayOutputStream()
    val _ = Console.withErr(new PrintStream(inProcessErr, true, StandardCharsets.UTF_8)) {
      PrincipalCodec.inProcess[Id]
    }
    assert(inProcessErr.toString(StandardCharsets.UTF_8).contains(PrincipalCodec.InProcessWarning))
  }

  test("unsigned defers sign and verify JSON work until the lazy effect is forced") {
    type LazyAttempt[A] = EitherT[Eval, Throwable, A]

    val lazyCodec = PrincipalCodec.unsigned[LazyAttempt]
    val signEffect = lazyCodec.sign(claims())
    assert(!signEffect.value.isInstanceOf[cats.Now[?]], "sign must not run eagerly before forcing")
    val token = signEffect.value.value.fold(error => fail(error.toString), identity)

    val verifyEffect = lazyCodec.verify(token, service, digest, now)
    assert(!verifyEffect.value.isInstanceOf[cats.Now[?]], "verify must not run eagerly before forcing")
    assertEquals(verifyEffect.value.value, Right(Right(claims().principal)))

    val executed = new AtomicInteger(0)
    val base = Monad[LazyAttempt]
    val countingMonad: Monad[LazyAttempt] = new Monad[LazyAttempt] {
      def pure[A](x: A): LazyAttempt[A] = base.pure(x)
      def flatMap[A, B](fa: LazyAttempt[A])(f: A => LazyAttempt[B]): LazyAttempt[B] =
        base.flatMap(fa) { a =>
          val _ = executed.incrementAndGet()
          f(a)
        }
      def tailRecM[A, B](a: A)(f: A => LazyAttempt[Either[A, B]]): LazyAttempt[B] = base.tailRecM(a)(f)
    }

    val countingCodec = PrincipalCodec.unsigned[LazyAttempt](using countingMonad)
    val deferredSign = countingCodec.sign(claims())
    assertEquals(executed.get(), 0)
    val signedToken = deferredSign.value.value.fold(error => fail(error.toString), identity)
    assertEquals(executed.get(), 1)

    val deferredVerify = countingCodec.verify(signedToken, service, digest, now)
    assertEquals(executed.get(), 1)
    assertEquals(deferredVerify.value.value, Right(Right(claims().principal)))
    assertEquals(executed.get(), 2)

    val deferredMalformed = countingCodec.verify(SignedPrincipal.unsafe("not json"), service, digest, now)
    assertEquals(executed.get(), 2)
    deferredMalformed.value.value match {
      case Right(Left(PrincipalError.Malformed(_))) => ()
      case other => fail(s"expected Malformed, got $other")
    }
    assertEquals(executed.get(), 3)
  }
}
