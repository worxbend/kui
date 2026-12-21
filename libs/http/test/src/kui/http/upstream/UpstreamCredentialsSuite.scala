package kui.http.upstream

import java.io.IOException
import java.net.http.HttpTimeoutException
import java.net.{InetSocketAddress, SocketTimeoutException}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{Executors, TimeoutException}

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Fiber, Outcome, Resource, Unique}
import cats.effect.testkit.TestControl
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.opentelemetry.api.common.AttributeKey
import org.typelevel.otel4s.oteljava.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.trace.TracerProvider
import sttp.capabilities.StreamMaxLengthExceededException
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.model.StatusCode

import kui.config.{SafeUrl, UpstreamAuthConfig, UrlPolicy}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{Secret, ServiceId}
import kui.observability.{MetricNames, Telemetry, UpstreamOutcome}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class UpstreamCredentialsSuite extends KuiIOSuite {

  test("anonymous authentication removes every caller-supplied Authorization header") {
    val supplied = request
      .header("Authorization", "Bearer caller-one", DuplicateHeaderBehavior.Add)
      .header("authorization", "Bearer caller-two", DuplicateHeaderBehavior.Add)
      .header("X-Request-Id", "request-canary")

    credentials(UpstreamAuthConfig.Anonymous).authenticate(supplied).map { authenticated =>
      assertEquals(authenticated.map(authorizationHeaders), Right(Nil))
      assertEquals(authenticated.map(_.header("X-Request-Id")), Right(Some("request-canary")))
    }
  }

  test("basic authentication applies the exact RFC 7617 header") {
    credentials(
      UpstreamAuthConfig.Basic("kui", Secret("hunter2"))
    ).authenticate(request).map { authenticated =>
      assertEquals(authenticated.map(authorizationHeaders), Right(List("Basic a3VpOmh1bnRlcjI=")))
    }
  }

  test("bearer authentication applies the exact token header") {
    credentials(
      UpstreamAuthConfig.Bearer(Secret("bearer-canary"))
    ).authenticate(request).map { authenticated =>
      assertEquals(authenticated.map(authorizationHeaders), Right(List("Bearer bearer-canary")))
    }
  }

  test("configured credentials replace every caller-supplied Authorization header") {
    val supplied = request
      .header("Authorization", "Bearer caller-one", DuplicateHeaderBehavior.Add)
      .header("authorization", "Bearer caller-two", DuplicateHeaderBehavior.Add)

    for {
      basic <- credentials(UpstreamAuthConfig.Basic("kui", Secret("hunter2"))).authenticate(supplied)
      bearer <- credentials(UpstreamAuthConfig.Bearer(Secret("server-token"))).authenticate(supplied)
    } yield {
      assertEquals(basic.map(authorizationHeaders), Right(List("Basic a3VpOmh1bnRlcjI=")))
      assertEquals(bearer.map(authorizationHeaders), Right(List("Bearer server-token")))
    }
  }

  test("configured credentials replace caller authorization on streaming requests") {
    val supplied = basicRequest
      .get(uri"https://upstream.invalid/events")
      .header("Authorization", "Bearer caller-token")
      .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

    credentials(UpstreamAuthConfig.Basic("kui", Secret("hunter2")))
      .authenticateStream(supplied)
      .map(authenticated =>
        assertEquals(authenticated.map(_.header("Authorization")), Right(Some("Basic a3VpOmh1bnRlcjI=")))
      )
  }

  test("static bearer rejects blank, whitespace, CRLF, NUL, and non-ASCII tokens without secret leakage") {
    val streamReq = basicRequest
      .get(uri"https://upstream.invalid/events")
      .header("Authorization", "Bearer caller-token")
      .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

    val invalidCases = List(
      "" -> UpstreamCredentials.MalformedReason.EmptyToken,
      "   " -> UpstreamCredentials.MalformedReason.EmptyToken,
      "\t\r\n" -> UpstreamCredentials.MalformedReason.EmptyToken,
      " leading-canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "trailing-canary " -> UpstreamCredentials.MalformedReason.InvalidToken,
      "mid space-canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\r\nX-Injected: canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\nX-Injected: canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\u0000canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\u007fcanary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\u0085canary" -> UpstreamCredentials.MalformedReason.InvalidToken,
      "token\u00e9canary" -> UpstreamCredentials.MalformedReason.InvalidToken
    )

    invalidCases.traverse_ { case (rawToken, expectedReason) =>
      val cred = UpstreamCredentials.bearer[IO](Secret(rawToken))
      for {
        unary <- cred.authenticate(request)
        stream <- cred.authenticateStream(streamReq)
      } yield {
        val expected = Left(UpstreamCredentials.Failure.Malformed(expectedReason))
        assertEquals(unary, expected, clue = rawToken.map(c => f"\\u${c.toInt}%04x").mkString)
        assertEquals(stream, expected, clue = rawToken.map(c => f"\\u${c.toInt}%04x").mkString)
        assertEquals(cred.describe, "bearer")
        val diagnostics = List(
          cred.toString,
          cred.describe,
          unary.left.toOption.fold("")(_.message),
          unary.left.toOption.fold("")(_.toString),
          stream.left.toOption.fold("")(_.message),
          stream.left.toOption.fold("")(_.toString)
        ).mkString("\n")
        assert(!diagnostics.contains("canary"), diagnostics)
        assert(!diagnostics.contains("X-Injected"), diagnostics)
      }
    }
  }

  test("static bearer accepts valid printable-ASCII tokens on both unary and streaming requests") {
    val validToken = "Ab9-._~+/=:$!#&*()"
    val cred = UpstreamCredentials.bearer[IO](Secret(validToken))
    val streamReq = basicRequest
      .get(uri"https://upstream.invalid/events")
      .header("Authorization", "Bearer caller-token")
      .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

    for {
      unary <- cred.authenticate(request.header("Authorization", "Bearer caller-token"))
      stream <- cred.authenticateStream(streamReq)
    } yield {
      assertEquals(unary.map(authorizationHeaders), Right(List(s"Bearer $validToken")))
      assertEquals(stream.map(_.header("Authorization")), Right(Some(s"Bearer $validToken")))
      assert(!cred.toString.contains(validToken), cred.toString)
    }
  }

  test("OAuth fetches one token without redirects and reuses it before early refresh") {
    val requests = scala.collection.mutable.ListBuffer.empty[GenericRequest[?, ?]]
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { sent =>
        requests += sent
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"issued-token","expires_in":3600}""",
            StatusCode.Ok
          ): Response[StubBody]
        )
      }

    UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
      for {
        first <- credential.authenticate(request)
        second <- credential.authenticate(request)
      } yield {
        assertEquals(first.map(authorizationHeaders), Right(List("Bearer issued-token")))
        assertEquals(second.map(authorizationHeaders), Right(List("Bearer issued-token")))
        assertEquals(requests.size, 1)
        assertEquals(requests.head.options.followRedirects, false)
        assertEquals(credential.describe, "oauth client credentials")
        assert(!credential.toString.contains("oauth-client"), credential.toString)
        assert(!credential.toString.contains("issuer.example"), credential.toString)
        assert(!credential.toString.contains("issued-token"), credential.toString)
      }
    }
  }

  test("OAuth replaces every caller-supplied Authorization header") {
    val supplied = request
      .header("Authorization", "Bearer caller-one", DuplicateHeaderBehavior.Add)
      .header("authorization", "Bearer caller-two", DuplicateHeaderBehavior.Add)

    UpstreamCredentials.withBackend[IO](oauthConfig, responding(StatusCode.Ok, validTokenBody)).use {
      credential =>
        credential.authenticate(supplied).map { authenticated =>
          assertEquals(
            authenticated.map(authorizationHeaders),
            Right(List("Bearer Ab9-._~+/=="))
          )
        }
    }
  }

  test("OAuth sends only the grant and scope in the form body") {
    val bodies = scala.collection.mutable.ListBuffer.empty[String]
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { sent =>
        bodies += sent.body.show
        IO.pure(tokenResponse("issued-token", 3600L))
      }

    UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use(_.authenticate(request)).map { _ =>
      val body = bodies.mkString
      assert(clue(body).contains("client_credentials"))
      assert(clue(body).contains("metrics.read"))
      assert(!body.contains("oauth-client-secret"), body)
      assert(!body.contains("client_secret"), body)
    }
  }

  test("a non-success issuer response is typed and never echoes client, token, or body canaries") {
    val bodyCanary = "issuer-body-canary"
    val issuer = responding(StatusCode.Unauthorized, s"""{"error":"$bodyCanary"}""")

    UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
      credential.authenticate(request).map { result =>
        val failure = result.left.toOption.getOrElse(fail("expected the issuer refusal"))
        assertEquals(failure, UpstreamCredentials.Failure.Rejected(401))
        val rendered = List(failure.toString, failure.message, credential.toString).mkString("\n")
        List("oauth-client-secret", "issued-token", bodyCanary).foreach { canary =>
          assert(!rendered.contains(canary), rendered)
        }
      }
    }
  }

  test("malformed token and expiry responses have typed, secret-safe reasons") {
    val cases = List(
      "not-json body-canary" -> UpstreamCredentials.MalformedReason.InvalidJson,
      "[]" -> UpstreamCredentials.MalformedReason.InvalidJson,
      "null" -> UpstreamCredentials.MalformedReason.InvalidJson,
      "42" -> UpstreamCredentials.MalformedReason.InvalidJson,
      """"ok-body-canary"""" -> UpstreamCredentials.MalformedReason.InvalidJson,
      "true" -> UpstreamCredentials.MalformedReason.InvalidJson,
      """{"expires_in":3600}""" -> UpstreamCredentials.MalformedReason.MissingToken,
      """{"access_token":"","expires_in":3600}""" -> UpstreamCredentials.MalformedReason.EmptyToken,
      """{"access_token":"   ","expires_in":3600}""" -> UpstreamCredentials.MalformedReason.EmptyToken,
      """{"access_token":12345,"expires_in":3600}""" -> UpstreamCredentials.MalformedReason.InvalidToken,
      """{"access_token":null,"expires_in":3600}""" -> UpstreamCredentials.MalformedReason.InvalidToken,
      """{"access_token":true,"expires_in":3600}""" -> UpstreamCredentials.MalformedReason.InvalidToken,
      """{"access_token":["token-canary"],"expires_in":3600}""" ->
        UpstreamCredentials.MalformedReason.InvalidToken,
      """{"access_token":{"nested":"token-canary"},"expires_in":3600}""" ->
        UpstreamCredentials.MalformedReason.InvalidToken,
      """{"access_token":"token-canary"}""" -> UpstreamCredentials.MalformedReason.MissingExpiry,
      """{"access_token":"token-canary","expires_in":0}""" ->
        UpstreamCredentials.MalformedReason.InvalidExpiry,
      """{"access_token":"token-canary","expires_in":1.5}""" ->
        UpstreamCredentials.MalformedReason.InvalidExpiry,
      """{"access_token":"token-canary","expires_in":"3600"}""" ->
        UpstreamCredentials.MalformedReason.InvalidExpiry
    )

    cases.traverse_ { case (body, reason) =>
      UpstreamCredentials.withBackend[IO](oauthConfig, responding(StatusCode.Ok, body)).use { credential =>
        credential.authenticate(request).map { result =>
          val failure = result.left.toOption.getOrElse(fail(s"accepted malformed token response: $body"))
          assertEquals(failure, UpstreamCredentials.Failure.Malformed(reason), clue = body)
          assert(!failure.message.contains("canary"), failure.message)
          assert(!failure.toString.contains("canary"), failure.toString)
        }
      }
    }
  }

  test("OAuth rejects unsafe or syntactically invalid bearer tokens without echoing them") {
    val bodies = List(
      """{"access_token":" leading","expires_in":3600}""",
      """{"access_token":"trailing ","expires_in":3600}""",
      """{"access_token":"token\r\nheader-canary","expires_in":3600}""",
      """{"access_token":"token:invalid-canary","expires_in":3600}""",
      """{"access_token":"token=middle-canary","expires_in":3600}"""
    )

    bodies.traverse_ { body =>
      UpstreamCredentials.withBackend[IO](oauthConfig, responding(StatusCode.Ok, body)).use { credential =>
        credential.authenticate(request).map { result =>
          val failure = result.left.toOption.getOrElse(fail(s"accepted invalid bearer token: $body"))
          assertEquals(
            failure,
            UpstreamCredentials.Failure.Malformed(UpstreamCredentials.MalformedReason.InvalidToken)
          )
          assert(!failure.message.contains("canary"), failure.message)
        }
      }
    }
  }

  test("token response bodies retain a defensive byte bound when a backend ignores request options") {
    val settings = UpstreamCredentials.Settings(maxResponseBytes = 8L)

    UpstreamCredentials
      .withBackend[IO](oauthConfig, responding(StatusCode.Ok, "x" * 9), settings)
      .use(_.authenticate(request))
      .map(result =>
        assertEquals(result.left.toOption, Some(UpstreamCredentials.Failure.ResponseTooLarge(8L)))
      )
  }

  test("a token endpoint that does not finish is a typed timeout") {
    val settings = UpstreamCredentials.Settings(requestTimeout = 1.second)
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.never)
    val program = UpstreamCredentials
      .withBackend[IO](oauthConfig, issuer, settings)
      .use(_.authenticate(request))

    TestControl
      .executeEmbed(program)
      .map(result => assertEquals(result.left.toOption, Some(UpstreamCredentials.Failure.TimedOut(1.second))))
  }

  test("concurrent requests to one credential source coalesce into one token refresh") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          calls.update(_ + 1) >> started.complete(()).void >> release.get.as(tokenResponse("shared", 3600L))
        )
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
        for {
          requests <- List.fill(20)(credential.authenticate(request)).parSequence.start
          _ <- started.get
          during <- calls.get
          _ <- release.complete(())
          results <- requests.joinWithNever
          after <- calls.get
        } yield (during, after, results)
      }
    } yield observed

    program.map { case (during, after, results) =>
      assertEquals(during, 1)
      assertEquals(after, 1)
      assert(results.forall(_.map(authorizationHeaders) == Right(List("Bearer shared"))))
    }
  }

  test("cancelling one waiter does not cancel the shared token refresh") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          calls.update(_ + 1) >> started.complete(()).void >> release.get.as(tokenResponse("shared", 3600L))
        )
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
        for {
          cancelled <- credential.authenticate(request).start
          _ <- started.get
          _ <- cancelled.cancel
          waiter <- credential.authenticate(request).start
          _ <- release.complete(())
          result <- waiter.joinWithNever
          count <- calls.get
        } yield (result, count)
      }
    } yield observed

    program.map { case (result, count) =>
      assertEquals(result.map(authorizationHeaders), Right(List("Bearer shared")))
      assertEquals(count, 1)
    }
  }

  test("releasing credentials cancels the producer and completes its waiters with a typed failure") {
    val program = for {
      started <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => started.complete(()).void >> IO.never.onCancel(cancelled.complete(()).void))
      allocated <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).allocated
      (credential, release) = allocated
      waiter <- credential.authenticate(request).start
      _ <- started.get
      _ <- release
      result <- waiter.joinWithNever.timeoutTo(
        1.second,
        UpstreamCredentials.Failure.TimedOut(1.second).asLeft[Request[Either[String, String]]].pure[IO]
      )
      producerWasCancelled <- cancelled.tryGet
    } yield (result, producerWasCancelled)

    TestControl.executeEmbed(program).map { case (result, producerWasCancelled) =>
      assertEquals(result.left.toOption, Some(UpstreamCredentials.Failure.Transport))
      assertEquals(producerWasCancelled, Some(()))
    }
  }

  test("a cached token refreshes early and not before its refresh margin") {
    val settings = UpstreamCredentials.Settings(refreshBefore = 20.seconds)
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.updateAndGet(_ + 1).map(n => tokenResponse(s"token-$n", 100L)))
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, settings).use { credential =>
        for {
          first <- credential.authenticate(request)
          _ <- IO.sleep(79.seconds)
          beforeMargin <- credential.authenticate(request)
          _ <- IO.sleep(2.seconds)
          afterMargin <- credential.authenticate(request)
          count <- calls.get
        } yield (first, beforeMargin, afterMargin, count)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (first, beforeMargin, afterMargin, count) =>
      assertEquals(first.map(authorizationHeaders), Right(List("Bearer token-1")))
      assertEquals(beforeMargin.map(authorizationHeaders), Right(List("Bearer token-1")))
      assertEquals(afterMargin.map(authorizationHeaders), Right(List("Bearer token-2")))
      assertEquals(count, 2)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A token that is due for refresh is still a token: a token-endpoint blip falls back to it
  // ---------------------------------------------------------------------------------------------

  /** An issuer whose first answer is `token-1` for 100s and whose every later answer is `later`. With a 20s
    * margin that token is fresh until 80s and valid until 100s.
    */
  private def issuerThen(calls: Ref[IO, Int])(later: Int => IO[Response[StubBody]]): Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        calls
          .updateAndGet(_ + 1)
          .flatMap(n => if n == 1 then IO.pure(tokenResponse("token-1", 100L)) else later(n))
      )

  private val marginOf20s = UpstreamCredentials.Settings(refreshBefore = 20.seconds)

  test("a transient refresh failure inside the margin falls back to the valid token; after expiry it shows") {
    // Every refresh is refused with 503. That used to fail every upstream call from 80s, although
    // upstream still honoured the token for twenty seconds more.
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(_ =>
        IO.pure(tokenResponse("""{"error":"down"}""", StatusCode.ServiceUnavailable))
      )
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).use { credential =>
        for {
          _ <- credential.authenticate(request)
          _ <- IO.sleep(81.seconds)
          firstInMargin <- credential.authenticate(request)
          countAfterFirst <- calls.get
          _ <- IO.sleep(2.seconds)
          duringBackoff <- credential.authenticate(request)
          countDuringBackoff <- calls.get
          _ <- IO.sleep(4.seconds)
          afterBackoff <- credential.authenticate(request)
          countAfterBackoff <- calls.get
          _ <- IO.sleep(13500.millis)
          expired <- credential.authenticate(request)
        } yield (
          List(firstInMargin, duringBackoff, afterBackoff),
          List(countAfterFirst, countDuringBackoff, countAfterBackoff),
          expired
        )
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (insideMargin, counts, expired) =>
      insideMargin
        .foreach(result => assertEquals(result.map(authorizationHeaders), Right(List("Bearer token-1"))))
      // 81s: a refresh, refused. 83s: inside the five-second hold-off, so served without asking — a token
      // endpoint answering 503 at once is not asked by every upstream call. 87s: asked again.
      assertEquals(counts, List(2, 2, 3))
      // 100.5s: the token has expired, nothing valid is left to fall back to, and the typed failure of the
      // refresh this caller waited for is the answer.
      assertEquals(expired.left.toOption, Some(UpstreamCredentials.Failure.Rejected(503)))
    }
  }

  test(
    "inside the margin a healthy issuer's new token is what the caller gets, never the near-expired one"
  ) {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(n => IO.pure(tokenResponse(s"token-$n", 100L)))
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).use { credential =>
        for {
          _ <- credential.authenticate(request)
          _ <- IO.sleep(95.seconds)
          renewed <- credential.authenticate(request)
          count <- calls.get
        } yield (renewed, count)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (renewed, count) =>
      assertEquals(renewed.map(authorizationHeaders), Right(List("Bearer token-2")))
      assertEquals(count, 2)
    }
  }

  test("a non-transient refresh failure is reported at once, even while the cached token is valid") {
    // A refused client is a configuration problem that waiting will not fix: a revoked secret must show
    // up as soon as KUI asks for a token, not when the last one runs out. And it is not held off.
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(_ => IO.pure(tokenResponse("""{"error":"x"}""", StatusCode.Unauthorized)))
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).use { credential =>
        for {
          _ <- credential.authenticate(request)
          _ <- IO.sleep(81.seconds)
          first <- credential.authenticate(request)
          _ <- IO.sleep(1.second)
          second <- credential.authenticate(request)
          count <- calls.get
        } yield (first, second, count)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (first, second, count) =>
      assertEquals(first.left.toOption, Some(UpstreamCredentials.Failure.Rejected(401)))
      assertEquals(second.left.toOption, Some(UpstreamCredentials.Failure.Rejected(401)))
      assertEquals(count, 3)
    }
  }

  test(
    "a refresh that hangs inside the margin falls back at the request timeout, for every caller sharing it"
  ) {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(_ => IO.never)
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).use { credential =>
        for {
          _ <- credential.authenticate(request)
          _ <- IO.sleep(81.seconds)
          timed <- List.fill(10)(credential.authenticate(request)).parSequence.timed
          count <- calls.get
        } yield (timed, count)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case ((elapsed, results), count) =>
      assertEquals(elapsed, UpstreamCredentials.DefaultRequestTimeout)
      assert(results.forall(_.map(authorizationHeaders) == Right(List("Bearer token-1"))), results)
      assertEquals(count, 2, "one refresh, however many callers were waiting for it")
    }
  }

  test("the fallback token must still be valid when the refresh gives up, not only when it began") {
    // At 97s the token has three seconds left; the refresh hangs for the five-second request timeout,
    // and by then the token it would fall back to has expired.
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(_ => IO.never)
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).use { credential =>
        credential.authenticate(request) >> IO.sleep(97.seconds) >> credential.authenticate(request)
      }
    } yield observed

    TestControl.executeEmbed(program).map { result =>
      assertEquals(
        result.left.toOption,
        Some(UpstreamCredentials.Failure.TimedOut(UpstreamCredentials.DefaultRequestTimeout))
      )
    }
  }

  test("after expiry, concurrent callers wait for one shared refresh and all get its typed failure") {
    val settings = UpstreamCredentials.Settings(refreshBefore = 20.seconds)
    val program = for {
      calls <- Ref.of[IO, Int](0)
      release <- Deferred[IO, Unit]
      // Held until every caller has arrived: coalescing is a promise about a refresh that is *running*,
      // and one that had already failed by the time a later caller was scheduled would rightly be retried.
      issuer = issuerThen(calls)(_ => release.get.as(tokenResponse("{}", StatusCode.ServiceUnavailable)))
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, settings).use { credential =>
        for {
          _ <- credential.authenticate(request)
          _ <- IO.sleep(101.seconds)
          callers <- List.fill(5)(credential.authenticate(request)).parSequence.start
          _ <- IO.sleep(1.second)
          _ <- release.complete(())
          results <- callers.joinWithNever
          count <- calls.get
        } yield (results, count)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (results, count) =>
      assertEquals(
        results.map(_.left.toOption),
        List.fill(5)(Some(UpstreamCredentials.Failure.Rejected(503)))
      )
      assertEquals(count, 2)
    }
  }

  test("a token request on credentials already released is a typed failure, never a wait") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      issuer = issuerThen(calls)(n => IO.pure(tokenResponse(s"token-$n", 100L)))
      allocated <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).allocated
      (credential, release) = allocated
      _ <- release
      result <- credential
        .authenticate(request)
        .timeoutTo(
          1.second,
          IO.raiseError(new AssertionError("a caller waited for a refresh that could never run"))
        )
    } yield result

    TestControl.executeEmbed(program).map { result =>
      assertEquals(result.left.toOption, Some(UpstreamCredentials.Failure.Transport))
    }
  }

  test("transport failures retain only their safe type") {
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenThrow(new IOException("transport-secret-canary"))

    UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use(_.authenticate(request)).map { result =>
      val failure = result.left.toOption.getOrElse(fail("expected a transport failure"))
      assertEquals(failure, UpstreamCredentials.Failure.Transport)
      assert(!failure.message.contains("transport-secret-canary"), failure.message)
    }
  }

  test("backend timeout exceptions classify as Failure.TimedOut instead of Failure.Transport") {
    val settings = UpstreamCredentials.Settings(requestTimeout = 3.seconds)
    val timeoutErrors: List[Throwable] = List(
      new TimeoutException("read timeout secret-canary"),
      new SocketTimeoutException("socket timed out"),
      new HttpTimeoutException("http timed out"),
      new SttpClientException.TimeoutException(request, new RuntimeException("sttp timeout")),
      new SttpClientException.ReadException(request, new SocketTimeoutException("wrapped socket timeout"))
    )

    timeoutErrors.traverse_ { error =>
      val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenThrow(error)

      UpstreamCredentials.withBackend[IO](oauthConfig, issuer, settings).use(_.authenticate(request)).map {
        result =>
          assertEquals(
            result.left.toOption,
            Some(UpstreamCredentials.Failure.TimedOut(settings.requestTimeout)),
            clue = error.toString
          )
      }
    }
  }

  test("malformed token endpoint URI fails safely with Failure.Transport instead of throwing") {
    val rawInvalid = "http://issuer.example:notaport/token"
    assert(sttp.model.Uri.parse(rawInvalid).isLeft, s"expected invalid URI: $rawInvalid")
    val invalidEndpointConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe(rawInvalid),
      oauthConfig.clientId,
      oauthConfig.clientSecret,
      oauthConfig.scope
    )
    val issuer: Backend[IO] = responding(StatusCode.Ok, validTokenBody)

    UpstreamCredentials.withBackend[IO](invalidEndpointConfig, issuer).use(_.authenticate(request)).map {
      result =>
        assertEquals(result.left.toOption, Some(UpstreamCredentials.Failure.Transport))
    }
  }

  test("releasing credentials before the supervised refresh fiber enters guaranteeCase completes waiters") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      armStartGate <- Ref.of[IO, Boolean](false)
      fiberSpawned <- Deferred[IO, Unit]
      holdFiber <- Deferred[IO, Unit]
      given Async[IO] = gatedStartAsync(Async[IO], armStartGate, fiberSpawned, holdFiber)
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(tokenResponse("never-used", 3600L)))
      allocated <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).allocated
      (credential, release) = allocated
      _ <- armStartGate.set(true)
      firstWaiter <- credential.authenticate(request).start
      _ <- fiberSpawned.get
      secondWaiter <- credential.authenticate(request).start
      _ <- IO.sleep(10.millis)
      callsBeforeRelease <- calls.get
      _ <- release
      firstResult <- firstWaiter.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("first waiter hung after pre-entry release"))
      )
      secondResult <- secondWaiter.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("second waiter hung after pre-entry release"))
      )
      afterRelease <- credential
        .authenticate(request)
        .timeoutTo(
          1.second,
          IO.raiseError(new AssertionError("post-release caller hung"))
        )
      callsAfterRelease <- calls.get
    } yield (callsBeforeRelease, callsAfterRelease, firstResult, secondResult, afterRelease)

    TestControl.executeEmbed(program).map {
      case (callsBefore, callsAfter, firstResult, secondResult, afterRelease) =>
        assertEquals(callsBefore, 0)
        assertEquals(callsAfter, 0)
        assertEquals(firstResult.left.toOption, Some(UpstreamCredentials.Failure.Transport))
        assertEquals(secondResult.left.toOption, Some(UpstreamCredentials.Failure.Transport))
        assertEquals(afterRelease.left.toOption, Some(UpstreamCredentials.Failure.Transport))
    }
  }

  test(
    "closing credentials between start and refresh entry never dispatches a post-close outbound token POST"
  ) {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      armStartGate <- Ref.of[IO, Boolean](false)
      fiberSpawned <- Deferred[IO, Unit]
      holdFiber <- Deferred[IO, Unit]
      // Hold the supervised refresh fiber uncancelably until `onFinalize` sets `closed = true`, then let
      // `refresh(gate)` actually execute before supervisor teardown completes so we deterministically test
      // the post-close `isActiveGate` re-check.
      given Async[IO] = uncancelablyGatedStartAsync(Async[IO], armStartGate, fiberSpawned, holdFiber)
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ => calls.update(_ + 1).as(tokenResponse("post-close-secret-leak", 3600L)))
      allocated <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).allocated
      (credential, release) = allocated
      _ <- armStartGate.set(true)
      waiter <- credential.authenticate(request).start
      _ <- fiberSpawned.get
      releaseFiber <- release.start
      // `Resource.onFinalize` completes the waiter immediately once `closed = true`.
      waiterResult <- waiter.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("waiter did not wake when Resource.onFinalize ran"))
      )
      // Now let the supervised fiber enter `refresh(gate)` after `closed = true`.
      _ <- holdFiber.complete(())
      _ <- releaseFiber.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("release hung waiting for supervised fiber"))
      )
      dispatched <- calls.get
    } yield (waiterResult, dispatched)

    TestControl.executeEmbed(program).map { case (waiterResult, dispatched) =>
      assertEquals(waiterResult.left.toOption, Some(UpstreamCredentials.Failure.Transport))
      assertEquals(dispatched, 0, "refresh must not dispatch an outbound OAuth POST after close")
    }
  }

  test("closing credentials during an in-margin refresh never falls back to a stale cached token") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      refreshStarted <- Deferred[IO, Unit]
      refreshCancelled <- Deferred[IO, Unit]
      issuer = issuerThen(calls)(_ =>
        refreshStarted.complete(()).void >> IO.never.onCancel(refreshCancelled.complete(()).void)
      )
      allocated <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer, marginOf20s).allocated
      (credential, release) = allocated
      initial <- credential.authenticate(request)
      // At 85s `token-1` is due for refresh (>= 80s) and still valid (< 100s), so `fallback = Some(cached)`.
      _ <- IO.sleep(85.seconds)
      waiter1 <- credential.authenticate(request).start
      _ <- refreshStarted.get
      waiter2 <- credential.authenticate(request).start
      _ <- IO.sleep(10.millis)
      _ <- release
      result1 <- waiter1.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("waiter1 hung after release"))
      )
      result2 <- waiter2.joinWithNever.timeoutTo(
        1.second,
        IO.raiseError(new AssertionError("waiter2 hung after release"))
      )
      afterClose <- credential.authenticate(request)
      wasCancelled <- refreshCancelled.tryGet
    } yield (initial, result1, result2, afterClose, wasCancelled)

    TestControl.executeEmbed(program).map { case (initial, result1, result2, afterClose, wasCancelled) =>
      assertEquals(initial.map(authorizationHeaders), Right(List("Bearer token-1")))
      assertEquals(result1.left.toOption, Some(UpstreamCredentials.Failure.Transport))
      assertEquals(result2.left.toOption, Some(UpstreamCredentials.Failure.Transport))
      assertEquals(afterClose.left.toOption, Some(UpstreamCredentials.Failure.Transport))
      assertEquals(wasCancelled, Some(()))
    }
  }

  test("a monotonic clock failure during completion still clears refreshing and completes waiters") {
    val program = for {
      monotonicReads <- Ref.of[IO, Int](0)
      calls <- Ref.of[IO, Int](0)
      given Async[IO] = failingMonotonicOnCall(Async[IO], monotonicReads, failOnCall = 3)
      issuer = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          calls
            .updateAndGet(_ + 1)
            .map(n =>
              if n == 1 then tokenResponse("""{"error":"down"}""", StatusCode.ServiceUnavailable)
              else tokenResponse("recovered-token", 3600L)
            )
        )
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
        for {
          first <- credential
            .authenticate(request)
            .timeoutTo(
              1.second,
              IO.raiseError(new AssertionError("waiter hung when monotonic clock failed in complete"))
            )
          second <- credential.authenticate(request)
        } yield (first, second)
      }
    } yield observed

    TestControl.executeEmbed(program).map { case (first, second) =>
      assertEquals(first.left.toOption, Some(UpstreamCredentials.Failure.Rejected(503)))
      assertEquals(second.map(authorizationHeaders), Right(List("Bearer recovered-token")))
    }
  }

  test("credential rendering and diagnostics never disclose secrets") {
    val canaries = List("basic-secret-canary", "bearer-secret-canary")
    val configured = List(
      credentials(UpstreamAuthConfig.Basic("kui", Secret(canaries.head))),
      credentials(UpstreamAuthConfig.Bearer(Secret(canaries.last)))
    )

    configured.zip(canaries).foreach { case (credential, canary) =>
      val rendered = List(credential.toString, credential.describe).mkString("\n")
      assert(!rendered.contains(canary), rendered)
    }
  }

  test("OAuth over UpstreamClient.resource preserves exact /oauth2/token wire path without doubling") {
    val endpointUrl = SafeUrl.unsafe("https://issuer.example/oauth2/token")
    val fullOAuth: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      tokenEndpoint = endpointUrl,
      clientId = "oauth-client",
      clientSecret = Secret("oauth-client-secret"),
      scope = Some("schema.read")
    )
    val strippedOAuth: UpstreamAuthConfig.OAuth =
      fullOAuth.copy(tokenEndpoint = SafeUrl.unsafe("https://issuer.example"))

    def runWith(
        oauth: UpstreamAuthConfig.OAuth
    ): IO[(List[String], Either[UpstreamCredentials.Failure, Request[Either[String, String]]])] =
      for {
        seenPaths <- Ref.of[IO, List[String]](Nil)
        logger <- FakeStructuredLogger[IO]
        underlying: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF { sent =>
            val path = sent.uri.path.mkString("/", "/", "")
            seenPaths.update(_ :+ path) *>
              IO.pure(
                if path == "/oauth2/token" then tokenResponse("exact-path-token", 3600L)
                else tokenResponse("not found", StatusCode.NotFound)
              )
          }
        config = UpstreamConfig(
          name = "schema-registry-oauth.prod",
          urls = NonEmptyList.one(endpointUrl),
          urlPolicy = UrlPolicy.Strict
        )
        result <- UpstreamClient
          .resource[IO](config, underlying, Telemetry.noop[IO], ServiceId.unsafe("schema"), logger)
          .flatMap(client => UpstreamCredentials.withBackend[IO](oauth, client.backend))
          .use(_.authenticate(request))
        paths <- seenPaths.get
      } yield (paths, result)

    for {
      full <- runWith(fullOAuth)
      stripped <- runWith(strippedOAuth)
    } yield {
      assertEquals(full._1, List("/oauth2/token"))
      assertEquals(full._2.map(authorizationHeaders), Right(List("Bearer exact-path-token")))
      assertEquals(stripped._1, List("/oauth2/token"))
      assertEquals(stripped._2.map(authorizationHeaders), Right(List("Bearer exact-path-token")))
    }
  }

  test("resilientResource fetches OAuth tokens from exact /oauth2/token endpoint over finite HTTP pool") {
    val seenPath = new AtomicReference[String]("")
    val loopbackIssuer: Resource[IO, SafeUrl] =
      for {
        pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
          IO.blocking(pool.shutdownNow()).void
        )
        server <- Resource.make(
          IO.blocking {
            val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            running.setExecutor(pool)
            running.createContext(
              "/",
              (exchange: HttpExchange) => {
                val _ = exchange.getRequestBody.readAllBytes()
                val path = exchange.getRequestURI.getPath
                seenPath.set(path)
                if path == "/oauth2/token" then {
                  val body = """{"access_token":"resilient-token","expires_in":3600}"""
                    .getBytes(StandardCharsets.UTF_8)
                  exchange.getResponseHeaders.add("Content-Type", "application/json")
                  exchange.sendResponseHeaders(200, body.length.toLong)
                  exchange.getResponseBody.write(body)
                } else {
                  val body = s"wrong path: $path".getBytes(StandardCharsets.UTF_8)
                  exchange.sendResponseHeaders(404, body.length.toLong)
                  exchange.getResponseBody.write(body)
                }
                exchange.close()
              }
            )
            running.start()
            running
          }
        )(running => IO.blocking(running.stop(0)))
      } yield SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/oauth2/token")

    loopbackIssuer.use { endpointUrl =>
      val oauth = UpstreamAuthConfig.OAuth(
        tokenEndpoint = endpointUrl,
        clientId = "kui",
        clientSecret = Secret("s3cr3t"),
        scope = None
      )
      for {
        logger <- FakeStructuredLogger[IO]
        authenticated <- UpstreamCredentials
          .resilientResource[IO](
            config = oauth,
            upstreamName = "oauth-test",
            telemetry = Telemetry.noop[IO],
            serviceName = ServiceId.unsafe("schema"),
            logger = logger,
            policy = UrlPolicy.Dev
          )
          .use(_.authenticate(request))
      } yield {
        assertEquals(seenPath.get(), "/oauth2/token")
        assertEquals(authenticated.map(authorizationHeaders), Right(List("Bearer resilient-token")))
      }
    }
  }

  test("OAuth fresh cache hits allocate no Deferred, enter no uncancelable, and trigger no Ref CAS writes") {
    val streamReq = basicRequest
      .get(uri"https://upstream.invalid/events")
      .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

    val program = for {
      deferredAllocs <- Ref.of[IO, Int](0)
      uncancelableEntries <- Ref.of[IO, Int](0)
      refWrites <- Ref.of[IO, Int](0)
      given Async[IO] = countingAsync(Async[IO], deferredAllocs, uncancelableEntries, refWrites)
      issuer = responding(StatusCode.Ok, """{"access_token":"cached-fast","expires_in":3600}""")
      observed <- UpstreamCredentials.withBackend[IO](oauthConfig, issuer).use { credential =>
        for {
          // Warm the cache (exercises slow path: Deferred + uncancelable + Ref writes).
          warmed <- credential.authenticate(request)
          defBefore <- deferredAllocs.get
          uncBefore <- uncancelableEntries.get
          writesBefore <- refWrites.get
          // 20 fresh hits on both finite and streaming requests must stay on the lock-free fast path.
          hits <- credential.authenticate(request).replicateA(15)
          streamHits <- credential.authenticateStream(streamReq).replicateA(5)
          defAfter <- deferredAllocs.get
          uncAfter <- uncancelableEntries.get
          writesAfter <- refWrites.get
        } yield (
          warmed,
          hits,
          streamHits,
          defBefore,
          defAfter,
          uncBefore,
          uncAfter,
          writesBefore,
          writesAfter
        )
      }
    } yield observed

    TestControl.executeEmbed(program).map {
      case (warmed, hits, streamHits, defBefore, defAfter, uncBefore, uncAfter, writesBefore, writesAfter) =>
        assertEquals(warmed.map(authorizationHeaders), Right(List("Bearer cached-fast")))
        assert(hits.forall(_.map(authorizationHeaders) == Right(List("Bearer cached-fast"))))
        assert(streamHits.forall(_.map(_.header("Authorization")) == Right(Some("Bearer cached-fast"))))
        assert(defBefore > 0, s"expected initial fetch to allocate a Deferred, saw $defBefore")
        assert(writesBefore > 0, s"expected initial fetch to write Ref, saw $writesBefore")
        assertEquals(defAfter, defBefore, "fresh hits must not allocate Deferred")
        assertEquals(uncAfter, uncBefore, "fresh hits must not enter uncancelable")
        assertEquals(writesAfter, writesBefore, "fresh hits must not trigger Ref CAS writes")
    }
  }

  test(
    "OAuth over UpstreamClient.resource classifies wrapped response-limit failures as ResponseTooLarge without stale fallback"
  ) {
    val settings = UpstreamCredentials.Settings(
      requestTimeout = 5.seconds,
      maxResponseBytes = 64L,
      refreshBefore = 20.seconds
    )
    val endpointUrl = oauthConfig.tokenEndpoint
    val upstreamConfig = UpstreamCredentials.tokenUpstreamConfig(
      upstreamName = "oauth-limit-test",
      endpoint = endpointUrl,
      callTimeout = settings.requestTimeout,
      policy = UrlPolicy.Strict,
      maxRetries = 0
    )

    val program = for {
      calls <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      underlying: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { _ =>
          calls.updateAndGet(_ + 1).flatMap { n =>
            if n == 1 then IO.pure(tokenResponse("token-1", 100L))
            else IO.raiseError(new StreamMaxLengthExceededException(settings.maxResponseBytes))
          }
        }
      observed <- UpstreamClient
        .resource[IO](upstreamConfig, underlying, Telemetry.noop[IO], ServiceId.unsafe("schema"), logger)
        .flatMap(client => UpstreamCredentials.withBackend[IO](oauthConfig, client.backend, settings))
        .use { credential =>
          for {
            initial <- credential.authenticate(request)
            _ <- IO.sleep(81.seconds)
            refreshed <- credential.authenticate(request)
          } yield (initial, refreshed)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (initial, refreshed) =>
      assertEquals(initial.map(authorizationHeaders), Right(List("Bearer token-1")))
      assertEquals(
        refreshed.left.toOption,
        Some(UpstreamCredentials.Failure.ResponseTooLarge(settings.maxResponseBytes))
      )
      val kuiError = UpstreamCredentials.toKuiError(
        "oauth-limit-test",
        refreshed.left.toOption.getOrElse(fail("expected ResponseTooLarge"))
      )
      kuiError match {
        case remote: InfrastructureError.Remote =>
          assertEquals(remote.code, ErrorCode.UpstreamAuth)
        case other =>
          fail(s"expected InfrastructureError.Remote(UpstreamAuth), got $other")
      }
    }
  }

  test("OAuth over UpstreamClient.resource classifies wrapped UpstreamFailure(Timeout) as Failure.TimedOut") {
    val settings = UpstreamCredentials.Settings(requestTimeout = 5.seconds)
    val endpointUrl = oauthConfig.tokenEndpoint
    val upstreamConfig = UpstreamCredentials.tokenUpstreamConfig(
      upstreamName = "oauth-timeout-test",
      endpoint = endpointUrl,
      callTimeout = 2.seconds,
      policy = UrlPolicy.Strict,
      maxRetries = 0
    )

    def runTimeout(
        underlying: Backend[IO]
    ): IO[Either[UpstreamCredentials.Failure, Request[Either[String, String]]]] =
      for {
        logger <- FakeStructuredLogger[IO]
        result <- UpstreamClient
          .resource[IO](upstreamConfig, underlying, Telemetry.noop[IO], ServiceId.unsafe("schema"), logger)
          .flatMap(client => UpstreamCredentials.withBackend[IO](oauthConfig, client.backend, settings))
          .use(_.authenticate(request))
      } yield result

    val socketTimeoutBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenThrow(new SocketTimeoutException("read timed out"))
    val hangingBackend: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ => IO.never)

    for {
      fromSocketTimeout <- runTimeout(socketTimeoutBackend)
      fromUpstreamDeadline <- TestControl.executeEmbed(runTimeout(hangingBackend))
    } yield {
      assertEquals(
        fromSocketTimeout.left.toOption,
        Some(UpstreamCredentials.Failure.TimedOut(settings.requestTimeout))
      )
      assertEquals(
        fromUpstreamDeadline.left.toOption,
        Some(UpstreamCredentials.Failure.TimedOut(settings.requestTimeout))
      )
    }
  }

  test(
    "consecutive hangs through resilientResource record Timeout, open the circuit breaker, and fail fast"
  ) {
    val settings = UpstreamCredentials.Settings(requestTimeout = 2.seconds)
    val outcomeKey = AttributeKey.stringKey(MetricNames.Attr.Outcome)

    val program = MetricsTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(TracerProvider.noop[IO], testkit.meterProvider)
      for {
        calls <- Ref.of[IO, Int](0)
        logger <- FakeStructuredLogger[IO]
        hanging: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
          .thenRespondF(_ => calls.update(_ + 1) *> IO.never)
        observed <- UpstreamCredentials
          .resilientOAuthWithClient[IO](
            oauth = oauthConfig,
            upstreamName = "oauth-hang-test",
            transport = Resource.pure(hanging),
            telemetry = telemetry,
            serviceName = ServiceId.unsafe("schema"),
            logger = logger,
            settings = settings,
            policy = UrlPolicy.Strict,
            maxRetries = 0
          )
          .use { case (credential, upstream) =>
            for {
              // Default UpstreamConfig failureThreshold is 5. Five consecutive hangs must record
              // Timeout (never Canceled) and open the breaker.
              timedOut <- credential.authenticate(request).timed.replicateA(5)
              stateAfterFive <- upstream.currentState
              callsBeforeOpen <- calls.get
              // Once open, subsequent calls must fail fast (0ms) without touching the transport.
              fastFail <- credential.authenticate(request).timed
              callsAfterOpen <- calls.get
            } yield (timedOut, stateAfterFive, callsBeforeOpen, fastFail, callsAfterOpen)
          }
        metrics <- testkit.collectMetrics
      } yield (observed, metrics)
    }

    TestControl.executeEmbed(program).map {
      case (
            (timedOut, stateAfterFive, callsBeforeOpen, (fastElapsed, fastResult), callsAfterOpen),
            metrics
          ) =>
        assertEquals(
          timedOut.map(_._1),
          List.fill(5)(settings.requestTimeout)
        )
        assertEquals(
          timedOut.map(_._2.left.toOption),
          List.fill(5)(Some(UpstreamCredentials.Failure.TimedOut(settings.requestTimeout)))
        )
        assertEquals(stateAfterFive, CircuitState.Open)
        assertEquals(callsBeforeOpen, 5)
        assertEquals(fastElapsed, 0.millis, "open circuit must fail fast without waiting for timeout")
        assertEquals(fastResult.left.toOption, Some(UpstreamCredentials.Failure.Transport))
        assertEquals(callsAfterOpen, 5, "open circuit must not invoke underlying token transport")

        val outcomes = metrics
          .filter(_.getName == MetricNames.UpstreamDuration)
          .flatMap(_.getHistogramData.getPoints.asScala.toList)
          .map(point => point.getAttributes.get(outcomeKey) -> point.getCount)
          .toMap
        assertEquals(outcomes.get(UpstreamOutcome.Timeout.wire), Some(5L), outcomes.toString)
        assertEquals(outcomes.get(UpstreamOutcome.CircuitOpen.wire), Some(1L), outcomes.toString)
        assertEquals(outcomes.get(UpstreamOutcome.Canceled.wire), None, outcomes.toString)
    }
  }

  test("OAuth token POST honors default maxRetries = 1 on transient transport failures") {
    val program = for {
      calls <- Ref.of[IO, Int](0)
      logger <- FakeStructuredLogger[IO]
      flaky: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { _ =>
          calls.updateAndGet(_ + 1).flatMap { attempt =>
            if attempt == 1 then IO.raiseError(new java.net.ConnectException("transient issuer reset"))
            else IO.pure(tokenResponse("retried-token", 3600L))
          }
        }
      observed <- UpstreamCredentials
        .resilientOAuthWithClient[IO](
          oauth = oauthConfig,
          upstreamName = "oauth-retry-test",
          transport = Resource.pure(flaky),
          telemetry = Telemetry.noop[IO],
          serviceName = ServiceId.unsafe("schema"),
          logger = logger,
          policy = UrlPolicy.Strict
        )
        .use { case (credential, _) =>
          credential.authenticate(request).flatMap(res => calls.get.map(res -> _))
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (result, attempts) =>
      assertEquals(attempts, 2, "OAuth POST with default maxRetries = 1 must retry once on transport failure")
      assertEquals(result.map(authorizationHeaders), Right(List("Bearer retried-token")))
    }
  }

  test(
    "resilientOAuthWithConfig retries OAuth POST on configured retryableStatuses and pins tokenEndpoint URL"
  ) {
    val wrongHost = SafeUrl.unsafe("https://primary-replica.example/subjects")
    val customConfig = UpstreamCredentials
      .tokenUpstreamConfig(
        upstreamName = "oauth-custom-config",
        endpoint = wrongHost,
        policy = UrlPolicy.Strict,
        maxRetries = 1
      )
      .copy(
        urls = NonEmptyList.of(wrongHost, SafeUrl.unsafe("https://other-replica.example/subjects")),
        retryableStatuses = Set(503)
      )

    val program = for {
      calls <- Ref.of[IO, Int](0)
      seenUris <- Ref.of[IO, List[String]](Nil)
      logger <- FakeStructuredLogger[IO]
      flaky: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF { sent =>
          seenUris.update(_ :+ sent.uri.toString) *>
            calls.updateAndGet(_ + 1).map { attempt =>
              if attempt == 1 then tokenResponse("""{"error":"busy"}""", StatusCode.ServiceUnavailable)
              else tokenResponse("config-retried-token", 3600L)
            }
        }
      observed <- UpstreamCredentials
        .resilientOAuthWithConfig[IO](
          oauth = oauthConfig,
          upstreamConfig = customConfig,
          transport = Resource.pure(flaky),
          telemetry = Telemetry.noop[IO],
          serviceName = ServiceId.unsafe("schema"),
          logger = logger
        )
        .use { case (credential, _) =>
          for {
            res <- credential.authenticate(request)
            attempts <- calls.get
            uris <- seenUris.get
          } yield (res, attempts, uris)
        }
    } yield observed

    TestControl.executeEmbed(program).map { case (result, attempts, uris) =>
      assertEquals(attempts, 2)
      assertEquals(result.map(authorizationHeaders), Right(List("Bearer config-retried-token")))
      assertEquals(uris, List.fill(2)(oauthConfig.tokenEndpoint.value))
    }
  }

  test("resilientResource overload accepting UpstreamConfig supports static auth and OAuth") {
    val seenPath = new AtomicReference[String]("")
    val loopbackIssuer: Resource[IO, SafeUrl] =
      for {
        pool <- Resource.make(IO.delay(Executors.newCachedThreadPool()))(pool =>
          IO.blocking(pool.shutdownNow()).void
        )
        server <- Resource.make(
          IO.blocking {
            val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
            running.setExecutor(pool)
            running.createContext(
              "/",
              (exchange: HttpExchange) => {
                val _ = exchange.getRequestBody.readAllBytes()
                val path = exchange.getRequestURI.getPath
                seenPath.set(path)
                val body = """{"access_token":"overload-token","expires_in":3600}"""
                  .getBytes(StandardCharsets.UTF_8)
                exchange.getResponseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, body.length.toLong)
                exchange.getResponseBody.write(body)
                exchange.close()
              }
            )
            running.start()
            running
          }
        )(running => IO.blocking(running.stop(0)))
      } yield SafeUrl.unsafe(s"http://127.0.0.1:${server.getAddress.getPort}/oauth2/token")

    loopbackIssuer.use { endpointUrl =>
      val oauth = UpstreamAuthConfig.OAuth(
        tokenEndpoint = endpointUrl,
        clientId = "kui",
        clientSecret = Secret("s3cr3t"),
        scope = None
      )
      val tokenConfig = UpstreamCredentials.tokenUpstreamConfig(
        upstreamName = "oauth-overload-test",
        endpoint = endpointUrl,
        policy = UrlPolicy.Dev
      )
      for {
        logger <- FakeStructuredLogger[IO]
        staticAuth <- UpstreamCredentials
          .resilientResource[IO](
            config = UpstreamAuthConfig.Bearer(Secret("static-tok")),
            upstreamConfig = tokenConfig,
            telemetry = Telemetry.noop[IO],
            serviceName = ServiceId.unsafe("schema"),
            logger = logger
          )
          .use(_.authenticate(request))
        oauthAuth <- UpstreamCredentials
          .resilientResource[IO](
            config = oauth,
            upstreamConfig = tokenConfig,
            telemetry = Telemetry.noop[IO],
            serviceName = ServiceId.unsafe("schema"),
            logger = logger
          )
          .use(_.authenticate(request))
      } yield {
        assertEquals(staticAuth.map(authorizationHeaders), Right(List("Bearer static-tok")))
        assertEquals(seenPath.get(), "/oauth2/token")
        assertEquals(oauthAuth.map(authorizationHeaders), Right(List("Bearer overload-token")))
      }
    }
  }

  private val request = basicRequest.get(uri"https://upstream.invalid/resource")

  private val oauthConfig: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
    SafeUrl.unsafe("https://issuer.example/token"),
    "oauth-client",
    Secret("oauth-client-secret"),
    Some("metrics.read")
  )

  private val validTokenBody = """{"access_token":"Ab9-._~+/==","expires_in":3600}"""

  private def credentials(config: UpstreamAuthConfig): UpstreamCredentials[IO] =
    UpstreamCredentials
      .static[IO](config)
      .getOrElse(fail(s"expected static credentials for ${config.describe}"))

  private def authorizationHeaders[T](authenticated: Request[T]): List[String] =
    authenticated.headers.collect {
      case header if header.name.equalsIgnoreCase("Authorization") => header.value
    }.toList

  private def responding(status: StatusCode, body: String): Backend[IO] =
    BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(tokenResponse(body, status))

  private def tokenResponse(token: String, expiresIn: Long): Response[StubBody] =
    tokenResponse(s"""{"access_token":"$token","expires_in":$expiresIn}""", StatusCode.Ok)

  private def tokenResponse(body: String, status: StatusCode): Response[StubBody] =
    ResponseStub.adjust(body, status): Response[StubBody]

  private def gatedStartAsync(
      base: Async[IO],
      armed: Ref[IO, Boolean],
      spawned: Deferred[IO, Unit],
      hold: Deferred[IO, Unit]
  ): Async[IO] =
    new Async[IO] {
      export base.{
        canceled,
        cede,
        cont,
        deferred,
        evalOn,
        executionContext,
        flatMap,
        forceR,
        handleErrorWith,
        monotonic,
        onCancel,
        pure,
        raiseError,
        realTime,
        ref,
        suspend,
        tailRecM,
        uncancelable
      }
      override def unique: IO[Unique.Token] = base.unique
      override protected def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time: Duration)
      override def racePair[A, B](fa: IO[A], fb: IO[B]): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] = base.racePair(fa, fb)
      override def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
        armed.getAndSet(false).flatMap { shouldGate =>
          if shouldGate then base.start(spawned.complete(()) *> hold.get *> fa)
          else base.start(fa)
        }
    }

  private def uncancelablyGatedStartAsync(
      base: Async[IO],
      armed: Ref[IO, Boolean],
      spawned: Deferred[IO, Unit],
      hold: Deferred[IO, Unit]
  ): Async[IO] =
    new Async[IO] {
      export base.{
        canceled,
        cede,
        cont,
        deferred,
        evalOn,
        executionContext,
        flatMap,
        forceR,
        handleErrorWith,
        monotonic,
        onCancel,
        pure,
        raiseError,
        realTime,
        ref,
        suspend,
        tailRecM,
        uncancelable
      }
      override def unique: IO[Unique.Token] = base.unique
      override protected def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time: Duration)
      override def racePair[A, B](fa: IO[A], fb: IO[B]): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] = base.racePair(fa, fb)
      override def start[A](fa: IO[A]): IO[Fiber[IO, Throwable, A]] =
        armed.getAndSet(false).flatMap { shouldGate =>
          if shouldGate then base.start(base.uncancelable(_ => spawned.complete(()) *> hold.get *> fa))
          else base.start(fa)
        }
    }

  private def failingMonotonicOnCall(
      base: Async[IO],
      reads: Ref[IO, Int],
      failOnCall: Int
  ): Async[IO] =
    new Async[IO] {
      export base.{
        canceled,
        cede,
        cont,
        deferred,
        evalOn,
        executionContext,
        flatMap,
        forceR,
        handleErrorWith,
        onCancel,
        pure,
        raiseError,
        realTime,
        ref,
        start,
        suspend,
        tailRecM,
        uncancelable
      }
      override def unique: IO[Unique.Token] = base.unique
      override protected def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time: Duration)
      override def racePair[A, B](fa: IO[A], fb: IO[B]): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] = base.racePair(fa, fb)
      override def monotonic: IO[FiniteDuration] =
        reads.updateAndGet(_ + 1).flatMap { n =>
          if n == failOnCall then IO.raiseError(new IllegalStateException("clock read failed"))
          else base.monotonic
        }
    }

  private def countingAsync(
      base: Async[IO],
      deferredAllocs: Ref[IO, Int],
      uncancelableEntries: Ref[IO, Int],
      refWrites: Ref[IO, Int]
  ): Async[IO] =
    new Async[IO] {
      export base.{
        canceled,
        cede,
        cont,
        evalOn,
        executionContext,
        flatMap,
        forceR,
        handleErrorWith,
        monotonic,
        onCancel,
        pure,
        raiseError,
        realTime,
        start,
        suspend,
        tailRecM
      }
      override def unique: IO[Unique.Token] = base.unique
      override protected def sleep(time: FiniteDuration): IO[Unit] = base.sleep(time: Duration)
      override def racePair[A, B](fa: IO[A], fb: IO[B]): IO[Either[
        (Outcome[IO, Throwable, A], Fiber[IO, Throwable, B]),
        (Fiber[IO, Throwable, A], Outcome[IO, Throwable, B])
      ]] = base.racePair(fa, fb)
      override def deferred[A]: IO[Deferred[IO, A]] =
        deferredAllocs.update(_ + 1) *> base.deferred[A]
      override def uncancelable[A](body: cats.effect.Poll[IO] => IO[A]): IO[A] =
        uncancelableEntries.update(_ + 1) *> base.uncancelable(body)
      override def ref[A](a: A): IO[Ref[IO, A]] =
        base.ref(a).map { inner =>
          new Ref[IO, A] {
            def get: IO[A] = inner.get
            def set(v: A): IO[Unit] = refWrites.update(_ + 1) *> inner.set(v)
            def access: IO[(A, A => IO[Boolean])] =
              inner.access.map { case (v, setter) =>
                (v, (next: A) => refWrites.update(_ + 1) *> setter(next))
              }
            def tryUpdate(f: A => A): IO[Boolean] = refWrites.update(_ + 1) *> inner.tryUpdate(f)
            def tryModify[B](f: A => (A, B)): IO[Option[B]] = refWrites.update(_ + 1) *> inner.tryModify(f)
            def update(f: A => A): IO[Unit] = refWrites.update(_ + 1) *> inner.update(f)
            def modify[B](f: A => (A, B)): IO[B] = refWrites.update(_ + 1) *> inner.modify(f)
            def tryModifyState[B](state: cats.data.State[A, B]): IO[Option[B]] =
              refWrites.update(_ + 1) *> inner.tryModifyState(state)
            def modifyState[B](state: cats.data.State[A, B]): IO[B] =
              refWrites.update(_ + 1) *> inner.modifyState(state)
          }
        }
    }
}
