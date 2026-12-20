package kui.ksql.infrastructure

import scala.concurrent.duration.DurationInt

import cats.effect.IO
import cats.effect.testkit.TestControl
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub, StubBody}
import sttp.client4.{asStreamAlwaysUnsafe, asStringAlways, basicRequest, Backend}
import sttp.model.StatusCode

import kui.config.{SafeUrl, UpstreamAuthConfig}
import kui.kernel.Secret
import kui.kernel.error.ErrorCode
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FailingStructuredLogger

/** How each request to a ksqlDB proves who KUI is.
  *
  * Both request shapes are asserted for every mechanism, and that is the point of the suite rather than a
  * completeness exercise: a push query is a `StreamRequest` and a listing is a `Request`, and if the two
  * authenticated differently then a secured ksqlDB would answer the listing and refuse the stream — which on
  * the screen is a ksqlDB screen that draws its objects and then shows an empty result region for ever.
  */
final class KsqlCredentialsSuite extends KuiIOSuite {

  private def headerOf(credentials: KsqlCredentials[IO]): IO[Option[String]] =
    credentials
      .authenticate(
        basicRequest.get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql")).response(asStringAlways)
      )
      .map(_.toOption.flatMap(_.header("Authorization")))

  private def streamHeaderOf(credentials: KsqlCredentials[IO]): IO[Option[String]] =
    credentials
      .authenticateStream(
        basicRequest
          .post(sttp.model.Uri.unsafeParse("http://ksqldb/query"))
          .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))
      )
      .map(_.toOption.flatMap(_.header("Authorization")))

  test("anonymous sends no Authorization header at all, on either shape") {
    // Which is what a ksqlDB on a private network ordinarily wants, and an empty header would be worse
    // than none: some proxies treat it as a malformed credential rather than as an absent one.
    for {
      call <- headerOf(KsqlCredentials.anonymous[IO])
      stream <- streamHeaderOf(KsqlCredentials.anonymous[IO])
    } yield assertEquals((call, stream), (None, None))
  }

  test("basic sends the same header on a call and on a push query") {
    val credentials = KsqlCredentials.basic[IO]("kui", Secret("hunter2"))

    for {
      call <- headerOf(credentials)
      stream <- streamHeaderOf(credentials)
    } yield {
      assert(clue(call.getOrElse("")).startsWith("Basic "))
      // The load-bearing assertion: the two shapes authenticate identically, so a secured ksqlDB cannot
      // answer one and refuse the other.
      assertEquals(call, stream)
    }
  }

  test("the shared bearer variant remains unsupported for ksqlDB") {
    val auth = UpstreamAuthConfig.Bearer(Secret("ksql-bearer-canary"))

    kui.testkit.fakes
      .FakeStructuredLogger[IO]
      .flatMap { logger =>
        KsqlCredentials
          .fromConfig[IO](auth, None, logger)
          .use(
            _.authenticate(
              basicRequest.get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql")).response(asStringAlways)
            )
          )
      }
      .map {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.UpstreamAuth)
          assert(!error.toString.contains("ksql-bearer-canary"), error.toString)
        case Right(_) => fail("ksqlDB accepted a shared bearer credential")
      }
  }

  test("an OAuth configuration with no token backend refuses every request rather than throwing") {
    // A ksqlDB KUI cannot authenticate to must show one unavailable section, exactly like a ksqlDB that is
    // down, and never stop a service that is also serving three other clusters.
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, None, logger)
        .use(credentials =>
          credentials
            .authenticate(
              basicRequest
                .get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql"))
                .response(asStringAlways)
            )
            .map {
              case Left(error) =>
                assertEquals(error.code, ErrorCode.UpstreamAuth)
                // The cause is KUI's own wiring and contains nothing of the operator's, which is what
                // makes it safe to show — and it is the only thing that tells them where to look.
                assert(clue(error.message).contains("no token endpoint client was built"))
              case Right(other) => fail(s"expected a refusal, got ${other.uri}")
            }
        )
    }
  }

  test("an OAuth token is fetched once and reused, on both request shapes") {
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )

    val requests = scala.collection.mutable.ListBuffer.empty[String]

    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        requests += request.uri.toString
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"a-token","expires_in":3600}""",
            StatusCode.Ok
          ): sttp.client4.Response[StubBody]
        )
      }

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials =>
          for {
            call <- headerOf(credentials)
            stream <- streamHeaderOf(credentials)
          } yield {
            assertEquals(call, Some("Bearer a-token"))
            assertEquals(stream, Some("Bearer a-token"))
            // One fetch for two requests: a token re-fetched per request would turn KUI's own
            // authentication into a denial of service against the issuer.
            assertEquals(requests.size, 1)
          }
        )
    }
  }

  test("an issuer that refuses is an auth failure, and its body is never echoed") {
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )

    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(
          ResponseStub.adjust(
            """{"error":"invalid_client","client_secret":"secret"}""",
            StatusCode.Unauthorized
          ): sttp.client4.Response[StubBody]
        )
      )

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials =>
          credentials
            .authenticate(
              basicRequest
                .get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql"))
                .response(asStringAlways)
            )
            .map {
              case Left(error) =>
                assertEquals(error.code, ErrorCode.UpstreamAuth)
                // A token response's body is the last thing that should reach a screen: it is the one
                // response in KUI most likely to quote the credential that was sent.
                assert(!clue(error.message).contains("secret"))
              case Right(other) => fail(s"expected a refusal, got ${other.uri}")
            }
        )
    }
  }

  test("an issuer that answers rubbish is a failure that names the shape and quotes nothing") {
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )

    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(
          ResponseStub.adjust("""{"nothing":"useful"}""", StatusCode.Ok): sttp.client4.Response[
            StubBody
          ]
        )
      )

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials =>
          credentials
            .authenticate(
              basicRequest
                .get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql"))
                .response(asStringAlways)
            )
            .map {
              case Left(error) => assert(clue(error.message).contains("access_token"))
              case Right(other) => fail(s"expected a refusal, got ${other.uri}")
            }
        )
    }
  }

  test("an issuer that reports a non-positive expiry is refused") {
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(
        ResponseStub.adjust(
          """{"access_token":"a-token","expires_in":0}""",
          StatusCode.Ok
        ): sttp.client4.Response[StubBody]
      )

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials => headerOf(credentials))
        .map(result => assertEquals(result, None))
    }
  }

  test("the token upstream has a name of its own, so a metric says which system was slow") {
    assertEquals(KsqlCredentials.TokenUpstreamName, "ksqldb-oauth")
    assertNotEquals(KsqlCredentials.TokenUpstreamName, KsqlHttp.UpstreamName)
  }

  test("an issuer that answers a blank access_token is a refusal rather than an empty Bearer header") {
    // W10-A1: `if raw.trim.isEmpty then Left(...)` had no case, and neutering it left the module green.
    // An issuer under load, or a proxy rewriting a body, answers `""` more often than it answers rubbish,
    // and the cached result would be the header `Bearer ` — which a secured ksqlDB rejects with a 401 that
    // reads exactly like a wrong client secret, sending an operator to check a credential that is right.
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )

    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF(_ =>
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"   ","expires_in":3600}""",
            StatusCode.Ok
          ): sttp.client4.Response[StubBody]
        )
      )

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials =>
          credentials
            .authenticate(
              basicRequest
                .get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql"))
                .response(asStringAlways)
            )
            .map {
              case Left(error) =>
                assertEquals(error.code, ErrorCode.UpstreamAuth)
                assert(clue(error.message).contains("empty"))
              case Right(sent) =>
                fail(s"an empty token was accepted and sent as ${sent.header("Authorization")}")
            }
        )
    }
  }

  test("the client secret travels in the Authorization header and never in the form body") {
    // W10-A1: `.auth.basic(clientId, clientSecret)` had no case, and moving both values into the form —
    // which RFC 6749 also permits — left the module green. The header is the one every issuer agrees on
    // and, more to the point, the one that keeps the secret out of a proxy's access log, where a form body
    // routinely ends up in full.
    val config = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("hunter2"),
      Some("ksql.read")
    )

    val bodies = scala.collection.mutable.ListBuffer.empty[String]
    val authorizations = scala.collection.mutable.ListBuffer.empty[Option[String]]

    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespondF { request =>
        bodies += request.body.show
        authorizations += request.header("Authorization")
        IO.pure(
          ResponseStub.adjust(
            """{"access_token":"a-token","expires_in":3600}""",
            StatusCode.Ok
          ): sttp.client4.Response[StubBody]
        )
      }

    kui.testkit.fakes.FakeStructuredLogger[IO].flatMap { logger =>
      KsqlCredentials
        .fromConfig[IO](config, Some(issuer), logger)
        .use(credentials => headerOf(credentials))
        .map { sent =>
          assertEquals(sent, Some("Bearer a-token"))
          assert(clue(authorizations.toList.flatten.headOption.getOrElse("")).startsWith("Basic "))
          // The grant and the scope are the body's whole content. Neither credential is in it.
          val body = bodies.toList.mkString
          assert(!clue(body).contains("hunter2"), "the client secret reached the request body")
          assert(!clue(body).contains("client_secret"), "the client secret reached the request body")
        }
    }
  }

  test("fromConfig and oauth propagate custom requestTimeout above and below the 5s default") {
    TestControl.executeEmbed {
      val config: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
        SafeUrl.unsafe("https://issuer.example/token"),
        "client",
        Secret("secret"),
        None
      )
      val slowIssuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
        .thenRespondF(_ =>
          IO.sleep(7.seconds)
            .as(
              ResponseStub.adjust(
                """{"access_token":"slow-token","expires_in":3600}""",
                StatusCode.Ok
              ): sttp.client4.Response[StubBody]
            )
        )

      for {
        logger <- kui.testkit.fakes.FakeStructuredLogger[IO]
        accepted <- KsqlCredentials
          .fromConfig[IO](config, Some(slowIssuer), logger, 12.seconds)
          .use(headerOf)
        startShort <- IO.monotonic
        timedOut <- KsqlCredentials
          .oauth[IO](config, slowIssuer, logger, 2.seconds)
          .use(
            _.authenticate(
              basicRequest.get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql")).response(asStringAlways)
            )
          )
        shortElapsed <- IO.monotonic.map(_ - startShort)
      } yield {
        assertEquals(accepted, Some("Bearer slow-token"))
        assertEquals(timedOut.left.map(_.code), Left(ErrorCode.UpstreamUnavailable))
        assertEquals(shortElapsed, 2.seconds)
      }
    }
  }

  test("fromOAuth preserves typed UpstreamAuth errors when the logger raises or throws synchronously") {
    val config: UpstreamAuthConfig.OAuth = UpstreamAuthConfig.OAuth(
      SafeUrl.unsafe("https://issuer.example/token"),
      "client",
      Secret("secret"),
      None
    )
    val issuer: Backend[IO] = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest
      .thenRespond(
        ResponseStub.adjust(
          """{"error":"invalid_client"}""",
          StatusCode.Unauthorized
        ): sttp.client4.Response[StubBody]
      )
    val req = basicRequest.get(sttp.model.Uri.unsafeParse("http://ksqldb/ksql")).response(asStringAlways)
    val streamReq = basicRequest
      .post(sttp.model.Uri.unsafeParse("http://ksqldb/query"))
      .response(asStreamAlwaysUnsafe(Fs2Streams[IO]))

    val raisingLogger = new FailingStructuredLogger[IO](new RuntimeException("log disk full"))
    val throwingLogger: org.typelevel.log4cats.StructuredLogger[IO] =
      new org.typelevel.log4cats.StructuredLogger[IO] {
        private def syncBoom: Nothing = throw new IllegalStateException("sync logger blowup")
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = syncBoom
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = syncBoom
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = syncBoom
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = syncBoom
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = syncBoom
        def warn(t: Throwable)(message: => String): IO[Unit] = syncBoom
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = syncBoom
        def warn(message: => String): IO[Unit] = syncBoom
        def info(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
      }

    for {
      raisedCall <- KsqlCredentials.oauth[IO](config, issuer, raisingLogger).use(_.authenticate(req))
      raisedStream <- KsqlCredentials
        .oauth[IO](config, issuer, raisingLogger)
        .use(_.authenticateStream(streamReq))
      thrownCall <- KsqlCredentials.oauth[IO](config, issuer, throwingLogger).use(_.authenticate(req))
      thrownStream <- KsqlCredentials
        .oauth[IO](config, issuer, throwingLogger)
        .use(_.authenticateStream(streamReq))
    } yield {
      assertEquals(raisedCall.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(raisedStream.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(thrownCall.left.map(_.code), Left(ErrorCode.UpstreamAuth))
      assertEquals(thrownStream.left.map(_.code), Left(ErrorCode.UpstreamAuth))
    }
  }
}
