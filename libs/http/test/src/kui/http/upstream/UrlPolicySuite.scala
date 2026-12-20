package kui.http.upstream

import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.DurationInt

import cats.data.NonEmptyList
import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import munit.CatsEffectSuite
import sttp.client4.*
import sttp.client4.impl.cats.implicits.*
import sttp.client4.testing.{BackendStub, ResponseStub}
import sttp.model.StatusCode

import kui.config.{HttpTlsConfig, SafeUrl, UrlPolicy}
import kui.kernel.PositiveInt
import kui.kernel.error.InfrastructureError

/** That the outbound URL policy is enforced where it actually matters — on the address a request is about to
  * be sent to, not only on the one an operator typed.
  *
  * A configuration-time check alone is not enough. A redirect is chosen by the upstream, not by KUI, so an
  * upstream that has been compromised (or merely misconfigured) could otherwise redirect KUI to
  * `http://169.254.169.254/` and have it fetch the cloud instance's own credentials from a network position
  * no outsider has. `libs/config`'s `UrlPolicySuite` covers the rules themselves; this covers them being
  * applied per call.
  */
final class UrlPolicySuite extends CatsEffectSuite {

  private def url(raw: String): SafeUrl =
    SafeUrl.from(raw, UrlPolicy.Dev).fold(error => fail(error.message), identity)

  private def clientFor(base: String, policy: UrlPolicy) =
    UpstreamFixture.config("registry", NonEmptyList.one(url(base))).copy(urlPolicy = policy)

  test("a request to an address the policy refuses never leaves the process") {
    UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
      UpstreamFixture
        .client(clientFor("http://169.254.169.254", UrlPolicy.Strict), stub.backend)
        .use { client =>
          for {
            outcome <- basicRequest.get(uri"http://ignored/latest/meta-data").send(client.backend).attempt
            reached <- stub.calls
          } yield {
            assertEquals(reached, 0, "a refused address was still contacted")
            assertEquals(
              outcome.left.toOption.collect { case UpstreamFailure(e: InfrastructureError.Unreachable) =>
                e.upstream
              },
              Some("registry")
            )
          }
        }
    }
  }

  test("the metadata address, loopback and the private ranges are all refused under Strict") {
    List("http://169.254.169.254", "http://127.0.0.1:8081", "http://10.0.0.1", "http://[::1]:8081")
      .traverse { address =>
        UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
          UpstreamFixture.client(clientFor(address, UrlPolicy.Strict), stub.backend).use { client =>
            basicRequest.get(uri"http://ignored/x").send(client.backend).attempt.map(_.isLeft -> address)
          }
        }
      }
      .map(results => results.foreach((refused, address) => assert(refused, s"$address was allowed")))
  }

  test("the same addresses are allowed under the development policy") {
    UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
      UpstreamFixture.client(clientFor("http://127.0.0.1:8081", UrlPolicy.Dev), stub.backend).use { client =>
        basicRequest.get(uri"http://ignored/x").send(client.backend).map { response =>
          assertEquals(response.code, StatusCode.Ok)
        }
      }
    }
  }

  test("a policy refusal is not retried and does not fail over to the next address") {
    // The next address is allowed under Strict, so any failover would contact the stub, and any retry
    // would sleep for backoff under virtual time. A policy refusal must fail immediately with zero
    // elapsed time and zero upstream calls.
    val config = UpstreamFixture
      .config("registry", NonEmptyList.of(url("http://10.0.0.1"), url("https://registry.example.com")))
      .copy(urlPolicy = UrlPolicy.Strict, maxRetries = 3, retryBase = 1.second)

    val program = UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
      UpstreamFixture.client(config, stub.backend).use { client =>
        for {
          timed <- basicRequest.get(uri"http://ignored/x").send(client.backend).attempt.timed
          reached <- stub.calls
        } yield (timed._1, timed._2, reached)
      }
    }

    TestControl.executeEmbed(program).map { (elapsed, outcome, reached) =>
      assertEquals(elapsed, 0.millis, "URL policy refusal waited on retry backoff")
      assertEquals(reached, 0, "URL policy refusal failed over to the allowed address")
      outcome match {
        case Left(UpstreamFailure(error: InfrastructureError.Unreachable)) =>
          assertEquals(error.upstream, "registry")
          assert(error.cause.contains("refused by the URL policy"), error.cause)
        case other =>
          fail(s"expected Left(UpstreamFailure(InfrastructureError.Unreachable)), got $other")
      }
    }
  }

  test("HttpTls.AddressRejected (direct or wrapped) is neither retried nor failed over") {
    val config = UpstreamFixture
      .config(
        "registry",
        NonEmptyList.of(url("https://blocked.example.com"), url("https://allowed.example.com"))
      )
      .copy(urlPolicy = UrlPolicy.Strict, maxRetries = 3, retryBase = 1.second)

    def runCase(failure: Throwable) = {
      val program = for {
        calls <- Ref.of[IO, Int](0)
        hosts <- Ref.of[IO, List[String]](Nil)
        stub = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { request =>
          val host = request.uri.host.getOrElse("")
          calls.update(_ + 1) *> hosts.update(_ :+ host) *> {
            if host == "blocked.example.com" then IO.raiseError(failure)
            else IO.pure(ResponseStub.adjust("ok", StatusCode.Ok))
          }
        }
        result <- UpstreamFixture.client(config, stub).use { client =>
          for {
            timed <- basicRequest.get(uri"https://ignored/subjects").send(client.backend).attempt.timed
            count <- calls.get
            contacted <- hosts.get
          } yield (timed._1, timed._2, count, contacted)
        }
      } yield result

      TestControl.executeEmbed(program).map { (elapsed, outcome, count, contacted) =>
        assertEquals(elapsed, 0.millis, s"AddressRejected ($failure) waited on retry backoff")
        assertEquals(count, 1, s"AddressRejected ($failure) retried or failed over")
        assertEquals(contacted, List("blocked.example.com"))
        outcome match {
          case Left(UpstreamFailure(error: InfrastructureError.Unreachable)) =>
            assertEquals(error.upstream, "registry")
          case other =>
            fail(s"expected Left(UpstreamFailure(InfrastructureError.Unreachable)), got $other")
        }
      }
    }

    val wrappedConnect = {
      val ex = new java.net.ConnectException("dns check rejected")
      val _ = ex.initCause(HttpTls.AddressRejected())
      ex
    }

    runCase(HttpTls.AddressRejected()) *>
      runCase(new RuntimeException("transport wrapped", HttpTls.AddressRejected())) *>
      runCase(wrappedConnect)
  }

  test("the transport cannot follow redirects outside the configured endpoint set") {
    val stub = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { request =>
      IO {
        assert(!request.options.followRedirects, "transport redirects bypass per-call URL validation")
        ResponseStub.adjust("redirect", StatusCode.Found)
      }
    }
    UpstreamFixture.client(clientFor("https://registry.example.com", UrlPolicy.Strict), stub).use { client =>
      basicRequest.get(uri"https://ignored/subjects").followRedirects(true).send(client.backend).map {
        response =>
          assertEquals(response.code, StatusCode.Found)
      }
    }
  }

  test("a live sttp redirect does not contact its destination") {
    val redirected = new AtomicInteger(0)
    val server = Resource.make(IO.blocking {
      val running = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
      val _ = running.createContext(
        "/start",
        exchange => {
          exchange.getResponseHeaders.set("Location", "/secret")
          exchange.sendResponseHeaders(302, -1)
          exchange.close()
        }
      )
      val _ = running.createContext(
        "/secret",
        exchange => {
          val _ = redirected.incrementAndGet()
          exchange.sendResponseHeaders(200, -1)
          exchange.close()
        }
      )
      running.start()
      running
    })(running => IO.blocking(running.stop(0)))
    server.use { running =>
      val base = s"http://127.0.0.1:${running.getAddress.getPort}"
      HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { transport =>
        UpstreamFixture.client(clientFor(base, UrlPolicy.Dev), transport).use { client =>
          basicRequest.get(uri"http://ignored/start").send(client.backend).map { response =>
            assertEquals(response.code, StatusCode.Found)
            assertEquals(redirected.get(), 0)
          }
        }
      }
    }
  }

  test("a scheme other than http or https is refused, in every environment") {
    // ARCHITECTURE.md §14 allows two schemes and no development exception, so a `file://` upstream
    // cannot be reached even on a laptop.
    List(UrlPolicy.Strict, UrlPolicy.Dev).foreach { policy =>
      assert(SafeUrl.from("file:///etc/passwd", policy).isLeft, policy.toString)
      assert(SafeUrl.from("ftp://registry", policy).isLeft, policy.toString)
    }
  }

  test("URL policy refusal never leaks target host, port, path, or query strings in Unreachable errors") {
    val secretToken = "SECRET_QUERY_TOKEN_CANARY"
    val config = clientFor("http://169.254.169.254:8080/internal-admin", UrlPolicy.Strict)

    UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
      UpstreamFixture.client(config, stub.backend).use { client =>
        basicRequest
          .get(uri"http://ignored/latest/meta-data?token=$secretToken")
          .send(client.backend)
          .attempt
          .map {
            case Left(UpstreamFailure(error: InfrastructureError.Unreachable)) =>
              assertEquals(error.upstream, "registry")
              assertEquals(error.cause, "refused by the URL policy")
              val rendered = s"${error.cause}\n${error.message}"
              List("169.254.169.254", "8080", "internal-admin", "meta-data", "token", secretToken).foreach {
                canary =>
                  assert(!rendered.contains(canary), s"canary '$canary' leaked into: $rendered")
              }
            case other =>
              fail(s"expected Left(UpstreamFailure(InfrastructureError.Unreachable)), got $other")
          }
      }
    }
  }

  test(
    "repeated URL-policy and AddressRejected refusals leave the circuit breaker closed with zero backoff"
  ) {
    val directPolicyConfig = UpstreamFixture
      .config("registry", NonEmptyList.of(url("http://10.0.0.1"), url("https://registry.example.com")))
      .copy(
        urlPolicy = UrlPolicy.Strict,
        failureThreshold = PositiveInt.unsafe(2),
        maxRetries = 3,
        retryBase = 1.second
      )

    val directProgram = UpstreamFixture.recording(ResponseKind.Ok).flatMap { stub =>
      UpstreamFixture.client(directPolicyConfig, stub.backend).use { client =>
        for {
          timed <- basicRequest.get(uri"http://ignored/x").send(client.backend).attempt.timed.replicateA(4)
          reached <- stub.calls
          state <- client.currentState
        } yield (timed, reached, state)
      }
    }

    val dnsPolicyConfig = UpstreamFixture
      .config(
        "registry",
        NonEmptyList.of(url("https://blocked.example.com"), url("https://allowed.example.com"))
      )
      .copy(
        urlPolicy = UrlPolicy.Strict,
        failureThreshold = PositiveInt.unsafe(2),
        maxRetries = 3,
        retryBase = 1.second
      )

    val dnsProgram = for {
      calls <- Ref.of[IO, Int](0)
      stub = BackendStub[IO](summon[sttp.monad.MonadError[IO]]).whenAnyRequest.thenRespondF { _ =>
        calls.update(_ + 1) *> IO.raiseError(new RuntimeException("dns blocked", HttpTls.AddressRejected()))
      }
      observed <- UpstreamFixture.client(dnsPolicyConfig, stub).use { client =>
        for {
          timed <- basicRequest
            .get(uri"https://ignored/subjects")
            .send(client.backend)
            .attempt
            .timed
            .replicateA(4)
          count <- calls.get
          state <- client.currentState
        } yield (timed, count, state)
      }
    } yield observed

    for {
      (directTimed, directReached, directState) <- TestControl.executeEmbed(directProgram)
      (dnsTimed, dnsCount, dnsState) <- TestControl.executeEmbed(dnsProgram)
    } yield {
      assertEquals(directReached, 0)
      assertEquals(directTimed.map(_._1), List.fill(4)(0.millis))
      assertEquals(directState, CircuitState.Closed)

      assertEquals(dnsCount, 4)
      assertEquals(dnsTimed.map(_._1), List.fill(4)(0.millis))
      assertEquals(dnsState, CircuitState.Closed)
    }
  }
}
