package kui.http

import java.io.{BufferedReader, InputStreamReader}
import java.net.Socket
import java.nio.charset.StandardCharsets

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Ref, Resource}
import munit.CatsEffectSuite
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.model.Uri
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint

import kui.config.ServerConfig
import kui.kernel.{Host, Port}
import kui.testkit.fakes.FakeStructuredLogger

/** Transport hardening invariants for [[KuiServer]]: bounded pre-auth request body size and disabled
  * framework `Server` header fingerprinting.
  */
final class KuiServerHardeningSuite extends CatsEffectSuite {

  private def echoEndpoint(invocations: Ref[IO, Int]): ServerEndpoint[Fs2Streams[IO], IO] =
    endpoint.post
      .in("echo")
      .in(stringBody)
      .out(stringBody)
      .serverLogicSuccess[IO](body => invocations.update(_ + 1).as(s"len:${body.length}"))

  private def serverWithLimit(
      maxRequestBodyBytes: Long,
      endpoints: List[ServerEndpoint[Fs2Streams[IO], IO]]
  ): Resource[IO, (KuiServer.ServerBinding, Backend[IO])] =
    for {
      logger <- Resource.eval(FakeStructuredLogger[IO])
      config = ServerConfig(Host.unsafe("localhost"), Port.unsafe(0), "/")
      binding <- KuiServer.resource[IO](
        config,
        endpoints,
        ErrorInterceptor.interceptors[IO](logger),
        logger,
        gracefulShutdown = 10.millis,
        maxRequestBodyBytes = maxRequestBodyBytes
      )
      backend <- HttpClientFs2Backend.resource[IO]()
    } yield (binding, backend)

  private def sendRawHttp(port: Int, payload: String): IO[(String, List[String])] =
    Resource
      .fromAutoCloseable(IO.blocking(new Socket("127.0.0.1", port)))
      .use { socket =>
        IO.blocking {
          socket.setSoTimeout(5000)
          val out = socket.getOutputStream
          out.write(payload.getBytes(StandardCharsets.US_ASCII))
          out.flush()

          val reader =
            new BufferedReader(new InputStreamReader(socket.getInputStream, StandardCharsets.US_ASCII))
          val statusLine = Option(reader.readLine()).getOrElse("")
          val headers = Iterator
            .continually(Option(reader.readLine()))
            .takeWhile(_.exists(_.nonEmpty))
            .flatten
            .toList
          (statusLine, headers)
        }
      }

  test("bodies within maxRequestBodyBytes succeed and omit the Server header") {
    val limit = 64L
    for {
      invocations <- Ref.of[IO, Int](0)
      result <- serverWithLimit(limit, List(echoEndpoint(invocations))).use { case (binding, backend) =>
        val uri = Uri.unsafeParse(s"http://localhost:${binding.port}/echo")
        for {
          small <- basicRequest.post(uri).body("hello").response(asStringAlways).send(backend)
          exact <- basicRequest.post(uri).body("a" * 64).response(asStringAlways).send(backend)
          calls <- invocations.get
        } yield (small, exact, calls)
      }
    } yield {
      val small = result._1
      val exact = result._2
      val calls = result._3
      assertEquals(small.code.code, 200)
      assertEquals(small.body, "len:5")
      assertEquals(small.header("Server"), None)
      assertEquals(exact.code.code, 200)
      assertEquals(exact.body, "len:64")
      assertEquals(exact.header("Server"), None)
      assertEquals(calls, 2)
    }
  }

  test("oversized fixed-length request returns 413 Payload Too Large before reaching endpoint logic") {
    val limit = 64L
    for {
      invocations <- Ref.of[IO, Int](0)
      result <- serverWithLimit(limit, List(echoEndpoint(invocations))).use { case (binding, backend) =>
        val uri = Uri.unsafeParse(s"http://localhost:${binding.port}/echo")
        for {
          response <- basicRequest.post(uri).body("x" * 65).response(asStringAlways).send(backend)
          calls <- invocations.get
        } yield (response, calls)
      }
    } yield {
      val response = result._1
      val calls = result._2
      assertEquals(response.code.code, 413)
      assertEquals(response.header("Server"), None)
      assertEquals(calls, 0, "oversized fixed-length body must not invoke endpoint logic")
    }
  }

  test("oversized chunked request returns 413 Payload Too Large before buffering the whole body") {
    val limit = 64L
    val chunkA = "a" * 40
    val chunkB = "b" * 40
    val rawChunkedRequest =
      "POST /echo HTTP/1.1\r\n" +
        "Host: localhost\r\n" +
        "Transfer-Encoding: chunked\r\n" +
        "Content-Type: text/plain\r\n" +
        "\r\n" +
        s"${Integer.toHexString(chunkA.length)}\r\n$chunkA\r\n" +
        s"${Integer.toHexString(chunkB.length)}\r\n$chunkB\r\n" +
        "0\r\n\r\n"

    for {
      invocations <- Ref.of[IO, Int](0)
      result <- serverWithLimit(limit, List(echoEndpoint(invocations))).use { case (binding, _) =>
        for {
          raw <- sendRawHttp(binding.port, rawChunkedRequest)
          calls <- invocations.get
        } yield (raw, calls)
      }
    } yield {
      val statusLine = result._1._1
      val headers = result._1._2
      val calls = result._2
      assert(statusLine.startsWith("HTTP/1.1 413"), s"expected 413 status line, got: $statusLine")
      assert(
        !headers.exists(_.toLowerCase(java.util.Locale.ROOT).startsWith("server:")),
        s"unexpected Server header: $headers"
      )
      assertEquals(calls, 0, "oversized chunked body must not invoke endpoint logic")
    }
  }

  test("chunked request within maxRequestBodyBytes succeeds") {
    val limit = 64L
    val chunkA = "a" * 30
    val chunkB = "b" * 34
    val rawChunkedRequest =
      "POST /echo HTTP/1.1\r\n" +
        "Host: localhost\r\n" +
        "Transfer-Encoding: chunked\r\n" +
        "Content-Type: text/plain\r\n" +
        "Connection: close\r\n" +
        "\r\n" +
        s"${Integer.toHexString(chunkA.length)}\r\n$chunkA\r\n" +
        s"${Integer.toHexString(chunkB.length)}\r\n$chunkB\r\n" +
        "0\r\n\r\n"

    for {
      invocations <- Ref.of[IO, Int](0)
      result <- serverWithLimit(limit, List(echoEndpoint(invocations))).use { case (binding, _) =>
        for {
          raw <- sendRawHttp(binding.port, rawChunkedRequest)
          calls <- invocations.get
        } yield (raw, calls)
      }
    } yield {
      val statusLine = result._1._1
      val calls = result._2
      assert(statusLine.startsWith("HTTP/1.1 200"), s"expected 200 status line, got: $statusLine")
      assertEquals(calls, 1)
    }
  }

  test("default 5-arg KuiServer.resource omits the Server header") {
    for {
      invocations <- Ref.of[IO, Int](0)
      response <- TestServer.resource(List(echoEndpoint(invocations))).use { server =>
        basicRequest
          .post(server.at("/echo"))
          .body("ping")
          .response(asStringAlways)
          .send(server.backend)
      }
    } yield {
      assertEquals(response.code.code, 200)
      assertEquals(response.body, "len:4")
      assertEquals(response.header("Server"), None)
    }
  }
}
