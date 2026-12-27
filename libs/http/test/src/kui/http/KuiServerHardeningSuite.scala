package kui.http

import java.io.{BufferedReader, ByteArrayOutputStream, InputStreamReader}
import java.net.{BindException, InetAddress, ServerSocket, Socket}
import java.nio.charset.StandardCharsets

import scala.concurrent.duration.DurationInt

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import io.netty.handler.codec.http.HttpVersion
import munit.CatsEffectSuite
import org.typelevel.log4cats.StructuredLogger
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.*
import sttp.client4.httpclient.fs2.HttpClientFs2Backend
import sttp.model.Uri
import sttp.tapir.*
import sttp.tapir.server.ServerEndpoint

import kui.config.ServerConfig
import kui.kernel.{Host, Port}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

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

  private def readAllRaw(port: Int, payload: String): IO[String] =
    Resource
      .fromAutoCloseable(IO.blocking(new Socket("127.0.0.1", port)))
      .use { socket =>
        IO.blocking {
          socket.setSoTimeout(5000)
          val out = socket.getOutputStream
          out.write(payload.getBytes(StandardCharsets.US_ASCII))
          out.flush()

          val in = socket.getInputStream
          val buf = new Array[Byte](4096)
          val collected = new ByteArrayOutputStream()
          def drain(): Unit = {
            val read = in.read(buf)
            if read >= 0 then {
              collected.write(buf, 0, read)
              drain()
            }
          }
          drain()
          collected.toString(StandardCharsets.US_ASCII)
        }
      }

  test("pipelined GET followed by oversized POST delivers the first 200 response before 413") {
    val limit = 64L
    for {
      invocations <- Ref.of[IO, Int](0)
      firstStarted <- Deferred[IO, Unit]
      releaseFirst <- Deferred[IO, Unit]
      slowGet: ServerEndpoint[Fs2Streams[IO], IO] = endpoint.get
        .in("slow")
        .out(stringBody)
        .serverLogicSuccess[IO](_ => firstStarted.complete(()) *> releaseFirst.get.as("first-ok"))
      result <- serverWithLimit(limit, List(slowGet, echoEndpoint(invocations))).use { case (binding, _) =>
        val oversizedBody = "x" * 100
        val pipelined =
          "GET /slow HTTP/1.1\r\n" +
            "Host: localhost\r\n" +
            "\r\n" +
            "POST /echo HTTP/1.1\r\n" +
            "Host: localhost\r\n" +
            s"Content-Length: ${oversizedBody.length}\r\n" +
            "Content-Type: text/plain\r\n" +
            "\r\n" +
            oversizedBody

        for {
          rawFiber <- readAllRaw(binding.port, pipelined).start
          _ <- firstStarted.get
          // Give the server event loop time to read the pipelined second request before releasing the first.
          _ <- IO.sleep(50.millis)
          _ <- releaseFirst.complete(())
          raw <- rawFiber.joinWithNever
          calls <- invocations.get
        } yield (raw, calls)
      }
    } yield {
      val raw = result._1
      val calls = result._2
      val idx200 = raw.indexOf("HTTP/1.1 200")
      val idxBody = raw.indexOf("first-ok")
      val idx413 = raw.indexOf("HTTP/1.1 413")
      assert(idx200 >= 0, s"missing 200 response for first pipelined request: $raw")
      assert(idxBody > idx200, s"missing complete first response body before 413: $raw")
      assert(idx413 > idxBody, s"expected 413 after complete first response, got: $raw")
      assertEquals(calls, 0, "oversized pipelined POST must not invoke endpoint logic")
    }
  }

  test("Expect: 100-continue followed by oversized chunked body still returns 413") {
    val limit = 64L
    val chunkA = "a" * 40
    val chunkB = "b" * 40
    val rawRequest =
      "POST /echo HTTP/1.1\r\n" +
        "Host: localhost\r\n" +
        "Expect: 100-continue\r\n" +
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
          raw <- readAllRaw(binding.port, rawRequest)
          calls <- invocations.get
        } yield (raw, calls)
      }
    } yield {
      val raw = result._1
      val calls = result._2
      assert(raw.contains("HTTP/1.1 100 Continue"), s"expected 100 Continue before 413, got: $raw")
      assert(raw.contains("HTTP/1.1 413"), s"expected 413 after Expect: 100-continue, got: $raw")
      assertEquals(calls, 0, "oversized chunked body after 100-continue must not invoke endpoint logic")
    }
  }

  test("early 404 response is delivered intact when oversized trailing chunks arrive") {
    val limit = 64L
    val chunkA = "a" * 30
    val chunkB = "b" * 50

    Ref
      .of[IO, Int](0)
      .flatMap(invocations =>
        serverWithLimit(limit, List(echoEndpoint(invocations))).use { case (binding, _) =>
          Resource
            .fromAutoCloseable(IO.blocking(new Socket("127.0.0.1", binding.port)))
            .use { socket =>
              IO.blocking {
                socket.setSoTimeout(5000)
                val out = socket.getOutputStream
                val headersAndFirstChunk =
                  "POST /missing HTTP/1.1\r\n" +
                    "Host: localhost\r\n" +
                    "Transfer-Encoding: chunked\r\n" +
                    "Content-Type: text/plain\r\n" +
                    "\r\n" +
                    s"${Integer.toHexString(chunkA.length)}\r\n$chunkA\r\n"
                out.write(headersAndFirstChunk.getBytes(StandardCharsets.US_ASCII))
                out.flush()

                val in = socket.getInputStream
                val buf = new Array[Byte](4096)
                val collected = new ByteArrayOutputStream()

                // Wait, deterministically, until the early 404 has been fully written before the
                // oversized second chunk is sent.
                def awaitEarlyResponse(): Unit = {
                  val text = collected.toString(StandardCharsets.US_ASCII)
                  val headerEnd = text.indexOf("\r\n\r\n")
                  val complete = headerEnd >= 0 && {
                    val declared = text
                      .substring(0, headerEnd)
                      .split("\r\n")
                      .collectFirst {
                        case line if line.toLowerCase.startsWith("content-length:") =>
                          line.drop("content-length:".length).trim.toInt
                      }
                      .getOrElse(0)
                    text.length - (headerEnd + 4) >= declared
                  }
                  if !complete then {
                    val read = in.read(buf)
                    if read >= 0 then {
                      collected.write(buf, 0, read)
                      awaitEarlyResponse()
                    }
                  }
                }
                awaitEarlyResponse()

                val oversizedTail = s"${Integer.toHexString(chunkB.length)}\r\n$chunkB\r\n0\r\n\r\n"
                try {
                  out.write(oversizedTail.getBytes(StandardCharsets.US_ASCII))
                  out.flush()
                } catch {
                  case _: java.io.IOException => ()
                }

                def drain(): Unit = {
                  val read = in.read(buf)
                  if read >= 0 then {
                    collected.write(buf, 0, read)
                    drain()
                  }
                }
                drain()
                collected.toString(StandardCharsets.US_ASCII)
              }
            }
        }
      )
      .map { raw =>
        assert(raw.contains("HTTP/1.1 404"), s"expected intact 404 response, got: $raw")
        assert(raw.contains("KUI-ROUTE-NOT-FOUND"), s"expected complete JSON body in 404 response, got: $raw")
        assert(!raw.contains("HTTP/1.1 413"), s"must not append bogus 413 after early 404: $raw")
      }
  }

  test("ChannelState transitions reject oversized request immediately when channel is drained") {
    val t1 = KuiServer.ChannelState.Initial.onRequest(
      version = HttpVersion.HTTP_1_1,
      declaredLength = 65L,
      inlineBytes = 0L,
      maxRequestBodyBytes = 64L
    )
    assertEquals(t1._2, KuiServer.ReadAction.Reject413(HttpVersion.HTTP_1_1))
    assertEquals(t1._1.rejection, KuiServer.RejectionState.Done)

    // Subsequent inbound reads and outbound writes are dropped once Done.
    val t2 = t1._1.onContent(10L, maxRequestBodyBytes = 64L)
    assertEquals(t2._2, KuiServer.ReadAction.Drop)
    assertEquals(t2._1, t1._1)

    val t3 = t1._1.onOtherRead
    assertEquals(t3._2, KuiServer.ReadAction.Drop)
    assertEquals(t3._1, t1._1)

    val t4 = t1._1.onWrite(KuiServer.OutboundMessage.ResponseHead(200, isLastContent = true))
    assertEquals(t4._2, KuiServer.WriteAction.DropAndSucceed)
    assertEquals(t4._1, t1._1)
  }

  test("ChannelState defers 413 across pipelined request and ignores 1xx interim responses") {
    val t1 = KuiServer.ChannelState.Initial.onRequest(HttpVersion.HTTP_1_1, 0L, 0L, 64L)
    assertEquals(t1._2, KuiServer.ReadAction.Forward)
    assertEquals(t1._1.requestsForwarded, 1L)

    // Second pipelined request exceeds limit while first response is still in flight.
    val t2 = t1._1.onRequest(HttpVersion.HTTP_1_0, 100L, 0L, 64L)
    assertEquals(t2._2, KuiServer.ReadAction.Drop)
    assertEquals(t2._1.rejection, KuiServer.RejectionState.Pending413(1L, HttpVersion.HTTP_1_0))

    // 1xx interim response does not satisfy drain.
    val t3 = t2._1.onWrite(KuiServer.OutboundMessage.ResponseHead(100, isLastContent = false))
    assertEquals(t3._2, KuiServer.WriteAction.Forward)
    assertEquals(t3._1.rejection, KuiServer.RejectionState.Pending413(1L, HttpVersion.HTTP_1_0))

    // Streamed final response headers start the final response but do not complete it yet.
    val t4 = t3._1.onWrite(KuiServer.OutboundMessage.ResponseHead(200, isLastContent = false))
    assertEquals(t4._2, KuiServer.WriteAction.Forward)
    assertEquals(t4._1.finalResponseStarted, true)
    assertEquals(t4._1.responsesCompleted, 0L)

    // LastHttpContent completes the first response and triggers the deferred 413.
    val t5 = t4._1.onWrite(KuiServer.OutboundMessage.LastContent)
    assertEquals(t5._2, KuiServer.WriteAction.ForwardThenReject413(HttpVersion.HTTP_1_0))
    assertEquals(t5._1.rejection, KuiServer.RejectionState.Done)
    assertEquals(t5._1.responsesCompleted, 1L)
    assertEquals(t5._1.finalResponseStarted, false)
  }

  test("ChannelState handles oversized content during early final response and completed response") {
    // Case A: early response headers already started when oversized chunk arrives -> PendingClose then close.
    val r1 = KuiServer.ChannelState.Initial.onRequest(HttpVersion.HTTP_1_1, -1L, 0L, 64L)._1
    val r2 = r1.onWrite(KuiServer.OutboundMessage.ResponseHead(404, isLastContent = false))
    assertEquals(r2._2, KuiServer.WriteAction.Forward)
    assertEquals(r2._1.finalResponseStarted, true)

    val r3 = r2._1.onContent(65L, 64L)
    assertEquals(r3._2, KuiServer.ReadAction.Drop)
    assertEquals(r3._1.rejection, KuiServer.RejectionState.PendingClose(1L))

    val r4 = r3._1.onWrite(KuiServer.OutboundMessage.LastContent)
    assertEquals(r4._2, KuiServer.WriteAction.ForwardThenClose)
    assertEquals(r4._1.rejection, KuiServer.RejectionState.Done)

    // Case B: early full response already completed before oversized chunk arrives -> immediate Close.
    val c1 = KuiServer.ChannelState.Initial.onRequest(HttpVersion.HTTP_1_1, -1L, 0L, 64L)._1
    val c2 = c1.onWrite(KuiServer.OutboundMessage.ResponseHead(404, isLastContent = true))._1
    val c3 = c2.onContent(65L, 64L)
    assertEquals(c3._2, KuiServer.ReadAction.Close)
    assertEquals(c3._1.rejection, KuiServer.RejectionState.Done)

    // Case C: pipelined second chunked request overflows while first response is still pending -> Pending413.
    val p1 = KuiServer.ChannelState.Initial.onRequest(HttpVersion.HTTP_1_1, 0L, 0L, 64L)._1
    val p2 = p1.onRequest(HttpVersion.HTTP_1_1, -1L, 0L, 64L)._1
    val p3 = p2.onContent(65L, 64L)
    assertEquals(p3._2, KuiServer.ReadAction.Drop)
    assertEquals(p3._1.rejection, KuiServer.RejectionState.Pending413(1L, HttpVersion.HTTP_1_1))

    val p4 = p3._1.onWrite(KuiServer.OutboundMessage.ResponseHead(200, isLastContent = true))
    assertEquals(p4._2, KuiServer.WriteAction.ForwardThenReject413(HttpVersion.HTTP_1_1))
    assertEquals(p4._1.rejection, KuiServer.RejectionState.Done)
  }

  test("KuiServer.resource stays bound and serves requests when startup logger fails or throws") {
    val badLoggers: List[(String, StructuredLogger[IO])] = List(
      "failing" -> new FailingStructuredLogger[IO](new IllegalStateException("startup log failed")),
      "throwing" -> syncThrowingLogger
    )

    badLoggers.traverse_ { case (label, badLogger) =>
      val config = ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(0), "/")
      for {
        invocations <- Ref.of[IO, Int](0)
        response <- (
          KuiServer.resource[IO](
            config,
            List(echoEndpoint(invocations)),
            ErrorInterceptor.interceptors[IO](badLogger),
            badLogger,
            gracefulShutdown = 10.millis
          ),
          HttpClientFs2Backend.resource[IO]()
        ).tupled.use { case (binding, backend) =>
          basicRequest
            .post(Uri.unsafeParse(s"http://127.0.0.1:${binding.port}/echo"))
            .body("hello")
            .response(asStringAlways)
            .send(backend)
        }
      } yield {
        assertEquals(response.code.code, 200, clue = label)
        assertEquals(response.body, "len:5", clue = label)
      }
    }
  }

  test("KuiServer.resource preserves BindException when error logger fails or throws on port conflict") {
    val badLoggers: List[(String, StructuredLogger[IO])] = List(
      "failing" -> new FailingStructuredLogger[IO](new IllegalStateException("bind error log failed")),
      "throwing" -> syncThrowingLogger
    )

    Resource
      .fromAutoCloseable(IO.blocking(new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))))
      .use { occupied =>
        val port = occupied.getLocalPort
        val config = ServerConfig(Host.unsafe("127.0.0.1"), Port.unsafe(port), "/")
        badLoggers.traverse_ { case (label, badLogger) =>
          KuiServer
            .resource[IO](config, Nil, Nil, badLogger, gracefulShutdown = 10.millis)
            .use(_ => IO.unit)
            .attempt
            .map {
              case Left(err: BindException) =>
                assert(
                  err.getMessage.contains(s"127.0.0.1:$port"),
                  s"$label: expected port in BindException message, got: ${err.getMessage}"
                )
              case other =>
                fail(s"$label: expected BindException, got $other")
            }
        }
      }
  }

  test("SEC-16: auth login and password endpoints enforce a tight 32 KiB body ceiling") {
    assertEquals(
      KuiServer.effectiveMaxRequestBodyBytes("/api/v1/auth/login", KuiServer.DefaultMaxRequestBodyBytes),
      KuiServer.AuthMaxRequestBodyBytes
    )
    assertEquals(
      KuiServer
        .effectiveMaxRequestBodyBytes("/kui/api/v1/auth/password?x=1", KuiServer.DefaultMaxRequestBodyBytes),
      KuiServer.AuthMaxRequestBodyBytes
    )
    assertEquals(
      KuiServer
        .effectiveMaxRequestBodyBytes("/api/v1/clusters/local/topics", KuiServer.DefaultMaxRequestBodyBytes),
      KuiServer.DefaultMaxRequestBodyBytes
    )
    assertEquals(
      KuiServer.effectiveMaxRequestBodyBytes("/api/v1/auth/login", 1024L),
      1024L
    )
  }

  private def syncThrowingLogger: StructuredLogger[IO] =
    new StructuredLogger[IO] {
      private def boom: IO[Unit] = throw new IllegalStateException("sync logger throw")
      def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String])(msg: => String): IO[Unit] = boom
      def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = boom
      def trace(msg: => String): IO[Unit] = boom
      def debug(msg: => String): IO[Unit] = boom
      def info(msg: => String): IO[Unit] = boom
      def warn(msg: => String): IO[Unit] = boom
      def error(msg: => String): IO[Unit] = boom
      def trace(t: Throwable)(msg: => String): IO[Unit] = boom
      def debug(t: Throwable)(msg: => String): IO[Unit] = boom
      def info(t: Throwable)(msg: => String): IO[Unit] = boom
      def warn(t: Throwable)(msg: => String): IO[Unit] = boom
      def error(t: Throwable)(msg: => String): IO[Unit] = boom
    }
}
