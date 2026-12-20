package kui.http.upstream

import java.net.{InetAddress, InetSocketAddress, ServerSocket, Socket}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, TimeUnit, TimeoutException}

import scala.concurrent.duration.DurationInt

import cats.effect.std.Supervisor
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import com.sun.net.httpserver.HttpServer
import munit.Assertions
import sttp.capabilities.fs2.Fs2Streams
import sttp.client4.{asStreamAlwaysUnsafe, basicRequest}
import sttp.model.Uri

import kui.config.{HttpTlsConfig, UrlPolicy}
import kui.testkit.KuiIOSuite

final class TransportCancellationSuite extends KuiIOSuite {
  private given Assertions = this
  test("canceling before response headers closes the active socket, not just the waiting fiber") {
    listener.use { server =>
      for {
        received <- Deferred[IO, Unit]
        disconnected <- Deferred[IO, Int]
        _ <- peer(server, received, disconnected).background.use { _ =>
          HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { backend =>
            val uri = Uri.unsafeParse(s"http://127.0.0.1:${server.getLocalPort}/hang")
            for {
              fiber <- basicRequest.get(uri).send(backend).start
              _ <- received.get.timeout(5.seconds)
              _ <- fiber.cancel.timeout(5.seconds)
              eof <- disconnected.get.timeout(5.seconds)
            } yield assertEquals(eof, -1)
          }
        }
      } yield ()
    }
  }

  test("request readTimeout closes a socket stalled before headers") {
    listener.use { server =>
      for {
        received <- Deferred[IO, Unit]
        disconnected <- Deferred[IO, Int]
        _ <- peer(server, received, disconnected).background.use { _ =>
          HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { backend =>
            val uri = Uri.unsafeParse(s"http://127.0.0.1:${server.getLocalPort}/hang")
            for {
              result <- basicRequest.get(uri).readTimeout(200.millis).send(backend).attempt.timeout(2.seconds)
              eof <- disconnected.get.timeout(5.seconds)
            } yield {
              TransportAssertions.assertLeftCause[TimeoutException](
                result,
                "stalled read must fail with TimeoutException"
              )
              assertEquals(eof, -1)
            }
          }
        }
      } yield ()
    }
  }

  test("an unsafe FS2 body streams before EOF and canceling its consumer closes the socket") {
    listener.use { server =>
      for {
        received <- Deferred[IO, Unit]
        disconnected <- Deferred[IO, Int]
        firstByte <- Deferred[IO, Byte]
        _ <- peer(server, received, disconnected, streaming = true).background.use { _ =>
          HttpTls.resource[IO](HttpTlsConfig.Default, UrlPolicy.Dev).use { backend =>
            val uri = Uri.unsafeParse(s"http://127.0.0.1:${server.getLocalPort}/stream")
            for {
              response <- basicRequest.get(uri).response(asStreamAlwaysUnsafe(Fs2Streams[IO])).send(backend)
              fiber <- response.body.evalTap(byte => firstByte.complete(byte).void).compile.drain.start
              byte <- firstByte.get.timeout(5.seconds)
              _ <- IO(assertEquals(byte, 'x'.toByte))
              _ <- fiber.cancel.timeout(5.seconds)
              eof <- disconnected.get.timeout(5.seconds)
            } yield assertEquals(eof, -1)
          }
        }
      } yield ()
    }
  }

  test("supervisedAsync tracks and cancels all started fibers, not only the first") {
    Supervisor[IO](await = false).use { supervisor =>
      for {
        closed <- Deferred[IO, Unit]
        running <- Ref.of[IO, List[IO[Unit]]](Nil)
        owners <- Ref.of[IO, Int](0)
        adapterAsync = HttpTls.supervisedAsync[IO](supervisor, closed, running, owners)
        started1 <- Deferred[IO, Unit]
        started2 <- Deferred[IO, Unit]
        canceled1 <- Deferred[IO, Unit]
        canceled2 <- Deferred[IO, Unit]
        _ <- adapterAsync.start(
          started1.complete(()) *> IO.never[Unit].onCancel(canceled1.complete(()).void)
        )
        _ <- adapterAsync.start(
          started2.complete(()) *> IO.never[Unit].onCancel(canceled2.complete(()).void)
        )
        _ <- started1.get.timeout(2.seconds)
        _ <- started2.get.timeout(2.seconds)
        tracked <- running.get
        liveOwners <- owners.get
        _ <- tracked.traverse_(_.attempt.void)
        _ <- canceled1.get.timeout(2.seconds)
        _ <- canceled2.get.timeout(2.seconds)
        ownersAfter <- owners.get
      } yield {
        assertEquals(tracked.size, 2)
        assertEquals(liveOwners, 2)
        assertEquals(ownersAfter, 0)
      }
    }
  }

  test("supervisedAsync translates closed state and racing supervisor shutdown into TransportClosed") {
    for {
      closedResult <- Supervisor[IO](await = false).use { supervisor =>
        for {
          closed <- Deferred[IO, Unit]
          running <- Ref.of[IO, List[IO[Unit]]](Nil)
          owners <- Ref.of[IO, Int](0)
          _ <- closed.complete(())
          adapterAsync = HttpTls.supervisedAsync[IO](supervisor, closed, running, owners)
          outcome <- adapterAsync.start(IO.unit).attempt
        } yield outcome
      }
      allocated <- Supervisor[IO](await = false).allocated
      (supervisor, releaseSupervisor) = allocated
      _ <- releaseSupervisor
      openDeferred <- Deferred[IO, Unit]
      running <- Ref.of[IO, List[IO[Unit]]](Nil)
      owners <- Ref.of[IO, Int](0)
      racingAdapter = HttpTls.supervisedAsync[IO](supervisor, openDeferred, running, owners)
      racingResult <- racingAdapter.start(IO.unit).attempt
    } yield {
      assertEquals(closedResult.left.toOption, Some(HttpTls.TransportClosed()))
      assertEquals(racingResult.left.toOption, Some(HttpTls.TransportClosed()))
    }
  }

  test("canceling a request stalled in DNS resolution interrupts the lookup and releases its pool slot") {
    val dnsEntered = new CountDownLatch(1)
    val releaseDns = new CountDownLatch(1)
    val interrupted = new AtomicBoolean(false)

    val httpServer = Resource
      .make(IO.blocking {
        val srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
        val _ = srv.createContext(
          "/probe",
          exchange => {
            exchange.getResponseHeaders.set("Connection", "close")
            exchange.sendResponseHeaders(200, -1)
            exchange.close()
          }
        )
        srv.start()
        srv
      })(srv => IO.blocking(srv.stop(0)))
      .map(_.getAddress.getPort)

    httpServer.use { port =>
      HttpTls
        .resourceWithResolver[IO](
          HttpTlsConfig.Default,
          UrlPolicy.Dev,
          host =>
            if host == "stalled.invalid" then {
              dnsEntered.countDown()
              try {
                val _ = releaseDns.await(5, TimeUnit.SECONDS)
              } catch {
                case _: InterruptedException =>
                  interrupted.set(true)
                  Thread.currentThread().interrupt()
              }
              Array(InetAddress.getByName("127.0.0.1"))
            } else {
              Array(InetAddress.getByName("127.0.0.1"))
            },
          HttpTls.Capacity(finite = 1, streaming = 1, queuedPerPool = 0)
        )
        .use { backend =>
          for {
            fiber <- basicRequest
              .get(Uri.unsafeParse(s"http://stalled.invalid:$port/probe"))
              .send(backend)
              .start
            entered <- IO.blocking(dnsEntered.await(5, TimeUnit.SECONDS))
            _ <- IO(assert(entered, "stalled DNS lookup never started"))
            _ <- fiber.cancel.timeout(2.seconds).guarantee(IO.delay(releaseDns.countDown()))
            followUp <- basicRequest
              .get(Uri.unsafeParse(s"http://fast.invalid:$port/probe"))
              .send(backend)
              .timeout(2.seconds)
          } yield {
            assert(interrupted.get(), "canceling during blocking DNS lookup must interrupt the resolver")
            assertEquals(followUp.code.code, 200)
          }
        }
    }
  }

  private def peer(
      server: ServerSocket,
      received: Deferred[IO, Unit],
      disconnected: Deferred[IO, Int],
      streaming: Boolean = false
  ): IO[Unit] =
    Resource
      .makeFull[IO, Socket](poll => poll(closingOnCancel(server.accept())(server.close())))(socket =>
        IO.blocking(socket.close())
      )
      .use { socket =>
        closingOnCancel {
          readHeaders(socket)
          if streaming then {
            socket.getOutputStream.write(
              "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n"
                .getBytes(StandardCharsets.US_ASCII)
            )
            socket.getOutputStream.flush()
          }
        }(socket.close()) *> received
          .complete(())
          .void *> closingOnCancel(socket.getInputStream.read())(socket.close())
          .flatMap(disconnected.complete)
          .void
      }

  /** `IO.blocking` ignores cancellation, so closing the socket is what unblocks it. Without this, a body that
    * fails before the client connects leaves `accept()` blocked forever and `background` cleanup hangs,
    * turning the five-second failure into an opaque suite timeout.
    */
  private def closingOnCancel[A](thunk: => A)(close: => Unit): IO[A] =
    IO.blocking(thunk).cancelable(IO.blocking(close))

  private def readHeaders(socket: Socket): Unit = {
    val input = socket.getInputStream
    val bytes = new java.io.ByteArrayOutputStream()
    Iterator
      .continually(input.read())
      .takeWhile(_ >= 0)
      .takeWhile { byte =>
        bytes.write(byte)
        !bytes.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n")
      }
      .foreach(_ => ())
  }

  private def listener: Resource[IO, ServerSocket] =
    Resource.make(IO.blocking(new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))))(server =>
      IO.blocking(server.close())
    )
}
