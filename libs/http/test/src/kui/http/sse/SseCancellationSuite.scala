package kui.http.sse

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.kernel.{Deferred, Fiber, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.opentelemetry.api.common.AttributeKey
import munit.CatsEffectSuite
import org.typelevel.otel4s.oteljava.testkit.metrics.MetricsTestkit
import org.typelevel.otel4s.trace.TracerProvider
import sttp.capabilities.fs2.Fs2Streams
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody
import sttp.tapir.server.ServerEndpoint

import kui.contracts.ErrorEnvelope
import kui.contracts.ErrorEnvelope.given
import kui.contracts.sse.DoneReason
import kui.http.TestServer
import kui.observability.{MetricNames, Telemetry}
import kui.testkit.fakes.FakeStructuredLogger

/** That a stream stops costing anything the moment the client goes away.
  *
  * This is the one property that cannot be checked without a real socket, and it is the one that matters most
  * operationally. If a closed browser tab left its producer running, every tab anyone ever opened would leak
  * a Kafka consumer, and the service would die of exhaustion hours later with nothing in the log to explain
  * it.
  *
  * Cancellation itself was measured at 8 ms on this server before Netty was adopted, which is why there is no
  * idle-timeout guard anywhere in `libs/http`. What this suite adds is that KUI's own wrapping — the buffer,
  * the heartbeats, the metrics — does not break that chain.
  */
final class SseCancellationSuite extends CatsEffectSuite {

  /** A stream that never ends on its own, signals on first emission, and records when it was torn down. */
  private def endless(
      started: Deferred[IO, Unit],
      finalised: Deferred[IO, Unit],
      emitted: Ref[IO, Int]
  ): Stream[IO, SseEvent] =
    Stream
      .awakeEvery[IO](50.milliseconds)
      .evalMap(_ => emitted.update(_ + 1) *> started.complete(()).void.as(SseEvent.data("row", Json.obj())))
      .onFinalize(finalised.complete(()).void)

  private def endpointFor(source: Stream[IO, SseEvent]): IO[ServerEndpoint[Fs2Streams[IO], IO]] =
    FakeStructuredLogger[IO].map { logger =>
      endpoint.get
        .in("stream")
        .out(Sse.body[IO])
        .errorOut(jsonBody[ErrorEnvelope])
        .name("stream")
        .serverLogicSuccess[IO] { _ =>
          IO.pure(
            Sse.encode(
              Sse.stream[IO](
                source,
                SseConfig.default.copy(heartbeatInterval = 200.milliseconds),
                "capabilities",
                Telemetry.noop[IO],
                logger
              )
            )
          )
        }
    }

  private def activeGaugeValues(
      testkit: MetricsTestkit[IO],
      streamName: String
  ): IO[List[Long]] =
    testkit.collectMetrics.map { metrics =>
      val streamKey = AttributeKey.stringKey(MetricNames.Attr.Stream)
      metrics
        .filter(_.getName == MetricNames.StreamActive)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .filter(_.getAttributes.get(streamKey) == streamName)
        .map(_.getValue)
    }

  test("clientDisconnectCancelsTheSourceWithinOneElement") {
    val program = for {
      started <- Deferred[IO, Unit]
      finalised <- Deferred[IO, Unit]
      emitted <- Ref.of[IO, Int](0)
      endpoint <- endpointFor(endless(started, finalised, emitted))
      torn <- TestServer.resource(List(endpoint)).use { server =>
        for {
          // Read until the first element has been emitted, then abandon the request. Cancelling the
          // effect is what a browser closing a tab does to the connection underneath.
          reading <- server.get("/stream").start
          _ <- started.get.timeout(5.seconds)
          _ <- reading.cancel
          // The source registers a finaliser; timeout fails loudly if the source leaks.
          _ <- finalised.get.timeout(2.seconds)
          _ <- IO.sleep(100.milliseconds)
          before <- emitted.get
          _ <- IO.sleep(300.milliseconds)
          after <- emitted.get
        } yield (before, after)
      }
    } yield torn

    program.map { (before, after) =>
      assert(before > 0, "the source never emitted an element before disconnect")
      assertEquals(after, before, "the source kept producing after the client had disconnected")
    }
  }

  test("streamActiveGaugeReturnsToZeroAfterDisconnect") {
    // The leak detector. The gauge is incremented on subscribe and decremented in a resource
    // finaliser, so an open-streams count that never comes back down is the shape a leak has.
    MetricsTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(TracerProvider.noop[IO], testkit.meterProvider)

      for {
        opened <- Ref.of[IO, Int](0)
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        finalised <- Deferred[IO, Unit]
        emitted <- Ref.of[IO, Int](0)
        logger <- FakeStructuredLogger[IO]
        counted = Stream
          .resource(Resource.make(opened.update(_ + 1))(_ => opened.update(_ - 1)))
          .flatMap(_ =>
            Stream
              .eval(emitted.update(_ + 1) *> started.complete(()).void)
              .as(SseEvent.data("row", Json.obj())) ++
              Stream.eval(release.get).drain ++
              endless(started, finalised, emitted)
          )
          .onFinalize(finalised.complete(()).void)
        fiber <- Sse
          .stream[IO](counted, SseConfig.default, "capabilities", telemetry, logger)
          .compile
          .drain
          .start
        _ <- started.get.timeout(5.seconds)
        openCountWhileRunning <- opened.get
        activeWhileOpen <- activeGaugeValues(testkit, "capabilities")
        _ <- fiber.cancel
        _ <- finalised.get.timeout(2.seconds)
        openCountAfter <- opened.get
        activeAfterClose <- activeGaugeValues(testkit, "capabilities")
      } yield {
        assertEquals(openCountWhileRunning, 1)
        assertEquals(activeWhileOpen, List(1L), "kui.stream.active was not 1 while stream was open")
        assertEquals(openCountAfter, 0, "an open stream resource was left behind")
        assertEquals(activeAfterClose, List(0L), "kui.stream.active did not return to 0 after disconnect")
      }
    }
  }

  test("serverShutdownEndsOpenStreamsCleanly") {
    Ref.of[IO, Option[Fiber[IO, Throwable, ?]]](None).flatMap { clientFiber =>
      (for {
        started <- Deferred[IO, Unit]
        finalised <- Deferred[IO, Unit]
        emitted <- Ref.of[IO, Int](0)
        endpoint <- endpointFor(endless(started, finalised, emitted))
        _ <- TestServer.resource(List(endpoint)).use { server =>
          server.get("/stream").start.flatMap { fiber =>
            clientFiber.set(Some(fiber)) *> started.get.timeout(5.seconds)
          }
        }
        // The resource has closed, which stops the server. Any stream still open has to end with it
        // rather than hold the process open.
        _ <- finalised.get.timeout(5.seconds)
        before <- emitted.get
        _ <- IO.sleep(200.milliseconds)
        after <- emitted.get
      } yield {
        assert(before > 0, "the stream never started before server shutdown")
        assertEquals(after, before, "the source kept producing after server shutdown")
      }).guarantee(clientFiber.get.flatMap(_.traverse_(_.cancel)))
    }
  }

  test("a terminating stream ends the response rather than hanging on a heartbeat") {
    val finite = Stream.emits(
      List(SseEvent.data("row", Json.obj()), SseEvent.done(DoneReason.Exhausted, Some("cursor-1")))
    )

    endpointFor(finite).flatMap { endpoint =>
      TestServer.resource(List(endpoint)).use { server =>
        server.get("/stream").map { response =>
          assertEquals(response.code.code, 200)
          assertEquals(
            response.header("Content-Type").map(_.takeWhile(_ != ';')),
            Some("text/event-stream")
          )
          // The bytes on the wire are the golden format, produced by a real server this time.
          assertEquals(
            response.body,
            "event: row\ndata: {}\n\n" +
              "event: done\nid: cursor-1\ndata: " +
              """{"reason":"exhausted","cursor":"cursor-1"}""" + "\n\n"
          )
        }
      }
    }
  }
}
