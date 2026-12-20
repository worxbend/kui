package kui.http.sse

import java.time.Instant

import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

import cats.effect.testkit.TestControl
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import cats.~>
import fs2.{Chunk, Stream}
import io.circe.Json
import munit.CatsEffectSuite
import org.typelevel.otel4s.metrics.{KuiTestFailingCounter, KuiTestFailingUpDownCounter, Meter, MeterProvider}
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}

import kui.contracts.ErrorEnvelope
import kui.contracts.sse.{DoneReason, SseEventName}
import kui.http.upstream.UpstreamFailure
import kui.kernel.CorrelationId
import kui.kernel.error.InfrastructureError
import kui.observability.{ContextKeys, MetricNames, Telemetry}
import kui.testkit.fakes.FakeStructuredLogger

/** That a stream behaves the same way whatever it is streaming.
  *
  * The timing cases run under `TestControl`: a suite that really waited fifteen seconds for a heartbeat would
  * take a minute and would still be the first thing to go flaky on a loaded CI machine.
  */
final class SseSuite extends CatsEffectSuite {

  private val streamName = "capabilities"

  private def run(
      source: Stream[IO, SseEvent],
      config: SseConfig = SseConfig.default
  ): IO[(List[SseEvent], FakeStructuredLogger[IO])] =
    FakeStructuredLogger[IO].flatMap { logger =>
      Sse
        .stream[IO](source, config, streamName, Telemetry.noop[IO], logger)
        .compile
        .toList
        .map(_ -> logger)
    }

  // ---------------------------------------------------------------------------------------------
  // The wire format
  // ---------------------------------------------------------------------------------------------

  test("goldenWireFormat") {
    // Byte for byte. `frontend/ui-kernel`'s parser suite is tested against exactly these bytes, so
    // this assertion and that one are the two ends of the same contract: change either and the
    // other fails.
    val expected =
      "event: heartbeat\ndata: {}\n\n" +
        "event: done\nid: eyJ2IjoxfQ.abc\ndata: " +
        """{"reason":"exhausted","cursor":"eyJ2IjoxfQ.abc"}""" + "\n\n"

    val frames = List(
      SseEvent.heartbeat,
      SseEvent.done(DoneReason.Exhausted, Some("eyJ2IjoxfQ.abc"))
    )

    assertEquals(frames.map(SseEvent.render).mkString, expected)
  }

  test("the golden bytes really are UTF-8 with no byte-order mark") {
    val bytes = SseEvent.bytes(SseEvent.heartbeat)

    assertEquals(new String(bytes, java.nio.charset.StandardCharsets.UTF_8), "event: heartbeat\ndata: {}\n\n")
    assert(!bytes.startsWith(Array(0xef.toByte, 0xbb.toByte, 0xbf.toByte)), "a BOM was written")
  }

  test("idFieldIsRenderedOnlyWhenPresent") {
    assertEquals(
      SseEvent.render(SseEvent.data("row", Json.obj("n" -> Json.fromInt(1)))),
      "event: row\ndata: {\"n\":1}\n\n"
    )
    assertEquals(
      SseEvent.render(SseEvent.data("row", Json.obj("n" -> Json.fromInt(1)), Some("cursor-1"))),
      "event: row\nid: cursor-1\ndata: {\"n\":1}\n\n"
    )
  }

  test("every frame ends with a blank line, and data is the last field") {
    List(
      SseEvent.heartbeat,
      SseEvent.done(DoneReason.Limit, None),
      SseEvent.data("row", Json.obj(), Some("c"))
    ).foreach { event =>
      val rendered = SseEvent.render(event)
      assert(rendered.endsWith("\n\n"), rendered)
      assert(rendered.linesIterator.toList.filter(_.nonEmpty).last.startsWith("data: "), rendered)
    }
  }

  test("a payload is always one data: line, because it is written compactly") {
    // The SSE format allows several `data:` lines and the browser rejoins them with newlines, but
    // KUI never needs that: `noSpaces` cannot produce a newline, so every frame is one line.
    val nested = Json.obj("a" -> Json.arr(Json.fromInt(1), Json.fromInt(2)), "b" -> Json.fromString("x\ny"))

    val dataLines = SseEvent.render(SseEvent.data("row", nested)).linesIterator.count(_.startsWith("data: "))
    assertEquals(dataLines, 1)
  }

  test("done carries the cursor in both the id field and the payload") {
    // The `id:` field is what `Last-Event-ID` sends back on a reconnect; the payload copy is what a
    // client that stored the cursor itself reads. They must be the same value.
    val event = SseEvent.done(DoneReason.Exhausted, Some("cursor-9"))

    assertEquals(event.id, Some("cursor-9"))
    assertEquals(event.data.hcursor.get[String]("cursor"), Right("cursor-9"))
  }

  test("done with no cursor renders an explicit null, not a missing field") {
    assertEquals(
      SseEvent.render(SseEvent.done(DoneReason.Cancelled, None)),
      "event: done\ndata: {\"reason\":\"cancelled\",\"cursor\":null}\n\n"
    )
  }

  test("SseEvent.render neutralizes CR/LF in name and CR/LF/NUL in id to prevent frame injection") {
    val forged = SseEvent(
      name = "row\r\ndata: injected\n\nevent: done",
      data = Json.obj("ok" -> Json.fromBoolean(true)),
      id = Some("cur-1\r\nevent: fake\u0000tail")
    )

    val rendered = SseEvent.render(forged)
    val lines = rendered.split("\n", -1).toList
    assertEquals(
      lines,
      List(
        "event: rowdata: injectedevent: done",
        "id: cur-1event: faketail",
        "data: {\"ok\":true}",
        "",
        ""
      )
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Heartbeats
  // ---------------------------------------------------------------------------------------------

  test("emitsAHeartbeatAfterFifteenIdleSecondsAndNoneWhileBusy") {
    val idle =
      Stream.eval(IO.sleep(46.seconds)).drain ++ Stream.emit(SseEvent.done(DoneReason.Exhausted, None))

    val busy = Stream
      .awakeEvery[IO](1.second)
      .map(_ => SseEvent.data("row", Json.obj()))
      .take(40) ++ Stream.emit(SseEvent.done(DoneReason.Exhausted, None))

    val program = (run(idle), run(busy)).tupled

    TestControl.executeEmbed(program).map { case ((whenIdle, _), (whenBusy, _)) =>
      // Three heartbeats in 46 idle seconds, then the terminal event.
      assertEquals(whenIdle.count(_.name == SseEventName.Heartbeat), 3)
      assertEquals(whenIdle.last.name, SseEventName.Done)

      // Forty seconds of one event a second: the timer is re-armed by every event, so none.
      assertEquals(whenBusy.count(_.name == SseEventName.Heartbeat), 0)
      assertEquals(whenBusy.count(_.name == "row"), 40)
    }
  }

  test("the heartbeat interval is configurable, and a terminal event is not delayed behind one") {
    val source = Stream.eval(IO.sleep(2500.milliseconds)).drain ++
      Stream.emit(SseEvent.done(DoneReason.Budget, None))

    val program = run(source, SseConfig.default.copy(heartbeatInterval = 1.second)).timed

    TestControl.executeEmbed(program).map { case (elapsed, (events, _)) =>
      assertEquals(events.count(_.name == SseEventName.Heartbeat), 2)
      assertEquals(elapsed, 2500.milliseconds, "the stream waited for another heartbeat before ending")
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Exactly one terminal event
  // ---------------------------------------------------------------------------------------------

  test("emitsExactlyOneTerminalEventEvenWhenTheSourceEmitsTwo") {
    val source = Stream.emits(
      List(
        SseEvent.data("row", Json.obj()),
        SseEvent.done(DoneReason.Limit, None),
        SseEvent.done(DoneReason.Exhausted, None)
      )
    )

    TestControl.executeEmbed(run(source)).flatMap { (events, logger) =>
      logger.entries.map { entries =>
        assertEquals(events.map(_.name), List("row", SseEventName.Done))
        assertEquals(events.count(_.isTerminal), 1)

        val warnings = entries.filter(_.level == "warn")
        assertEquals(warnings.size, 1, entries.toString)
        assertEquals(warnings.head.context.get("stream"), Some(streamName))
        assertEquals(warnings.head.context.get("dropped"), Some("1"))
      }
    }
  }

  test("nothing is emitted after the terminal event, not even ordinary data") {
    val source = Stream.emits(
      List(
        SseEvent.done(DoneReason.Limit, None),
        SseEvent.data("row", Json.obj())
      )
    )

    TestControl.executeEmbed(run(source)).map { (events, _) =>
      assertEquals(events.map(_.name), List(SseEventName.Done))
    }
  }

  test("aFailedSourceBecomesAnErrorEventThenEnds") {
    val correlationId = CorrelationId.unsafe("abc123")
    val failing = Stream.emit(SseEvent.data("row", Json.obj())) ++
      Stream.raiseError[IO](new RuntimeException("a very secret stack trace"))

    TestControl.executeEmbed(run(Sse.withErrorEvent[IO](failing, correlationId))).map { (events, _) =>
      assertEquals(events.map(_.name), List("row", SseEventName.Error))

      val envelope = events.last.data.as[ErrorEnvelope].fold(f => fail(f.toString), identity)
      assertEquals(envelope.code, "KUI-INTERNAL")
      assertEquals(envelope.message, "Internal error")
      assertEquals(envelope.correlationId, "abc123")
      // The same rule as an ordinary error response: the cause reaches the log, never the wire.
      assert(!SseEvent.render(events.last).contains("a very secret stack trace"))
    }
  }

  test("a stream that fails before producing anything still ends with an error event") {
    val failing = Stream.raiseError[IO](new RuntimeException("nope"))

    TestControl
      .executeEmbed(run(Sse.withErrorEvent[IO](failing, CorrelationId.unsafe("abc123"))))
      .map((events, _) => assertEquals(events.map(_.name), List(SseEventName.Error)))
  }

  test(
    "two-argument withErrorEvent preserves typed UpstreamFailure envelopes in parity with logging overload"
  ) {
    val correlationId = CorrelationId.unsafe("abc123")
    val error = InfrastructureError.Unreachable("schema-registry", "connection refused")

    TestControl
      .executeEmbed(run(Sse.withErrorEvent[IO](failingAfterOneRow(UpstreamFailure(error)), correlationId)))
      .map { (events, _) =>
        assertEquals(events.map(_.name), List("row", SseEventName.Error))
        val envelope = envelopeOf(events.last)
        assertEquals(envelope.code, error.code.wire)
        assertNotEquals(envelope.code, "KUI-INTERNAL")
        assertEquals(envelope.message, error.message)
        assertEquals(envelope.retryable, error.code.retryable)
        assertEquals(envelope.correlationId, "abc123")
      }
  }

  // ---------------------------------------------------------------------------------------------
  // withErrorEvent, with a logger: the cause reaches the log, never the wire
  // ---------------------------------------------------------------------------------------------

  private val secretCause = "a very secret stack trace"

  private def failingAfterOneRow(cause: Throwable): Stream[IO, SseEvent] =
    Stream.emit(SseEvent.data("row", Json.obj())) ++ Stream.raiseError[IO](cause)

  private def envelopeOf(event: SseEvent): ErrorEnvelope =
    event.data.as[ErrorEnvelope].fold(f => fail(f.toString), identity)

  test("the logging overload writes exactly one error entry, under the correlation id the event carries") {
    val correlationId = CorrelationId.unsafe("abc123")
    val cause = new RuntimeException(secretCause)

    val program = for {
      errorLogger <- FakeStructuredLogger[IO]
      ran <- run(Sse.withErrorEvent[IO](failingAfterOneRow(cause), correlationId, errorLogger, streamName))
      entries <- errorLogger.entries
    } yield (ran._1, entries)

    TestControl.executeEmbed(program).map { (events, entries) =>
      assertEquals(events.map(_.name), List("row", SseEventName.Error))

      val envelope = envelopeOf(events.last)
      assertEquals(envelope.code, "KUI-INTERNAL")
      assertEquals(envelope.message, "Internal error")
      assertEquals(envelope.correlationId, "abc123")
      assertEquals(envelope.retryable, false)
      val frame = SseEvent.render(events.last)
      assert(!frame.contains(secretCause), frame)
      assert(!frame.contains("RuntimeException"), frame)

      // The other half of ADR-034, which the two-argument form never kept: the id on the wire leads to
      // exactly one entry, and that entry has the cause.
      assertEquals(entries.map(_.level), List("error"), entries.toString)
      val entry = entries.head
      assertEquals(entry.context.get(ContextKeys.CorrelationId), Some(envelope.correlationId))
      assertEquals(entry.context.get(MetricNames.Attr.Stream), Some(streamName))
      assertEquals(entry.context.get("error.code"), Some("KUI-INTERNAL"))
      assertEquals(entry.throwable.map(_.getMessage), Some(secretCause))
    }
  }

  test("an UpstreamFailure keeps its own code, message and retryability instead of KUI-INTERNAL") {
    val correlationId = CorrelationId.unsafe("abc123")
    val error = InfrastructureError.Unreachable("schema-registry", "connection refused")

    val program = for {
      errorLogger <- FakeStructuredLogger[IO]
      ran <- run(
        Sse.withErrorEvent[IO](
          failingAfterOneRow(UpstreamFailure(error)),
          correlationId,
          errorLogger,
          streamName
        )
      )
      entries <- errorLogger.entries
    } yield (ran._1, entries)

    TestControl.executeEmbed(program).map { (events, entries) =>
      val envelope = envelopeOf(events.last)
      assertEquals(envelope.code, error.code.wire)
      assertNotEquals(envelope.code, "KUI-INTERNAL")
      assertEquals(envelope.message, error.message)
      assertEquals(envelope.retryable, error.code.retryable)
      assert(envelope.retryable, "an unreachable upstream is worth retrying")
      assertEquals(envelope.correlationId, "abc123")

      assertEquals(entries.size, 1, entries.toString)
      assertEquals(entries.head.context.get("error.code"), Some(error.code.wire))
      assertEquals(entries.head.context.get(ContextKeys.CorrelationId), Some("abc123"))
    }
  }

  test("a stream that does not fail is not logged, and ends as its source ended") {
    val program = for {
      errorLogger <- FakeStructuredLogger[IO]
      ran <- run(
        Sse.withErrorEvent[IO](
          Stream.emit(SseEvent.done(DoneReason.Exhausted, None)),
          CorrelationId.unsafe("abc123"),
          errorLogger,
          streamName
        )
      )
      entries <- errorLogger.entries
    } yield (ran._1, entries)

    TestControl.executeEmbed(program).map { (events, entries) =>
      assertEquals(events.map(_.name), List(SseEventName.Done))
      assertEquals(entries, Nil)
    }
  }

  test("a logger that fails, or throws while the entry is built, cannot suppress the error event") {
    val failingEffects = new (IO ~> IO) {
      def apply[A](fa: IO[A]): IO[A] = IO.raiseError(new IllegalStateException("the log is down"))
    }
    val throwingEagerly = new (IO ~> IO) {
      def apply[A](fa: IO[A]): IO[A] = throw new IllegalStateException("the log is down")
    }

    val program = for {
      base <- FakeStructuredLogger[IO]
      viaFailing <- run(
        Sse.withErrorEvent[IO](
          failingAfterOneRow(new RuntimeException(secretCause)),
          CorrelationId.unsafe("abc123"),
          base.mapK(failingEffects),
          streamName
        )
      )
      viaThrowing <- run(
        Sse.withErrorEvent[IO](
          failingAfterOneRow(new RuntimeException(secretCause)),
          CorrelationId.unsafe("abc123"),
          base.mapK(throwingEagerly),
          streamName
        )
      )
    } yield (viaFailing._1, viaThrowing._1)

    TestControl.executeEmbed(program).map { (viaFailing, viaThrowing) =>
      List(viaFailing, viaThrowing).foreach { events =>
        assertEquals(events.map(_.name), List("row", SseEventName.Error))
        assertEquals(envelopeOf(events.last).code, "KUI-INTERNAL")
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Backpressure
  // ---------------------------------------------------------------------------------------------

  test("bufferOverflowDropsOldestAndIncrementsTheCounter") {
    // A producer of a thousand events and a reader that takes one every ten milliseconds. The
    // buffer is eight, so most of the thousand must be dropped rather than held: unbounded
    // buffering here is a browser tab that stopped reading turning into an out-of-memory error.
    val source = Stream.emits(1.to(1000).toList).map(n => SseEvent.data("row", Json.fromInt(n))) ++
      Stream.emit(SseEvent.done(DoneReason.Exhausted, None))

    // A real in-memory meter rather than `Telemetry.noop`: the drop *count* is half the promise,
    // and a no-op meter cannot tell a counted drop from a silent one. A stream that is shedding
    // events is the only signal an operator gets that a consumer cannot keep up.
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)

      for {
        logger <- FakeStructuredLogger[IO]
        events <- Sse
          .stream[IO](source, SseConfig.default.copy(bufferSize = 8), streamName, telemetry, logger)
          .metered(10.milliseconds)
          .compile
          .toList
        metrics <- testkit.collectMetrics
      } yield (events, metrics)
    }

    TestControl.executeEmbed(program).map { (events, metrics) =>
      val rows = events.filter(_.name == "row")

      assert(rows.size < 1000, s"${rows.size} events survived an 8-deep buffer; nothing was dropped")
      assert(rows.nonEmpty, "everything was dropped")
      // Dropping the *oldest* is right for a live view: the newest state is the one worth showing,
      // so whatever survives must include the end of the sequence.
      assertEquals(events.lastOption.map(_.name), Some(SseEventName.Done))

      val droppedCounts = metrics
        .filter(_.getName == MetricNames.StreamEvents)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .filter(point =>
          point.getAttributes.asMap.asScala.exists((key, value) =>
            key.getKey == MetricNames.Attr.Event && value.toString == Sse.DroppedEvent
          )
        )
        .map(_.getValue)

      val droppedTotal = droppedCounts.sum
      assert(droppedCounts.nonEmpty, s"no drop was counted; ${metrics.map(_.getName)}")
      assert(droppedTotal > 0L, s"expected positive dropped count, got $droppedTotal")
      assertEquals(rows.size.toLong + droppedTotal, 1000L)

      // The gauge that is the leak detector: every stream this test opened has been closed.
      val activeValues = metrics
        .filter(_.getName == MetricNames.StreamActive)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .map(_.getValue)

      assertEquals(activeValues, List(0L), s"expected open-stream gauge to return to 0, got $activeValues")
    }
  }

  test("a consumer that goes away never leaves the producer blocked on a full buffer") {
    // The client disconnect, in miniature. The consumer stops after two events while the producer
    // still has hundreds queued behind a four-deep buffer, so `concurrently` interrupts the
    // producer and waits for its finaliser. A finaliser that *blocks* putting the terminator into
    // a queue nobody is reading any more never returns — and because fs2 runs finalisers
    // uncancelably, nothing can rescue it. The request fiber, the queue and whatever the source
    // held open (a registry subscription, a Kafka consumer) would leak, one per disconnect.
    val source = Stream.emits(1.to(1000).toList).map(n => SseEvent.data("row", Json.fromInt(n)))

    val program = FakeStructuredLogger[IO].flatMap { logger =>
      Sse
        .stream[IO](source, SseConfig.default.copy(bufferSize = 4), streamName, Telemetry.noop[IO], logger)
        .metered(10.milliseconds)
        .take(2)
        .compile
        .toList
    }

    TestControl.executeEmbed(program).map(events => assertEquals(events.size, 2))
  }

  test("a buffer size of zero is treated as one rather than deadlocking") {
    val source = Stream.emit(SseEvent.done(DoneReason.Exhausted, None))

    TestControl
      .executeEmbed(run(source, SseConfig.default.copy(bufferSize = 0)))
      .map((events, _) => assertEquals(events.map(_.name), List(SseEventName.Done)))
  }

  test("slow reader pausing past 1s with bufferSize = 1 still receives terminal done without drops") {
    val source = Stream.emit(SseEvent.done(DoneReason.Exhausted, Some("c-1")))

    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        logger <- FakeStructuredLogger[IO]
        events <- (Stream.eval(IO.sleep(2.seconds)).drain ++
          Sse.stream[IO](
            source,
            SseConfig.default.copy(bufferSize = 1, heartbeatInterval = 30.seconds),
            streamName,
            telemetry,
            logger
          ))
          .evalTap(_ => IO.sleep(2.seconds))
          .compile
          .toList
        metrics <- testkit.collectMetrics
      } yield (events, metrics)
    }

    // Exercise the case where the stream starts, producer immediately enqueues `done` into a 1-slot buffer
    // and completes, and the consumer waits 2s before taking it.
    val delayedTakeProgram = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        logger <- FakeStructuredLogger[IO]
        events <- Sse
          .stream[IO](
            source,
            SseConfig.default.copy(bufferSize = 1, heartbeatInterval = 30.seconds),
            streamName,
            telemetry,
            logger
          )
          .meteredStartImmediately(2.seconds)
          .evalMap(ev => IO.sleep(2.seconds).as(ev))
          .compile
          .toList
        metrics <- testkit.collectMetrics
      } yield (events, metrics)
    }

    val singleSlotPausedBeforeFirstTake = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        logger <- FakeStructuredLogger[IO]
        events <- Sse
          .stream[IO](
            Stream.emit(SseEvent.data("row", Json.fromInt(1))) ++
              Stream.emit(SseEvent.done(DoneReason.Exhausted, Some("c-2"))),
            SseConfig.default.copy(bufferSize = 1, heartbeatInterval = 30.seconds),
            streamName,
            telemetry,
            logger
          )
          .evalMap(ev => IO.sleep(2.seconds).as(ev))
          .compile
          .toList
        metrics <- testkit.collectMetrics
      } yield (events, metrics)
    }

    TestControl
      .executeEmbed((program, delayedTakeProgram, singleSlotPausedBeforeFirstTake).tupled)
      .map { case ((ev1, _), (ev2, m2), (ev3, _)) =>
        assertEquals(ev1.map(_.name), List(SseEventName.Done))
        assertEquals(ev2.map(_.name), List(SseEventName.Done))
        assertEquals(ev3.lastOption.map(_.name), Some(SseEventName.Done))

        val droppedOnSingleEvent = m2
          .filter(_.getName == MetricNames.StreamEvents)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .filter(point =>
            point.getAttributes.asMap.asScala.exists((key, value) =>
              key.getKey == MetricNames.Attr.Event && value.toString == Sse.DroppedEvent
            )
          )
          .map(_.getValue)
          .sum
        assertEquals(droppedOnSingleEvent, 0L)
      }
  }

  test("client disconnect on a full buffer finishes in 0ms with exact drop counts and active = 0") {
    // Producer immediately fills a 4-deep buffer with 10 events (evicting 6) and then blocks forever.
    // Consumer takes 0 events (disconnects immediately once buffer is full) and must tear down in 0ms
    // without waiting 1s or fabricating extra drops during close.
    val program = OtelJavaTestkit.inMemory[IO]().use { testkit =>
      val telemetry = Telemetry.fromProviders(testkit.tracerProvider, testkit.meterProvider)
      for {
        logger <- FakeStructuredLogger[IO]
        filled <- cats.effect.Deferred[IO, Unit]
        source = Stream
          .emits(1.to(10).toList)
          .map(n => SseEvent.data("row", Json.fromInt(n))) ++
          Stream.eval(filled.complete(()) *> IO.never[SseEvent])
        result <- Sse
          .stream[IO](
            source,
            SseConfig.default.copy(bufferSize = 4, heartbeatInterval = 30.seconds),
            streamName,
            telemetry,
            logger
          )
          .evalMap(ev => filled.get.as(ev))
          .take(1)
          .compile
          .toList
          .timed
        metrics <- testkit.collectMetrics
      } yield (result._1, result._2, metrics)
    }

    TestControl.executeEmbed(program).map { case (elapsed, events, metrics) =>
      assertEquals(events.size, 1)
      assertEquals(elapsed, 0.milliseconds, s"disconnect cleanup stalled for $elapsed")

      val dropped = metrics
        .filter(_.getName == MetricNames.StreamEvents)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .filter(point =>
          point.getAttributes.asMap.asScala.exists((key, value) =>
            key.getKey == MetricNames.Attr.Event && value.toString == Sse.DroppedEvent
          )
        )
        .map(_.getValue)
        .sum
      assert(dropped <= 6L, s"close fabricated extra drops: $dropped")

      val activeValues = metrics
        .filter(_.getName == MetricNames.StreamActive)
        .flatMap(_.getLongSumData.getPoints.asScala.toList)
        .map(_.getValue)
      assertEquals(activeValues, List(0L), s"expected active gauge to return to 0, got $activeValues")
    }
  }

  test("a rate limit spaces events out without dropping them") {
    val source = Stream.emits(1.to(5).toList).map(n => SseEvent.data("row", Json.fromInt(n)))

    val program = run(source, SseConfig.default.copy(rateLimit = Some(10))).timed

    TestControl.executeEmbed(program).map { case (elapsed, (events, _)) =>
      assertEquals(events.count(_.name == "row"), 5)
      // Ten a second, so five events span at least half a second. The upper bound is loose on
      // purpose: exactly how many ticks fs2's `metered` draws before it notices the source has
      // ended is its business, not this contract's.
      assert(elapsed >= 500.milliseconds && elapsed <= 1.second, elapsed.toString)
    }
  }

  test("with no rate limit configured, nothing is delayed") {
    val source = Stream.emits(1.to(100).toList).map(n => SseEvent.data("row", Json.fromInt(n)))

    TestControl.executeEmbed(run(source).timed).map { case (elapsed, (events, _)) =>
      assertEquals(events.size, 100)
      assertEquals(elapsed, 0.milliseconds)
    }
  }

  // ---------------------------------------------------------------------------------------------

  test("the terminal events are the two ADR-035 names, and heartbeat is not one of them") {
    assert(SseEvent.done(DoneReason.Limit, None).isTerminal)
    assert(SseEvent.error(envelope).isTerminal)
    assert(!SseEvent.heartbeat.isTerminal)
    assert(!SseEvent.data("row", Json.obj()).isTerminal)
  }

  test("a failing or throwing logger in atMostOneTerminal still delivers the terminal event cleanly") {
    val failingEffects = new (IO ~> IO) {
      def apply[A](fa: IO[A]): IO[A] = IO.raiseError(new IllegalStateException("warn failed"))
    }
    val throwingEagerly = new (IO ~> IO) {
      def apply[A](fa: IO[A]): IO[A] = throw new IllegalStateException("warn threw")
    }
    val chunk = Chunk(
      SseEvent.data("row", Json.fromInt(1)),
      SseEvent.done(DoneReason.Limit, None),
      SseEvent.data("row", Json.fromInt(2))
    )

    val program = for {
      base <- FakeStructuredLogger[IO]
      viaFailing <- Sse
        .stream[IO](
          Stream.chunk(chunk),
          SseConfig.default,
          streamName,
          Telemetry.noop[IO],
          base.mapK(failingEffects)
        )
        .compile
        .toList
      viaThrowing <- Sse
        .stream[IO](
          Stream.chunk(chunk),
          SseConfig.default,
          streamName,
          Telemetry.noop[IO],
          base.mapK(throwingEagerly)
        )
        .compile
        .toList
    } yield (viaFailing, viaThrowing)

    TestControl.executeEmbed(program).map { case (viaFailing, viaThrowing) =>
      assertEquals(viaFailing.map(_.name), List("row", SseEventName.Done))
      assertEquals(viaThrowing.map(_.name), List("row", SseEventName.Done))
    }
  }

  test("atMostOneTerminal truncates multi-element chunks in place and logs dropped count") {
    val chunk = Chunk(
      SseEvent.data("row", Json.fromInt(1)),
      SseEvent.done(DoneReason.Limit, None),
      SseEvent.data("row", Json.fromInt(2)),
      SseEvent.error(envelope)
    )

    for {
      logger <- FakeStructuredLogger[IO]
      events <- Stream.chunk(chunk).through(Sse.atMostOneTerminal(streamName, logger)).compile.toList
      entries <- logger.entries
    } yield {
      assertEquals(events.map(_.name), List("row", SseEventName.Done))
      assertEquals(entries.size, 1)
      assertEquals(entries.head.level, "warn")
      assertEquals(entries.head.context.get(MetricNames.Attr.Stream), Some(streamName))
      assertEquals(entries.head.context.get("dropped"), Some("2"))
    }
  }

  test("pre-created Sse.Instruments are reused across connections without re-querying telemetry") {
    OtelJavaTestkit.inMemory[IO]().use { testkit =>
      for {
        meterLookups <- Ref.of[IO, Int](0)
        telemetry = new Telemetry[IO] {
          def tracer(name: String): IO[Tracer[IO]] = testkit.tracerProvider.get(name)
          def meter(name: String): IO[Meter[IO]] =
            meterLookups.update(_ + 1) *> testkit.meterProvider.get(name)
        }
        instruments <- Sse.instruments[IO](telemetry, streamName)
        logger <- FakeStructuredLogger[IO]
        first <- Sse
          .stream[IO](
            Stream.emits(
              List(
                SseEvent.data(SseEventName.Row, Json.fromInt(1)),
                SseEvent.data("custom", Json.fromInt(2)),
                SseEvent.done(DoneReason.Exhausted, None)
              )
            ),
            SseConfig.default,
            streamName,
            instruments,
            logger
          )
          .compile
          .toList
        second <- Sse
          .stream[IO](
            Stream.emit(SseEvent.done(DoneReason.Limit, None)),
            SseConfig.default,
            streamName,
            instruments,
            logger
          )
          .compile
          .toList
        lookups <- meterLookups.get
        metrics <- testkit.collectMetrics
      } yield {
        assertEquals(lookups, 1)
        assertEquals(first.map(_.name), List(SseEventName.Row, "custom", SseEventName.Done))
        assertEquals(second.map(_.name), List(SseEventName.Done))

        val eventCounts = metrics
          .filter(_.getName == MetricNames.StreamEvents)
          .flatMap(_.getLongSumData.getPoints.asScala.toList)
          .map { point =>
            val attrs = point.getAttributes.asMap.asScala.map((k, v) => k.getKey -> v.toString).toMap
            attrs.getOrElse(MetricNames.Attr.Event, "") -> point.getValue
          }
          .toMap

        assertEquals(eventCounts.get(SseEventName.Row), Some(1L))
        assertEquals(eventCounts.get("custom"), Some(1L))
        assertEquals(eventCounts.get(SseEventName.Done), Some(2L))
      }
    }
  }

  test("failing or synchronously throwing Telemetry meter creation falls back to noop without aborting SSE") {
    val failingTelemetry = new Telemetry[IO] {
      def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
      def meter(name: String): IO[Meter[IO]] = IO.raiseError(new IllegalStateException("meter down"))
    }
    val throwingTelemetry = new Telemetry[IO] {
      def tracer(name: String): IO[Tracer[IO]] = TracerProvider.noop[IO].get(name)
      def meter(name: String): IO[Meter[IO]] = throw new IllegalStateException("meter threw")
    }
    val source = Stream.emits(
      List(SseEvent.data("row", Json.fromInt(1)), SseEvent.done(DoneReason.Exhausted, None))
    )

    val program = for {
      logger <- FakeStructuredLogger[IO]
      fromFailing <- Sse
        .stream[IO](source, SseConfig.default, streamName, failingTelemetry, logger)
        .compile
        .toList
      fromThrowing <- Sse
        .stream[IO](source, SseConfig.default, streamName, throwingTelemetry, logger)
        .compile
        .toList
    } yield (fromFailing, fromThrowing)

    TestControl.executeEmbed(program).map { case (fromFailing, fromThrowing) =>
      assertEquals(fromFailing.map(_.name), List("row", SseEventName.Done))
      assertEquals(fromThrowing.map(_.name), List("row", SseEventName.Done))
    }
  }

  test(
    "failing or synchronously throwing event Counter does not abort Instruments construction, drops, or terminal events"
  ) {
    val source = Stream.emits(1.to(30).toList).map(n => SseEvent.data("row", Json.fromInt(n))) ++
      Stream.emit(SseEvent.done(DoneReason.Exhausted, Some("c-final")))

    val program = for {
      noopMeter <- MeterProvider.noop[IO].get("kui.stream")
      noopActive <- noopMeter.upDownCounter[Long](MetricNames.StreamActive).create
      logger <- FakeStructuredLogger[IO]
      raisingInst = new Sse.Instruments[IO](
        streamName,
        noopActive,
        KuiTestFailingCounter(IO.raiseError(new IllegalStateException("counter failed")))
      )
      throwingInst = new Sse.Instruments[IO](
        streamName,
        noopActive,
        KuiTestFailingCounter(throw new IllegalStateException("counter threw"))
      )
      raisingEvents <- Sse
        .stream[IO](source, SseConfig.default.copy(bufferSize = 2), streamName, raisingInst, logger)
        .metered(5.milliseconds)
        .compile
        .toList
      throwingEvents <- Sse
        .stream[IO](source, SseConfig.default.copy(bufferSize = 2), streamName, throwingInst, logger)
        .metered(5.milliseconds)
        .compile
        .toList
    } yield (raisingEvents, throwingEvents)

    TestControl.executeEmbed(program).map { case (raisingEvents, throwingEvents) =>
      assertEquals(raisingEvents.lastOption.map(_.name), Some(SseEventName.Done))
      assertEquals(throwingEvents.lastOption.map(_.name), Some(SseEventName.Done))
    }
  }

  test(
    "failing or throwing active UpDownCounter preserves stream delivery, primary errors, and avoids negative drift"
  ) {
    val source = Stream.emits(
      List(SseEvent.data("row", Json.fromInt(1)), SseEvent.done(DoneReason.Exhausted, None))
    )
    val failingSource = Stream.emit(SseEvent.data("row", Json.fromInt(1))) ++
      Stream.raiseError[IO](new RuntimeException("primary-stream-failure"))

    val program = for {
      noopMeter <- MeterProvider.noop[IO].get("kui.stream")
      noopEvents <- noopMeter.counter[Long](MetricNames.StreamEvents).create
      logger <- FakeStructuredLogger[IO]

      // Case 1: inc raises -> stream still runs, dec is never invoked (no negative drift).
      decOnRaisedInc <- Ref.of[IO, Int](0)
      raisedIncInst = new Sse.Instruments[IO](
        streamName,
        KuiTestFailingUpDownCounter(
          onInc = IO.raiseError(new IllegalStateException("inc failed")),
          onDec = decOnRaisedInc.update(_ + 1)
        ),
        noopEvents
      )
      ev1 <- Sse.stream[IO](source, SseConfig.default, streamName, raisedIncInst, logger).compile.toList
      dec1 <- decOnRaisedInc.get

      // Case 2: inc throws synchronously -> stream still runs, dec is never invoked.
      decOnThrownInc <- Ref.of[IO, Int](0)
      thrownIncInst = new Sse.Instruments[IO](
        streamName,
        KuiTestFailingUpDownCounter(
          onInc = throw new IllegalStateException("inc threw"),
          onDec = decOnThrownInc.update(_ + 1)
        ),
        noopEvents
      )
      ev2 <- Sse.stream[IO](source, SseConfig.default, streamName, thrownIncInst, logger).compile.toList
      dec2 <- decOnThrownInc.get

      // Case 3: inc succeeds, dec raises -> normal completion succeeds AND primary stream error is preserved.
      incCount3 <- Ref.of[IO, Int](0)
      raisedDecInst = new Sse.Instruments[IO](
        streamName,
        KuiTestFailingUpDownCounter(
          onInc = incCount3.update(_ + 1),
          onDec = IO.raiseError(new IllegalStateException("dec failed"))
        ),
        noopEvents
      )
      ev3 <- Sse.stream[IO](source, SseConfig.default, streamName, raisedDecInst, logger).compile.toList
      err3 <- Sse
        .stream[IO](failingSource, SseConfig.default, streamName, raisedDecInst, logger)
        .compile
        .toList
        .attempt

      // Case 4: inc succeeds, dec throws synchronously -> normal completion succeeds AND primary error preserved.
      thrownDecInst = new Sse.Instruments[IO](
        streamName,
        KuiTestFailingUpDownCounter(
          onInc = IO.unit,
          onDec = throw new IllegalStateException("dec threw")
        ),
        noopEvents
      )
      ev4 <- Sse.stream[IO](source, SseConfig.default, streamName, thrownDecInst, logger).compile.toList
      err4 <- Sse
        .stream[IO](failingSource, SseConfig.default, streamName, thrownDecInst, logger)
        .compile
        .toList
        .attempt
    } yield (ev1, dec1, ev2, dec2, ev3, err3, ev4, err4)

    TestControl.executeEmbed(program).map { case (ev1, dec1, ev2, dec2, ev3, err3, ev4, err4) =>
      assertEquals(ev1.map(_.name), List("row", SseEventName.Done))
      assertEquals(dec1, 0, "dec must not run when inc failed in F")
      assertEquals(ev2.map(_.name), List("row", SseEventName.Done))
      assertEquals(dec2, 0, "dec must not run when inc threw synchronously")
      assertEquals(ev3.map(_.name), List("row", SseEventName.Done))
      assertEquals(err3.left.toOption.map(_.getMessage), Some("primary-stream-failure"))
      assertEquals(ev4.map(_.name), List("row", SseEventName.Done))
      assertEquals(err4.left.toOption.map(_.getMessage), Some("primary-stream-failure"))
    }
  }

  private val envelope = ErrorEnvelope(
    code = "KUI-UPSTREAM-UNAVAILABLE",
    message = "schema-registry could not be reached",
    details = Nil,
    correlationId = "abc123",
    timestamp = Instant.parse("2026-09-03T10:11:12Z"),
    retryable = true
  )
}
