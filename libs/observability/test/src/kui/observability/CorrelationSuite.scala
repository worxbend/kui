package kui.observability

import cats.effect.IO
import cats.syntax.all.*
import munit.CatsEffectSuite
import org.typelevel.otel4s.oteljava.testkit.trace.TracesTestkit
import org.typelevel.otel4s.trace.{KuiTestFailingTracer, Tracer}

/** That the id which ties a response to its logs and its trace is always present, always usable in a header,
  * and points at the trace whenever there is one.
  */
final class CorrelationSuite extends CatsEffectSuite {

  test("the header name is the one every service and the browser agree on") {
    assertEquals(Correlation.HeaderName, "X-Kui-Correlation-Id")
  }

  test("outside a span a random id is generated, and it is a valid CorrelationId") {
    Correlation.newRandom[IO].replicateA(100).map { ids =>
      assertEquals(ids.distinct.size, 100, "the generator repeated itself")
      ids.foreach { id =>
        assertEquals(id.value.length, 16)
        assert(id.value.forall(ch => "0123456789abcdef".contains(ch)), id.value)
        assertEquals(Correlation.accept(id.value), Some(id))
      }
    }
  }

  test("concurrent random ids are unique 16-character lowercase hex strings") {
    Correlation.newRandom[IO].parReplicateA(200).map { ids =>
      assertEquals(ids.distinct.size, 200)
      assert(ids.forall(id => id.value.length == 16 && id.value.forall("0123456789abcdef".contains)))
    }
  }

  test("inside a span the id is the span id, so the two can be pasted into each other") {
    TracesTestkit.inMemory[IO]().use { testkit =>
      testkit.tracerProvider.get("kui.test").flatMap { tracer =>
        given Tracer[IO] = tracer

        tracer
          .span("request")
          .use(span => Correlation.fromSpanOrRandom[IO].map(_ -> span.context.spanIdHex))
          .map((correlationId, spanId) => assertEquals(correlationId.value, spanId))
      }
    }
  }

  test("outside a span fromSpanOrRandom still produces an id") {
    given Tracer[IO] = Tracer.noop[IO]

    Correlation.fromSpanOrRandom[IO].map(id => assertEquals(id.value.length, 16))
  }

  test("a caller-supplied id is accepted only when it is safe to echo") {
    assertEquals(Correlation.accept("abc-123").map(_.value), Some("abc-123"))
    // A header value reaches a response header and a log line. An unchecked one is how a newline,
    // or 4 KB of someone else's choosing, gets into a log file.
    assertEquals(Correlation.accept("abc\n123"), None)
    assertEquals(Correlation.accept(""), None)
    assertEquals(Correlation.accept("x" * 65), None)
  }

  test("fromSpanOrRandom falls back to a random id when Tracer fails, throws, or yields an unsafe span id") {
    val badTracers: List[(String, Tracer[IO])] = List(
      "currentSpanOrNoop async error" -> KuiTestFailingTracer.failingCurrentSpan(() =>
        IO.raiseError(new IllegalStateException("tracer failed"))
      ),
      "currentSpanOrNoop sync throw" -> KuiTestFailingTracer.failingCurrentSpan(() =>
        throw new IllegalStateException("tracer threw")
      ),
      "span.context sync throw" -> KuiTestFailingTracer.failingCurrentSpan(() =>
        IO.pure(
          KuiTestFailingTracer.failingSpan(onContext = () => throw new IllegalStateException("context threw"))
        )
      ),
      "oversized spanIdHex (> 64 chars)" -> KuiTestFailingTracer.failingCurrentSpan(() =>
        IO.pure(
          KuiTestFailingTracer.failingSpan(onContext =
            () =>
              KuiTestFailingTracer.customSpanContext(
                "4bf92f3577b34da6a3ce929d0e0e4736",
                "ab" * 33,
                valid = true
              )
          )
        )
      ),
      "empty spanIdHex" -> KuiTestFailingTracer.failingCurrentSpan(() =>
        IO.pure(
          KuiTestFailingTracer.failingSpan(onContext =
            () =>
              KuiTestFailingTracer.customSpanContext(
                "4bf92f3577b34da6a3ce929d0e0e4736",
                "",
                valid = true
              )
          )
        )
      )
    )

    badTracers.traverse_ { case (label, badTracer) =>
      given Tracer[IO] = badTracer
      Correlation.fromSpanOrRandom[IO].map { id =>
        assertEquals(id.value.length, 16, clue = label)
        assert(id.value.forall("0123456789abcdef".contains), s"$label: ${id.value}")
        assertEquals(Correlation.accept(id.value), Some(id), clue = label)
      }
    }
  }
}
