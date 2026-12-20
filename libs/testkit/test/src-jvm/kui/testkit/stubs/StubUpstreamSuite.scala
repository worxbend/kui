package kui.testkit.stubs

import scala.concurrent.duration.DurationInt

import cats.effect.testkit.TestControl
import io.circe.Json
import sttp.client4.*

import kui.testkit.KuiIOSuite

/** That the stub upstream really does what a resilience test will ask of it. */
final class StubUpstreamSuite extends KuiIOSuite {

  private val request = basicRequest.get(uri"http://upstream.internal/health")

  test("it answers with the configured body") {
    for {
      stub <- StubUpstream(UpstreamBehaviour.Ok(Json.obj("status" -> Json.fromString("up"))))
      response <- request.send(stub.backend)
    } yield {
      assertEquals(response.code.code, 200)
      assertEquals(response.body, Right("""{"status":"up"}"""))
    }
  }

  test("it can be switched to failing and back while a client is running") {
    for {
      stub <- StubUpstream(UpstreamBehaviour.Ok(Json.obj()))
      first <- request.send(stub.backend)
      _ <- stub.set(UpstreamBehaviour.Status(503, Json.obj()))
      down <- request.send(stub.backend)
      _ <- stub.set(UpstreamBehaviour.Ok(Json.obj()))
      back <- request.send(stub.backend)
    } yield {
      assertEquals(first.code.code, 200)
      assertEquals(down.code.code, 503)
      assertEquals(back.code.code, 200)
    }
  }

  test("a refused connection raises a ConnectException, the way a real socket does") {
    assert((new StubUpstream.ConnectionRefusedException).isInstanceOf[java.net.ConnectException])

    for {
      stub <- StubUpstream(UpstreamBehaviour.ConnectionRefused)
      result <- request.send(stub.backend).attempt
    } yield {
      val rootCause = result.left.toOption.map {
        case wrapped: SttpClientException.ConnectException => wrapped.getCause
        case other => other
      }
      assert(
        rootCause.exists(_.isInstanceOf[StubUpstream.ConnectionRefusedException]),
        s"expected a refused connection, got $result"
      )
      assert(
        rootCause.exists(_.isInstanceOf[java.net.ConnectException]),
        s"expected a ConnectException, got $result"
      )
    }
  }

  test("a slow upstream takes the exact simulated duration it was told to") {
    val program = for {
      stub <- StubUpstream(UpstreamBehaviour.Slow(50.millis, UpstreamBehaviour.Ok(Json.obj())))
      timed <- request.send(stub.backend).timed
    } yield timed

    TestControl.executeEmbed(program).map { (elapsed, response) =>
      assertEquals(elapsed, 50.millis)
      assertEquals(response.code.code, 200)
    }
  }

  test("every call is recorded with its outbound headers, which is how retries and headers are asserted") {
    for {
      stub <- StubUpstream(UpstreamBehaviour.Ok(Json.obj()))
      _ <- request.header("X-Kui-Correlation-Id", "corr-1").send(stub.backend)
      _ <- request
        .post(uri"http://upstream.internal/things")
        .header("X-Custom", "one", DuplicateHeaderBehavior.Add)
        .header("X-Custom", "two", DuplicateHeaderBehavior.Add)
        .body("{}")
        .send(stub.backend)
      seen <- stub.requests
      _ <- stub.reset
      none <- stub.requests
    } yield {
      assertEquals(seen.map(_.method), List("GET", "POST"))
      assertEquals(
        seen.map(_.uri),
        List("http://upstream.internal/health", "http://upstream.internal/things")
      )
      assertEquals(seen.head.header("x-kui-correlation-id"), Some("corr-1"))
      assertEquals(seen(1).header("X-CUSTOM"), Some("one"))
      assertEquals(seen(1).headerValues("x-custom"), List("one", "two"))
      assertEquals(seen(1).header("X-Missing"), None)
      assertEquals(none, Nil)

      // 3-arg source/binary compatibility
      val legacy = RecordedRequest("GET", "http://upstream.internal/health", "")
      assertEquals(legacy.headers, Nil)
      assertEquals(new RecordedRequest("GET", "http://upstream.internal/health", ""), legacy)
    }
  }
}
