package kui.http

import cats.effect.{IO, Ref, Resource}
import fs2.Stream
import munit.CatsEffectSuite

import kui.http.upstream.{CircuitBreaker, CircuitEvent, CircuitState}

/** Proves that `CircuitBreaker[F]` is implementable from outside package `kui.http.upstream`.
  *
  * Previously `CircuitBreaker.protect` delegated to an abstract `private[upstream] def protectClassified`,
  * making it impossible for any class, decorator or test double outside `kui.http.upstream` to implement the
  * public unsealed trait.
  */
final class CircuitBreakerExternalSuite extends CatsEffectSuite {

  final private class CountingExternalBreaker(
      invocations: Ref[IO, Int],
      failures: Ref[IO, Int]
  ) extends CircuitBreaker[IO] {
    def protect[A](call: IO[A])(succeeded: A => Boolean): IO[A] =
      invocations.update(_ + 1) *> call.flatTap { value =>
        if succeeded(value) then IO.unit else failures.update(_ + 1)
      }

    def state: IO[CircuitState] = IO.pure(CircuitState.Closed)
    def events: Stream[IO, CircuitEvent] = Stream.empty
    def subscribed: Resource[IO, Stream[IO, CircuitEvent]] = Resource.pure(Stream.empty)
  }

  test("an external CircuitBreaker implementation outside kui.http.upstream compiles and runs") {
    for {
      invocations <- Ref.of[IO, Int](0)
      failures <- Ref.of[IO, Int](0)
      breaker: CircuitBreaker[IO] = new CountingExternalBreaker(invocations, failures)
      ok <- breaker.protect(IO.pure(200))
      bad <- breaker.protect(IO.pure(503))(_ < 500)
      currentState <- breaker.state
      count <- invocations.get
      failed <- failures.get
    } yield {
      assertEquals(ok, 200)
      assertEquals(bad, 503)
      assertEquals(currentState, CircuitState.Closed)
      assertEquals(count, 2)
      assertEquals(failed, 1)
    }
  }
}
