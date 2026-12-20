package kui.http.upstream

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import sttp.model.Method

/** When a failed call may be tried again, and how long to wait first.
  *
  * `UpstreamClientSuite` drives the policy through a real client and pins the two rules that decide *whether*
  * to retry. What it never passes is a `random` outside `[0, 1]`, so `backoff`'s clamp — the line that keeps
  * the wait inside the interval the caller was promised — was executed by nothing: made
  * `val fraction = random`, `libs.http.test` and the eight other `libs` suites stayed at 835 of 835.
  *
  * The clamp's reachability is honest to state: `backoff`'s default argument is `math.random()`, which is
  * already in range, so the only caller that can violate it today is a suite. That is exactly why it is worth
  * a case rather than a deletion — the parameter exists so that a *future* caller can supply the randomness,
  * and a guard nothing checks is one edit from being wrong on the day one does.
  */
final class RetryPolicySuite extends ScalaCheckSuite {

  private val base: FiniteDuration = 100.milliseconds

  private val genAttempt: Gen[Int] =
    Gen.oneOf(
      Gen.const(Int.MinValue),
      Gen.const(Int.MaxValue),
      Gen.chooseNum(-10, 20)
    )

  private val genBase: Gen[FiniteDuration] =
    Gen.oneOf(
      Gen.const((-10).seconds),
      Gen.const((-1).nanosecond),
      Gen.const(0.nanoseconds),
      Gen.chooseNum(1L, 60_000_000_000L).map(FiniteDuration(_, java.util.concurrent.TimeUnit.NANOSECONDS)),
      Gen.const(FiniteDuration(Long.MaxValue, java.util.concurrent.TimeUnit.NANOSECONDS))
    )

  private val genRandom: Gen[Double] =
    Gen.oneOf(
      Gen.const(Double.NaN),
      Gen.const(Double.NegativeInfinity),
      Gen.const(Double.PositiveInfinity),
      Gen.const(-1.0),
      Gen.const(0.0),
      Gen.const(1.0),
      Gen.const(2.5),
      Gen.chooseNum(-2.0, 2.0)
    )

  private val genNonNaNRandom: Gen[Double] =
    genRandom.suchThat(!_.isNaN)

  test("a wait is never longer than the interval it was drawn from, whatever the source of randomness") {
    // Full jitter is "uniformly from [0, base * 2^attempt]". A source that answered 1.4 would put the
    // wait 40% beyond the ceiling the caller sized its timeout against; one that answered -0.5 would
    // produce a negative duration, which sleeps for no time at all and turns the backoff into a
    // hot loop against an upstream that has just fallen over — the failure jitter exists to prevent.
    assertEquals(RetryPolicy.backoff(1, base, random = 1.4), 200.milliseconds)
    assertEquals(RetryPolicy.backoff(1, base, random = -0.5), 0.milliseconds)
    assert(RetryPolicy.backoff(1, base, random = 1.4) <= 200.milliseconds)
    assert(RetryPolicy.backoff(1, base, random = -0.5) >= 0.milliseconds)
  }

  test("a negative base duration clamps to zero instead of producing a negative backoff") {
    assertEquals(RetryPolicy.backoff(0, (-100).milliseconds, random = 1.0), 0.nanoseconds)
    assertEquals(RetryPolicy.backoff(3, (-5).seconds, random = 0.5), 0.nanoseconds)
  }

  test("the interval stops growing, so a long-lived client cannot wait for minutes") {
    // Eight doublings of a 100 ms base is already 25 seconds, which is longer than any call KUI makes
    // is allowed to take, and the absolute cap is thirty.
    assert(RetryPolicy.backoff(50, base, random = 1.0) <= 30.seconds)
    assertEquals(RetryPolicy.backoff(8, base, random = 1.0), RetryPolicy.backoff(40, base, random = 1.0))
  }

  test("a negative attempt is the first wait rather than a shorter one") {
    assertEquals(RetryPolicy.backoff(-3, base, random = 1.0), base)
  }

  property("backoff is always bounded within [0ns, 30s] across arbitrary attempt, base, and random inputs") {
    forAll(genAttempt, genBase, genRandom) { (attempt, baseDuration, random) =>
      val wait = RetryPolicy.backoff(attempt, baseDuration, random)
      assert(
        wait >= 0.nanoseconds,
        s"negative wait $wait for attempt=$attempt base=$baseDuration random=$random"
      )
      assert(
        wait <= 30.seconds,
        s"excessive wait $wait for attempt=$attempt base=$baseDuration random=$random"
      )
    }
  }

  property("backoff is monotonically non-decreasing in attempt, base, and non-NaN random") {
    forAll(genAttempt, genAttempt, genBase, genBase, genNonNaNRandom, genNonNaNRandom) {
      (a1, a2, b1, b2, r1, r2) =>
        val loA = math.min(a1, a2)
        val hiA = math.max(a1, a2)
        val loB = if b1 <= b2 then b1 else b2
        val hiB = if b1 <= b2 then b2 else b1
        val loR = math.min(r1, r2)
        val hiR = math.max(r1, r2)

        assert(RetryPolicy.backoff(loA, loB, loR) <= RetryPolicy.backoff(hiA, loB, loR))
        assert(RetryPolicy.backoff(loA, loB, loR) <= RetryPolicy.backoff(loA, hiB, loR))
        assert(RetryPolicy.backoff(loA, loB, loR) <= RetryPolicy.backoff(loA, loB, hiR))
    }
  }

  test("only a method that can be repeated safely is retried") {
    // A GET that failed may or may not have reached the upstream and repeating it changes nothing;
    // a POST that failed may have created something.
    assert(RetryPolicy.isIdempotent(Method.GET))
    assert(RetryPolicy.isIdempotent(Method.HEAD))
    assert(!RetryPolicy.isIdempotent(Method.POST))
    assert(!RetryPolicy.isIdempotent(Method.DELETE))
  }

  test("a status is retried only when the caller named it, and only for a repeatable method") {
    val retryable = Set(409)

    assert(RetryPolicy.shouldRetry(Method.GET, Right(409), retryable))
    // A 500 that arrived is a decision the upstream made, and repeating the call repeats it.
    assert(!RetryPolicy.shouldRetry(Method.GET, Right(500), retryable))
    assert(!RetryPolicy.shouldRetry(Method.POST, Right(409), retryable))
  }

  test("a connection-level failure is retried for a repeatable method and never for a POST") {
    val failure = Left(new java.net.ConnectException("refused"))

    assert(RetryPolicy.shouldRetry(Method.GET, failure, Set.empty))
    assert(!RetryPolicy.shouldRetry(Method.POST, failure, Set.empty))
  }
}
