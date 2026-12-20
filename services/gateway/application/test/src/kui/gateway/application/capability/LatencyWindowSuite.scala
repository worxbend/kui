package kui.gateway.application.capability

import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}

import org.scalacheck.{Gen, Prop}

import kui.testkit.KuiSuite

/** That "this service is answering slowly" is measured rather than guessed. */
final class LatencyWindowSuite extends KuiSuite {

  private def windowOf(samples: List[FiniteDuration], size: Int = 50): LatencyWindow =
    samples.foldLeft(LatencyWindow.empty(size))(_.record(_))

  test("p95IsNoneBeforeAnySample") {
    // "Not measured" must not read as "fast", or a service nobody could reach would look healthy.
    assertEquals(LatencyWindow.empty().p95, None)
  }

  test("p95OfAKnownDistribution") {
    // Ninety-nine fast calls and one slow one. The mean would be about 100 ms and would say nothing;
    // the p95 says 100 ms, and the p99 finds the outlier.
    val samples = List.fill(99)(10.millis) ++ List(8.seconds)
    val window = windowOf(samples, size = 100)

    assertEquals(window.p95, Some(10.millis))
    assertEquals(window.percentile(100), Some(8.seconds))
  }

  test("p95OfAUniformDistribution") {
    val window = windowOf((1 to 100).map(_.millis).toList, size = 100)
    assertEquals(window.p95, Some(95.millis))
  }

  test("aSingleSampleIsItsOwnP95") {
    assertEquals(windowOf(List(42.millis)).p95, Some(42.millis))
  }

  test("theWindowForgetsWhatIsNoLongerRecent") {
    // A service that was slow and is now fast must stop being reported as slow, or the sidebar would
    // carry a warning about an incident that ended.
    val window = windowOf(List.fill(10)(9.seconds) ++ List.fill(50)(5.millis))
    assertEquals(window.p95, Some(5.millis))
  }

  test("theNearestRankIsRoundedUpWhenTheWindowDoesNotDivideEvenly") {
    // W13-A1: every distribution above has a sample count that 95% divides exactly — 1, 50 after the
    // window forgets, 100 — so `math.ceil` and `math.floor` pick the same sample and replacing one with
    // the other left all 803 cases green. Ten samples is the smallest window where the two disagree: 95%
    // of ten is 9.5, and the nearest rank is the tenth sample, not the ninth. Rounding down would report
    // this service's p95 as 10ms while one call in ten takes eight seconds.
    val window = windowOf(List.fill(9)(10.millis) ++ List(8.seconds), size = 10)

    assertEquals(window.p95, Some(8.seconds))
    assertEquals(window.percentile(90), Some(10.millis))
  }

  private val samples: Gen[List[FiniteDuration]] =
    Gen.listOf(Gen.chooseNum(0L, 30000L).map(_.millis))

  property("theWindowNeverExceedsItsSize") {
    Prop.forAll(samples, Gen.chooseNum(1, 20)) { (values, size) =>
      windowOf(values, size).count <= size
    }
  }

  property("p95IsAlwaysASampleThatWasActuallyObserved") {
    // Nearest-rank, not interpolated: an operator reading "p95 = 240ms" should be able to find a call
    // that took 240 ms, rather than a number no request ever produced.
    Prop.forAll(samples) { values =>
      val window = windowOf(values)
      window.p95.forall(window.values.contains)
    }
  }

  property("p95IsAtLeastTheMedianAndAtMostTheSlowest") {
    Prop.forAll(samples.suchThat(_.nonEmpty)) { values =>
      val window = windowOf(values)
      (window.p95, window.percentile(50)) match {
        case (Some(p95), Some(median)) => p95 >= median && p95 <= window.values.max
        case _ => false
      }
    }
  }

  private val windowGen: Gen[LatencyWindow] =
    for {
      size <- Gen.chooseNum(1, 20)
      values <- samples
    } yield windowOf(values, size)

  property("equalityIsReflexiveAndHashCodeIsConsistent") {
    Prop.forAll(windowGen) { window =>
      window == window && window.hashCode() == window.hashCode()
    }
  }

  property("identicallyPopulatedWindowsAreEqualAndShareHashCode") {
    Prop.forAll(samples, Gen.chooseNum(1, 20)) { (values, size) =>
      val left = windowOf(values, size)
      val right = windowOf(values, size)
      left == right && right == left && left.hashCode() == right.hashCode()
    }
  }

  property("equalityIsSymmetricAndTransitive") {
    Prop.forAll(samples, Gen.chooseNum(1, 20)) { (values, size) =>
      val a = windowOf(values, size)
      val b = windowOf(values, size)
      val c = windowOf(values, size)
      (a == b) == (b == a) && (!(a == b && b == c) || a == c)
    }
  }

  test("windowsWithDifferentSizeOrSamplesAreNotEqual") {
    val base = windowOf(List(10.millis, 20.millis), size = 5)
    val sameUnit = windowOf(List(1000.millis), size = 5)
    val equivalentUnit = windowOf(List(1.second), size = 5)
    val differentSize = windowOf(List(10.millis, 20.millis), size = 6)
    val differentSamples = windowOf(List(10.millis, 25.millis), size = 5)
    val differentOrder = windowOf(List(20.millis, 10.millis), size = 5)

    assertEquals(sameUnit, equivalentUnit)
    assertEquals(sameUnit.hashCode(), equivalentUnit.hashCode())
    assertNotEquals(base, differentSize)
    assertNotEquals(base, differentSamples)
    assertNotEquals(base, differentOrder)
    assert(!base.equals("not a window"))
    assert(base.toString.contains("LatencyWindow"))
  }
}
