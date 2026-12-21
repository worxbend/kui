package kui.metrics.domain

import java.time.Instant

import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}

/** The bucket fold, which is the one place in this service where a wrong answer reaches a screen without
  * anything failing.
  *
  * Every case here is a picture somebody would otherwise believe: a gap drawn as a quiet hour, a measured
  * quiet hour drawn as a gap, an axis that shifts between two polls, or a spike that stands for five minutes
  * because it happened to be the last sample in them.
  */
final class ThroughputSeriesSuite extends ScalaCheckSuite {

  private val step = ThroughputRange.Last24Hours.step.toSeconds

  /** An instant on a bucket boundary, so a test that means "the start of a bucket" says so. */
  private def at(secondsFromEpoch: Long): Instant = Instant.ofEpochSecond(secondsFromEpoch)

  private def sample(at: Instant, bytesIn: Double): ThroughputSample =
    ThroughputSample(at, Some(bytesIn), Some(bytesIn * 2), Some(bytesIn / 10))

  /** A scrape that carried the two byte rates and no record rate — an exporter whitelist that named
    * `BytesInPerSec` and `BytesOutPerSec` and nothing else, which is what a deployment usually configures.
    */
  private def bytesOnly(at: Instant, bytesIn: Double): ThroughputSample =
    ThroughputSample(at, Some(bytesIn), Some(bytesIn * 2), None)

  private val genRange: Gen[ThroughputRange] = Gen.oneOf(ThroughputRange.All)

  private val genEpochSecond: Gen[Long] = Gen.chooseNum(1_000_000_000L, 2_000_000_000L)

  private val genDoubleWithNonFinite: Gen[Double] =
    Gen.frequency(
      6 -> Gen.chooseNum(-1e6d, 1e6d),
      1 -> Gen.const(0.0d),
      1 -> Gen.const(Double.NaN),
      1 -> Gen.const(Double.PositiveInfinity),
      1 -> Gen.const(Double.NegativeInfinity),
      1 -> Gen.oneOf(Double.MaxValue, -Double.MaxValue, Double.MinPositiveValue)
    )

  test("a non-finite rate is not averaged into its bucket") {
    val endingAt = at(step * 100)
    val bucketStart = at(step * 99)
    val series = ThroughputSeries.over(
      ThroughputRange.Last24Hours,
      endingAt,
      List(
        ThroughputSample(bucketStart, Some(Double.NaN), Some(Double.PositiveInfinity), None),
        ThroughputSample(bucketStart.plusSeconds(10), Some(4.0), Some(Double.NaN), None),
        ThroughputSample(bucketStart.plusSeconds(20), Some(8.0), Some(Double.NegativeInfinity), None)
      )
    )

    val bucket = series.buckets.find(_.startingAt == bucketStart)
    assertEquals(bucket.flatMap(_.bytesInPerSecond), Some(6.0))
    assertEquals(bucket.flatMap(_.bytesOutPerSecond), None)
  }

  test("a mean of readings near Double.MaxValue does not overflow to Infinity") {
    assertEquals(Bucketing.mean(List(1e308, 1e308)), Some(1e308))
    assertEquals(Bucketing.mean(List(Double.NaN, Double.PositiveInfinity)), None)
    assertEquals(Bucketing.mean(List(Double.NaN, 2.0, 4.0)), Some(3.0))
    assertEquals(Bucketing.mean(Nil), None)

    val bucketStart = at(step * 100)
    val overflowSamples = List(
      ThroughputSample(bucketStart, Some(1e308), None, Some(Double.NaN)),
      ThroughputSample(
        bucketStart.plusSeconds(10),
        Some(1e308),
        Some(Double.PositiveInfinity),
        Some(Double.NaN)
      ),
      ThroughputSample(bucketStart.plusSeconds(20), None, Some(Double.NaN), None)
    )
    assertEquals(Bucketing.meanOf(overflowSamples)(_.bytesInPerSecond), Some(1e308))
    assertEquals(Bucketing.meanOf(overflowSamples)(_.bytesOutPerSecond), None)
    assertEquals(Bucketing.meanOf(overflowSamples)(_.recordsPerSecond), None)

    val series = ThroughputSeries.over(ThroughputRange.Last24Hours, bucketStart, overflowSamples)
    assertEquals(series.buckets.last.bytesInPerSecond, Some(1e308))
    assertEquals(series.buckets.last.bytesOutPerSecond, None)
    assertEquals(series.buckets.last.recordsPerSecond, None)
  }

  property("Bucketing.meanOf and Bucketing.worstOf match reference flatMap folds") {
    val genOptDouble: Gen[Option[Double]] =
      Gen.frequency(1 -> Gen.const(None), 4 -> genDoubleWithNonFinite.map(Some(_)))
    val genList: Gen[List[Option[Double]]] =
      Gen.listOfN(15, genOptDouble).flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))

    Prop.forAll(genList) { values =>
      assertEquals(Bucketing.meanOf(values)(identity), Bucketing.mean(values.flatten))
      assertEquals(Bucketing.worstOf(values)(identity), Bucketing.worst(values.flatten))
    }
  }

  test("a bucket nothing was sampled in is absent, not zero") {
    val endingAt = at(step * 100)
    val series = ThroughputSeries.over(ThroughputRange.Last24Hours, endingAt, Nil)

    assertEquals(series.buckets.size, ThroughputRange.Last24Hours.bucketCount)
    assert(series.buckets.forall(_.isAbsent))
    assert(series.buckets.forall(_.bytesInPerSecond.isEmpty))
  }

  test("a bucket whose samples were zero is a measured zero, which is a different fact") {
    val endingAt = at(step * 100)
    val series = ThroughputSeries.over(
      ThroughputRange.Last24Hours,
      endingAt,
      List(sample(at(step * 100), 0.0))
    )

    val last = series.buckets.last
    assertEquals(last.bytesInPerSecond, Some(0.0))
    // The distinction the whole type exists for: this bucket is *not* absent, and a chart must draw a bar
    // of height zero here rather than a break in the line.
    assert(!last.isAbsent)
  }

  test("a rate the exporter never published is absent while the rates it did publish are measured") {
    // The failure this rules out is the opposite of the usual one: refusing the whole bucket because a
    // third rate nobody asked for was missing. The Traffic screen draws bytes in and bytes out, and an
    // exporter whitelist that publishes only those two is an ordinary configuration.
    val bucketStart = at(step * 100)
    val series =
      ThroughputSeries.over(ThroughputRange.Last24Hours, bucketStart, List(bytesOnly(bucketStart, 10.0)))

    val last = series.buckets.last
    assertEquals(last.bytesInPerSecond, Some(10.0))
    assertEquals(last.bytesOutPerSecond, Some(20.0))
    assertEquals(last.recordsPerSecond, None)
    assert(!last.isAbsent)
  }

  test("a rate is averaged over the samples that carried it, not over the samples in the bucket") {
    // An exporter that starts publishing a family halfway through a step must not have its first reading
    // halved by the samples that predate it. `10.0` and nothing is `10.0`, never `5.0`.
    val bucketStart = at(step * 100)
    val series = ThroughputSeries.over(
      ThroughputRange.Last24Hours,
      bucketStart,
      List(bytesOnly(bucketStart, 4.0), sample(bucketStart.plusSeconds(60), 10.0))
    )

    assertEquals(series.buckets.last.recordsPerSecond, Some(1.0))
    assertEquals(series.buckets.last.bytesInPerSecond, Some(7.0))
  }

  test("the boundaries are floored to the step, so two polls a minute apart agree") {
    val onBoundary = ThroughputSeries.over(ThroughputRange.Last24Hours, at(step * 100), Nil)
    val aMinuteLater = ThroughputSeries.over(ThroughputRange.Last24Hours, at(step * 100 + 60), Nil)

    assertEquals(onBoundary.from, aMinuteLater.from)
    assertEquals(onBoundary.to, aMinuteLater.to)
    assertEquals(onBoundary.buckets.map(_.startingAt), aMinuteLater.buckets.map(_.startingAt))
  }

  test("samples in one bucket are averaged, so one spike does not stand for the whole step") {
    val bucketStart = at(step * 100)
    val series = ThroughputSeries.over(
      ThroughputRange.Last24Hours,
      bucketStart,
      List(sample(bucketStart, 10.0), sample(bucketStart.plusSeconds(60), 30.0))
    )

    assertEquals(series.buckets.last.bytesInPerSecond, Some(20.0))
  }

  test("a sample older than the window is dropped rather than folded into the first bucket") {
    val endingAt = at(step * 1000)
    val tooOld = endingAt.minusSeconds(ThroughputRange.Last24Hours.window.toSeconds + step)
    val series = ThroughputSeries.over(ThroughputRange.Last24Hours, endingAt, List(sample(tooOld, 99.0)))

    assert(series.buckets.forall(_.isAbsent))
  }

  test("the axis covers exactly the range, whatever was sampled") {
    val series = ThroughputSeries.absent(ThroughputRange.Last7Days, at(step * 1000))

    assertEquals(
      series.to.getEpochSecond - series.from.getEpochSecond,
      ThroughputRange.Last7Days.window.toSeconds
    )
    assertEquals(series.buckets.size, ThroughputRange.Last7Days.bucketCount)
  }

  test("an unrecognised range is refused, never defaulted to the shortest window") {
    assertEquals(ThroughputRange.fromWire("24h"), Some(ThroughputRange.Last24Hours))
    assertEquals(ThroughputRange.fromWire(" 7D "), Some(ThroughputRange.Last7Days))
    // The failure this rules out: a chart the caller labelled "90 days", drawn from one day of samples.
    assertEquals(ThroughputRange.fromWire("90d"), None)
  }

  test("every range's step divides its window, so the bucket count is exact") {
    ThroughputRange.All.foreach { range =>
      assertEquals(
        range.window.toSeconds % range.step.toSeconds,
        0L,
        s"${range.wire}'s step does not divide its window"
      )
      assert(range.bucketCount > 0)
    }
  }

  property("Bucketing.floorTo is idempotent, aligned to stepSeconds, and brackets the input instant") {
    Prop.forAll(genEpochSecond, Gen.chooseNum(0, 999_999_999), Gen.oneOf(60L, 300L, 1800L, 3600L)) {
      (epochSec, nanos, stepSec) =>
        val instant = Instant.ofEpochSecond(epochSec, nanos.toLong)
        val floored = Bucketing.floorTo(instant, stepSec)

        assertEquals(Bucketing.floorTo(floored, stepSec), floored)
        assertEquals(Math.floorMod(floored.getEpochSecond, stepSec), 0L)
        assertEquals(floored.getNano, 0)
        assert(!floored.isAfter(instant))
        assert(instant.isBefore(floored.plusSeconds(stepSec)))
    }
  }

  property("Bucketing.mean ignores non-finite values and stays finite within [min, max]") {
    val genBoundedFinite: Gen[List[Double]] =
      Gen.listOfN(12, Gen.chooseNum(-1e6d, 1e6d)).flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))
    val genNonFinite: Gen[List[Double]] =
      Gen
        .listOfN(6, Gen.oneOf(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity))
        .flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))

    Prop.forAll(genBoundedFinite, genNonFinite) { (finite, noise) =>
      val mixed = noise ++ finite ++ noise
      val result = Bucketing.mean(mixed)

      if finite.isEmpty then assertEquals(result, None)
      else {
        val value = result.getOrElse(fail(s"expected finite mean for $mixed"))
        assert(value.isFinite)
        assert(value >= finite.min - 1e-6d && value <= finite.max + 1e-6d, clue((value, finite)))
      }
    }
  }

  property(
    "Bucketing.worst ignores non-finite values, returns the exact finite maximum, and is order-independent"
  ) {
    val genValues: Gen[List[Double]] =
      Gen.listOfN(15, genDoubleWithNonFinite).flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))

    Prop.forAll(genValues) { values =>
      val finite = values.filter(_.isFinite)
      val result = Bucketing.worst(values)
      val reversed = Bucketing.worst(values.reverse)

      assertEquals(result, reversed)
      if finite.isEmpty then assertEquals(result, None)
      else {
        val expected = finite.max
        assertEquals(result, Some(expected))
        assert(result.forall(_.isFinite))
      }
    }
  }

  property("Bucketing.over enforces window bounds, exact step spacing, and sample permutation invariance") {
    val genOffsetAndValue: Gen[(Long, Double)] =
      for {
        offset <- Gen.chooseNum(-86400L * 8L, 86400L)
        value <- Gen.chooseNum(0.0d, 10000.0d)
      } yield (offset, value)

    val genSamples: Gen[List[(Long, Double)]] =
      Gen.listOfN(20, genOffsetAndValue).flatMap(xs => Gen.chooseNum(0, xs.size).map(xs.take))

    Prop.forAll(genRange, genEpochSecond, genSamples) { (range, endSec, offsets) =>
      val endingAt = Instant.ofEpochSecond(endSec)
      val stepSec = range.step.toSeconds
      val samples = offsets.map { case (offset, v) => (endingAt.plusSeconds(offset), v) }

      val forward = Bucketing.over[(Instant, Double), (Instant, Option[Double])](
        range,
        endingAt,
        samples,
        _._1
      )((start, inBucket) => (start, Bucketing.worst(inBucket.map(_._2))))

      val reversed = Bucketing.over[(Instant, Double), (Instant, Option[Double])](
        range,
        endingAt,
        samples.reverse,
        _._1
      )((start, inBucket) => (start, Bucketing.worst(inBucket.map(_._2))))

      val from = forward._1
      val to = forward._2
      val buckets = forward._3

      assertEquals(forward, reversed)
      assertEquals(buckets.size, range.bucketCount)
      assertEquals(to.getEpochSecond - from.getEpochSecond, range.window.toSeconds)
      assertEquals(buckets.headOption.map(_._1), Some(from))
      assert(
        buckets.zip(buckets.drop(1)).forall { case ((a, _), (b, _)) =>
          b.getEpochSecond - a.getEpochSecond == stepSec
        }
      )

      val inWindowCount = samples.count { case (t, _) => !t.isBefore(from) && t.isBefore(to) }
      val totalInBuckets = Bucketing
        .over[(Instant, Double), Int](range, endingAt, samples, _._1)((_, inBucket) => inBucket.size)
        ._3
        .sum
      assertEquals(totalInBuckets, inWindowCount)
    }
  }

  property("RecordSizeReading.from produces only finite means and guards zero/negative/non-finite inputs") {
    val genOptRate: Gen[Option[Double]] =
      Gen.frequency(1 -> Gen.const(None), 4 -> genDoubleWithNonFinite.map(Some(_)))

    Prop.forAll(genOptRate, genOptRate) { (bytesOpt, recordsOpt) =>
      val reading = RecordSizeReading.from(bytesOpt, recordsOpt)

      assertEquals(reading.bytesInPerSecond, bytesOpt)
      assertEquals(reading.recordsPerSecond, recordsOpt)
      assert(reading.meanBytes.forall(_.isFinite))

      val expectedDefined =
        (bytesOpt, recordsOpt) match {
          case (Some(b), Some(r)) if b.isFinite && r.isFinite && r > 0.0d => (b / r).isFinite
          case _ => false
        }

      assertEquals(reading.meanBytes.isDefined, expectedDefined)
      assertEquals(reading.isEmpty, bytesOpt.isEmpty && recordsOpt.isEmpty)
    }
  }
}
