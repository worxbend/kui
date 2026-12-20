package kui.kernel.browse

import scala.concurrent.duration.{Duration, DurationInt, DurationLong}

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.ValidationError

/** A budget's whole job is to reach zero and stay there.
  *
  * The properties here are all one property said three ways: subtraction saturates. A budget that goes
  * negative silently becomes unbounded, because the next `isExhausted` compares a negative number with zero
  * and answers "keep going" — and the failure looks like a stream that never ends rather than like
  * arithmetic.
  */
final class PollBudgetSuite extends ScalaCheckSuite {

  property("consumeSaturatesAtZero") {
    val extremes = Gen.oneOf(0, 1, 1000, Int.MaxValue)
    forAll(BrowseGenerators.pollBudget, extremes, extremes) { (budget, records, bytes) =>
      val left = budget.consume(records, bytes.toLong, 10.days)
      assert(left.recordsLeft >= 0, s"records went to ${left.recordsLeft}")
      assert(left.bytesLeft >= 0L, s"bytes went to ${left.bytesLeft}")
      assert(left.timeLeft >= Duration.Zero, s"time went to ${left.timeLeft}")
    }
  }

  property("consumingNothingChangesNothing") {
    forAll(BrowseGenerators.pollBudget) { budget =>
      assertEquals(budget.consume(0, 0L), budget)
    }
  }

  property("consumeNeverGrowsABudget") {
    forAll(BrowseGenerators.pollBudget, Gen.chooseNum(0, 5000), Gen.chooseNum(0L, 5000L)) {
      (budget, records, bytes) =>
        val left = budget.consume(records, bytes)
        assert(left.recordsLeft <= budget.recordsLeft)
        assert(left.bytesLeft <= budget.bytesLeft)
    }
  }

  property("consumeIsAdditiveAcrossConsecutiveSteps") {
    val genStep = for {
      records <- Gen.chooseNum(0, 5000)
      bytes <- Gen.chooseNum(0L, 50000L)
      elapsedMs <- Gen.chooseNum(0L, 10000L)
    } yield (records, bytes, elapsedMs.millis)

    forAll(BrowseGenerators.pollBudget, genStep, genStep) { (budget, first, second) =>
      val chained = budget.consume(first._1, first._2, first._3).consume(second._1, second._2, second._3)
      val combined = budget.consume(first._1 + second._1, first._2 + second._2, first._3 + second._3)
      assertEquals(chained, combined)
    }
  }

  test("consumeSaturatesAtZeroForTheConservativeBudget") {
    assertEquals(PollBudget.Conservative.consume(Int.MaxValue, Long.MaxValue).recordsLeft, 0)
    assertEquals(PollBudget.Conservative.consume(Int.MaxValue, Long.MaxValue).bytesLeft, 0L)
  }

  test("consume ignores negative records, bytes, and elapsed durations instead of growing the budget") {
    val budget = PollBudget.unsafe(10, 1000L, 5.seconds, Some(2048L))
    assertEquals(budget.consume(-1, -100L, Duration.Zero - 2.seconds), budget)
    assertEquals(budget.consume(Int.MinValue, Long.MinValue, Duration.Zero - 10.days), budget)
    assertEquals(
      budget.consume(-5, 250L, Duration.Zero - 1.second),
      PollBudget.unsafe(10, 750L, 5.seconds, Some(2048L))
    )
  }

  test("isExhaustedWhenAnyDimensionIsSpent") {
    val budget = PollBudget.unsafe(10, 1000L, 5.seconds)

    assert(!budget.isExhausted)
    assertEquals(budget.exhaustedDimension, None)

    assert(budget.consume(10, 0L).isExhausted)
    assertEquals(budget.consume(10, 0L).exhaustedDimension, Some("records"))

    assert(budget.consume(0, 1000L).isExhausted)
    assertEquals(budget.consume(0, 1000L).exhaustedDimension, Some("bytes"))

    assert(budget.consume(0, 0L, 5.seconds).isExhausted)
    assertEquals(budget.consume(0, 0L, 5.seconds).exhaustedDimension, Some("deadline"))

    // Priority when multiple dimensions hit zero together: records > bytes > deadline.
    assertEquals(budget.consume(10, 1000L, 5.seconds).exhaustedDimension, Some("records"))
    assertEquals(budget.consume(0, 1000L, 5.seconds).exhaustedDimension, Some("bytes"))
  }

  test("aBudgetThatIsSpentBeforeItStartsIsRefused") {
    assertEquals(
      PollBudget.of(0, 1000L, 5.seconds),
      Left(ValidationError.Invariant("maxRecords", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(-1, 1000L, 5.seconds),
      Left(ValidationError.Invariant("maxRecords", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(10, 0L, 5.seconds),
      Left(ValidationError.Invariant("maxBytes", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(10, -1L, 5.seconds),
      Left(ValidationError.Invariant("maxBytes", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(10, 1000L, Duration.Zero),
      Left(ValidationError.Invariant("deadline", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(10, 1000L, Duration.Zero - 1.second),
      Left(ValidationError.Invariant("deadline", "must be greater than zero"))
    )
    assertEquals(
      PollBudget.of(10, 1000L, 5.seconds, Some(0L)),
      Left(ValidationError.Invariant("throttleBytesPerSecond", "must be greater than zero when present"))
    )
    assertEquals(
      PollBudget.of(10, 1000L, 5.seconds, Some(-1L)),
      Left(ValidationError.Invariant("throttleBytesPerSecond", "must be greater than zero when present"))
    )

    val unthrottled = PollBudget.of(10, 1000L, 5.seconds)
    assertEquals(unthrottled, Right(PollBudget.unsafe(10, 1000L, 5.seconds, None)))

    val throttled = PollBudget.of(10, 1000L, 5.seconds, Some(1024L))
    throttled match {
      case Right(budget) =>
        assertEquals(budget.maxRecords, 10)
        assertEquals(budget.maxBytes, 1000L)
        assertEquals(budget.deadline, 5.seconds)
        assertEquals(budget.throttleBytesPerSecond, Some(1024L))
        assertEquals(budget.recordsLeft, 10)
        assertEquals(budget.bytesLeft, 1000L)
        assertEquals(budget.timeLeft, 5.seconds)
        assert(!budget.isExhausted)
        assertEquals(budget.exhaustedDimension, None)
      case Left(err) => fail(s"expected valid PollBudget, got $err")
    }
  }

  test("aRefusedBudgetNamesTheFieldThatIsWrong") {
    assertEquals(PollBudget.of(0, 1L, 1.second).left.map(_.fieldName), Left("maxRecords"))
    assertEquals(PollBudget.of(-5, 1L, 1.second).left.map(_.fieldName), Left("maxRecords"))
    assertEquals(PollBudget.of(1, 0L, 1.second).left.map(_.fieldName), Left("maxBytes"))
    assertEquals(PollBudget.of(1, -5L, 1.second).left.map(_.fieldName), Left("maxBytes"))
    assertEquals(PollBudget.of(1, 1L, Duration.Zero).left.map(_.fieldName), Left("deadline"))
    assertEquals(PollBudget.of(1, 1L, Duration.Zero - 1.second).left.map(_.fieldName), Left("deadline"))
    assertEquals(
      PollBudget.of(1, 1L, 1.second, Some(0L)).left.map(_.fieldName),
      Left("throttleBytesPerSecond")
    )
    assertEquals(
      PollBudget.of(1, 1L, 1.second, Some(-5L)).left.map(_.fieldName),
      Left("throttleBytesPerSecond")
    )
  }
}
