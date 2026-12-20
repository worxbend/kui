package kui.cluster.domain

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.error.InfrastructureError
import kui.testkit.KuiSuite

/** The one invariant a partial answer must hold: every key that went in comes out.
  *
  * It is a property and not an example because the failure mode is a key the caller forgot to account for,
  * and an example test only ever checks the keys its author remembered.
  */
final class PartialResultSuite extends KuiSuite {

  private val failure = InfrastructureError.Timeout("describeLogDirs", 30_000L)

  private val genKey: Gen[Int] = Gen.choose(0, 8)

  private val genValue: Gen[String] = Gen.alphaNumStr.map(_.take(8))

  private val genSkipReason: Gen[SkipReason] = Gen.oneOf(
    SkipReason.Unauthorized,
    SkipReason.NotFound,
    SkipReason.Unsupported,
    SkipReason.Failed(failure),
    SkipReason.Failed(InfrastructureError.Unreachable("broker-1", "connection reset"))
  )

  private val genValues: Gen[Map[Int, String]] =
    Gen.mapOf(Gen.zip(genKey, genValue))

  private val genSkipped: Gen[Map[Int, SkipReason]] =
    Gen.mapOf(Gen.zip(genKey, genSkipReason))

  private val genPartialResult: Gen[PartialResult[Int, String]] =
    for {
      values <- genValues
      skipped <- genSkipped
    } yield PartialResult(values, skipped -- values.keySet)

  property("everyRequestedKeyAppearsExactlyOnce") {
    forAll(Gen.containerOf[Set, Int](genKey), genValues, genSkipped) { (requested, values, skipped) =>
      val result = PartialResult.from(requested, values, skipped)

      assertEquals(result.values.keySet ++ result.skipped.keySet, requested)
      assert(result.values.keySet.intersect(result.skipped.keySet).isEmpty)

      requested.foreach { key =>
        values.get(key) match {
          case Some(value) =>
            assertEquals(result.values.get(key), Some(value))
            assert(!result.skipped.contains(key), s"value must win over skip for key $key")
          case None =>
            skipped.get(key) match {
              case Some(reason) => assertEquals(result.skipped.get(key), Some(reason))
              case None =>
                assert(
                  result.skipped.get(key).exists(_.isInstanceOf[SkipReason.Failed]),
                  s"unaccounted key $key must become SkipReason.Failed"
                )
            }
        }
      }
    }
  }

  test("aKeyInNeitherMapBecomesASkip") {
    val result = PartialResult.from(Set(1, 2), Map(1 -> "a"), Map.empty[Int, SkipReason])

    assertEquals(result.values, Map(1 -> "a"))
    assert(result.skipped.contains(2), "a key nobody accounted for must be a skip, never a silent drop")
  }

  test("isCompleteIsTrueOnlyWhenNothingWasSkipped") {
    assert(PartialResult.complete(Map(1 -> "a")).isComplete)
    assert(!PartialResult(Map(1 -> "a"), Map(2 -> SkipReason.Unauthorized)).isComplete)
  }

  test("mapPreservesSkips") {
    val mapped = PartialResult(Map(1 -> "a"), Map(2 -> SkipReason.NotFound)).map(_.toUpperCase)

    assertEquals(mapped.values, Map(1 -> "A"))
    assertEquals(mapped.skipped, Map(2 -> SkipReason.NotFound))
  }

  test("mergePrefersAValueOverASkipForTheSameKey") {
    // The retry case: the second attempt answered for the key the first one skipped.
    val first = PartialResult(Map.empty[Int, String], Map(1 -> SkipReason.Unauthorized))
    val second = PartialResult.complete(Map(1 -> "a"))

    assertEquals(first.merge(second).values, Map(1 -> "a"))
    assert(first.merge(second).isComplete)
  }

  property("mergeIsAssociativeOverDisjointKeys") {
    forAll(genPartialResult, genPartialResult, genPartialResult) { (a, b, c) =>
      val (left, middle, right) = disjoint(a, b, c)

      assertEquals(left.merge(middle).merge(right), left.merge(middle.merge(right)))
    }
  }

  property("mergeIsAssociativeOverOverlappingKeys") {
    forAll(genPartialResult, genPartialResult, genPartialResult) { (left, middle, right) =>
      assertEquals(left.merge(middle).merge(right), left.merge(middle.merge(right)))
    }
  }

  property("mergeHasEmptyIdentity") {
    forAll(genPartialResult) { result =>
      assertEquals(PartialResult.empty[Int, String].merge(result), result)
      assertEquals(result.merge(PartialResult.empty[Int, String]), result)
    }
  }

  test("skipReasonFailedCarriesAKuiErrorAndNoStackTrace") {
    val reason = SkipReason.Failed(failure)

    assertEquals(reason.describe, failure.message, "the display text is the error's own sentence")
    assertEquals(failure.code, kui.kernel.error.ErrorCode.Timeout)
    // The type makes a `Throwable` unrepresentable here. The assertion documents that it is
    // deliberate: a skip reason is rendered to a user, and a class name is not display text.
    assert(!reason.toString.contains("Exception"))
  }

  private def disjoint(
      a: PartialResult[Int, String],
      b: PartialResult[Int, String],
      c: PartialResult[Int, String]
  ): (PartialResult[Int, String], PartialResult[Int, String], PartialResult[Int, String]) = {
    val firstKeys = a.keys
    val second = PartialResult(b.values -- firstKeys, b.skipped -- firstKeys)
    val usedKeys = firstKeys ++ second.keys
    val third = PartialResult(c.values -- usedKeys, c.skipped -- usedKeys)

    (a, second, third)
  }
}
