package kui.kernel

import cats.data.NonEmptyList
import cats.syntax.all.*
import munit.FunSuite

/** Direct coverage of [[Validation]] accumulation helpers and every [[ValidationError]] rendering branch. */
final class ValidationSuite extends FunSuite {

  test("Validation.valid, invalid, toEither, and toValidation round-trip values and errors") {
    val err = ValidationError.Invariant("request", "must not be empty")
    assertEquals(Validation.toEither(Validation.valid(42)), Right(42))
    assertEquals(Validation.toEither(Validation.invalid[Int](err)), Left(NonEmptyList.one(err)))
    assertEquals(Validation.toEither(TopicName.from("orders").toValidation).map(_.value), Right("orders"))
    assertEquals(
      Validation.toEither(ClusterId.from("Bad Slug").toValidation).left.map(_.map(_.fieldName)),
      Left(NonEmptyList.one("clusterId"))
    )
  }

  test("Validation accumulates every field error via mapN instead of short-circuiting on the first") {
    val combined = (
      ClusterId.from("Not A Slug").toValidation,
      TopicName.from("..").toValidation,
      Port.from(0).toValidation
    ).mapN((c, t, p) => (c.value, t.value, p.value))

    Validation.toEither(combined) match {
      case Left(errors) =>
        assertEquals(errors.toList.map(_.fieldName), List("clusterId", "topicName", "port"))
      case Right(value) =>
        fail(s"expected accumulated failures, got Right($value)")
    }

    val valid = (
      ClusterId.from("prod-eu").toValidation,
      TopicName.from("orders").toValidation,
      Port.from(9092).toValidation
    ).mapN((c, t, p) => (c.value, t.value, p.value))

    assertEquals(Validation.toEither(valid), Right(("prod-eu", "orders", 9092)))
  }

  test("ValidationError.Format renders message and fieldName") {
    val error = ValidationError.Format("topicName", "non-empty", "")
    assertEquals(error.fieldName, "topicName")
    assertEquals(error.message, "topicName must be non-empty, got ''")
  }

  test("ValidationError.Range renders closed, lower-only, upper-only, and unbounded intervals") {
    val closed = ValidationError.Range("port", Some("1"), Some("65535"), "0")
    assertEquals(closed.fieldName, "port")
    assertEquals(closed.message, "port must be between 1 and 65535, got '0'")

    val lowerOnly = ValidationError.Range("offset", Some("0"), None, "-5")
    assertEquals(lowerOnly.fieldName, "offset")
    assertEquals(lowerOnly.message, "offset must be at least 0, got '-5'")

    val upperOnly = ValidationError.Range("batchSize", None, Some("100"), "250")
    assertEquals(upperOnly.fieldName, "batchSize")
    assertEquals(upperOnly.message, "batchSize must be at most 100, got '250'")

    val open = ValidationError.Range("timeout", None, None, "NaN")
    assertEquals(open.fieldName, "timeout")
    assertEquals(open.message, "timeout must be a valid number, got 'NaN'")
  }

  test("ValidationError.Invariant renders message and fieldName") {
    val error = ValidationError.Invariant("offsetRange", "start must not be after end")
    assertEquals(error.fieldName, "offsetRange")
    assertEquals(error.message, "offsetRange is invalid: start must not be after end")
  }
}
