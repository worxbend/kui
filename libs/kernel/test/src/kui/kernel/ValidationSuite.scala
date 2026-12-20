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

  test("ValidationError.message truncates oversized inputs while preserving raw got field") {
    val exact128 = "a" * 128
    val exactErr = ValidationError.Format("topicName", "valid", exact128)
    assertEquals(exactErr.message, s"topicName must be valid, got '$exact128'")

    val oversizedGroup = "g" * 32768
    GroupId.from(oversizedGroup) match {
      case Left(err @ ValidationError.Format(_, _, got)) =>
        assertEquals(got, oversizedGroup)
        assertEquals(
          err.message,
          s"groupId must be 1 to 32767 characters, got '${"g" * 128}... (32768 chars)'"
        )
      case other => fail(s"expected Format error for oversized GroupId, got $other")
    }

    val oversizedToken = "t" * (32 * 1024 + 1)
    PageToken.from(oversizedToken) match {
      case Left(err @ ValidationError.Format(_, _, got)) =>
        assertEquals(got, oversizedToken)
        assert(err.message.length < 256, err.message)
        assert(err.message.endsWith("... (32769 chars)'"), err.message)
      case other => fail(s"expected Format error for oversized PageToken, got $other")
    }
  }

  test("ValidationError.message avoids splitting surrogate pairs on truncation") {
    val input = ("a" * 127) + "🎉" + ("b" * 10)
    val err = new ValidationError.Format("groupId", "valid", input)
    assertEquals(err.got, input)
    assertEquals(err.message, s"groupId must be valid, got '${"a" * 127}... (${input.length} chars)'")
    assert(!err.message.exists(Character.isSurrogate), err.message)
  }

  test("ValidationError.message escapes control characters and line separators in Format and Range") {
    val formatErr =
      new ValidationError.Format("topicName", "valid", "bad\r\n\t\u0000\u001b\u007f\u2028\u2029end")
    assertEquals(formatErr.got, "bad\r\n\t\u0000\u001b\u007f\u2028\u2029end")
    assertEquals(
      formatErr.message,
      "topicName must be valid, got 'bad\\r\\n\\t\\u0000\\u001b\\u007f\\u2028\\u2029end'"
    )
    assert(!formatErr.message.contains("\n"))
    assert(!formatErr.message.contains("\r"))

    val rangeErr = new ValidationError.Range("port", Some("1"), Some("65535"), "99\ninjected")
    assertEquals(rangeErr.got, "99\ninjected")
    assertEquals(rangeErr.message, "port must be between 1 and 65535, got '99\\ninjected'")
  }

  test("ValidationError.preview bounds oversized inputs and escapes control characters") {
    assertEquals(ValidationError.preview("plain-value"), "plain-value")
    val exact128 = "x" * 128
    assertEquals(ValidationError.preview(exact128), exact128)

    val oversized = "z" * 4096
    assertEquals(ValidationError.preview(oversized), s"${"z" * 128}... (4096 chars)")

    val control = "bad\r\n\t\u001b[31mred\u2028\u2029"
    assertEquals(ValidationError.preview(control), "bad\\r\\n\\t\\u001b[31mred\\u2028\\u2029")
  }
}
