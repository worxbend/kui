package kui.schema.domain

import munit.FunSuite

import kui.kernel.Subject
import kui.kernel.error.{ErrorCode, FieldError}

final class SubjectValidationSuite extends FunSuite {

  test("accepts valid subject names including dotted, context-prefixed, and printable Unicode") {
    val valid = List("orders-value", "io.example.Order", ":.context:orders-value", "orders-é-value")
    valid.foreach { raw =>
      val subject = Subject.unsafe(raw)
      assertEquals(SubjectValidation.validate(subject), Right(subject), raw)
    }
  }

  test("rejects blank subjects, dot segments, path delimiters, and all ISO/Unicode control characters") {
    val invalid: List[(String, String)] = List(
      "   " -> "must not be blank",
      "." -> "must not be '.' or '..'",
      ".." -> "must not be '.' or '..'",
      " . " -> "must not be '.' or '..'",
      "orders/value" -> "must not contain '/', '\\', '?' or '#'",
      "orders\\value" -> "must not contain '/', '\\', '?' or '#'",
      "orders?global=true" -> "must not contain '/', '\\', '?' or '#'",
      "orders#frag" -> "must not contain '/', '\\', '?' or '#'",
      "orders\u0000value" -> "must not contain control characters",
      "orders\u001fvalue" -> "must not contain control characters",
      "orders\u007fvalue" -> "must not contain control characters",
      "orders\u0080value" -> "must not contain control characters",
      "orders\u0085value" -> "must not contain control characters",
      "orders\u009fvalue" -> "must not contain control characters",
      "orders\u2028value" -> "must not contain control characters",
      "orders\u2029value" -> "must not contain control characters"
    )

    invalid.foreach { case (raw, expectedRestriction) =>
      SubjectValidation.validate(Subject.unsafe(raw)) match {
        case Left(error) =>
          assertEquals(error.code, ErrorCode.Validation, raw)
          assertEquals(error.details, List(FieldError.of("subject", expectedRestriction)), raw)
        case Right(ok) =>
          fail(s"expected validation failure for '$raw', got $ok")
      }
    }
  }
}
