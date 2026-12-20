package kui.testkit

import munit.{FailException, FunSuite}

final class RedactionAssertionsSuite extends FunSuite {

  test("assertNoLeak passes when the secret is absent") {
    RedactionAssertions.assertNoLeak("password=*** token=***", "SUPER_SECRET_VALUE")
  }

  test("assertNoLeak rejects an empty needle instead of corrupting character boundaries") {
    val err = intercept[FailException] {
      RedactionAssertions.assertNoLeak("ordinary output", "")
    }
    assert(err.getMessage.contains("secret needle must not be empty"), err.getMessage)

    val errEmptyHaystack = intercept[FailException] {
      RedactionAssertions.assertNoLeak("", "")
    }
    assert(
      errEmptyHaystack.getMessage.contains("secret needle must not be empty"),
      errEmptyHaystack.getMessage
    )
  }

  test("assertNoLeak reports the leak offset without echoing the secret") {
    val secret = "SUPER_SECRET_TOKEN_XYZ"
    val haystack = s"prefix $secret suffix"

    val err = intercept[FailException] {
      RedactionAssertions.assertNoLeak(haystack, secret)
    }
    assert(err.getMessage.contains(s"at character 7 of ${haystack.length}"), err.getMessage)
    assert(err.getMessage.contains("<the secret>"), err.getMessage)
    assert(!err.getMessage.contains(secret), err.getMessage)
  }

  test("assertNoLeak never leaks a truncated prefix when the secret appears twice within 40 characters") {
    val secret = "TOP_SECRET_PASSWORD_9876543210"
    val prefixCanary = secret.take(6)

    // Second occurrence straddles the 40-character context window after the first occurrence:
    // slicing before redacting would cut the second secret in half so `.replace` fails to redact it.
    val straddling = s"a=$secret " + ("x" * 28) + s" b=$secret tail"
    val straddlingErr = intercept[FailException] {
      RedactionAssertions.assertNoLeak(straddling, secret)
    }
    assert(!straddlingErr.getMessage.contains(secret), straddlingErr.getMessage)
    assert(!straddlingErr.getMessage.contains(prefixCanary), straddlingErr.getMessage)
    assert(straddlingErr.getMessage.contains("<the secret>"), straddlingErr.getMessage)

    // Immediately adjacent repeated secret:
    val adjacent = s"begin $secret$secret end"
    val adjacentErr = intercept[FailException] {
      RedactionAssertions.assertNoLeak(adjacent, secret)
    }
    assert(!adjacentErr.getMessage.contains(secret), adjacentErr.getMessage)
    assert(!adjacentErr.getMessage.contains(prefixCanary), adjacentErr.getMessage)
    assert(adjacentErr.getMessage.contains("<the secret><the secret>"), adjacentErr.getMessage)
  }

  test("assertRedacted and assertRedactedAndNoLeak enforce both halves of redaction") {
    val secret = "MY_SECRET_KEY"
    RedactionAssertions.assertRedacted("field=***")
    RedactionAssertions.assertRedactedAndNoLeak("field=***", secret)

    val missingMarker = intercept[FailException] {
      RedactionAssertions.assertRedacted("field=absent")
    }
    assert(missingMarker.getMessage.contains(RedactionAssertions.Redacted), missingMarker.getMessage)

    val leakedWithMarker = intercept[FailException] {
      RedactionAssertions.assertRedactedAndNoLeak(s"a=*** b=$secret", secret)
    }
    assert(!leakedWithMarker.getMessage.contains(secret), leakedWithMarker.getMessage)
  }
}
