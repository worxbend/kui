package kui.security.audit

import munit.FunSuite

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError}

/** Pins the shared ADR-047 / ADR-023 policy that every service's `MutationGuard` delegates to. */
final class MutationAuditPolicySuite extends FunSuite {

  test("describeThrowable returns only the exception class name and never leaks getMessage") {
    val secret = "sasl.jaas.config=super-secret-password-canary"
    val failure = new IllegalStateException(s"broker auth failed: $secret")

    val described = MutationAuditPolicy.describeThrowable(failure)

    assertEquals(described, "IllegalStateException")
    assert(!described.contains(secret), s"secret leaked into described throwable: $described")
  }

  test("describeThrowable falls back to getName for anonymous throwable subclasses") {
    val secret = "anonymous-canary-token-9876"
    val failure = new RuntimeException(s"connection failed: $secret") {}

    val described = MutationAuditPolicy.describeThrowable(failure)

    assert(described.nonEmpty)
    assert(!described.contains(secret), s"secret leaked into described throwable: $described")
  }

  test("outcomeFor maps 4xx errors to Refused and 5xx errors to Failed") {
    assertEquals(
      MutationAuditPolicy.outcomeFor(ApplicationError.Conflict("already exists")),
      MutationOutcome.Refused
    )
    assertEquals(
      MutationAuditPolicy.outcomeFor(ApplicationError.Forbidden("denied")),
      MutationOutcome.Refused
    )
    assertEquals(
      MutationAuditPolicy.outcomeFor(ApplicationError.Unsupported("not supported")),
      MutationOutcome.Failed
    )
    assertEquals(
      MutationAuditPolicy.outcomeFor(InfrastructureError.Unreachable("kafka", "down")),
      MutationOutcome.Failed
    )
  }

  test("readOnlyRefusal produces a KUI-READ-ONLY refusal naming the cluster and operation") {
    val error = MutationAuditPolicy.readOnlyRefusal("Production EU", "consumer.group.delete")

    assertEquals(error.code, ErrorCode.ReadOnly)
    assertEquals(
      error.message,
      "cluster Production EU is configured read-only, so consumer.group.delete is not accepted"
    )
  }
}
