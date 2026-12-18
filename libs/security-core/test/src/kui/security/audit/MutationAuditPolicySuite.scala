package kui.security.audit

import munit.FunSuite

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}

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

  /** `MutationOutcome.Unknown` is defined as a mutation that timed out after its request had already gone to
    * the broker, where *"a record claiming either would be a lie"*. `KUI-TIMEOUT` is a 504, so the 4xx/5xx
    * split alone recorded an irreversible `deleteTopics` that may have happened as `failed`.
    */
  test("outcomeFor records a timeout as Unknown, never as Failed or Refused") {
    assertEquals(
      MutationAuditPolicy.outcomeFor(InfrastructureError.Timeout("deleteTopics", 30000L)),
      MutationOutcome.Unknown
    )
  }

  test("outcomeFor records a timeout proxied from another KUI process as Unknown, on either side") {
    val proxied = List(
      KuiError.remote(ErrorCode.Timeout, "the upstream call did not finish within 10000ms"),
      InfrastructureError.Remote(ErrorCode.Timeout, "timed out", Nil),
      ApplicationError.Remote(ErrorCode.Timeout, "timed out", Nil)
    )

    proxied.foreach { error =>
      assertEquals(MutationAuditPolicy.outcomeFor(error), MutationOutcome.Unknown, error.toString)
    }
  }

  test("outcomeFor keeps every other 5xx as Failed, including the other upstream codes") {
    List(
      InfrastructureError.Upstream("schema-registry", 502),
      InfrastructureError.AuthFailed("connect"),
      KuiError.remote(ErrorCode.UpstreamUnavailable, "down"),
      KuiError.remote(ErrorCode.StoreReplayTimeout, "replay did not finish")
    ).foreach { error =>
      assertEquals(MutationAuditPolicy.outcomeFor(error), MutationOutcome.Failed, error.toString)
    }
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
