package kui.kernel.error

import java.time.Instant

import munit.FunSuite

import kui.kernel.{GroupId, TopicName, ValidationError}

/** Which code each concrete failure carries, and what its message is allowed to say.
  *
  * The table is the point. Every row is a decision from ADR-034, and the suite fails the moment a case is
  * pointed at a different code — which is exactly the change that silently breaks a frontend that switches on
  * the code and an operator's saved log query.
  */
final class KuiErrorSuite extends FunSuite {

  private val at: Instant = Instant.parse("2026-09-03T10:11:12Z")

  private val cases: List[(String, KuiError, ErrorCode)] = List(
    (
      "a missing topic",
      ApplicationError.NotFound("Topic", "orders", ErrorCode.TopicNotFound),
      ErrorCode.TopicNotFound
    ),
    (
      "a missing cluster",
      ApplicationError.NotFound("Cluster", "prod-eu", ErrorCode.ClusterNotFound),
      ErrorCode.ClusterNotFound
    ),
    ("a conflicting change", ApplicationError.Conflict("already exists"), ErrorCode.InvalidState),
    ("a denied operation", ApplicationError.Forbidden("no role permits this"), ErrorCode.Forbidden),
    (
      "an unidentified caller",
      ApplicationError.Unauthenticated("no principal"),
      ErrorCode.Unauthenticated
    ),
    ("an unsupported feature", ApplicationError.Unsupported("quotas"), ErrorCode.Unsupported),
    ("a wrong state", ApplicationError.InvalidState("connector is paused"), ErrorCode.InvalidState),
    (
      "a coded refusal",
      ApplicationError.Refused(ErrorCode.GroupNotEmpty, "group still has active members"),
      ErrorCode.GroupNotEmpty
    ),
    (
      "a filter compile failure",
      ApplicationError.FilterCompile(
        "filter expression could not be compiled",
        List(FieldError.of("expression", "line 1, col 5: unexpected token"))
      ),
      ErrorCode.FilterCompile
    ),
    (
      "a malformed request",
      ApplicationError.Invalid("Request is not valid", List(FieldError.of("partitions", "must be > 0"))),
      ErrorCode.Validation
    ),
    (
      "a broken business rule",
      DomainError.InvariantViolation("from must not exceed until"),
      ErrorCode.Validation
    ),
    (
      "an unreachable upstream",
      InfrastructureError.Unreachable("schema-registry", "connection refused"),
      ErrorCode.UpstreamUnavailable
    ),
    ("a timed-out operation", InfrastructureError.Timeout("describeTopics", 5000L), ErrorCode.Timeout),
    ("rejected credentials", InfrastructureError.AuthFailed("schema-registry"), ErrorCode.UpstreamAuth),
    (
      "an upstream error status",
      InfrastructureError.Upstream("connect", 500),
      ErrorCode.UpstreamUnusable
    ),
    (
      "an open circuit",
      InfrastructureError.CircuitOpen("ksql", at),
      ErrorCode.UpstreamUnavailable
    ),
    (
      "an unavailable serde",
      InfrastructureError.SerdeUnavailable("SchemaRegistry", "registry unreachable"),
      ErrorCode.SerdeUnavailable
    )
  )

  cases.foreach { row =>
    test(s"${row._1} carries ${row._3.wire}") {
      assertEquals(row._2.code, row._3)
    }
  }

  test("every error has a non-empty, single-sentence message") {
    cases.foreach { row =>
      assert(row._2.message.nonEmpty, s"${row._1} has no message")
      assert(!row._2.message.contains("\n"), s"${row._1} has a multi-line message")
    }
  }

  test("an upstream that answered is a non-retryable bad gateway") {
    val error = InfrastructureError.Upstream("connect", 500)

    assertEquals(error.code.httpStatus, 502)
    assertEquals(error.code.retryable, false)
    assert(error.code.description.contains("unusable"))
    assertNotEquals(error.code, ErrorCode.UpstreamUnavailable)
    assertNotEquals(error.code, ErrorCode.UpstreamAuth)
    assertNotEquals(error.code, ErrorCode.UpstreamKsql)
  }

  test("an upstream failure's message names the upstream and the status but nothing else") {
    assertEquals(
      InfrastructureError.Upstream("connect", 503).message,
      "connect answered with status 503"
    )
  }

  test("an unreachable upstream's message does not repeat the underlying cause") {
    val error = InfrastructureError.Unreachable(
      "schema-registry",
      "Connection refused to https://user:hunter2@registry.internal:8081"
    )
    assert(!error.message.contains("hunter2"), "the cause must stay out of the user-facing message")
    assertEquals(error.message, "schema-registry could not be reached")
  }

  test("only validation, filter-compile, and remote failures carry details") {
    assertEquals(InfrastructureError.Timeout("describeTopics", 1L).details, Nil)
    assertEquals(ApplicationError.Refused(ErrorCode.GroupNotEmpty, "group has members").details, Nil)
    assertEquals(InfrastructureError.SerdeUnavailable("SchemaRegistry", "unreachable").details, Nil)
    assertEquals(
      InfrastructureError.SerdeUnavailable("SchemaRegistry", "unreachable").message,
      "the serde 'SchemaRegistry' cannot be used right now: unreachable"
    )
    assertEquals(DomainError.InvariantViolation("from must not exceed until").details, Nil)

    val fieldError = FieldError.of("partitions", "must be > 0")
    val expected = List(FieldError(Some("partitions"), List("must be > 0")))

    assertEquals(
      ApplicationError.Invalid("Request is not valid", List(fieldError)).details,
      expected
    )
    assertEquals(
      ApplicationError.FilterCompile("syntax error", List(fieldError)).details,
      expected
    )
    assertEquals(
      DomainError.InvariantViolation("from must not exceed until", List(fieldError)).details,
      expected
    )
    assertEquals(
      ApplicationError.Remote(ErrorCode.Validation, "remote validation failed", List(fieldError)).details,
      expected
    )
    assertEquals(
      InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "remote down", List(fieldError)).details,
      expected
    )
    assertEquals(
      KuiError.remote(ErrorCode.Validation, "remote validation failed", List(fieldError)).details,
      expected
    )
    assertEquals(
      KuiError.remote(ErrorCode.UpstreamUnavailable, "remote down", List(fieldError)).details,
      expected
    )
  }

  test("storeCodesAreInfrastructureCodes") {
    // KUI's own metadata store is an upstream like any other: unreachable, slow to replay, or unreadable
    // due to incompatible topic settings, envelope format, or crypto failure, the features that depend on it
    // are genuinely unavailable, so the capability carrying them should dim.
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.UpstreamUnusable))
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.StoreUnavailable))
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.StoreReplayTimeout))
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.StoreTopicIncompatible))
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.StoreEnvelope))
    assert(KuiError.InfrastructureCodes.contains(ErrorCode.StoreCrypto))

    // These two must never dim a capability. A store that is not configured is a deployment choice, not
    // a failure; a version conflict is somebody's stale form. Listing either would let one user's
    // ordinary action grey out a feature for everyone else, which is the failure mode this
    // classification exists to prevent (ADR-039 §6).
    assert(!KuiError.InfrastructureCodes.contains(ErrorCode.StoreNotConfigured))
    assert(!KuiError.InfrastructureCodes.contains(ErrorCode.ConfigVersionConflict))
    assert(!KuiError.InfrastructureCodes.contains(ErrorCode.AuthRateLimited))
    assertEquals(
      KuiError.remote(ErrorCode.AuthRateLimited, "too many attempts").isInstanceOf[ApplicationError],
      true
    )

    List(
      ErrorCode.StoreUnavailable,
      ErrorCode.StoreReplayTimeout,
      ErrorCode.StoreTopicIncompatible,
      ErrorCode.StoreEnvelope,
      ErrorCode.StoreCrypto
    ).foreach { code =>
      assert(KuiError.isInfrastructure(code), s"${code.wire} should be an infrastructure code")
      assertEquals(
        KuiError.remote(code, "store failure").isInstanceOf[InfrastructureError],
        true,
        s"remote ${code.wire} should decode to InfrastructureError"
      )
    }

    assertEquals(
      KuiError.remote(ErrorCode.StoreNotConfigured, "no store").isInstanceOf[ApplicationError],
      true
    )
    assertEquals(
      KuiError.InfrastructureCodes,
      ErrorCode.values.filter(KuiError.isInfrastructure).toSet
    )
  }

  test("a rejected value object becomes a domain error that keeps the field it was about") {
    val rejected = ValidationError.Range("partitionId", Some("0"), None, "-1")
    val error = DomainError.fromValidation(rejected)
    assertEquals(error.code, ErrorCode.Validation)
    assertEquals(error.details.flatMap(_.field), List("partitionId"))
    assertEquals(error.message, "partitionId must be at least 0, got '-1'")
  }

  test("DomainError.fromValidation keeps single-line bounded messages for oversized and multiline inputs") {
    val multilineTopic = TopicName
      .from("bad\ntopic\rname")
      .fold(DomainError.fromValidation, value => fail(s"expected rejection, got $value"))
    assert(!multilineTopic.message.contains("\n"), multilineTopic.message)
    assert(!multilineTopic.message.contains("\r"), multilineTopic.message)
    assert(multilineTopic.details.flatMap(_.restrictions).forall(r => !r.contains("\n") && !r.contains("\r")))

    val oversizedGroup = GroupId
      .from("g" * 32768)
      .fold(DomainError.fromValidation, value => fail(s"expected rejection, got $value"))
    assert(oversizedGroup.message.length < 256, oversizedGroup.message)
    assert(oversizedGroup.details.flatMap(_.restrictions).forall(_.length < 256))
  }

  test("InfrastructureError.Unreachable redacts credential-bearing cause in toString while keeping .cause") {
    val cause = "Connection refused to https://user:hunter2@registry.internal:8081"
    val error = InfrastructureError.Unreachable("schema-registry", cause)

    assertEquals(error.cause, cause)
    assertEquals(error.toString, "Unreachable(schema-registry,Secret(***))")
    assert(!error.toString.contains("hunter2"), error.toString)
    assert(!s"$error".contains("hunter2"), s"$error")
  }

  test("ApplicationError.NotFound bounds oversized IDs and escapes control characters in message") {
    // Normal printable IDs up to 128 chars remain byte-identical.
    val boundaryId = "g" * 128
    assertEquals(
      ApplicationError.NotFound("Consumer group", boundaryId, ErrorCode.GroupNotFound).message,
      s"Consumer group '$boundaryId' does not exist"
    )

    // Oversized IDs are truncated via ValidationError.preview.
    val oversizedId = "g" * 32767
    val oversizedMsg =
      ApplicationError.NotFound("Consumer group", oversizedId, ErrorCode.GroupNotFound).message
    assertEquals(
      oversizedMsg,
      s"Consumer group '${"g" * 128}... (32767 chars)' does not exist"
    )

    // Control characters and Unicode line separators are escaped to keep message single-line.
    val maliciousId = "grp\r\n\u001b[31m\u0000\u2028\u2029end"
    val maliciousMsg =
      ApplicationError.NotFound("Consumer group", maliciousId, ErrorCode.GroupNotFound).message
    assertEquals(
      maliciousMsg,
      "Consumer group 'grp\\r\\n\\u001b[31m\\u0000\\u2028\\u2029end' does not exist"
    )
    assert(!maliciousMsg.contains("\n") && !maliciousMsg.contains("\r"), maliciousMsg)
  }
}
