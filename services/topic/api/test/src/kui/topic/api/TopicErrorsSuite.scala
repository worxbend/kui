package kui.topic.api

import munit.FunSuite

import kui.contracts.ErrorEnvelope
import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, TopicName}
import kui.topic.domain.TopicError

/** The domain-to-wire error table, exhaustively.
  *
  * Two `NotFound` cases produce two different codes, and that is the point of the table rather than an
  * accident of it: "check the topic name" and "check which cluster you are on" are different instructions,
  * and a browser can only give the right one if the code says which happened.
  */
final class TopicErrorsSuite extends FunSuite {

  private val topic = TopicName.unsafe("orders")
  private val cluster = ClusterId.unsafe("prod-eu")

  private def codeAndStatus(error: TopicError): (ErrorCode, Int) = {
    val kui = TopicErrors.toKui(error)
    (kui.code, ErrorEnvelope.statusOf(kui))
  }

  test("the mapping table, one row per domain case") {
    assertEquals(codeAndStatus(TopicError.NotFound(topic)), (ErrorCode.TopicNotFound, 404))
    assertEquals(codeAndStatus(TopicError.ClusterNotFound(cluster)), (ErrorCode.ClusterNotFound, 404))
    assertEquals(codeAndStatus(TopicError.Forbidden("no DESCRIBE")), (ErrorCode.Forbidden, 403))
    assertEquals(
      codeAndStatus(TopicError.Unreachable("leader election", retryable = true)),
      (ErrorCode.Timeout, 504)
    )
    assertEquals(
      codeAndStatus(TopicError.Unreachable("bad truststore", retryable = false)),
      (ErrorCode.UpstreamUnavailable, 503)
    )
    assertEquals(codeAndStatus(TopicError.AlreadyExists(topic)), (ErrorCode.InvalidState, 409))
    assertEquals(codeAndStatus(TopicError.Rejected("unknown config key")), (ErrorCode.Validation, 400))
  }

  test("every domain case is covered, so an eighth cannot be added silently") {
    // Exhaustive match witness over `TopicError`, so adding a new case fails compilation under `-Werror`,
    // and asserting distinct error codes ensures none of the seven silently collapse onto another.
    val sampleCases: List[TopicError] = List(
      TopicError.NotFound(topic),
      TopicError.ClusterNotFound(cluster),
      TopicError.Forbidden("x"),
      TopicError.Unreachable("x", retryable = true),
      TopicError.Unreachable("x", retryable = false),
      TopicError.AlreadyExists(topic),
      TopicError.Rejected("x")
    )

    val mapped = sampleCases.map {
      case e: TopicError.NotFound => TopicErrors.toKui(e).code
      case e: TopicError.ClusterNotFound => TopicErrors.toKui(e).code
      case e: TopicError.Forbidden => TopicErrors.toKui(e).code
      case e: TopicError.Unreachable => TopicErrors.toKui(e).code
      case e: TopicError.AlreadyExists => TopicErrors.toKui(e).code
      case e: TopicError.Rejected => TopicErrors.toKui(e).code
    }

    assertEquals(mapped.distinct.size, mapped.size, mapped.toString)
  }

  test("AlreadyExists and Rejected are application errors, so neither can dim a capability") {
    val alreadyExists = TopicErrors.toKui(TopicError.AlreadyExists(topic))
    val rejected = TopicErrors.toKui(TopicError.Rejected("delete.topic.enable=false"))

    assert(
      alreadyExists.isInstanceOf[kui.kernel.error.ApplicationError],
      alreadyExists.getClass.getName
    )
    assert(
      rejected.isInstanceOf[kui.kernel.error.ApplicationError],
      rejected.getClass.getName
    )
    assert(alreadyExists.message.contains("orders"), alreadyExists.message)
    assert(rejected.message.contains("delete.topic.enable=false"), rejected.message)
  }

  test("the two 404s are different codes, because the remedies differ") {
    assertNotEquals(
      TopicErrors.toKui(TopicError.NotFound(topic)).code,
      TopicErrors.toKui(TopicError.ClusterNotFound(cluster)).code
    )
  }

  test("a retryable failure and a permanent one are different codes") {
    // A screen offers a retry button for one and an explanation for the other. Collapsing the two would
    // make it offer the wrong thing half the time.
    assertNotEquals(
      TopicErrors.toKui(TopicError.Unreachable("x", retryable = true)).code,
      TopicErrors.toKui(TopicError.Unreachable("x", retryable = false)).code
    )
  }

  test("an authorization failure is an application error, so it cannot dim a capability") {
    // ADR-039 §6: only an infrastructure failure of the upstream *service* dims a capability. A cluster
    // that refuses KUI's credentials is not a sign that the topic service is broken, and reporting it as
    // one would take the Topics feature away from every other cluster in the deployment.
    val forbidden = TopicErrors.toKui(TopicError.Forbidden("no DESCRIBE on topic 'orders'"))

    assert(
      forbidden.isInstanceOf[kui.kernel.error.ApplicationError],
      forbidden.getClass.getName
    )
  }

  test("the message a caller reads names the thing, not the internals") {
    assert(
      TopicErrors.toKui(TopicError.NotFound(topic)).message.contains("orders"),
      TopicErrors.toKui(TopicError.NotFound(topic)).message
    )
    assert(
      TopicErrors.toKui(TopicError.ClusterNotFound(cluster)).message.contains("prod-eu"),
      TopicErrors.toKui(TopicError.ClusterNotFound(cluster)).message
    )
  }

  test("TopicErrors delegates directly to the canonical TopicError.toKui mapping and constants") {
    val allCases: List[TopicError] = List(
      TopicError.NotFound(topic),
      TopicError.ClusterNotFound(cluster),
      TopicError.Forbidden("denied"),
      TopicError.Unreachable("timeout", retryable = true),
      TopicError.Unreachable("tls", retryable = false),
      TopicError.AlreadyExists(topic),
      TopicError.Rejected("bad config")
    )

    assertEquals(TopicErrors.Upstream, TopicError.Upstream)
    assertEquals(TopicErrors.RetryableAfterMs, TopicError.RetryableAfterMs)
    allCases.foreach { err =>
      assertEquals(TopicErrors.toKui(err), err.toKui)
      assertEquals(TopicError.toKui(err), err.toKui)
    }
  }
}
