package kui.topic.api

import kui.kernel.error.KuiError
import kui.topic.domain.TopicError

/** `TopicError` on the wire.
  *
  * | domain                       | code                       | status |
  * |:-----------------------------|:---------------------------|:-------|
  * | `NotFound(topic)`            | `KUI-TOPIC-NOT-FOUND`      | 404    |
  * | `ClusterNotFound(id)`        | `KUI-CLUSTER-NOT-FOUND`    | 404    |
  * | `Forbidden(detail)`          | `KUI-FORBIDDEN`            | 403    |
  * | `Unreachable(detail, true)`  | `KUI-TIMEOUT`              | 504    |
  * | `Unreachable(detail, false)` | `KUI-UPSTREAM-UNAVAILABLE` | 503    |
  * | `AlreadyExists(topic)`       | `KUI-INVALID-STATE`        | 409    |
  * | `Rejected(detail)`           | `KUI-VALIDATION`           | 400    |
  *
  * Both 404s exist because the remedies differ: "check the topic name" and "check which cluster you are on".
  * A single code would make the browser's message a guess.
  *
  * The two `Unreachable` rows are the milestone's other distinction. `retryable` is the domain's word for
  * "trying again shortly is worth it" — a timeout, a leader election — as against a configuration that will
  * fail identically for ever. A screen offers a retry button for the first and an explanation for the second,
  * and it can only tell them apart if the code does.
  *
  * ==Why this delegates to [[TopicError.toKui]]==
  *
  * The mapping uses only `libs/kernel` types (`KuiError`, `ErrorCode`), so the canonical definition lives on
  * [[TopicError]] in `services/topic/domain`. Retaining this delegator preserves source and binary
  * compatibility for `services/topic/api` callers while keeping `ErrorEnvelope.statusOf` consulted in one
  * place (`TopicApi.failure`).
  */
object TopicErrors {

  /** The upstream a failure is reported against, for the message an operator reads. */
  val Upstream: String = TopicError.Upstream

  def toKui(error: TopicError): KuiError = error.toKui

  /** The duration reported on a retryable failure. */
  val RetryableAfterMs: Long = TopicError.RetryableAfterMs
}
