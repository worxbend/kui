package kui.topic.domain

import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, TopicName}

/** Why a topic operation could not answer.
  *
  * Four cases, because the caller renders four different things: a "no such topic" page, a "you are not
  * allowed to see this" page, a greyed stale screen with a retry, and a red one. Anything coarser would make
  * the edge guess which of those to show, and a guess at the edge is how a permissions problem comes to look
  * like an outage.
  *
  * A `KuiError` from `libs/kernel` is mapped into one of these by the adapter and never reaches a use case:
  * an error type that carries an HTTP status and a transport's vocabulary would put both into a business
  * rule. That mapping is exhaustive and the compiler checks it (`KafkaToTopicDomain.error`).
  */
enum TopicError {

  /** The cluster answered and does not have this topic. Distinct from [[ClusterNotFound]] because the
    * remedies differ: one is "check the name", the other is "check KUI's configuration".
    */
  case NotFound(topic: TopicName)

  /** No cluster with this id is configured. The edge answers 404, not an empty list — an empty list of topics
    * reads as "this cluster has no topics", which is a different and much more alarming statement.
    */
  case ClusterNotFound(cluster: ClusterId)

  /** The cluster refused on authorization grounds. It is never [[Unreachable]]: an authorization failure is
    * an `ApplicationError`, it is not a sign that anything is broken, and per ADR-039 §6 it must not dim a
    * capability or take a service out of its healthy state.
    */
  case Forbidden(detail: String)

  /** KUI could not get an answer out of the cluster.
    *
    * @param retryable
    *   whether trying again shortly is worth it — a timeout or a leader election, yes; a malformed TLS
    *   configuration, no. It is what decides whether a screen offers a retry button or an explanation
    */
  case Unreachable(detail: String, retryable: Boolean)

  /** The cluster already has a topic with this name (M5's create).
    *
    * Its own case rather than a [[Rejected]] because it is the one refusal of a create that has an obvious
    * remedy — pick another name, or open the topic that is already there — and a screen can only offer that
    * if the code tells it which refusal this was.
    */
  case AlreadyExists(topic: TopicName)

  /** The cluster understood the request and would not carry it out (M5's mutations).
    *
    * A configuration key the broker does not accept, a replication factor above the broker count, a partition
    * count that is not an increase, a delete on a cluster with `delete.topic.enable=false`, a create refused
    * by a `create.topic.policy`. All of them are "no, and here is why", none of them means anything is
    * broken, and every one of them is fixed by the operator changing what they asked for.
    *
    * @param detail
    *   one sentence, safe to show a user, naming what the cluster refused
    */
  case Rejected(detail: String)

  /** One sentence, safe to show a user. */
  def message: String = this match {
    case NotFound(topic) => s"topic '${topic.value}' does not exist on this cluster"
    case ClusterNotFound(cluster) => s"no cluster named '${cluster.value}' is configured"
    case Forbidden(detail) => s"KUI is not authorized: $detail"
    case Unreachable(detail, _) => s"the cluster could not be reached: $detail"
    case AlreadyExists(topic) => s"topic '${topic.value}' already exists on this cluster"
    case Rejected(detail) => s"the cluster refused the change: $detail"
  }

  /** Canonical translation from this domain error to the shared kernel [[KuiError]] vocabulary.
    *
    * Lives here rather than in `services/topic/api` because it depends only on `libs/kernel`: application and
    * infrastructure layers can translate without inverted callbacks or duplicating the table.
    */
  def toKui: KuiError = this match {
    case NotFound(topic) =>
      ApplicationError.NotFound("topic", topic.value, ErrorCode.TopicNotFound)

    case ClusterNotFound(cluster) =>
      ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound)

    case Forbidden(_) =>
      // An authorization failure is an `ApplicationError` and never an infrastructure one. Nothing is
      // broken, and per ADR-039 §6 it must not dim a capability or take this service out of its healthy
      // state — which is exactly what an `InfrastructureError` here would cause the gateway to do.
      ApplicationError.Forbidden(message)

    case Unreachable(detail, retryable) =>
      if retryable then
        InfrastructureError.Timeout(s"${TopicError.Upstream}: $detail", TopicError.RetryableAfterMs)
      else InfrastructureError.Unreachable(TopicError.Upstream, detail)

    case AlreadyExists(_) =>
      // `Conflict`, which is `KUI-INVALID-STATE` and a 409. A 400 would say the request was malformed,
      // which it was not: the same request would have succeeded a minute earlier.
      ApplicationError.Conflict(message)

    case Rejected(_) =>
      // A refusal by the cluster is an `ApplicationError` and never an infrastructure one, for the reason
      // `Forbidden` above gives: nothing is broken, and per ADR-039 §6 it must not dim a capability. The
      // code is `KUI-VALIDATION` because the remedy is always to change what was asked for.
      ApplicationError.Invalid(message, Nil)
  }
}

object TopicError {

  /** The upstream a failure is reported against, for the message an operator reads. */
  val Upstream: String = "kafka"

  /** The duration reported on a retryable failure.
    *
    * `InfrastructureError.Timeout` carries how long the operation was given, and the domain's `Unreachable`
    * does not know: it was told "this is worth retrying", not "this took eleven seconds". Zero is the honest
    * answer to a question this path cannot answer, and the message the caller reads carries the real detail.
    */
  val RetryableAfterMs: Long = 0L

  def toKui(error: TopicError): KuiError = error.toKui

  given CanEqual[TopicError, TopicError] = CanEqual.derived
}
