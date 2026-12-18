package org.apache.kafka.clients.admin

import java.util.Map as JMap

import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.internals.KafkaFutureImpl

/** Factories for the two admin result types the alerts topic sweep reads, whose constructors Kafka keeps
  * package-private.
  *
  * It lives in Kafka's own package for that one reason — the device `KuiClusterAdminResults` uses one service
  * over, copied rather than shared because a service's test sources are not another service's dependency.
  * Without it the only way to reach `KafkaClusterFacts`' read path — what a per-topic failure does to the
  * pool and to the sweep — would be a live broker, where a timeout on one topic cannot be provoked on demand.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiAlertsAdminResults {

  def listTopics(listings: JMap[String, TopicListing]): ListTopicsResult =
    new ListTopicsResult(KafkaFuture.completedFuture(listings))

  def describeTopics(values: JMap[String, KafkaFuture[TopicDescription]]): DescribeTopicsResult =
    DescribeTopicsResult.ofTopicNames(values)

  /** A future that has already failed — how Kafka reports one topic it could not describe. */
  def failed[A](failure: Throwable): KafkaFuture[A] = {
    val future = new KafkaFutureImpl[A]()
    val _ = future.completeExceptionally(failure)
    future
  }
}
