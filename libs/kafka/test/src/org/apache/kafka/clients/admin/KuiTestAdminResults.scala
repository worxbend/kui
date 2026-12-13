package org.apache.kafka.clients.admin

import java.util.{Collection as JCollection, Map as JMap, Optional as JOptional, Set as JSet}

import org.apache.kafka.common.acl.{AclBinding, AclOperation}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node}

/** Package-private constructors for Kafka `Admin` result wrappers used by `libs/kafka` unit tests.
  *
  * Test sources only. Nothing shipped is in this package.
  */
object KuiTestAdminResults {

  def describeCluster(
      nodes: JCollection[Node],
      controller: Node | Null,
      clusterId: String | Null,
      authorizedOperations: JSet[AclOperation] | Null
  ): DescribeClusterResult =
    new DescribeClusterResult(
      KafkaFuture.completedFuture(nodes),
      KafkaFuture.completedFuture(controller),
      KafkaFuture.completedFuture(clusterId),
      KafkaFuture.completedFuture(authorizedOperations)
    )

  def describeFeatures(
      finalized: JMap[String, FinalizedVersionRange]
  ): DescribeFeaturesResult =
    new DescribeFeaturesResult(
      KafkaFuture.completedFuture(
        new FeatureMetadata(finalized, JOptional.empty(), JMap.of())
      )
    )

  def describeFeaturesFailed(failure: Throwable): DescribeFeaturesResult =
    new DescribeFeaturesResult(failed[FeatureMetadata](failure))

  def describeConfigs(
      values: JMap[ConfigResource, KafkaFuture[Config]]
  ): DescribeConfigsResult =
    new DescribeConfigsResult(values)

  def describeLogDirs(
      values: JMap[Integer, KafkaFuture[JMap[String, LogDirDescription]]]
  ): DescribeLogDirsResult =
    new DescribeLogDirsResult(values)

  def describeAcls(bindings: JCollection[AclBinding]): DescribeAclsResult =
    new DescribeAclsResult(KafkaFuture.completedFuture(bindings))

  def describeMetadataQuorum(failure: Throwable): DescribeMetadataQuorumResult =
    new DescribeMetadataQuorumResult(failed[QuorumInfo](failure))

  def failed[A](failure: Throwable): KafkaFuture[A] = {
    val future = new KafkaFutureImpl[A]()
    val _ = future.completeExceptionally(failure)
    future
  }
}
