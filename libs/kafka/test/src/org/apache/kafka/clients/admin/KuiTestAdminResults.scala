package org.apache.kafka.clients.admin

import java.util.{
  Collection as JCollection,
  List as JList,
  Map as JMap,
  Optional as JOptional,
  OptionalLong,
  Set as JSet
}

import org.apache.kafka.common.acl.{AclBinding, AclOperation}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.apache.kafka.common.{KafkaFuture, Node, Uuid}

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
    describeClusterFutures(
      KafkaFuture.completedFuture(nodes),
      KafkaFuture.completedFuture(controller),
      KafkaFuture.completedFuture(clusterId),
      KafkaFuture.completedFuture(authorizedOperations)
    )

  def describeClusterFutures(
      nodes: KafkaFuture[JCollection[Node]],
      controller: KafkaFuture[Node],
      clusterId: KafkaFuture[String],
      authorizedOperations: KafkaFuture[JSet[AclOperation]]
  ): DescribeClusterResult =
    new DescribeClusterResult(nodes, controller, clusterId, authorizedOperations)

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

  def describeMetadataQuorumCompleted(quorum: QuorumInfo | Null): DescribeMetadataQuorumResult =
    new DescribeMetadataQuorumResult(KafkaFuture.completedFuture(quorum))

  def quorumInfo(
      leaderId: Int,
      leaderEpoch: Long,
      highWatermark: Long,
      voters: JList[QuorumInfo.ReplicaState],
      observers: JList[QuorumInfo.ReplicaState]
  ): QuorumInfo =
    new QuorumInfo(leaderId, leaderEpoch, highWatermark, voters, observers, JMap.of())

  def replicaState(
      replicaId: Int,
      logEndOffset: Long,
      lastFetchTimestamp: Long,
      lastCaughtUpTimestamp: Long
  ): QuorumInfo.ReplicaState =
    new QuorumInfo.ReplicaState(
      replicaId,
      Uuid.ZERO_UUID,
      logEndOffset,
      OptionalLong.of(lastFetchTimestamp),
      OptionalLong.of(lastCaughtUpTimestamp)
    )

  def failed[A](failure: Throwable): KafkaFuture[A] = {
    val future = new KafkaFutureImpl[A]()
    val _ = future.completeExceptionally(failure)
    future
  }
}
