package kui.topic.infrastructure

import scala.annotation.tailrec
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

import org.apache.kafka.clients.admin.{LogDirDescription, ReplicaInfo, TopicDescription}
import org.apache.kafka.common.TopicPartition

import kui.kernel.BrokerId

/** Log-directory replica-size parsing, cross-broker merging, and broker-wave abort classification.
  *
  * Extracted from [[KafkaTopicAdmin]] to separate disk-size aggregation from Kafka RPC orchestration and
  * partition/config domain translation.
  */
private[infrastructure] object TopicLogDirs {

  enum BrokerLogDirOutcome {
    case Readable(sizes: Map[TopicPartition, Long])
    case Unreadable(reason: String)
    case Failed(failure: Throwable)
  }

  def extractBrokerIds(descriptions: Iterable[TopicDescription]): List[BrokerId] = {
    val ids = for {
      description <- descriptions.iterator
      partitions <- Option(description.partitions).iterator
      info <- partitions.asScala.iterator
      replicas <- Option(info).flatMap(i => Option(i.replicas)).iterator
      node <- replicas.asScala.iterator
      present <- Option(node).iterator
      if present.id >= 0
    } yield present.id
    ids.toSet.toList.sorted.map(BrokerId.unsafe)
  }

  def classifyWaveAbort(outcomes: List[(BrokerId, BrokerLogDirOutcome)]): Option[Throwable] = {
    val permanent = outcomes.collectFirst {
      case (_, BrokerLogDirOutcome.Failed(failure)) if KafkaAdminSupport.isClusterWidePermanent(failure) =>
        failure
    }
    permanent.orElse {
      val allReconnectOrTimeout = outcomes.nonEmpty && outcomes.forall {
        case (_, BrokerLogDirOutcome.Failed(failure)) => KafkaAdminSupport.isReconnectOrTimeout(failure)
        case _ => false
      }
      if allReconnectOrTimeout then
        outcomes.collectFirst { case (_, BrokerLogDirOutcome.Failed(failure)) => failure }
      else None
    }
  }

  def replicaSizesFromLogDirs(
      raw: java.util.Map[String, LogDirDescription]
  ): Either[String, Map[TopicPartition, Long]] =
    Option(raw) match {
      case None => Left("broker returned a null log-directory map")
      case Some(dirs) =>
        val totals = mutable.HashMap.empty[TopicPartition, Long]
        val dirIter = dirs.values.iterator

        @tailrec
        def visitDirs(): Either[String, Map[TopicPartition, Long]] =
          if !dirIter.hasNext then Right(totals.toMap)
          else
            addLogDir(totals, dirIter.next()) match {
              case Left(reason) => Left(reason)
              case Right(()) => visitDirs()
            }

        visitDirs()
    }

  private def addLogDir(
      totals: mutable.HashMap[TopicPartition, Long],
      rawDescription: LogDirDescription
  ): Either[String, Unit] =
    Option(rawDescription) match {
      case None => Left("broker reported a null log-directory description")
      case Some(description) =>
        Option(description.error) match {
          case Some(dirError) =>
            Left(s"broker reported an unreadable log directory (${KafkaAdminSupport.describe(dirError)})")
          case None =>
            Option(description.replicaInfos) match {
              case None => Right(())
              case Some(replicas) => addReplicaEntries(totals, replicas.entrySet.iterator)
            }
        }
    }

  @tailrec
  private def addReplicaEntries(
      totals: mutable.HashMap[TopicPartition, Long],
      repIter: java.util.Iterator[java.util.Map.Entry[TopicPartition, ReplicaInfo]]
  ): Either[String, Unit] =
    if !repIter.hasNext then Right(())
    else
      addReplicaEntry(totals, repIter.next()) match {
        case Left(reason) => Left(reason)
        case Right(()) => addReplicaEntries(totals, repIter)
      }

  private def addReplicaEntry(
      totals: mutable.HashMap[TopicPartition, Long],
      rawEntry: java.util.Map.Entry[TopicPartition, ReplicaInfo]
  ): Either[String, Unit] =
    Option(rawEntry) match {
      case None => Left("broker reported a null replica entry in log directory")
      case Some(entry) =>
        (Option(entry.getKey), Option(entry.getValue)) match {
          case (None, _) => Left("broker reported a null partition key in log directory")
          case (_, None) => Left("broker reported a null replica info in log directory")
          case (Some(partition), Some(info)) =>
            if info.isFuture then Right(())
            else if info.size < 0L then Left("broker reported a negative replica size")
            else {
              addReplicaBytes(totals, partition, info.size)
              Right(())
            }
        }
    }

  private def addReplicaBytes(
      totals: mutable.HashMap[TopicPartition, Long],
      partition: TopicPartition,
      bytes: Long
  ): Unit = {
    val current = totals.getOrElse(partition, 0L)
    totals(partition) = current + bytes
  }

  def mergeSizes(
      perBroker: Iterable[Map[TopicPartition, Long]]
  ): Map[TopicPartition, Long] = {
    val iter = perBroker.iterator
    if !iter.hasNext then Map.empty
    else {
      val first = iter.next()
      if !iter.hasNext then first
      else {
        val totals = mutable.HashMap.empty[TopicPartition, Long]
        totals.sizeHint(first.size)
        first.foreach { case (partition, bytes) =>
          totals(partition) = bytes
        }
        while iter.hasNext do
          iter.next().foreach { case (partition, bytes) =>
            addReplicaBytes(totals, partition, bytes)
          }
        totals.toMap
      }
    }
  }
}
