package kui.cluster.infrastructure

import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import cats.effect.kernel.{Async, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{DescribeTopicsResult, ListTopicsOptions, TopicDescription}
import org.apache.kafka.common.{Node, TopicCollection, TopicPartitionInfo}
import org.typelevel.log4cats.StructuredLogger

import kui.cluster.domain.{PartitionCensus, PartitionPlacement, TopicSweep}
import kui.kafka.{AdminBatch, AdminClientPool, KafkaErrorMapper, KafkaFutures}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.KuiError
import kui.kernel.{BrokerId, TopicName}

/** One `describeTopics` sweep over every topic in a cluster, folded into partition counts.
  *
  * ==Why it is not in `libs/kafka`==
  *
  * `libs/kafka`'s `ClusterAdmin` is the cluster context's window onto a broker, and its scaladoc says the
  * other contexts' ports "arrive with the services that call them and not before". A topic sweep is a topic
  * call being made by the cluster service, which is a shape neither port anticipated. `services/topic` made
  * the same judgement for the same reason and put its four call shapes in `KafkaTopicAdmin` — written, as
  * this is, against the shared `AdminClientPool`, so the client lifecycle, the timeouts, the metrics and the
  * reconnect handling are still `libs/kafka`'s and only the call shape is local. Hoisting both later is a
  * move, not a rewrite.
  *
  * ==Why the cluster service sweeps at all==
  *
  * The alternative was to fold the topic service's per-topic figures at the gateway. It was rejected because
  * it would make one service's completeness a property of another service's paging: the topic list is paged
  * and the cluster's totals are not, so a gateway fold would be summing whichever page it happened to hold.
  * Two independent sweeps refuse independently, which is the honest shape — the topics list can be complete
  * while the cluster sweep is not.
  *
  * ==What it costs==
  *
  * One `listTopics` and one `describeTopics` per `AdminTuning.topicChunkSize` topics, at the sweep cadence
  * and not the topology cadence — `ClusterSnapshots` holds it in a cell of its own for exactly that reason.
  */
final class KafkaPartitionSweeper[F[_]: Async](
    pool: AdminClientPool[F],
    logger: StructuredLogger[F]
) {

  import KafkaPartitionSweeper.*

  /** The whole sweep, or the reason there is none.
    *
    * `Left` is a sweep that did not happen: `listTopics` failed, the cluster refused it, or `describeTopics`
    * hit a non-suppressible failure (such as a timeout, disconnect, or authentication error). Suppressible
    * per-topic failures (such as missing ACLs or a topic deleted mid-sweep) land in `TopicSweep.unreadable`,
    * because a cluster that will not let KUI describe one namespace must still produce a broker list.
    */
  def sweep(connection: ClusterConnection): F[Either[KuiError, TopicSweep]] =
    listTopics(connection).flatMap {
      case Left(error) => error.asLeft[TopicSweep].pure[F]
      case Right(names) if names.isEmpty =>
        // A cluster with no topics is completely counted, and its counts are zeros. That is a
        // measurement, and it must not be confused with the refusal a partial sweep produces.
        TopicSweep.emptyCluster.asRight[KuiError].pure[F]
      case Right(names) => describe(connection, names)
    }

  private def listTopics(connection: ClusterConnection): F[Either[KuiError, List[TopicName]]] =
    pool
      .run(connection, ListTopics) { admin =>
        KafkaFutures
          .fromFuture(
            // Internal topics included. `__consumer_offsets` holds fifty partitions on most clusters and
            // an under-replicated one is an outage; a cluster-wide count that quietly excluded it would
            // disagree with the broker's own `UnderReplicatedPartitions` gauge by exactly the partitions
            // an operator most needs to see.
            Async[F].delay(admin.listTopics(new ListTopicsOptions().listInternal(true)).names())
          )
          .map(_.asScala.toList.map(TopicName.unsafe))
      }
      .attempt
      .map(
        _.leftMap(failure => KafkaErrorMapper.map(ListTopics, failure, connection.admin.apiTimeout.toMillis))
      )

  /** Chunked, with a bounded number of chunks in flight, using the same chunk sizing and bounded parallelism
    * as `AdminBatch`. A `describeTopics` of ten thousand names is one response the broker has to build in
    * memory before it can send any of it.
    *
    * Unlike `AdminBatch.chunked`, a non-suppressible failure (timeout, disconnect, authentication error)
    * fails the sweep as a `Left` rather than turning every topic into `unreadable`, so `ClusterAdminAdapter`
    * invalidates the broken client and `SnapshotCell` transitions to `Stale`/`Offline`.
    */
  private def describe(
      connection: ClusterConnection,
      names: List[TopicName]
  ): F[Either[KuiError, TopicSweep]] =
    AdminBatch
      .chunks(names, AdminBatch.topicChunk(connection.admin))
      .parTraverseN(math.max(1, connection.admin.parallelism))(chunk => describeChunk(connection, chunk))
      .map { parts =>
        val summary = parts.foldLeft(ChunkSummary.empty)(_.combine(_))
        TopicSweep(
          census = summary.census,
          topics = names.size,
          unreadable = summary.unreadable
        )
      }
      .attempt
      .map(
        _.leftMap(failure =>
          KafkaErrorMapper.map(DescribeTopics, failure, connection.admin.apiTimeout.toMillis)
        )
      )

  /** One chunk. A topic whose own future failed with a suppressible per-topic error (such as missing ACLs or
    * a topic deleted mid-sweep) is left out of the census and recorded as unreadable, so one unauthorized
    * topic costs its own row and not the sweep. Non-suppressible transport/timeout/auth failures propagate so
    * the pool invalidates the broken client and the sweep returns `Left`.
    */
  private def describeChunk(
      connection: ClusterConnection,
      chunk: List[TopicName]
  ): F[ChunkSummary] =
    pool.run(connection, DescribeTopics) { admin =>
      Resource
        .makeCase(
          Async[F].delay(admin.describeTopics(TopicCollection.ofTopicNames(chunk.map(_.value).asJava)))
        ) {
          case (_, Resource.ExitCase.Succeeded) => Async[F].unit
          case (result, Resource.ExitCase.Errored(_) | Resource.ExitCase.Canceled) =>
            cancelPending(result)
        }
        .use { result =>
          Async[F].delay(new ChunkAccumulator).flatMap { acc =>
            result.topicNameValues.entrySet.asScala.toList
              .traverse_ { entry =>
                val raw = entry.getKey
                KafkaFutures
                  .fromFuture(Async[F].delay(entry.getValue))
                  .flatMap(description => Async[F].delay(acc.record(TopicName.unsafe(raw), description)))
                  .handleErrorWith { failure =>
                    if KafkaErrorMapper.suppressible(failure).isDefined then
                      Async[F]
                        .defer(
                          logger.debug(
                            s"topic '$raw' could not be described (${failure.getClass.getName}); " +
                              "its partitions will not be counted"
                          )
                        )
                        .recover { case NonFatal(_) => () }
                    else Async[F].raiseError(failure)
                  }
              }
              .flatMap(_ => Async[F].delay(acc.finish(chunk)))
          }
        }
    }

  private def cancelPending(result: DescribeTopicsResult): F[Unit] =
    Async[F].delay {
      result.topicNameValues.values.asScala.foreach { future =>
        if !future.isDone then {
          val _ = future.cancel(true)
        }
      }
    }
}

object KafkaPartitionSweeper {

  /** The operation labels. They are the `AdminClientPool` metric attribute and must come from a short closed
    * set, which is why they are constants rather than literals at the call sites.
    */
  val ListTopics: String = "listTopics"
  val DescribeTopics: String = "describeTopics"

  /** One topic's partitions, counted. */
  def censusOf(description: TopicDescription): PartitionCensus = {
    val acc = new ChunkAccumulator
    acc.recordPartitions(description)
    acc.toCensus
  }

  /** One partition's placement, out of Kafka's vocabulary.
    *
    * Two shapes have to be named here and both are ordinary. A partition with no leader arrives either as a
    * `null` node or as `Node.noNode()`, whose id is `-1`; both mean "being elected, or every replica is
    * offline", and neither is a broker. And a node that is not `isEmpty` can still be a real broker that is
    * currently down, which is why the only thing rejected is the sentinel.
    */
  def placementOf(info: TopicPartitionInfo): PartitionPlacement =
    PartitionPlacement(
      leader = brokerOf(info.leader),
      replicas = info.replicas.asScala.iterator.flatMap(brokerOf).toSet,
      inSync = info.isr.asScala.iterator.flatMap(brokerOf).toSet
    )

  private def brokerOf(node: Node): Option[BrokerId] =
    Option(node).filterNot(_.isEmpty).map(found => BrokerId.unsafe(found.id))

  final private class ChunkAccumulator {
    private var partitions: Int = 0
    private var online: Int = 0
    private var offline: Int = 0
    private var underReplicated: Int = 0
    private val hosted = mutable.HashMap.empty[BrokerId, Int]
    private val led = mutable.HashMap.empty[BrokerId, Int]
    private val succeeded = mutable.HashSet.empty[TopicName]
    private val seenReplicas = mutable.HashSet.empty[BrokerId]
    private val seenIsr = mutable.HashSet.empty[BrokerId]

    def record(topic: TopicName, description: TopicDescription): Unit = {
      val _ = succeeded.add(topic)
      recordPartitions(description)
    }

    def recordPartitions(description: TopicDescription): Unit =
      Option(description.partitions).foreach { topicPartitions =>
        val iter = topicPartitions.iterator()
        while iter.hasNext do recordPartition(iter.next())
      }

    private def recordPartition(info: TopicPartitionInfo): Unit = {
      partitions += 1

      Option(info.leader) match {
        case Some(leaderNode) if !leaderNode.isEmpty =>
          online += 1
          val leaderId = BrokerId.unsafe(leaderNode.id)
          led(leaderId) = led.getOrElse(leaderId, 0) + 1
        case _ =>
          offline += 1
      }

      seenReplicas.clear()
      Option(info.replicas).foreach { replicas =>
        val iter = replicas.iterator()
        while iter.hasNext do
          Option(iter.next()) match {
            case Some(node) if !node.isEmpty =>
              val brokerId = BrokerId.unsafe(node.id)
              if seenReplicas.add(brokerId) then hosted(brokerId) = hosted.getOrElse(brokerId, 0) + 1
            case _ => ()
          }
      }

      seenIsr.clear()
      Option(info.isr).foreach { isr =>
        val iter = isr.iterator()
        while iter.hasNext do
          Option(iter.next()) match {
            case Some(node) if !node.isEmpty =>
              val _ = seenIsr.add(BrokerId.unsafe(node.id))
            case _ => ()
          }
      }

      if seenIsr.size < seenReplicas.size then underReplicated += 1
    }

    def toCensus: PartitionCensus =
      PartitionCensus(
        partitions = partitions,
        online = online,
        offline = offline,
        underReplicated = underReplicated,
        hostedByBroker = if hosted.isEmpty then Map.empty else hosted.toMap,
        ledByBroker = if led.isEmpty then Map.empty else led.toMap
      )

    def finish(chunk: List[TopicName]): ChunkSummary = {
      val unreadable =
        if succeeded.size == chunk.size && chunk.forall(succeeded.contains) then Set.empty[TopicName]
        else chunk.iterator.filterNot(succeeded.contains).toSet
      ChunkSummary(toCensus, unreadable)
    }
  }

  final private case class ChunkSummary(census: PartitionCensus, unreadable: Set[TopicName]) {
    def combine(other: ChunkSummary): ChunkSummary =
      ChunkSummary(census.combine(other.census), unreadable ++ other.unreadable)
  }

  private object ChunkSummary {
    val empty: ChunkSummary = ChunkSummary(PartitionCensus.empty, Set.empty)
  }
}
