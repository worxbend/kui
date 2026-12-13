package kui.kafka.admin

import scala.jdk.CollectionConverters.*

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{Admin, ListOffsetsOptions, OffsetSpec}
import org.typelevel.log4cats.Logger

import kui.kafka.{AdminBatch, AdminClientPool, BatchResult, KafkaErrorMapper, KafkaFutures, SkipReason}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{Offset, TopicPartition}

/** Reading log offsets, with the one filter Kafka forces on anyone who does.
  *
  * ## Leaderless partitions are filtered before the request, at the port
  *
  * If any partition named in a `listOffsets` request has no leader, the AdminClient does not fail the call.
  * It retries metadata, quietly, until `default.api.timeout.ms` expires — sixty seconds with KUI's defaults —
  * and only then reports a timeout that names nothing useful.
  *
  * That is worse than an error. A single offline partition turns a millisecond call into a one-minute
  * failure; the timeout is charged to the whole request rather than to the partition that caused it; and it
  * happens only while a broker is down, which is exactly when the screen matters most.
  *
  * **The port filters, not the caller.** Every partition removed appears in the returned `BatchResult` as
  * `SkipReason.NoLeader`, so a caller can render "offline" for that partition instead of a number, and an
  * aggregate — a group's total lag, a topic's message count — can refuse to compute rather than report a
  * total that is wrong rather than merely incomplete. A request whose every partition is leaderless makes no
  * Kafka call at all.
  *
  * Evidence: `research/kafka/admin-capabilities.md` §2. Recorded in `libs/kafka/PORT-INVARIANTS.md` §1 before
  * this component existed. **`TopicAdmin.listOffsets` must call this component rather than write the filter a
  * second time**: two implementations of a sixty-second-timeout guard is one more than can be kept correct.
  */
trait OffsetLookup[F[_]] {

  /** The offset the next record will get, per partition: what lag is measured against. */
  def endOffsets(
      conn: ClusterConnection,
      partitions: Set[TopicPartition]
  ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]]

  /** The oldest offset still retained, per partition: what a consumer committed before is compared with. */
  def beginningOffsets(
      conn: ClusterConnection,
      partitions: Set[TopicPartition]
  ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]]

  /** `None` for a partition with no record at or after `timestampMs`.
    *
    * The caller decides what that means. KIP-122's rule for a reset is "use the end offset", and that
    * decision is the planner's, not this component's: a lookup that silently substituted the end offset would
    * make a plan that says "we found a record at this time" when none was found.
    */
  def offsetsForTimes(
      conn: ClusterConnection,
      timestamps: Map[TopicPartition, Long]
  ): F[Either[KuiError, BatchResult[TopicPartition, Option[Offset]]]]

  /** The partitions among these that currently have no leader.
    *
    * Exposed because the reset planner has to refuse *before* it plans rather than discover during the write:
    * a partial reset that silently skipped a partition leaves a group in a state nobody asked for (DEVPLAN
    * §10 D8).
    */
  def leaderless(
      conn: ClusterConnection,
      partitions: Set[TopicPartition]
  ): F[Either[KuiError, Set[TopicPartition]]]
}

object OffsetLookup {

  val Operation: String = "offsets.list"
  val LeaderOperation: String = "offsets.leaders"

  def make[F[_]: Async](
      pool: AdminClientPool[F],
      log: Option[Logger[F]] = None
  ): OffsetLookup[F] = new Impl[F](pool, log)

  final private class Impl[F[_]: Async](pool: AdminClientPool[F], log: Option[Logger[F]])
      extends OffsetLookup[F] {

    def endOffsets(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]] =
      lookup(conn, partitions.map(_ -> OffsetSpec.latest()).toMap).map(_.map(required))

    def beginningOffsets(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]] =
      lookup(conn, partitions.map(_ -> OffsetSpec.earliest()).toMap).map(_.map(required))

    def offsetsForTimes(
        conn: ClusterConnection,
        timestamps: Map[TopicPartition, Long]
    ): F[Either[KuiError, BatchResult[TopicPartition, Option[Offset]]]] =
      lookup(conn, timestamps.map((partition, at) => partition -> OffsetSpec.forTimestamp(at)))

    def leaderless(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, Set[TopicPartition]]] =
      if partitions.isEmpty then Async[F].pure(Right(Set.empty[TopicPartition]))
      else
        pool
          .run(conn, LeaderOperation)(admin => describePartitionStates(admin, conn, partitions).map(_.keySet))
          .attempt
          .map(_.leftMap(KafkaErrorMapper.map(LeaderOperation, _, conn.admin.apiTimeout.toMillis)))

    /** The end and beginning specs always resolve to a real offset, so a partition that came back without one
      * is a partition KUI has no answer for — a skip with a stated reason, never a substituted zero. A zero
      * here would read on screen as "this partition is empty", which is a different and quite specific lie.
      */
    private def required(
        result: BatchResult[TopicPartition, Option[Offset]]
    ): BatchResult[TopicPartition, Offset] = {
      val present = result.values.collect { case (partition, Some(offset)) => partition -> offset }
      val missing = result.values.collect { case (partition, None) =>
        partition -> SkipReason.Failed(ErrorCode.UpstreamUnavailable, "the broker reported no offset")
      }

      BatchResult(present, result.skipped ++ missing)
    }

    /** One `listOffsets` call, chunked, with leaderless and unavailable partitions removed before it is sent.
      */
    private def lookup(
        conn: ClusterConnection,
        wanted: Map[TopicPartition, OffsetSpec]
    ): F[Either[KuiError, BatchResult[TopicPartition, Option[Offset]]]] =
      if wanted.isEmpty then Async[F].pure(Right(BatchResult.empty[TopicPartition, Option[Offset]]))
      else
        pool
          .run(conn, Operation) { admin =>
            describePartitionStates(admin, conn, wanted.keySet).flatMap { unaskable =>
              val askable = wanted.view.filterKeys(!unaskable.contains(_)).toMap

              val skipped = BatchResult[TopicPartition, Option[Offset]](Map.empty, unaskable)

              // Every partition is offline or unavailable: there is nothing to ask, and asking would cost a
              // sixty-second timeout to learn what the metadata already said.
              if askable.isEmpty then
                logged(
                  _.debug(
                    s"cluster ${conn.id.value}: all ${unaskable.size} partition(s) are leaderless or " +
                      "unavailable; no listOffsets call was made"
                  )
                ).as(skipped)
              else
                AdminBatch
                  .chunks(askable.toList, conn.admin.partitionChunkSize)
                  .parTraverseN(math.max(1, conn.admin.parallelism))(chunk => listChunk(admin, conn, chunk))
                  .map(
                    _.foldLeft(BatchResult.empty[TopicPartition, Option[Offset]])((acc, part) =>
                      acc.combine(part)
                    )
                  )
                  .map(_.combine(skipped))
            }
          }
          .attempt
          .map(_.leftMap(KafkaErrorMapper.map(Operation, _, conn.admin.apiTimeout.toMillis)))

    private def listChunk(
        admin: Admin,
        conn: ClusterConnection,
        chunk: List[(TopicPartition, OffsetSpec)]
    ): F[BatchResult[TopicPartition, Option[Offset]]] = {
      val request = chunk.map((partition, spec) => kafkaPartition(partition) -> spec).toMap.asJava
      val parallelism = math.max(1, conn.admin.parallelism)

      Async[F].delay(admin.listOffsets(request, new ListOffsetsOptions())).flatMap { result =>
        chunk
          .parTraverseN(parallelism) { (partition, _) =>
            val kafkaTp = kafkaPartition(partition)
            Async[F]
              .delay(result.partitionResult(kafkaTp))
              .attempt
              .flatMap {
                case Left(_: IllegalArgumentException) =>
                  // The broker (or a partial result) returned no entry for this partition at all.
                  // Returning `None` preserves `required`'s contract: end/beginning lookups report a
                  // stated skip rather than substituting zero.
                  Async[F].pure(
                    BatchResult[TopicPartition, Option[Offset]](Map(partition -> None), Map.empty)
                  )
                case Left(failure) =>
                  Async[F].raiseError[BatchResult[TopicPartition, Option[Offset]]](failure)
                case Right(future) =>
                  KafkaFutures
                    .fromFuture(Async[F].delay(future))
                    .attempt
                    .flatMap {
                      case Right(info) =>
                        // `-1` is Kafka's "no record matches this timestamp"; every other spec answers a real
                        // offset. `None` rather than a substituted end offset: KIP-122's rule is the planner's.
                        val offset = Option(info).map(_.offset).filter(_ >= 0L).map(Offset.unsafe)
                        Async[F].pure(
                          BatchResult[TopicPartition, Option[Offset]](Map(partition -> offset), Map.empty)
                        )
                      case Left(failure) =>
                        KafkaErrorMapper.suppressible(failure) match {
                          case Some(reason) =>
                            Async[F].pure(
                              BatchResult[TopicPartition, Option[Offset]](Map.empty, Map(partition -> reason))
                            )
                          case None =>
                            Async[F].raiseError[BatchResult[TopicPartition, Option[Offset]]](failure)
                        }
                    }
              }
          }
          .map(
            _.foldLeft(BatchResult.empty[TopicPartition, Option[Offset]])((acc, part) => acc.combine(part))
          )
      }
    }

    /** Which of these partitions cannot be asked in `listOffsets` right now, from topic metadata.
      *
      * `describeTopics` rather than a `listOffsets` probe, because the whole point is not to send the request
      * that hangs. Topics are chunked by `topicChunkSize` and awaited per topic via `topicNameValues()` so
      * one deleted or unauthorized topic skips only its own partitions while reconnect-class failures escape
      * `pool.run`.
      */
    private def describePartitionStates(
        admin: Admin,
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Map[TopicPartition, SkipReason]] = {
      val byTopic: Map[String, Set[TopicPartition]] = partitions.groupBy(_.topic.value)
      val topics: List[String] = byTopic.keys.toList.sorted
      val parallelism: Int = math.max(1, conn.admin.parallelism)

      AdminBatch
        .chunks(topics, conn.admin.topicChunkSize)
        .parTraverseN(parallelism) { chunk =>
          Async[F]
            .delay(admin.describeTopics(chunk.asJava).topicNameValues())
            .flatMap { futures =>
              chunk
                .parTraverseN(parallelism) { topicName =>
                  val topicPartitions = byTopic.getOrElse(topicName, Set.empty)
                  Option(futures.get(topicName)) match {
                    case None =>
                      // A topic that is not there at all has no leader for this partition either; the caller
                      // sees `NoLeader` rather than a timeout, which is the same true statement.
                      Async[F].pure(topicPartitions.map(_ -> SkipReason.NoLeader).toMap)
                    case Some(future) =>
                      KafkaFutures
                        .fromFuture(Async[F].delay(future))
                        .attempt
                        .flatMap {
                          case Right(description) =>
                            val byPartition =
                              description.partitions.asScala.map(info => info.partition -> info).toMap
                            val offline = topicPartitions.filter { partition =>
                              byPartition
                                .get(partition.partition.value)
                                .forall(info => Option(info.leader).isEmpty || info.leader.id < 0)
                            }
                            Async[F].pure(offline.map(_ -> SkipReason.NoLeader).toMap)
                          case Left(failure) =>
                            KafkaErrorMapper.suppressible(failure) match {
                              case Some(reason) =>
                                Async[F].pure(topicPartitions.map(_ -> reason).toMap)
                              case None =>
                                Async[F].raiseError[Map[TopicPartition, SkipReason]](failure)
                            }
                        }
                  }
                }
                .map(_.foldLeft(Map.empty[TopicPartition, SkipReason])(_ ++ _))
            }
        }
        .map(_.foldLeft(Map.empty[TopicPartition, SkipReason])(_ ++ _))
    }

    private def kafkaPartition(partition: TopicPartition): org.apache.kafka.common.TopicPartition =
      new org.apache.kafka.common.TopicPartition(partition.topic.value, partition.partition.value)

    private def logged(write: Logger[F] => F[Unit]): F[Unit] = log.fold(Async[F].unit)(write)
  }
}
