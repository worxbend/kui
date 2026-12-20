package kui.kafka.admin

import scala.jdk.CollectionConverters.*
import scala.util.Try

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.clients.admin.{
  Admin,
  ListOffsetsOptions,
  ListOffsetsResult,
  OffsetSpec,
  TopicDescription
}
import org.apache.kafka.common.{KafkaFuture, TopicPartition as KafkaTopicPartition}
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
      lookup(conn, partitions.iterator.map(_ -> OffsetSpec.latest()).toMap).map(_.map(required))

    def beginningOffsets(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]] =
      lookup(conn, partitions.iterator.map(_ -> OffsetSpec.earliest()).toMap).map(_.map(required))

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
                  .chunkedBatch(
                    askable.toList,
                    conn.admin.partitionChunkSize,
                    conn.admin.parallelism
                  )(chunk => listChunk(admin, conn, chunk))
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
      val prepared =
        chunk.map((partition, spec) => (partition, AdminConversions.kafkaPartition(partition), spec))
      val request = prepared.iterator.map((_, kafkaTp, spec) => kafkaTp -> spec).toMap

      KafkaFutures.withPending(
        acquire = Async[F].delay(admin.listOffsets(request.asJava, new ListOffsetsOptions())),
        pending = result => prepared.flatMap((_, kafkaTp, _) => Try(result.partitionResult(kafkaTp)).toOption)
      ) { result =>
        if prepared.isEmpty then BatchResult.empty[TopicPartition, Option[Offset]].pure[F]
        else
          prepared
            .parTraverseN(bounded(conn)) { (partition, kafkaTp, _) =>
              awaitPartitionOffset(result, kafkaTp).map(partition -> _)
            }
            .map(BatchResult.fromOutcomes)
      }
    }

    /** One partition's answer from a `listOffsets` call.
      *
      * A partition the result has no entry for at all is `None` rather than a skip, which preserves
      * `required`'s contract: end/beginning lookups report a stated skip rather than substituting zero. `-1`
      * is Kafka's "no record matches this timestamp"; every other spec answers a real offset — and `None`
      * rather than a substituted end offset, because KIP-122's rule is the planner's.
      */
    private def awaitPartitionOffset(
        result: ListOffsetsResult,
        kafkaPartition: KafkaTopicPartition
    ): F[Either[SkipReason, Option[Offset]]] =
      Async[F].delay(result.partitionResult(kafkaPartition)).attempt.flatMap {
        case Left(_: IllegalArgumentException) => Async[F].pure(Right(None))
        case Left(failure) => Async[F].raiseError(failure)
        case Right(future) =>
          KafkaFutures
            .fromFuture(Async[F].delay(future))
            .map(info => Option(info).map(_.offset).filter(_ >= 0L).map(Offset.unsafe).asRight[SkipReason])
            .handleErrorWith(failure =>
              AdminBatch.skipOrRaise(failure, KafkaErrorMapper.suppressible(failure))
            )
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

      AdminBatch
        .chunks(byTopic.keys.toList.sorted, conn.admin.topicChunkSize)
        .parTraverseN(bounded(conn))(chunk => describeTopicChunk(admin, conn, chunk, byTopic))
        .map(_.flatten.toMap)
    }

    private def describeTopicChunk(
        admin: Admin,
        conn: ClusterConnection,
        chunk: List[String],
        byTopic: Map[String, Set[TopicPartition]]
    ): F[List[(TopicPartition, SkipReason)]] =
      KafkaFutures.withPending(
        acquire = Async[F].delay(admin.describeTopics(chunk.asJava).topicNameValues()),
        pending = _.values.asScala
      ) { futures =>
        chunk
          .parTraverseN(bounded(conn)) { topicName =>
            offlinePartitionsForTopic(Option(futures.get(topicName)), byTopic.getOrElse(topicName, Set.empty))
          }
          .map(_.flatten)
      }

    /** The partitions of one topic that cannot be asked, each with the reason.
      *
      * A topic that is not there at all has no leader for these partitions either; the caller sees `NoLeader`
      * rather than a timeout, which is the same true statement.
      */
    private def offlinePartitionsForTopic(
        description: Option[KafkaFuture[TopicDescription]],
        wanted: Set[TopicPartition]
    ): F[List[(TopicPartition, SkipReason)]] =
      description match {
        case None => Async[F].pure(wanted.toList.map(_ -> SkipReason.NoLeader))
        case Some(future) =>
          KafkaFutures
            .fromFuture(Async[F].delay(future))
            .attempt
            .flatMap {
              case Right(topic) => Async[F].pure(withoutLeader(topic, wanted).map(_ -> SkipReason.NoLeader))
              case Left(failure) =>
                KafkaErrorMapper.suppressible(failure) match {
                  case Some(reason) => Async[F].pure(wanted.toList.map(_ -> reason))
                  case None => Async[F].raiseError(failure)
                }
            }
      }

    /** A partition the metadata does not list, or lists with no live leader, cannot be asked. */
    private def withoutLeader(topic: TopicDescription, wanted: Set[TopicPartition]): List[TopicPartition] = {
      val byPartition = topic.partitions.asScala.map(info => info.partition -> info).toMap

      wanted.toList.filter { partition =>
        byPartition
          .get(partition.partition.value)
          .forall(info => Option(info.leader).isEmpty || info.leader.id < 0)
      }
    }

    private def bounded(conn: ClusterConnection): Int = math.max(1, conn.admin.parallelism)

    private def logged(write: Logger[F] => F[Unit]): F[Unit] =
      log.fold(Async[F].unit)(logger => Async[F].defer(write(logger)).attempt.void)
  }
}
