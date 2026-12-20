package kui.kafka.admin

import scala.jdk.CollectionConverters.*
import scala.util.Try

import cats.Monad
import cats.effect.Async
import cats.effect.std.Semaphore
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

import kui.kafka.{
  AdminBatch,
  AdminClientPool,
  AdminLogging,
  BatchResult,
  KafkaErrorMapper,
  KafkaFutures,
  SkipReason
}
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

  /** Log end and beginning offsets for `partitions`, sharing one topic-metadata pass.
    *
    * Returns `(endOffsets, beginningOffsets)` as independent `Either`s so read paths can still degrade
    * gracefully when one bound succeeds and the other fails. The default implementation delegates to
    * [[endOffsets]] and [[beginningOffsets]] so test doubles only need to implement the four core methods.
    */
  def offsetBounds(
      conn: ClusterConnection,
      partitions: Set[TopicPartition]
  )(using
      Monad[F]
  ): F[
    (
        Either[KuiError, BatchResult[TopicPartition, Offset]],
        Either[KuiError, BatchResult[TopicPartition, Offset]]
    )
  ] =
    for {
      ends <- endOffsets(conn, partitions)
      begins <- beginningOffsets(conn, partitions)
    } yield (ends, begins)

  /** Leaderless set, log beginning offsets, log end offsets, and optional timestamp offsets for `partitions`,
    * sharing one topic-metadata pass.
    *
    * Only partitions that have a live leader are queried for `beginning`, `end`, and `atTimestamp`, and every
    * offline/unavailable partition is reported in [[OffsetLookup.OffsetWindowResult.leaderless]]. The default
    * implementation delegates to the four core methods so test doubles remain source-compatible.
    */
  def offsetWindow(
      conn: ClusterConnection,
      partitions: Set[TopicPartition],
      timestampMs: Option[Long]
  )(using Monad[F]): F[Either[KuiError, OffsetLookup.OffsetWindowResult]] =
    leaderless(conn, partitions).flatMap {
      case Left(error) => (Left(error): Either[KuiError, OffsetLookup.OffsetWindowResult]).pure[F]
      case Right(offline) =>
        val askable = partitions.diff(offline)
        beginningOffsets(conn, askable).flatMap {
          case Left(error) => (Left(error): Either[KuiError, OffsetLookup.OffsetWindowResult]).pure[F]
          case Right(begin) =>
            endOffsets(conn, askable).flatMap {
              case Left(error) => (Left(error): Either[KuiError, OffsetLookup.OffsetWindowResult]).pure[F]
              case Right(end) =>
                timestampMs match {
                  case None =>
                    (Right(
                      OffsetLookup.OffsetWindowResult(
                        leaderless = offline,
                        beginning = begin,
                        end = end,
                        atTimestamp = BatchResult.empty
                      )
                    ): Either[KuiError, OffsetLookup.OffsetWindowResult]).pure[F]
                  case Some(epochMilli) =>
                    offsetsForTimes(conn, askable.iterator.map(_ -> epochMilli).toMap).map(
                      _.map(times => OffsetLookup.OffsetWindowResult(offline, begin, end, times))
                    )
                }
            }
        }
    }
}

object OffsetLookup {

  final case class OffsetWindowResult(
      leaderless: Set[TopicPartition],
      beginning: BatchResult[TopicPartition, Offset],
      end: BatchResult[TopicPartition, Offset],
      atTimestamp: BatchResult[TopicPartition, Option[Offset]]
  )

  object OffsetWindowResult {
    given CanEqual[OffsetWindowResult, OffsetWindowResult] = CanEqual.derived
  }

  val Operation: String = "offsets.list"
  val LeaderOperation: String = "offsets.leaders"

  def make[F[_]: Async](
      pool: AdminClientPool[F],
      log: Option[Logger[F]] = None
  ): OffsetLookup[F] = new Impl[F](pool, log)

  final private class Impl[F[_]: Async](pool: AdminClientPool[F], log: Option[Logger[F]])
      extends OffsetLookup[F] {

    private val MissingOffsetReason: SkipReason =
      SkipReason.Failed(ErrorCode.UpstreamUnavailable, "the broker reported no offset")

    def endOffsets(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]] =
      lookupUniform(conn, partitions, OffsetSpec.latest()).map(_.map(required))

    def beginningOffsets(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    ): F[Either[KuiError, BatchResult[TopicPartition, Offset]]] =
      lookupUniform(conn, partitions, OffsetSpec.earliest()).map(_.map(required))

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

    override def offsetBounds(
        conn: ClusterConnection,
        partitions: Set[TopicPartition]
    )(using
        Monad[F]
    ): F[
      (
          Either[KuiError, BatchResult[TopicPartition, Offset]],
          Either[KuiError, BatchResult[TopicPartition, Offset]]
      )
    ] =
      if partitions.isEmpty then {
        val empty: Either[KuiError, BatchResult[TopicPartition, Offset]] =
          Right(BatchResult.empty[TopicPartition, Offset])
        Async[F].pure((empty, empty))
      } else
        pool
          .run(conn, LeaderOperation)(admin => describePartitionStates(admin, conn, partitions))
          .attempt
          .flatMap {
            case Left(failure) =>
              val error = Left(KafkaErrorMapper.map(LeaderOperation, failure, conn.admin.apiTimeout.toMillis))
              Async[F].pure((error, error))
            case Right(unaskable) =>
              val askable = partitions.diff(unaskable.keySet)
              val skipped = BatchResult[TopicPartition, Offset](Map.empty, unaskable)
              if askable.isEmpty then
                logAllUnavailable(conn, unaskable.size).as((Right(skipped), Right(skipped)))
              else {
                val preparedChunks = prepareChunks(askable, conn.admin.partitionChunkSize)
                Semaphore[F](AdminBatch.bounded(conn.admin.parallelism).toLong).flatMap { bulkhead =>
                  Async[F].both(
                    listAskable(conn, preparedChunks, OffsetSpec.latest(), unaskable, Some(bulkhead))
                      .map(_.map(required)),
                    listAskable(conn, preparedChunks, OffsetSpec.earliest(), unaskable, Some(bulkhead))
                      .map(_.map(required))
                  )
                }
              }
          }

    override def offsetWindow(
        conn: ClusterConnection,
        partitions: Set[TopicPartition],
        timestampMs: Option[Long]
    )(using Monad[F]): F[Either[KuiError, OffsetWindowResult]] =
      if partitions.isEmpty then
        Async[F].pure(
          Right(
            OffsetWindowResult(
              leaderless = Set.empty,
              beginning = BatchResult.empty,
              end = BatchResult.empty,
              atTimestamp = BatchResult.empty
            )
          )
        )
      else
        pool
          .run(conn, Operation) { admin =>
            describePartitionStates(admin, conn, partitions).flatMap { unaskable =>
              val offline = unaskable.keySet
              val askable = partitions.diff(offline)
              if askable.isEmpty then
                logAllUnavailable(conn, unaskable.size).as(
                  OffsetWindowResult(
                    leaderless = offline,
                    beginning = BatchResult.empty,
                    end = BatchResult.empty,
                    atTimestamp = BatchResult.empty
                  )
                )
              else {
                val preparedChunks = prepareChunks(askable, conn.admin.partitionChunkSize)
                Semaphore[F](AdminBatch.bounded(conn.admin.parallelism).toLong).flatMap { bulkhead =>
                  val shared = Some(bulkhead)
                  val beginF =
                    listChunkedUniform(admin, conn, preparedChunks, OffsetSpec.earliest(), shared)
                      .map(required)
                  val endF =
                    listChunkedUniform(admin, conn, preparedChunks, OffsetSpec.latest(), shared)
                      .map(required)
                  val timeF = timestampMs match {
                    case None => Async[F].pure(BatchResult.empty[TopicPartition, Option[Offset]])
                    case Some(at) =>
                      listChunkedUniform(admin, conn, preparedChunks, OffsetSpec.forTimestamp(at), shared)
                  }
                  Async[F]
                    .both(beginF, Async[F].both(endF, timeF))
                    .map { case (begin, (end, times)) => OffsetWindowResult(offline, begin, end, times) }
                }
              }
            }
          }
          .attempt
          .map(_.leftMap(KafkaErrorMapper.map(Operation, _, conn.admin.apiTimeout.toMillis)))

    /** The end and beginning specs always resolve to a real offset, so a partition that came back without one
      * is a partition KUI has no answer for — a skip with a stated reason, never a substituted zero. A zero
      * here would read on screen as "this partition is empty", which is a different and quite specific lie.
      */
    private def required(
        result: BatchResult[TopicPartition, Option[Offset]]
    ): BatchResult[TopicPartition, Offset] = {
      val present = Map.newBuilder[TopicPartition, Offset]
      val missing = List.newBuilder[(TopicPartition, SkipReason)]
      result.values.foreach {
        case (partition, Some(offset)) =>
          val _ = present += (partition -> offset)
        case (partition, None) =>
          val _ = missing += (partition -> MissingOffsetReason)
      }
      val missingEntries = missing.result()
      val mergedSkipped =
        if missingEntries.isEmpty then result.skipped
        else result.skipped ++ missingEntries

      BatchResult(present.result(), mergedSkipped)
    }

    private def lookupUniform(
        conn: ClusterConnection,
        partitions: Set[TopicPartition],
        spec: OffsetSpec
    ): F[Either[KuiError, BatchResult[TopicPartition, Option[Offset]]]] =
      if partitions.isEmpty then Async[F].pure(Right(BatchResult.empty[TopicPartition, Option[Offset]]))
      else
        pool
          .run(conn, Operation) { admin =>
            describePartitionStates(admin, conn, partitions).flatMap { unaskable =>
              val askable = partitions.diff(unaskable.keySet)
              val skipped = BatchResult[TopicPartition, Option[Offset]](Map.empty, unaskable)

              if askable.isEmpty then logAllUnavailable(conn, unaskable.size).as(skipped)
              else {
                val preparedChunks = prepareChunks(askable, conn.admin.partitionChunkSize)
                listChunkedUniform(admin, conn, preparedChunks, spec, bulkhead = None)
                  .map(_.combine(skipped))
              }
            }
          }
          .attempt
          .map(_.leftMap(KafkaErrorMapper.map(Operation, _, conn.admin.apiTimeout.toMillis)))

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
              val askable = wanted.view.filterKeys(!unaskable.contains(_)).toList

              val skipped = BatchResult[TopicPartition, Option[Offset]](Map.empty, unaskable)

              // Every partition is offline or unavailable: there is nothing to ask, and asking would cost a
              // sixty-second timeout to learn what the metadata already said.
              if askable.isEmpty then logAllUnavailable(conn, unaskable.size).as(skipped)
              else
                AdminBatch
                  .chunkedBatch(
                    askable,
                    conn.admin.partitionChunkSize,
                    conn.admin.parallelism
                  )(chunk => listChunk(admin, conn, chunk))
                  .map(_.combine(skipped))
            }
          }
          .attempt
          .map(_.leftMap(KafkaErrorMapper.map(Operation, _, conn.admin.apiTimeout.toMillis)))

    private def listAskable(
        conn: ClusterConnection,
        preparedChunks: List[List[(TopicPartition, KafkaTopicPartition)]],
        spec: OffsetSpec,
        unaskable: Map[TopicPartition, SkipReason],
        bulkhead: Option[Semaphore[F]]
    ): F[Either[KuiError, BatchResult[TopicPartition, Option[Offset]]]] = {
      val skipped = BatchResult[TopicPartition, Option[Offset]](Map.empty, unaskable)
      pool
        .run(conn, Operation)(admin =>
          listChunkedUniform(admin, conn, preparedChunks, spec, bulkhead).map(_.combine(skipped))
        )
        .attempt
        .map(_.leftMap(KafkaErrorMapper.map(Operation, _, conn.admin.apiTimeout.toMillis)))
    }

    private def prepareChunks(
        askable: Set[TopicPartition],
        chunkSize: Int
    ): List[List[(TopicPartition, KafkaTopicPartition)]] = {
      val prepared = askable.iterator.map(p => (p, AdminConversions.kafkaPartition(p))).toList
      AdminBatch.chunks(prepared, chunkSize)
    }

    private def listChunkedUniform(
        admin: Admin,
        conn: ClusterConnection,
        preparedChunks: List[List[(TopicPartition, KafkaTopicPartition)]],
        spec: OffsetSpec,
        bulkhead: Option[Semaphore[F]]
    ): F[BatchResult[TopicPartition, Option[Offset]]] =
      if preparedChunks.isEmpty then Async[F].pure(BatchResult.empty[TopicPartition, Option[Offset]])
      else
        preparedChunks
          .parTraverseN(AdminBatch.bounded(conn.admin.parallelism)) { chunk =>
            withBulkhead(bulkhead)(listChunkUniform(admin, conn, chunk, spec))
          }
          .map(BatchResult.combineAll)

    private def withBulkhead[A](bulkhead: Option[Semaphore[F]])(fa: F[A]): F[A] =
      bulkhead.fold(fa)(_.permit.use(_ => fa))

    private def logAllUnavailable(conn: ClusterConnection, count: Int): F[Unit] =
      AdminLogging.bestEffort(log)(
        _.debug(
          s"cluster ${conn.id.value}: all $count partition(s) are leaderless or " +
            "unavailable; no listOffsets call was made"
        )
      )

    private def listChunkUniform(
        admin: Admin,
        conn: ClusterConnection,
        prepared: List[(TopicPartition, KafkaTopicPartition)],
        spec: OffsetSpec
    ): F[BatchResult[TopicPartition, Option[Offset]]] =
      KafkaFutures.withPending(
        acquire = Async[F].delay {
          val request = java.util.HashMap.newHashMap[KafkaTopicPartition, OffsetSpec](prepared.size)
          prepared.foreach { case (_, kafkaTp) =>
            val _ = request.put(kafkaTp, spec)
          }
          admin.listOffsets(request, new ListOffsetsOptions())
        },
        pending = result => prepared.flatMap((_, kafkaTp) => Try(result.partitionResult(kafkaTp)).toOption)
      ) { result =>
        prepared
          .parTraverseN(AdminBatch.bounded(conn.admin.parallelism)) { case (partition, kafkaTp) =>
            awaitPartitionOffset(result, kafkaTp).map(partition -> _)
          }
          .map(BatchResult.fromOutcomes)
      }

    private def listChunk(
        admin: Admin,
        conn: ClusterConnection,
        chunk: List[(TopicPartition, OffsetSpec)]
    ): F[BatchResult[TopicPartition, Option[Offset]]] = {
      val prepared =
        chunk.map((partition, spec) => (partition, AdminConversions.kafkaPartition(partition), spec))

      KafkaFutures.withPending(
        acquire = Async[F].delay {
          val request = java.util.HashMap.newHashMap[KafkaTopicPartition, OffsetSpec](prepared.size)
          prepared.foreach { case (_, kafkaTp, spec) =>
            val _ = request.put(kafkaTp, spec)
          }
          admin.listOffsets(request, new ListOffsetsOptions())
        },
        pending = result => prepared.flatMap((_, kafkaTp, _) => Try(result.partitionResult(kafkaTp)).toOption)
      ) { result =>
        prepared
          .parTraverseN(AdminBatch.bounded(conn.admin.parallelism)) { case (partition, kafkaTp, _) =>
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
        .parTraverseN(AdminBatch.bounded(conn.admin.parallelism))(chunk =>
          describeTopicChunk(admin, conn, chunk, byTopic)
        )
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
          .parTraverseN(AdminBatch.bounded(conn.admin.parallelism)) { topicName =>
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
  }
}
