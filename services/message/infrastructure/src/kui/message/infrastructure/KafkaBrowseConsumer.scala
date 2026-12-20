package kui.message.infrastructure

import java.time.Instant
import java.{lang as jl, util as ju}

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.jdk.CollectionConverters.*

import cats.effect.kernel.{Async, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.io.file.Files
import org.apache.kafka.clients.consumer.{CloseOptions, ConsumerRecord, KafkaConsumer}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.utils.Utils
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.{ConsumerFactory, KafkaErrorMapper}
import kui.kernel.browse.IsolationLevel
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.message.application.{RawHeader, RawRecord}
import kui.message.domain.TimestampType

/** [[BrowseConsumer]] over a real Kafka consumer.
  *
  * ==Everything Kafka-shaped stops here==
  *
  * A `ConsumerRecord`, a `TopicPartition` and a `KafkaException` all exist inside this file and nowhere above
  * it. That is the whole reason the port exists: the arithmetic of seeking and window-walking is tested
  * against an in-memory log, and this file is the thin, boring half that a Testcontainers suite covers.
  *
  * ==Why the raw client and not fs2-kafka==
  *
  * fs2-kafka's consumer stream is built around subscription and rebalance. A browse does neither: it assigns
  * explicit partitions, seeks each to a computed offset, and reads a bounded window. Doing that through a
  * stream that expects to own the assignment is more code, not less, and it hides the one call whose timing
  * this milestone cares about — `poll`. The *settings* still come from [[kui.kafka.ConsumerFactory]], so the
  * security handling, the client id and the four KUI defaults (`enable.auto.commit=false` above all) are the
  * shared ones and cannot drift.
  *
  * ==Threading and cancellation==
  *
  * Every call runs on the blocking pool, because every one of them is a blocking network call. The consumer
  * is not thread-safe and is used from one fiber at a time by construction: it is created per browse, inside
  * that browse's `Resource`, and closed when the browse ends or is cancelled. Closing it is what actually
  * releases the broker connection when a browser tab goes away.
  */
final class KafkaBrowseConsumer[F[_]: Async] private (
    consumer: KafkaConsumer[Array[Byte], Array[Byte]],
    apiTimeoutMs: Long
) extends BrowseConsumer[F] {

  import KafkaBrowseConsumer.*

  def partitions(topic: TopicName): F[Either[KuiError, List[PartitionId]]] =
    attempt("partitionsFor") {
      Option(consumer.partitionsFor(topic.value)).toList
        .flatMap(_.asScala.toList)
        .map(info => PartitionId.unsafe(info.partition))
    }.map {
      // An empty partition list means the broker has no such topic. It is a 404 and never an empty
      // page: "this topic does not exist" and "this topic has no records" send a user to different
      // places, and only one of them is their own typo.
      case Right(Nil) => ApplicationError.NotFound("topic", topic.value, ErrorCode.TopicNotFound).asLeft
      case other => other
    }

  def beginningOffsets(
      topic: TopicName,
      partitions: List[PartitionId]
  ): F[Either[KuiError, Map[PartitionId, Long]]] =
    attempt("beginningOffsets")(
      offsetsOf(consumer.beginningOffsets(topicPartitions(topic, partitions)))
    )

  def endOffsets(
      topic: TopicName,
      partitions: List[PartitionId]
  ): F[Either[KuiError, Map[PartitionId, Long]]] =
    attempt("endOffsets")(offsetsOf(consumer.endOffsets(topicPartitions(topic, partitions))))

  def offsetsForTimes(
      topic: TopicName,
      partitions: List[PartitionId],
      millis: Long
  ): F[Either[KuiError, Map[PartitionId, Option[Long]]]] =
    attempt("offsetsForTimes") {
      val query: ju.Map[TopicPartition, jl.Long] =
        partitions
          .map(partition => new TopicPartition(topic.value, partition.value) -> jl.Long.valueOf(millis))
          .toMap
          .asJava

      consumer
        .offsetsForTimes(query)
        .asScala
        .map((partition, found) =>
          // `null` here is Kafka saying "nothing was written to this partition at or after that
          // moment". It is a real answer and it is not offset zero; the planner turns it into "start
          // at the end", so the partition contributes nothing rather than contributing everything.
          PartitionId.unsafe(partition.partition) -> Option(found).map(_.offset)
        )
        .toMap
    }

  def assign(topic: TopicName, partitions: List[PartitionId]): F[Either[KuiError, Unit]] =
    attempt("assign")(consumer.assign(topicPartitions(topic, partitions)))

  def seek(topic: TopicName, partition: PartitionId, offset: Long): F[Either[KuiError, Unit]] =
    attempt("seek")(consumer.seek(new TopicPartition(topic.value, partition.value), offset))

  def poll(timeout: FiniteDuration): F[Either[KuiError, List[RawRecord]]] =
    attempt("poll") {
      consumer
        .poll(java.time.Duration.ofMillis(timeout.toMillis))
        .asScala
        .toList
        .map(rawRecordOf)
    }

  def positions: F[Either[KuiError, Map[PartitionId, Long]]] =
    attempt("position") {
      consumer
        .assignment()
        .asScala
        .toList
        .map(partition => PartitionId.unsafe(partition.partition) -> consumer.position(partition))
        .toMap
    }

  /** One blocking consumer call, woken rather than abandoned when its fiber is cancelled.
    *
    * `Async.blocking` alone cannot interrupt a `KafkaConsumer` call: a browse whose deadline expired or whose
    * SSE client went away would leave a blocking-pool thread pinned inside `poll` or `endOffsets` for up to
    * `default.api.timeout.ms`, and the `Resource` finaliser would then race `close` against a call still
    * using the (not thread-safe) consumer. `wakeup()` is the one method Kafka documents as safe from another
    * thread, and it makes the blocked call throw `WakeupException` promptly.
    */
  private def attempt[A](operation: String)(thunk: => A): F[Either[KuiError, A]] =
    wakingOnCancel(Async[F].delay(consumer.wakeup()))(Async[F].blocking(thunk))
      .map(_.asRight[KuiError])
      .handleError(t => KafkaErrorMapper.map(operation, t, apiTimeoutMs).asLeft[A])
}

object KafkaBrowseConsumer {

  /** A consumer for one browse of one cluster, closed when that browse ends or is cancelled.
    *
    * The `Either` is part of the result rather than a raised failure because the two things that can go wrong
    * here — a cluster this deployment does not have, and connection material the client refuses — are both
    * answers a browse reports as its terminal `error` event.
    *
    * @param connections
    *   the configured clusters. `None` is `KUI-CLUSTER-NOT-FOUND`, which is a 404 at the edge.
    */
  /** How long closing a browse consumer may take before the finaliser stops waiting for the broker.
    *
    * The no-argument `close()` waits up to thirty seconds, and on a broker that has gone away it does: the
    * finaliser of a cancelled browse would hold the request open long after its deadline.
    */
  val CloseTimeout: FiniteDuration = 5.seconds

  /** Default per-cluster cap on concurrently open browse/track/resend Kafka consumers. */
  val DefaultMaxConcurrentPerCluster: Int = 16

  /** Builds a consumer resource factory bounded by a per-cluster concurrency bulkhead.
    *
    * Each known cluster receives its own fail-fast semaphore of `maxConcurrentPerCluster` permits so one busy
    * cluster cannot starve sibling clusters or exhaust heap/sockets with unbounded `KafkaConsumer` instances.
    * When a cluster's bulkhead is saturated, requests fail fast with `KUI-UPSTREAM-UNAVAILABLE` (503,
    * retryable) without allocating a consumer. Permits are released only after the inner consumer finalizer
    * finishes closing.
    */
  def boundedResource[F[_]: {Async, Files}](
      connections: ClusterId => Option[ClusterConnection],
      logger: StructuredLogger[F],
      maxConcurrentPerCluster: Int = DefaultMaxConcurrentPerCluster
  ): F[(ClusterId, IsolationLevel) => Resource[F, Either[KuiError, BrowseConsumer[F]]]] =
    bounded[F, BrowseConsumer[F]](
      maxConcurrentPerCluster,
      resource[F](connections, logger),
      connections(_).isDefined
    )

  /** Generic per-cluster bulkhead wrapper used by [[boundedResource]], testable without a broker. */
  private[infrastructure] def bounded[F[_]: Async, A](
      maxConcurrentPerCluster: Int,
      open: (ClusterId, IsolationLevel) => Resource[F, Either[KuiError, A]],
      isKnownCluster: ClusterId => Boolean
  ): F[(ClusterId, IsolationLevel) => Resource[F, Either[KuiError, A]]] = {
    val limit = math.max(1, maxConcurrentPerCluster).toLong
    (Ref.of[F, Map[ClusterId, Semaphore[F]]](Map.empty), Semaphore[F](1L)).mapN { (permits, lock) =>
      def semaphoreFor(cluster: ClusterId): F[Semaphore[F]] =
        permits.get.map(_.get(cluster)).flatMap {
          case Some(sem) => sem.pure[F]
          case None =>
            lock.permit.use { _ =>
              permits.get.map(_.get(cluster)).flatMap {
                case Some(sem) => sem.pure[F]
                case None =>
                  Semaphore[F](limit).flatTap(sem => permits.update(_.updated(cluster, sem)))
              }
            }
        }

      (cluster: ClusterId, isolation: IsolationLevel) =>
        if !isKnownCluster(cluster) then open(cluster, isolation)
        else
          Resource.eval(semaphoreFor(cluster)).flatMap { sem =>
            Resource
              .make(sem.tryAcquire)(acquired => Async[F].whenA(acquired)(sem.release))
              .flatMap {
                case false =>
                  Resource.pure[F, Either[KuiError, A]](bulkheadFull(cluster).asLeft)
                case true =>
                  open(cluster, isolation)
              }
          }
    }
  }

  private def bulkheadFull(cluster: ClusterId): KuiError =
    InfrastructureError.Remote(
      ErrorCode.UpstreamUnavailable,
      s"too many concurrent browse consumers are open for cluster '${cluster.value}'; retry shortly",
      Nil
    )

  /** Runs `blocking` so that cancelling the caller invokes `wakeup` and then waits for `blocking` to exit.
    *
    * The wait is the point: the consumer is released only after nothing is using it any more, so the
    * finaliser's `close` never overlaps a call still in flight on another thread.
    */
  private[infrastructure] def wakingOnCancel[F[_]: Async, A](wakeup: F[Unit])(blocking: F[A]): F[A] =
    Async[F].uncancelable { poll =>
      Async[F].start(blocking).flatMap { fiber =>
        Async[F].onCancel(poll(fiber.joinWithNever), wakeup.attempt.void >> fiber.join.void)
      }
    }

  /** The adapter over an already-constructed consumer, for suites that drive it without a broker. */
  private[infrastructure] def over[F[_]: Async](
      consumer: KafkaConsumer[Array[Byte], Array[Byte]],
      apiTimeoutMs: Long
  ): BrowseConsumer[F] =
    new KafkaBrowseConsumer[F](consumer, apiTimeoutMs)

  def resource[F[_]: {Async, Files}](
      connections: ClusterId => Option[ClusterConnection],
      logger: StructuredLogger[F]
  )(cluster: ClusterId, isolation: IsolationLevel): Resource[F, Either[KuiError, BrowseConsumer[F]]] =
    connections(cluster) match {
      case None =>
        Resource.pure(
          ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound).asLeft
        )

      case Some(connection) =>
        ConsumerFactory.settings[F](connection, None, Some(logger)).flatMap {
          case Left(error) => Resource.pure[F, Either[KuiError, BrowseConsumer[F]]](error.asLeft)
          case Right(settings) =>
            // The constructor is inside the mapper too, and that is not belt-and-braces.
            // `new KafkaConsumer(...)` resolves `bootstrap.servers` eagerly and throws a `ConfigException`
            // when no address resolves — which is what a stopped broker looks like from inside a container.
            // Uncaught, that escaped this `Resource` as a raised exception and the browse ended with
            // `KUI-INTERNAL` / "Internal error", while every other screen in the product said
            // `KUI-UPSTREAM-UNAVAILABLE` about the very same broker. `KafkaErrorMapper` already has a case
            // for it; the failure simply never reached the mapper.
            Resource
              .make(create[F](settings.properties, isolation).attempt)(closeQuietly[F](_, logger))
              .map(
                _.bimap(
                  KafkaErrorMapper.map("openBrowseConsumer", _, connection.admin.apiTimeout.toMillis),
                  consumer => new KafkaBrowseConsumer[F](consumer, connection.admin.apiTimeout.toMillis)
                )
              )
        }
    }

  /** The one Kafka property this file sets that the shared factory does not.
    *
    * Isolation is per browse and not per cluster — a user asking to see uncommitted records is asking about
    * this read, not reconfiguring their deployment — so it is applied here, where the browse's own choice is
    * in hand.
    */
  val IsolationKey: String = "isolation.level"

  private def create[F[_]: Async](
      properties: Map[String, String],
      isolation: IsolationLevel
  ): F[KafkaConsumer[Array[Byte], Array[Byte]]] =
    Async[F].blocking {
      val configured: ju.Map[String, AnyRef] =
        properties
          .updated(IsolationKey, isolation.kafkaConfigValue)
          .map((key, value) => key -> (value: AnyRef))
          .asJava

      new KafkaConsumer[Array[Byte], Array[Byte]](
        configured,
        new ByteArrayDeserializer,
        new ByteArrayDeserializer
      )
    }

  /** Runs `close` and swallows any teardown failure after logging a best-effort warning. */
  private[infrastructure] def closeSafely[F[_]: Async](
      close: F[Unit],
      logger: StructuredLogger[F]
  ): F[Unit] =
    close.handleErrorWith(t =>
      Async[F]
        .defer(logger.warn(t)("closing the browse consumer failed; the browse itself finished"))
        .handleError(_ => ())
    )

  /** Closing must not fail the browse it is finishing.
    *
    * A consumer whose broker has already gone away throws on close, and a `Resource` finaliser that raised
    * would replace the answer the user was about to receive with an exception about tidying up. The failure
    * is logged, because a consumer that cannot be closed is worth knowing about, and swallowed, because it is
    * not the caller's problem.
    */
  private def closeQuietly[F[_]: Async](
      consumer: Either[Throwable, KafkaConsumer[Array[Byte], Array[Byte]]],
      logger: StructuredLogger[F]
  ): F[Unit] =
    consumer.fold(
      // Nothing was constructed, so there is nothing to close. The failure is already the browse's
      // terminal `error` event; logging it again here would double every such line.
      _ => Async[F].unit,
      open =>
        closeSafely(
          Async[F].blocking(
            open.close(CloseOptions.timeout(java.time.Duration.ofMillis(CloseTimeout.toMillis)))
          ),
          logger
        )
    )

  private def topicPartitions(topic: TopicName, partitions: List[PartitionId]): ju.List[TopicPartition] =
    partitions.map(partition => new TopicPartition(topic.value, partition.value)).asJava

  private def offsetsOf(raw: ju.Map[TopicPartition, jl.Long]): Map[PartitionId, Long] =
    raw.asScala.map((partition, offset) => PartitionId.unsafe(partition.partition) -> offset.longValue).toMap

  /** A Kafka record, as the layers above it are allowed to see it.
    *
    * `serializedKeySize` is `-1` for an absent key, which is Kafka's way of saying "there was none". It is
    * turned into zero here rather than carried up, because a size of minus one on a screen is a number a user
    * has to be taught to read, and the absence is already visible in the payload itself.
    */
  private[infrastructure] def rawRecordOf(record: ConsumerRecord[Array[Byte], Array[Byte]]): RawRecord = {
    val headers = record
      .headers()
      .asScala
      .toList
      .map(header => RawHeader(header.key, Option(header.value)))

    RawRecord(
      partition = PartitionId.unsafe(record.partition),
      offset = Offset.unsafe(record.offset),
      timestamp = Instant.ofEpochMilli(record.timestamp),
      timestampType = timestampTypeOf(record),
      key = Option(record.key),
      value = Option(record.value),
      headers = headers,
      keySize = math.max(0, record.serializedKeySize),
      valueSize = math.max(0, record.serializedValueSize),
      headersSize = headers.map(header => Utils.utf8Length(header.key) + header.value.fold(0)(_.length)).sum
    )
  }

  private def timestampTypeOf(record: ConsumerRecord[Array[Byte], Array[Byte]]): TimestampType =
    record.timestampType match {
      case org.apache.kafka.common.record.TimestampType.CREATE_TIME => TimestampType.CreateTime
      case org.apache.kafka.common.record.TimestampType.LOG_APPEND_TIME => TimestampType.LogAppendTime
      case _ => TimestampType.NoTimestamp
    }
}
