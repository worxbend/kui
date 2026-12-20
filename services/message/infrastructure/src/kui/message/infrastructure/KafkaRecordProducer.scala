package kui.message.infrastructure

import java.time.Instant

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import cats.Parallel
import cats.effect.kernel.{Async, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Chunk
import fs2.io.file.Files
import fs2.kafka.{Header, HeaderSerializer, Headers, KafkaProducer, ProducerRecord, ProducerSettings}
import org.apache.kafka.clients.producer.{ProducerConfig, RecordMetadata}
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.{KafkaErrorMapper, ProducerFactory}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, TopicName}
import kui.message.application.produce.{RawProducerRecord, RecordProducer, RecordProducers}
import kui.message.domain.ProducedAt

/** [[RecordProducer]] over a real Kafka producer.
  *
  * ==Everything Kafka-shaped stops here==
  *
  * A `ProducerRecord`, a `RecordMetadata` and a `KafkaException` exist in this file and nowhere above it,
  * which is the same rule [[KafkaBrowseConsumer]] keeps for the read path and for the same reason: the layers
  * above are testable without a broker precisely because they cannot name a Kafka type.
  *
  * ==Why fs2-kafka here and the raw client for browsing==
  *
  * They are genuinely different problems. A browse assigns explicit partitions, seeks each to a computed
  * offset and cares about the timing of a single `poll`, which fs2-kafka's subscription-shaped consumer hides
  * rather than helps. A produce is a fire-and-await with a callback, which is exactly what fs2-kafka's
  * `produce` already is — it hands back a nested effect: the outer one completes when the record is
  * *buffered* and the inner one when the broker has *acknowledged* it. That shape is what makes the batch
  * below one round trip's worth of latency rather than n.
  *
  * ==How a batch reports per record==
  *
  * Every record is dispatched first, then every acknowledgement is awaited. Dispatching all of them into one
  * producer's buffer before awaiting any is what lets the client batch them; awaiting them one at a time
  * afterwards is what lets a failure be attributed to the record that caused it. Awaiting each dispatch
  * before making the next would be correct, sequential and roughly a hundred times slower on a batch of a
  * hundred.
  *
  * There is no rollback and there is no transaction. A record the broker has accepted is written, and a batch
  * that fails halfway says which half — see [[RecordProducer.send]].
  */
final class KafkaRecordProducer[F[_]: Async] private (
    producer: KafkaProducer[F, Array[Byte], Array[Byte]],
    apiTimeoutMs: Long
) extends RecordProducer[F] {

  def partitionCount(topic: TopicName): F[Either[KuiError, Int]] =
    producer
      .partitionsFor(topic.value)
      .map(_.size)
      .attempt
      .map {
        case Left(failure) => KafkaErrorMapper.map("partitionsFor", failure, apiTimeoutMs).asLeft[Int]
        // An empty partition list means the broker has no such topic, which is a 404 rather than a
        // produce that silently goes nowhere.
        //
        // It is worth being honest about what this does *not* protect against. On a broker configured
        // with `auto.create.topics.enable=true` — the quickstart's, and many a development cluster's —
        // the metadata request itself creates the topic, so this check finds the partitions of a topic
        // that did not exist a moment ago and the produce succeeds. No Kafka client can avoid that: any
        // metadata lookup has the same effect, so there is nothing to ask that does not create it. The
        // remedy is the broker setting, and KUI never creates a topic of its own accord.
        case Right(0) =>
          ApplicationError.NotFound("topic", topic.value, ErrorCode.TopicNotFound).asLeft[Int]
        case Right(count) => count.asRight[KuiError]
      }

  def send(
      records: List[RawProducerRecord]
  ): F[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
    KafkaRecordProducer
      .dispatch(records, KafkaRecordProducer.stopsDispatch)(record =>
        producer.produce(Chunk.singleton(kafkaRecordOf(record)))
      )
      .map(_.map {
        case Left(failure) => KafkaErrorMapper.map("produce", failure, apiTimeoutMs).asLeft[ProducedAt]
        case Right(acknowledged) => producedAt(acknowledged)
      }.asRight[KuiError])

  /** The broker's acknowledgement, as the domain's own type.
    *
    * fs2-kafka answers with the records it sent paired with their metadata; a chunk of one produces one pair.
    * An empty chunk cannot happen — every dispatch above carries exactly one record — and is reported rather
    * than assumed away, because "assumed away" is how an empty acknowledgement becomes an exception in a
    * `head` call three releases later.
    */
  private def producedAt(
      acknowledged: Chunk[(ProducerRecord[Array[Byte], Array[Byte]], RecordMetadata)]
  ): Either[KuiError, ProducedAt] =
    acknowledged.head match {
      case None =>
        ApplicationError
          .Unsupported("the broker acknowledged a produce without saying where the record landed")
          .asLeft[ProducedAt]

      case Some((_, metadata)) =>
        ProducedAt(
          partition = PartitionId.unsafe(metadata.partition),
          offset = Offset.unsafe(metadata.offset),
          timestamp = Instant.ofEpochMilli(metadata.timestamp)
        ).asRight[KuiError]
    }

  /** A header's value, serialised as Kafka wants it: `None` becomes a `null` array, not an empty one, so a
    * header explicitly carrying no value stays distinguishable from one whose value merely happens to be
    * empty — the same distinction `key` and `value` get below, and the one Spring's dead-letter machinery
    * reads by.
    */
  private given HeaderSerializer[Option[Array[Byte]]] = HeaderSerializer.identity.option

  /** One record, as Kafka wants it.
    *
    * `key` and `value` are handed through as `null` when absent, because that is what Kafka's own record
    * takes and what the two absences *mean*: no key at all, and — for the value — a tombstone. Substituting
    * an empty array for either would produce an ordinary record with an empty payload, which is a different
    * record and breaks compaction for whoever relies on it.
    */
  private def kafkaRecordOf(record: RawProducerRecord): ProducerRecord[Array[Byte], Array[Byte]] = {
    val base = ProducerRecord(record.topic.value, record.key.orNull, record.value.orNull)
      .withHeaders(
        Headers.fromSeq(record.headers.map(header => Header(header.key, header.value)))
      )

    val timestamped =
      record.timestamp.fold(base)(timestamp => base.withTimestamp(timestamp.toEpochMilli))

    record.partition.fold(timestamped)(partition => timestamped.withPartition(partition.value))
  }
}

object KafkaRecordProducer {

  /** How long closing a per-request producer may wait for the broker before the finaliser stops blocking.
    *
    * Matches [[KafkaBrowseConsumer.CloseTimeout]]. fs2-kafka defaults `closeTimeout` to 60 seconds, which
    * would pin a blocking-pool thread for a full minute on cancellation or broker outage and delay
    * `MutationGuard`'s `Unknown` audit and TLS keystore cleanup.
    */
  val CloseTimeout: FiniteDuration = 5.seconds

  /** Bounded default `buffer.memory` (4 MiB) applied to per-request producers when not explicitly set in
    * cluster properties. Kafka defaults to 32 MiB per producer, which multiplies under concurrent writes.
    */
  val DefaultBufferMemoryBytes: Long = 4L * 1024L * 1024L

  /** Default per-cluster cap on concurrently open produce/resend Kafka producers. */
  val DefaultMaxConcurrentPerCluster: Int = 8

  /** Applies the per-request producer's bounded close timeout and default `buffer.memory` cap on top of
    * [[ProducerFactory.settings]], preserving any operator-supplied `buffer.memory` override.
    */
  private[infrastructure] def configure[F[_]](
      settings: ProducerSettings[F, Array[Byte], Array[Byte]]
  ): ProducerSettings[F, Array[Byte], Array[Byte]] = {
    val withTimeout = settings.withCloseTimeout(CloseTimeout)
    if withTimeout.properties.contains(ProducerConfig.BUFFER_MEMORY_CONFIG) then withTimeout
    else withTimeout.withProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, DefaultBufferMemoryBytes.toString)
  }

  /** Acquires `acquire` as an `Either` and swallows teardown failures best-effort with a warning.
    *
    * A producer whose broker has gone away can throw during `close`, and letting that exception escape
    * `Resource.use` would discard an already-committed `ProducedAt` or `ResendResult` receipt and mis-audit
    * the mutation as `Failed`.
    */
  private[infrastructure] def openSafely[F[_]: Async, A](
      acquire: Resource[F, A],
      logger: StructuredLogger[F]
  ): Resource[F, Either[Throwable, A]] =
    Resource
      .makeCase(acquire.allocatedCase.attempt) {
        case (Left(_), _) => Async[F].unit
        case (Right((_, release)), exitCase) =>
          release(exitCase).handleErrorWith(cause =>
            Async[F]
              .defer(
                logger.warn(cause)(
                  "closing the Kafka producer failed; the produce operation itself finished"
                )
              )
              .handleError(_ => ())
          )
      }
      .map(_.map(_._1))

  /** Dispatch errors belong to that record, not to the entire already-dispatched batch.
    *
    * Unless `stopDispatchOn` says the failure is about the connection rather than the record. Each dispatch
    * can block for up to `max.block.ms` waiting for metadata, so carrying on after "the broker is
    * unreachable" multiplies that wait by every remaining record — thirty seconds times a thousand records is
    * a request that never answers. Records not yet dispatched then fail fast with that same error, while
    * every record already dispatched is still awaited, so each outcome stays attributed to its own record.
    */
  private[infrastructure] def dispatch[F[_]: Async, A, B](
      records: List[A],
      stopDispatchOn: Throwable => Boolean = (_: Throwable) => false
  )(
      send: A => F[F[B]]
  ): F[List[Either[Throwable, B]]] = {
    def dispatchAll(
        rest: List[A],
        dispatched: Vector[Either[Throwable, F[B]]]
    ): F[Vector[Either[Throwable, F[B]]]] =
      rest match {
        case Nil => dispatched.pure[F]
        case record :: tail =>
          Async[F].defer(send(record)).attempt.flatMap {
            case Left(error) if stopDispatchOn(error) =>
              (dispatched ++ Vector.fill(rest.size)(error.asLeft[F[B]])).pure[F]
            case outcome => dispatchAll(tail, dispatched :+ outcome)
          }
      }

    dispatchAll(records, Vector.empty).flatMap(
      _.toList.traverse {
        case Left(error) => error.asLeft[B].pure[F]
        case Right(pending) => pending.attempt
      }
    )
  }

  /** A dispatch failure that says the connection is gone, so the rest of the batch cannot fare better. */
  private[infrastructure] def stopsDispatch(failure: Throwable): Boolean =
    KafkaErrorMapper.classify(failure) == KafkaErrorMapper.FailureClass.Reconnect

  /** Builds a [[RecordProducers]] bounded by a per-cluster concurrency bulkhead.
    *
    * Each known cluster receives its own fail-fast semaphore of `maxConcurrentPerCluster` permits so
    * concurrent produce/resend requests against one cluster cannot exhaust heap or connections, nor starve
    * sibling clusters. Saturation fails fast with `KUI-UPSTREAM-UNAVAILABLE` (503, retryable) without opening
    * a producer, and permits are released only after the inner producer finalizer completes.
    */
  def boundedResource[F[_]: {Async, Parallel, Files}](
      connections: ClusterId => Option[ClusterConnection],
      logger: StructuredLogger[F],
      maxConcurrentPerCluster: Int = DefaultMaxConcurrentPerCluster
  ): F[RecordProducers[F]] = {
    val underlying = resource[F](connections, logger)
    bounded[F, RecordProducer[F]](
      maxConcurrentPerCluster,
      underlying.forCluster,
      connections(_).isDefined
    ).map { openBounded =>
      new RecordProducers[F] {
        def forCluster(cluster: ClusterId): Resource[F, Either[KuiError, RecordProducer[F]]] =
          openBounded(cluster)
      }
    }
  }

  /** Generic per-cluster bulkhead wrapper used by [[boundedResource]], testable without a broker. */
  private[infrastructure] def bounded[F[_]: Async, A](
      maxConcurrentPerCluster: Int,
      open: ClusterId => Resource[F, Either[KuiError, A]],
      isKnownCluster: ClusterId => Boolean
  ): F[ClusterId => Resource[F, Either[KuiError, A]]] = {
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

      (cluster: ClusterId) =>
        if !isKnownCluster(cluster) then open(cluster)
        else
          Resource.eval(semaphoreFor(cluster)).flatMap { sem =>
            Resource
              .make(sem.tryAcquire)(acquired => Async[F].whenA(acquired)(sem.release))
              .flatMap {
                case false =>
                  Resource.pure[F, Either[KuiError, A]](bulkheadFull(cluster).asLeft)
                case true =>
                  open(cluster)
              }
          }
    }
  }

  private def bulkheadFull(cluster: ClusterId): KuiError =
    InfrastructureError.Remote(
      ErrorCode.UpstreamUnavailable,
      s"too many concurrent producers are open for cluster '${cluster.value}'; retry shortly",
      Nil
    )

  /** A producer per cluster, opened for one request and closed when it ends or is cancelled.
    *
    * Per request rather than pooled, and that is worth defending because a producer is the one Kafka client
    * it is normally right to keep. KUI's produce traffic is a person pressing a button: a pool would hold a
    * connection and a sender thread per configured cluster forever, in a process whose ordinary state is
    * "nobody is publishing anything". The cost of opening one is a connection and a metadata fetch, paid on
    * an operation whose latency is already dominated by `acks=all`.
    *
    * Cancelling releases the producer. It does not un-write a record the broker has already accepted, and
    * nothing above this line claims otherwise.
    */
  def resource[F[_]: {Async, Parallel, Files}](
      connections: ClusterId => Option[ClusterConnection],
      logger: StructuredLogger[F]
  ): RecordProducers[F] =
    new RecordProducers[F] {

      def forCluster(cluster: ClusterId): Resource[F, Either[KuiError, RecordProducer[F]]] =
        connections(cluster) match {
          case None =>
            Resource.pure(
              ApplicationError.NotFound("cluster", cluster.value, ErrorCode.ClusterNotFound).asLeft
            )

          case Some(connection) =>
            ProducerFactory.settings[F](connection, Some(logger)).flatMap {
              case Left(error) => Resource.pure[F, Either[KuiError, RecordProducer[F]]](error.asLeft)
              case Right(settings) =>
                // The constructor is inside the mapper for the same reason the browse consumer's is:
                // building a client resolves `bootstrap.servers` eagerly and throws when no address
                // resolves, which is what a stopped broker looks like from inside a container. Uncaught,
                // that escapes as `KUI-INTERNAL` while every other screen says the broker is unavailable.
                openSafely(KafkaProducer.resource(configure(settings)), logger)
                  .map(
                    _.bimap(
                      KafkaErrorMapper.map("openProducer", _, connection.admin.apiTimeout.toMillis),
                      producer => new KafkaRecordProducer[F](producer, connection.admin.apiTimeout.toMillis)
                    )
                  )
            }
        }
    }
}
