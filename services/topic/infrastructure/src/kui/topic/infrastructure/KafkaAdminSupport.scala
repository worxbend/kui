package kui.topic.infrastructure

import cats.effect.kernel.Async
import cats.syntax.all.*
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.{AdminInvalidation, KafkaFutures}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.{ClusterId, TopicName}
import kui.topic.domain as dom

/** Shared Kafka Admin plumbing for [[KafkaTopicAdmin]] and [[KafkaTopicWriter]].
  *
  * Centralises connection lookup, failure unwrapping/logging, sanitized exception naming (ADR-023), and
  * short-circuiting batched loops so read and write adapters cannot drift.
  */
private[infrastructure] object KafkaAdminSupport {

  /** Resolves `cluster`, runs `call`, unwraps and logs any failure with its stack trace, and maps it to a
    * domain [[dom.TopicError]].
    */
  def withConnection[F[_]: Async, A](
      connections: ClusterId => Option[ClusterConnection],
      logger: StructuredLogger[F],
      operationKind: String,
      mapError: (Throwable, Option[TopicName]) => dom.TopicError
  )(cluster: ClusterId, topic: Option[TopicName] = None)(
      call: ClusterConnection => F[A]
  ): F[Either[dom.TopicError, A]] =
    connections(cluster) match {
      case None => dom.TopicError.ClusterNotFound(cluster).asLeft[A].pure[F]
      case Some(connection) =>
        call(connection).attempt.flatMap {
          case Right(value) => value.asRight[dom.TopicError].pure[F]
          case Left(failure) =>
            val unwrapped = KafkaFutures.unwrap(failure)
            val mapped = mapError(unwrapped, topic)
            logFailure(logger, operationKind, cluster, topic, mapped, unwrapped).as(Left(mapped))
        }
    }

  def logFailure[F[_]](
      logger: StructuredLogger[F],
      operationKind: String,
      cluster: ClusterId,
      topic: Option[TopicName],
      mapped: dom.TopicError,
      unwrapped: Throwable
  ): F[Unit] = {
    val target = topic.fold(s"cluster '${cluster.value}'")(name =>
      s"topic '${name.value}' on cluster '${cluster.value}'"
    )
    val message = s"Kafka admin $operationKind failed for $target (${mapped.getClass.getSimpleName})"
    mapped match {
      case _: dom.TopicError.Unreachable => logger.warn(unwrapped)(message)
      case _ => logger.debug(unwrapped)(message)
    }
  }

  /** KUI's words for a failure, from the exception's class and never its message.
    *
    * A Kafka exception's message routinely carries the bootstrap string and, on some SASL paths, the
    * principal. The original goes to the log with its stack trace; the class name goes to the user.
    */
  def describe(failure: Throwable): String = {
    val name = KafkaFutures.unwrap(failure).getClass.getSimpleName
    if name.endsWith("Exception") then name.dropRight("Exception".length) else name
  }

  def isReconnectOrTimeout(failure: Throwable): Boolean =
    AdminInvalidation.isReconnectClass(failure) ||
      KafkaFutures.unwrap(failure).isInstanceOf[java.util.concurrent.TimeoutException]

  /** Runs `runBatch` over `items` chunked by `batchSize`, accumulating key-value results.
    *
    * Reconnect/timeout failures short-circuit remaining batches (returning `(acc, true)`) to avoid timeout
    * amplification; other failures log via `onBatchFailure` and continue with the remaining batches.
    */
  def runBatched[F[_]: Async, I, K, V](
      items: List[I],
      batchSize: Int
  )(
      runBatch: List[I] => F[List[(K, V)]],
      onAbort: (Throwable, Int) => F[Unit],
      onBatchFailure: (Throwable, Int) => F[Unit]
  ): F[(Map[K, V], Boolean)] =
    if items.isEmpty then (Map.empty[K, V], false).pure[F]
    else
      (items.grouped(batchSize).toList, Map.empty[K, V]).tailRecM {
        case (Nil, acc) => Right((acc, false)).pure[F]
        case (batch :: rest, acc) =>
          runBatch(batch).attempt.flatMap {
            case Right(entries) => Left((rest, acc ++ entries)).pure[F]
            case Left(failure) if isReconnectOrTimeout(failure) =>
              onAbort(KafkaFutures.unwrap(failure), rest.size + 1).as(Right((acc, true)))
            case Left(failure) =>
              onBatchFailure(KafkaFutures.unwrap(failure), batch.size).as(Left((rest, acc)))
          }
      }
}
