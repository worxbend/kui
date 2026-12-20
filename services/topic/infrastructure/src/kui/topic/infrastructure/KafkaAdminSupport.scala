package kui.topic.infrastructure

import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.matching.Regex

import cats.effect.kernel.{Async, Outcome, Sync}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.common.errors.{
  AuthenticationException,
  AuthorizationException,
  ClusterAuthorizationException,
  InvalidConfigurationException,
  UnsupportedVersionException
}
import org.typelevel.log4cats.StructuredLogger

import kui.kafka.{AdminInvalidation, KafkaClientConfigurationFailure, KafkaFutures}
import kui.kernel.cluster.ClusterConnection
import kui.kernel.{ClusterId, TopicName}
import kui.topic.domain as dom

/** Shared Kafka Admin plumbing for [[KafkaTopicAdmin]] and [[KafkaTopicWriter]].
  *
  * Centralises connection lookup, failure unwrapping/logging, sanitized exception naming (ADR-023), and
  * short-circuiting batched loops so read and write adapters cannot drift.
  */
private[infrastructure] object KafkaAdminSupport {

  /** Distinct wrapper around an effectful cluster-connection lookup so `KafkaTopicAdmin` and
    * `KafkaTopicWriter` can support both synchronous static lookups and live async profile lookups without
    * JVM function-type erasure conflicts.
    */
  final case class ConnectionLookup[F[_]](resolve: ClusterId => F[Option[ClusterConnection]])

  object ConnectionLookup {
    def sync[F[_]: cats.Applicative](
        connections: ClusterId => Option[ClusterConnection]
    ): ConnectionLookup[F] =
      ConnectionLookup(cluster => connections(cluster).pure[F])
  }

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
    withConnectionF(ConnectionLookup.sync[F](connections), logger, operationKind, mapError)(cluster, topic)(
      call
    )

  /** Effectful counterpart of [[withConnection]] supporting live `ClusterProfiles` lookups. */
  def withConnectionF[F[_]: Async, A](
      lookup: ConnectionLookup[F],
      logger: StructuredLogger[F],
      operationKind: String,
      mapError: (Throwable, Option[TopicName]) => dom.TopicError
  )(cluster: ClusterId, topic: Option[TopicName] = None)(
      call: ClusterConnection => F[A]
  ): F[Either[dom.TopicError, A]] =
    lookup
      .resolve(cluster)
      .flatMap {
        case None => dom.TopicError.ClusterNotFound(cluster).asLeft[A].pure[F]
        case Some(connection) => call(connection).map(_.asRight[dom.TopicError])
      }
      .attempt
      .flatMap {
        case Right(result) => result.pure[F]
        case Left(failure) =>
          val unwrapped = KafkaFutures.unwrap(failure)
          val mapped = mapError(unwrapped, topic)
          logFailure(logger, operationKind, cluster, topic, mapped, unwrapped).as(Left(mapped))
      }

  private val MaxCauseDepth: Int = 32

  private val InvalidConfigValuePattern: Regex =
    "(?s)^Invalid value .* for configuration ([A-Za-z0-9._-]+)(?:$|[:\\s].*)".r

  private val SafeConfigMessages: Set[String] = Set(
    "No resolvable bootstrap urls given in bootstrap.servers"
  )

  /** Detects Kafka configuration and authentication exceptions anywhere in the cause or suppressed chain
    * (bounded to [[MaxCauseDepth]] nodes, failing closed on deeper chains) whose `getMessage()` routinely
    * embeds rejected secret property values, JAAS configs, OAuth tokens, or inline PEMs.
    */
  def isCredentialBearing(failure: Throwable): Boolean = {
    @tailrec
    def loop(pending: List[Throwable], seen: List[Throwable], remaining: Int): Boolean =
      pending match {
        case Nil => false
        case _ if remaining <= 0 => true
        case current :: rest =>
          if seen.exists(_ eq current) then loop(rest, seen, remaining)
          else if isDirectCredentialBearing(current) then true
          else {
            val cause = Option(current.getCause).toList
            val suppressed =
              Option(current.getSuppressed).fold(List.empty[Throwable])(_.iterator.flatMap(Option(_)).toList)
            loop(cause ::: suppressed ::: rest, current :: seen, remaining - 1)
          }
      }

    Option(failure).exists(root => loop(List(root), Nil, MaxCauseDepth))
  }

  private def isDirectCredentialBearing(failure: Throwable): Boolean =
    failure match {
      // `AuthorizationException`, `UnsupportedVersionException`, and `InvalidTopicException` extend
      // `InvalidConfigurationException` in Kafka's hierarchy without carrying rejected credentials.
      // Match `ConfigException`, `AuthenticationException` (and subclasses), `KafkaClientConfigurationFailure`,
      // and `InvalidConfigurationException` itself (which carries rejected topic/broker config values).
      case _: ConfigException | _: AuthenticationException | _: KafkaClientConfigurationFailure => true
      case _: AuthorizationException => false
      case e: InvalidConfigurationException => e.getClass == classOf[InvalidConfigurationException]
      case _ => false
    }

  private[infrastructure] def sanitizeConfigMessage(config: ConfigException): String =
    Option(config.getMessage).map(_.trim) match {
      case Some(InvalidConfigValuePattern(key)) => s"invalid value for configuration $key"
      case Some(message) if SafeConfigMessages.contains(message) => message
      case _ => "the client configuration was rejected"
    }

  private def sanitizedContext(
      base: Map[String, String],
      unwrapped: Throwable
  ): Map[String, String] = {
    val detail = unwrapped match {
      case config: ConfigException => sanitizeConfigMessage(config)
      case other => describe(other)
    }
    base ++ Map(
      "error.type" -> unwrapped.getClass.getName,
      "error.detail" -> detail
    )
  }

  def safeLog[F[_]: Sync](write: => F[Unit]): F[Unit] =
    Sync[F].defer(write).handleError(_ => ())

  /** Logs a warning safely, suppressing raw credential-bearing Kafka exceptions in favor of sanitized
    * structured fields (`error.type`, `error.detail`) so rejected secrets never enter server logs.
    */
  def logWarn[F[_]: Sync](
      logger: StructuredLogger[F],
      failure: Throwable,
      context: Map[String, String] = Map.empty
  )(message: => String): F[Unit] = {
    val unwrapped = KafkaFutures.unwrap(failure)
    safeLog {
      if isCredentialBearing(failure) then logger.warn(sanitizedContext(context, unwrapped))(message)
      else if context.isEmpty then logger.warn(unwrapped)(message)
      else logger.warn(context, unwrapped)(message)
    }
  }

  /** Logs a debug entry safely, suppressing raw credential-bearing Kafka exceptions in favor of sanitized
    * structured fields (`error.type`, `error.detail`) so rejected secrets never enter server logs.
    */
  def logDebug[F[_]: Sync](
      logger: StructuredLogger[F],
      failure: Throwable,
      context: Map[String, String] = Map.empty
  )(message: => String): F[Unit] = {
    val unwrapped = KafkaFutures.unwrap(failure)
    safeLog {
      if isCredentialBearing(failure) then logger.debug(sanitizedContext(context, unwrapped))(message)
      else if context.isEmpty then logger.debug(unwrapped)(message)
      else logger.debug(context, unwrapped)(message)
    }
  }

  def logFailure[F[_]: Sync](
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
      case _: dom.TopicError.Unreachable => logWarn(logger, unwrapped)(message)
      case _ => logDebug(logger, unwrapped)(message)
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

  /** Cluster-wide permanent failures where every remaining batch or broker wave against the same cluster will
    * fail identically. Topic-scoped `TopicAuthorizationException` is deliberately excluded.
    */
  def isClusterWidePermanent(failure: Throwable): Boolean =
    KafkaFutures.unwrap(failure) match {
      case _: AuthenticationException | _: ConfigException | _: KafkaClientConfigurationFailure |
          _: UnsupportedVersionException | _: ClusterAuthorizationException =>
        true
      case _ => false
    }

  /** Failures that must short-circuit remaining batched admin RPCs: reconnect/timeout failures as well as
    * cluster-wide permanent failures, while keeping topic-scoped authorization failures non-aborting.
    */
  def isClusterWideAbort(failure: Throwable): Boolean =
    isReconnectOrTimeout(failure) || isClusterWidePermanent(failure)

  /** Acquires a single optional `KafkaFuture` inside `uncancelable` and awaits it with guaranteed
    * cancellation if the fiber is cancelled between acquisition and awaiting.
    *
    * Returns `None` when `acquire` yields no future (e.g. a broker or topic was omitted from the admin
    * response), and `Some(value)` when the acquired future completes. Note that `value` may be `null` for
    * Java admin calls; callers that need null-safe handling should wrap it with `Option(value)`.
    */
  def awaitOptionalFuture[F[_]: Async, A](
      acquire: => Option[KafkaFuture[A]]
  ): F[Option[A]] =
    Async[F].uncancelable { poll =>
      Async[F].delay(acquire).flatMap {
        case None => Option.empty[A].pure[F]
        case Some(future) =>
          poll(KafkaFutures.fromFuture(Async[F].pure(future)))
            .onCancel(Async[F].delay {
              if !future.isDone then {
                val _ = future.cancel(true)
              }
            })
            .map(Some(_))
      }
    }

  /** Acquires a batch of per-key Kafka futures and awaits them with `awaitEntry`, cancelling every remaining
    * pending future in the batch if traversal fails or is cancelled.
    *
    * `KafkaFutures.fromFuture` cancels only the single future currently awaited. Wrapping acquisition and
    * traversal in `uncancelable` with a batch-wide `guaranteeCase` ensures that cancellation between
    * acquisition and traversal, cancellation mid-batch, or an early non-suppressible failure cancels every
    * other pending `KafkaFuture` from the same admin RPC.
    */
  def traverseFutures[F[_]: Async, K, V, A](
      acquire: => List[(K, KafkaFuture[V])]
  )(
      awaitEntry: (K, KafkaFuture[V]) => F[A]
  ): F[List[A]] =
    Async[F].uncancelable { poll =>
      Async[F].delay(acquire).flatMap { entries =>
        poll(entries.traverse { case (key, future) => awaitEntry(key, future) }).guaranteeCase {
          case Outcome.Succeeded(_) => Async[F].unit
          case Outcome.Errored(_) | Outcome.Canceled() =>
            Async[F].delay {
              entries.foreach { case (_, future) =>
                if !future.isDone then {
                  val _ = future.cancel(true)
                }
              }
            }
        }
      }
    }

  /** Runs `runBatch` over `items` chunked by `batchSize`, accumulating key-value results into a single
    * per-invocation mutable `HashMap` frozen once at completion.
    *
    * Reconnect/timeout and cluster-wide permanent failures short-circuit remaining batches (returning
    * `(acc, true)`) to avoid RPC and timeout amplification; other failures (such as topic-scoped
    * authorization refusals) log via `onBatchFailure` and continue with the remaining batches.
    */
  def runBatched[F[_]: Async, I, K, V](
      items: List[I],
      batchSize: Int
  )(
      runBatch: List[I] => F[List[(K, V)]],
      onAbort: (Throwable, Int) => F[Unit],
      onBatchFailure: (Throwable, Int) => F[Unit]
  ): F[(Map[K, V], Boolean)] =
    runBatchedInto(items, batchSize)(
      runBatch = (batch, acc) =>
        runBatch(batch).map { entries =>
          entries.foreach { case (k, v) =>
            val _ = acc.put(k, v)
          }
        },
      onAbort = onAbort,
      onBatchFailure = onBatchFailure
    )

  /** Runs `runBatch` over `items` chunked by `batchSize`, letting each batch populate `acc` directly so
    * callers backed by Java maps do not allocate intermediate `List[(K, V)]` buffers or persistent HAMT maps
    * per batch.
    */
  def runBatchedInto[F[_]: Async, I, K, V](
      items: List[I],
      batchSize: Int
  )(
      runBatch: (List[I], mutable.HashMap[K, V]) => F[Unit],
      onAbort: (Throwable, Int) => F[Unit],
      onBatchFailure: (Throwable, Int) => F[Unit]
  ): F[(Map[K, V], Boolean)] =
    if items.isEmpty then (Map.empty[K, V], false).pure[F]
    else
      Async[F].defer {
        val acc = mutable.HashMap.empty[K, V]
        acc.sizeHint(items.size)
        items
          .grouped(math.max(1, batchSize))
          .toList
          .tailRecM {
            case Nil => Right((acc.toMap, false)).pure[F]
            case batch :: rest =>
              runBatch(batch, acc).attempt.flatMap {
                case Right(()) => Left(rest).pure[F]
                case Left(failure) if isClusterWideAbort(failure) =>
                  onAbort(KafkaFutures.unwrap(failure), rest.size + 1).as(Right((acc.toMap, true)))
                case Left(failure) =>
                  onBatchFailure(KafkaFutures.unwrap(failure), batch.size).as(Left(rest))
              }
          }
      }
}
