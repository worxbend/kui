package kui.kafka

import cats.MonadThrow
import cats.effect.Concurrent
import cats.effect.syntax.all.*
import cats.syntax.all.*

import kui.kernel.cluster.AdminTuning
import kui.kernel.error.KuiError

/** Splitting a large admin request into chunks, running a bounded number of them at once, and merging what
  * comes back without losing a key.
  *
  * Every reference product learned the same lesson the same way: one `describeConfigs` for forty brokers, or
  * one `describeLogDirs` for a cluster with ten thousand partitions, exceeds the request timeout and the
  * whole page fails. All of them fixed it by chunking with a bounded number of chunks in flight
  * (`research/kafka/admin-capabilities.md` §0, "Batching"). KUI writes it once, reads its numbers from
  * configuration rather than from constants in this file, and makes a failed chunk cost that chunk's keys
  * instead of the whole answer.
  *
  * This is a combinator over `List[K] => F[Map[K, A]]`, not a port. It handles an arbitrary `K`, so it can be
  * written before its callers exist without designing a port ahead of its first caller.
  */
object AdminBatch {

  /** Splits `keys` into chunks of `chunkSize`, runs at most `parallelism` at once, and merges the results.
    *
    * A chunk that fails does not fail the batch: its keys become `skipped` entries carrying the reason
    * `KafkaErrorMapper.suppressible` gives, or a `SkipReason.Failed` with the mapped code when the failure is
    * not suppressible. The alternative — one bad chunk failing everything — is how a cluster with a single
    * unreachable broker ends up showing an empty broker list.
    *
    * The merge is deterministic. Chunks are cut in the order `keys` arrives and merged in that same order
    * regardless of which finished first, because a result that depends on scheduling cannot be asserted
    * against a golden file and cannot be reproduced from a bug report.
    */
  def chunked[F[_]: Concurrent, K, A](
      keys: List[K],
      chunkSize: Int,
      parallelism: Int,
      operation: String
  )(run: List[K] => F[Map[K, A]]): F[BatchResult[K, A]] =
    if keys.isEmpty then BatchResult.empty[K, A].pure[F]
    else
      chunks(keys, chunkSize)
        .parTraverseN(bounded(parallelism)) { chunk =>
          run(chunk).attempt.map {
            case Right(values) => complete(chunk, values, operation)
            case Left(failure) => skipAll(chunk, failure, operation)
          }
        }
        // `foldLeft` in the order the chunks were cut, not in the order they finished.
        .map(_.foldLeft(BatchResult.empty[K, A])((acc, part) => acc.combine(part)))

  /** For a call that returns one future per key, such as `describeConfigs().values()`.
    *
    * Each key succeeds or fails on its own. `parallelism` bounds how many are awaited at once: the requests
    * were all issued by one call, so this bounds KUI's own work rather than the broker's — and it matters,
    * because each continuation runs on the way off the admin client's single I/O thread.
    */
  def perKey[F[_]: Concurrent, K, A](
      perKeyEffects: Map[K, F[A]],
      parallelism: Int,
      operation: String
  ): F[BatchResult[K, A]] =
    if perKeyEffects.isEmpty then BatchResult.empty[K, A].pure[F]
    else
      perKeyEffects.toList
        .parTraverseN(bounded(parallelism)) { (key, effect) =>
          effect.attempt.map(outcome => key -> outcome.leftMap(skipReason(_, operation)))
        }
        .map(BatchResult.fromOutcomes)

  /** A bounded fan-out: one independent call per key, merged the same way.
    *
    * This is the shape `describeLogDirs` needs, one call per broker. The research is explicit that one call
    * for all brokers is wrong: a single slow or offline disk then stalls the request for every broker, and
    * the operator sees an empty table rather than eleven good rows and one bad one
    * (`research/kafka/admin-capabilities.md` §1, "Log dirs").
    */
  def perBroker[F[_]: Concurrent, K, A](
      keys: List[K],
      parallelism: Int,
      operation: String
  )(run: K => F[A]): F[BatchResult[K, A]] =
    if keys.isEmpty then BatchResult.empty[K, A].pure[F]
    else
      keys
        .parTraverseN(bounded(parallelism)) { key =>
          run(key).attempt.map(outcome => key -> outcome.leftMap(skipReason(_, operation)))
        }
        .map(BatchResult.fromOutcomes)

  /** Splits `items` into chunks of `chunkSize`, runs at most `parallelism` chunks concurrently, and merges
    * each chunk's [[BatchResult]] deterministically in input order.
    *
    * Unlike [[chunked]], this combinator does not catch arbitrary exceptions: callers convert suppressible
    * failures into `BatchResult.skipped` and let non-suppressible transport or authentication failures
    * propagate so `AdminClientPool` can invalidate dead client generations and record failure metrics.
    */
  def chunkedBatch[F[_]: Concurrent, I, K, A](
      items: List[I],
      chunkSize: Int,
      parallelism: Int
  )(run: List[I] => F[BatchResult[K, A]]): F[BatchResult[K, A]] =
    if items.isEmpty then BatchResult.empty[K, A].pure[F]
    else
      chunks(items, chunkSize)
        .parTraverseN(bounded(parallelism))(run)
        // `foldLeft` in the order the chunks were cut, not in the order they finished.
        .map(_.foldLeft(BatchResult.empty[K, A])((acc, part) => acc.combine(part)))

  /** Runs one outcome-producing effect per key with bounded concurrency and assembles a [[BatchResult]] in
    * input order.
    *
    * Unlike [[perKey]], this combinator lets non-suppressible exceptions escape while callers map
    * suppressible per-key failures into `Left(skipReason)` (for example via [[skipOrRaise]]).
    */
  def collectOutcomes[F[_]: Concurrent, K, A](
      keys: List[K],
      parallelism: Int
  )(outcome: K => F[Either[SkipReason, A]]): F[BatchResult[K, A]] =
    if keys.isEmpty then BatchResult.empty[K, A].pure[F]
    else
      keys
        .parTraverseN(bounded(parallelism))(key => outcome(key).map(key -> _))
        .map(BatchResult.fromOutcomes)

  /** A bounded per-broker fan-out that preserves partial success while surfacing total outages as errors.
    *
    * Unlike [[perBroker]], which converts every failure into a skipped entry even when every broker failed,
    * this combinator fails with the first non-suppressible error (mapped through [[KafkaErrorMapper.map]]
    * with `apiTimeoutMs`) whenever no broker succeeded. If at least one broker succeeded — or every failure
    * was suppressible — it returns `Right(BatchResult)` with each failed broker recorded in `skipped`.
    */
  def perBrokerPartial[F[_]: Concurrent, K, A](
      keys: List[K],
      parallelism: Int,
      operation: String,
      apiTimeoutMs: Long = 0L
  )(run: K => F[A]): F[Either[KuiError, BatchResult[K, A]]] =
    if keys.isEmpty then Right(BatchResult.empty[K, A]).pure[F]
    else
      keys
        .parTraverseN(bounded(parallelism)) { key =>
          run(key).attempt.map {
            case Right(value) => KeyOutcome.Succeeded(key, value)
            case Left(failure) =>
              KafkaErrorMapper.suppressible(failure) match {
                case Some(reason) => KeyOutcome.Suppressed(key, reason)
                case None => KeyOutcome.Failed(key, failure)
              }
          }
        }
        .map { outcomes =>
          val anySucceeded = outcomes.exists {
            case KeyOutcome.Succeeded(_, _) => true
            case _ => false
          }
          val firstNonSuppressible = outcomes.collectFirst { case KeyOutcome.Failed(_, failure) => failure }

          firstNonSuppressible match {
            case Some(failure) if !anySucceeded =>
              Left(KafkaErrorMapper.map(operation, failure, apiTimeoutMs))
            case _ =>
              val batchOutcomes = outcomes.map {
                case KeyOutcome.Succeeded(key, value) => key -> Right(value)
                case KeyOutcome.Suppressed(key, reason) => key -> Left(reason)
                case KeyOutcome.Failed(key, failure) =>
                  val mapped = KafkaErrorMapper.map(operation, failure, apiTimeoutMs)
                  key -> Left(SkipReason.Failed(mapped.code, mapped.message))
              }
              Right(BatchResult.fromOutcomes(batchOutcomes))
          }
        }

  /** The chunks `chunked` would produce. Exposed so a test can assert the partition and a log line can report
    * the count.
    */
  def chunks[K](keys: List[K], chunkSize: Int): List[List[K]] =
    if keys.isEmpty then Nil else keys.grouped(math.max(1, chunkSize)).toList

  def topicChunk(t: AdminTuning): Int = t.topicChunkSize
  def partitionChunk(t: AdminTuning): Int = t.partitionChunkSize
  def groupChunk(t: AdminTuning): Int = t.groupChunkSize

  /** A duplicate key is a programming error, not a data condition: a caller that asks about the same broker
    * twice has a bug worth seeing rather than silently deduplicating.
    */
  def rejectDuplicates[K](keys: List[K]): Either[String, List[K]] = {
    val duplicates = keys.diff(keys.distinct).distinct

    if duplicates.isEmpty then Right(keys)
    else
      Left(
        s"the same key was requested more than once: " +
          duplicates.take(5).map(_.toString).mkString(", ")
      )
  }

  /** A per-key failure that `reason` can explain becomes that key's skip; anything else escapes, so the admin
    * pool sees the real outcome (a dead client generation is invalidated, metrics record a failure).
    */
  private[kafka] def skipOrRaise[F[_]: MonadThrow, A](
      failure: Throwable,
      reason: Option[SkipReason]
  ): F[Either[SkipReason, A]] =
    reason.fold(MonadThrow[F].raiseError[Either[SkipReason, A]](failure))(skip =>
      MonadThrow[F].pure(Left(skip))
    )

  // ------------------------------------------------------------------ internals

  private enum KeyOutcome[+K, +A] {
    case Succeeded(key: K, value: A)
    case Suppressed(key: K, reason: SkipReason)
    case Failed(key: K, failure: Throwable)
  }

  /** `parTraverseN` refuses a non-positive bound, and a configuration that produced one would fail at
    * validation (`AdminTuning.validate`) — but a defensive floor here costs nothing and turns a hypothetical
    * crash into a serialised batch.
    */
  private def bounded(parallelism: Int): Int = math.max(1, parallelism)

  /** A chunk that answered. Any key the broker did not mention is a skip with a stated reason, never a silent
    * absence: `describeConfigs` on a partly-authorized cluster returns fewer entries than it was asked about,
    * and "the key is missing" without a reason is precisely the shape `BatchResult` exists to prevent.
    */
  private def complete[K, A](
      chunk: List[K],
      values: Map[K, A],
      operation: String
  ): BatchResult[K, A] = {
    val asked = chunk.toSet
    val missing = chunk.filterNot(values.contains)

    BatchResult(
      values.view.filterKeys(asked.contains).toMap,
      missing.map(_ -> SkipReason.NotFound(s"$operation returned no entry for it")).toMap
    )
  }

  private def skipAll[K, A](
      chunk: List[K],
      failure: Throwable,
      operation: String
  ): BatchResult[K, A] =
    BatchResult.allSkipped[K, A](chunk.toSet, skipReason(failure, operation))

  private def skipReason(failure: Throwable, operation: String): SkipReason =
    KafkaErrorMapper
      .suppressible(failure)
      .getOrElse {
        val mapped = KafkaErrorMapper.map(operation, failure)
        SkipReason.Failed(mapped.code, mapped.message)
      }
}
