package kui.message.application.produce

import scala.annotation.tailrec

import cats.Monad
import cats.data.NonEmptyList
import cats.effect.kernel.{Async, Ref}
import cats.syntax.all.*

import kui.kernel.browse.{Direction, PollBudget, SeekMode}
import kui.kernel.error.{ApplicationError, ErrorCode, FieldError, KuiError}
import kui.kernel.{ClusterId, Offset, OffsetRange, PartitionId, TopicName}
import kui.message.application.{RawRecord, RecordSource, ScanCompletion, ScanEvent}
import kui.message.domain.*
import kui.security.Principal
import kui.security.audit.MutationKind

/** How much one resend may copy, and why there is a ceiling at all.
  *
  * A resend is a read and a series of writes, and both halves are unbounded in principle: an operator can ask
  * for a range of ten million offsets as easily as for ten. The ceiling turns "KUI became unresponsive" into
  * "KUI said no and told me the number", which is the same argument `PollBudget` makes for a browse — except
  * that this one also protects the *destination* topic, which a browse never touches.
  *
  * Configuration rather than a constant (`kui.message.resend.maxRecords`): ten thousand is a sensible
  * afternoon's dead-letter replay and a poor answer for somebody rebuilding a topic.
  */
final case class ResendLimits(maxRecords: Long)

object ResendLimits {
  val Default: ResendLimits = ResendLimits(maxRecords = 10000L)
  given CanEqual[ResendLimits, ResendLimits] = CanEqual.derived
}

/** One per-record resend failure within a multi-range batch, retaining source partition and offset. */
final case class ResendRecordFailure(
    partition: PartitionId,
    sourceOffset: Offset,
    error: KuiError
)

object ResendRecordFailure {
  given CanEqual[ResendRecordFailure, ResendRecordFailure] = CanEqual.derived
}

/** One whole-range resend failure within a multi-range batch. */
final case class ResendRangeFailure(
    source: SourceRange,
    error: KuiError
)

object ResendRangeFailure {
  given CanEqual[ResendRangeFailure, ResendRangeFailure] = CanEqual.derived
}

/** Aggregated partial or complete receipt for a multi-range resend batch. */
final case class ResendBatchResult(
    read: Long,
    produced: Long,
    failures: List[ResendRecordFailure],
    rangeFailures: List[ResendRangeFailure]
)

object ResendBatchResult {
  given CanEqual[ResendBatchResult, ResendBatchResult] = CanEqual.derived
}

/** Copying a range of records from one topic into another, byte for byte (MP-003).
  *
  * This is the feature Kouncil has and the other reference products do not, and the reason an operator wants
  * it is nearly always the same: a dead-letter topic holds the records that failed, the bug behind them has
  * been fixed, and those records need to go back where they came from.
  *
  * ==Nothing on this path is ever deserialized==
  *
  * Not as an optimisation. Three things follow from it, and all three are the point:
  *
  *   - a topic KUI cannot decode is still copyable, which is the case a resend is most often needed for;
  *   - the destination gets the producer's original bytes, so a consumer downstream cannot tell a replayed
  *     record from the first one — which is what makes the replay a replay rather than a new record;
  *   - masking (ADR-023) is *structurally* impossible here rather than merely omitted. A masked value written
  *     into the destination topic would be a corruption that outlives every screen that showed it.
  *
  * ==A resend is not atomic, and the type says so==
  *
  * It is a read and a series of produces. Cancelled or failed halfway it leaves what it already wrote, and
  * [[ResendResult]] reports how far it got — `read`, `produced`, and a failure per source offset. A caller
  * that assumes otherwise will write a retry that duplicates records, so the result is shaped to make the
  * assumption impossible to hold: there is no `Boolean` anywhere in it.
  */
trait ResendUseCase[F[_]] {

  /** @param principal
    *   who is copying the records, so the audit record names them. Verified by the route.
    */
  def resend(principal: Principal, request: ResendRequest): F[Either[KuiError, ResendResult]]

  /** Copies one or more source ranges in order, preserving per-range audit records and partial receipts
    * whenever at least one range completes, and short-circuiting on cluster-wide terminal or outage errors.
    *
    * Defaults to invoking [[resend]] sequentially for source and binary compatibility with custom
    * implementations and test doubles; [[ResendUseCase.make]] overrides this to enforce aggregate batch
    * limits and validate destination topic metadata once per destination topic rather than once per range.
    */
  def resendBatch(
      principal: Principal,
      requests: NonEmptyList[ResendRequest]
  )(using Monad[F]): F[Either[KuiError, ResendBatchResult]] =
    ResendUseCase.runRanges[F](requests)(resend(principal, _))
}

object ResendUseCase {

  /** Maximum number of partition ranges one resend batch may carry. */
  val DefaultMaxRanges: Int = 256

  def make[F[_]: Async](
      producers: RecordProducers[F],
      records: RecordSource[F],
      guard: MutationGuard[F],
      budget: PollBudget,
      limits: ResendLimits = ResendLimits.Default
  ): ResendUseCase[F] =
    new ResendUseCase[F] {

      def resend(principal: Principal, request: ResendRequest): F[Either[KuiError, ResendResult]] =
        runRange(principal, request, checkSingleLimit = true, validatedPartitions = None)

      override def resendBatch(
          principal: Principal,
          requests: NonEmptyList[ResendRequest]
      )(using M: Monad[F]): F[Either[KuiError, ResendBatchResult]] =
        withinBatch(requests, limits) match {
          case Left(error) => M.pure(error.asLeft[ResendBatchResult])
          case Right(()) =>
            M.flatMap(Ref.of[F, Map[(ClusterId, TopicName), Int]](Map.empty)) { validatedPartitions =>
              runRanges[F](requests)(request =>
                runRange(
                  principal,
                  request,
                  checkSingleLimit = false,
                  validatedPartitions = Some(validatedPartitions)
                )
              )(using M)
            }
        }

      private def runRange(
          principal: Principal,
          request: ResendRequest,
          checkSingleLimit: Boolean,
          validatedPartitions: Option[Ref[F, Map[(ClusterId, TopicName), Int]]]
      ): F[Either[KuiError, ResendResult]] =
        guard.guardPrepared(
          principal = principal,
          cluster = request.cluster,
          kind = MutationKind.Resend,
          resource = s"${request.source.topic.value}:${request.source.partition.value}",
          detail = Map(
            "destination" -> request.destination.topic.value,
            "from" -> request.source.offsets.from.value.toString,
            "until" -> request.source.offsets.until.value.toString,
            "keepHeaders" -> request.keepHeaders.toString
          )
        )(prepare(request, checkSingleLimit, validatedPartitions))(dispatch(request, _))

      /** Validate limits and the destination's partition count, release the producer before scanning, and
        * then read the source window.
        *
        * The destination's partition count is checked *first*, before a single source record is read, because
        * reading a million records and only then discovering there is nowhere to put them is the expensive
        * way to fail. Releasing the producer immediately after validation ensures a long consumer scan never
        * holds a producer bulkhead permit open while zero writes are in flight. In a multi-range batch, the
        * validated partition count for `(cluster, destination.topic)` is cached for the duration of the batch
        * so subsequent partitions do not open and close a producer solely to repeat the metadata lookup.
        */
      private def prepare(
          request: ResendRequest,
          checkSingleLimit: Boolean,
          validatedPartitions: Option[Ref[F, Map[(ClusterId, TopicName), Int]]]
      ): F[Either[KuiError, List[RawRecord]]] = {
        val checked = if checkSingleLimit then within(request, limits) else Right(())
        checked match {
          case Left(error) => error.asLeft[List[RawRecord]].pure[F]
          case Right(()) =>
            validateDestination(request, validatedPartitions).flatMap {
              case Left(error) => error.asLeft[List[RawRecord]].pure[F]
              case Right(()) => read(request)
            }
        }
      }

      private def validateDestination(
          request: ResendRequest,
          validatedPartitions: Option[Ref[F, Map[(ClusterId, TopicName), Int]]]
      ): F[Either[KuiError, Unit]] = {
        val key = (request.cluster, request.destination.topic)
        val cachedLookup: F[Option[Int]] =
          validatedPartitions.fold(Async[F].pure(Option.empty[Int]))(_.get.map(_.get(key)))

        cachedLookup.flatMap {
          case Some(partitions) =>
            ProduceUseCase
              .partitionWithin(request.destination.partition, partitions, request.destination.topic)
              .pure[F]
          case None =>
            producers
              .forCluster(request.cluster)
              .use {
                case Left(error) => error.asLeft[Int].pure[F]
                case Right(producer) => producer.partitionCount(request.destination.topic)
              }
              .flatMap {
                case Left(error) => error.asLeft[Unit].pure[F]
                case Right(partitions) =>
                  validatedPartitions
                    .traverse_(_.update(_.updated(key, partitions)))
                    .as(
                      ProduceUseCase.partitionWithin(
                        request.destination.partition,
                        partitions,
                        request.destination.topic
                      )
                    )
              }
        }
      }

      private def dispatch(
          request: ResendRequest,
          source: List[RawRecord]
      ): F[Either[KuiError, ResendResult]] =
        if source.isEmpty then ResendResult(0L, 0L, Nil).asRight[KuiError].pure[F]
        else
          producers.forCluster(request.cluster).use {
            case Left(error) => error.asLeft[ResendResult].pure[F]
            case Right(producer) => write(producer, request, source)
          }

      /** The source window, as raw records.
        *
        * It goes through the same [[RecordSource]] a browse uses, deliberately. Seeking to an offset, walking
        * a partition and stopping at the end of a window is arithmetic that took a milestone to get right,
        * and a second implementation of it here would be a second set of off-by-ones — the kind that copies
        * one record twice or drops the last one, which on a replay is a defect nobody notices until the
        * duplicate reaches production.
        *
        * The records are filtered to the requested range afterwards anyway: `limit` bounds how many come
        * back, not which, and retention moving underneath the read is a normal condition rather than a fault.
        */
      private def read(request: ResendRequest): F[Either[KuiError, List[RawRecord]]] = {
        val requestedLimit = math.max(1L, math.min(request.source.offsets.size, Int.MaxValue.toLong)).toInt
        BrowseRequest.of(
          cluster = request.cluster,
          topic = request.source.topic,
          seek = SeekMode.AtOffsets(Map(request.source.partition -> request.source.offsets.from)),
          direction = Some(Direction.Forward),
          partitions = Some(Set(request.source.partition)),
          limit = Some(requestedLimit),
          isolation = None,
          keySerde = None,
          valueSerde = None,
          stringFilter = None,
          filter = None,
          live = false,
          limits = BrowseLimits(requestedLimit, requestedLimit)
        ) match {
          case Left(error) => error.asLeft[List[RawRecord]].pure[F]
          case Right(browse) =>
            records
              .scan(browse, budget, Map(request.source.partition -> request.source.offsets.until))
              .takeThrough {
                case ScanEvent.Failed(_) => false
                case _ => true
              }
              .compile
              .fold(ReadAcc.empty)((acc, event) => acc.step(event, request.source.offsets))
              .map(_.finish)
        }
      }

      private def write(
          producer: RecordProducer[F],
          request: ResendRequest,
          source: List[RawRecord]
      ): F[Either[KuiError, ResendResult]] =
        producer
          .send(source.map(asProduced(request, _)))
          .map(_.map(outcomes => summarizeWrite(source, outcomes)))

      /** One source record as one destination record. The bytes are the same objects, not copies of a decoded
        * form: `key`, `value` and every header value travel through untouched.
        */
      private def asProduced(request: ResendRequest, record: RawRecord): RawProducerRecord =
        RawProducerRecord(
          topic = request.destination.topic,
          partition = request.destination.partition,
          key = record.key,
          value = record.value,
          // Dropping the headers is a real choice an operator makes: a replayed record often carries the
          // retry counters and dead-letter stamps of the machinery that failed it, and feeding those back
          // in is how a record loops forever.
          headers = if request.keepHeaders then record.headers else Nil,
          // Only a `CreateTime` source has a timestamp worth replaying — it is the moment the event
          // actually happened. A `LogAppendTime` (or unknown) source's timestamp is the broker's own
          // bookkeeping from the first write, and stamping the copy with it would misrepresent when the
          // replay happened rather than preserve anything.
          timestamp = Option.when(record.timestampType == TimestampType.CreateTime)(record.timestamp)
        )
    }

  /** Whether the range is one this deployment is willing to copy in a single request. */
  def within(request: ResendRequest, limits: ResendLimits): Either[KuiError, Unit] =
    if request.source.offsets.size > limits.maxRecords then
      Left(
        ApplicationError.Invalid(
          s"a resend may copy at most ${limits.maxRecords} records at a time, and this range holds " +
            s"${request.source.offsets.size}; copy it in several ranges",
          List(FieldError.of("ranges", s"a range of at most ${limits.maxRecords} offsets"))
        )
      )
    else Right(())

  /** Validates that the number of partition ranges in a batch does not exceed the effective range cap. */
  def validateRangeCount(rangeCount: Int, limits: ResendLimits): Either[KuiError, Unit] = {
    val maxRanges = math.min(limits.maxRecords, DefaultMaxRanges.toLong)
    if rangeCount.toLong > maxRanges then
      Left(
        ApplicationError.Invalid(
          s"a resend may carry at most $maxRanges partition ranges at a time, and this request " +
            s"names $rangeCount; split it into several requests",
          List(FieldError.of("ranges", s"at most $maxRanges partition ranges"))
        )
      )
    else Right(())
  }

  /** Validates per-range and saturating aggregate record counts against `limits.maxRecords`. */
  def validateRangeSizes(rangeSizes: List[Long], limits: ResendLimits): Either[KuiError, Unit] =
    rangeSizes
      .find(_ > limits.maxRecords)
      .fold {
        // Checked once on the total with saturating addition so oversized ranges cannot wrap a signed Long
        // sum negative and bypass the aggregate cap.
        val total = rangeSizes.foldLeft(0L) { (acc, size) =>
          if size > Long.MaxValue - acc then Long.MaxValue else acc + size
        }
        if total > limits.maxRecords then
          Left(
            ApplicationError.Invalid(
              s"a resend may copy at most ${limits.maxRecords} records at a time, and this request's " +
                s"ranges hold $total in total; copy it in several requests",
              List(FieldError.of("ranges", s"ranges totalling at most ${limits.maxRecords} offsets"))
            )
          )
        else Right(())
      }(size =>
        Left(
          ApplicationError.Invalid(
            s"a resend may copy at most ${limits.maxRecords} records at a time, and one range holds " +
              s"$size; copy it in several requests",
            List(FieldError.of("ranges", s"ranges totalling at most ${limits.maxRecords} offsets"))
          )
        )
      )

  /** Whether a multi-range batch satisfies range-count, per-range, and aggregate record limits. */
  def withinBatch(requests: NonEmptyList[ResendRequest], limits: ResendLimits): Either[KuiError, Unit] =
    validateRangeCount(requests.size, limits).flatMap(_ =>
      validateRangeSizes(requests.toList.map(_.source.offsets.size), limits)
    )

  private def isClusterTerminalError(error: KuiError): Boolean =
    error.code match {
      case ErrorCode.ReadOnly | ErrorCode.ClusterNotFound | ErrorCode.Forbidden => true
      case _ => false
    }

  private def isOutageError(error: KuiError): Boolean =
    error.code match {
      case ErrorCode.Timeout | ErrorCode.UpstreamUnavailable | ErrorCode.UpstreamAuth => true
      case _ => false
    }

  private[produce] def runRanges[F[_]: Monad](
      requests: NonEmptyList[ResendRequest]
  )(
      execute: ResendRequest => F[Either[KuiError, ResendResult]]
  ): F[Either[KuiError, ResendBatchResult]] =
    Monad[F]
      .tailRecM((requests.toList, BatchAcc.empty)) {
        case (Nil, acc) => acc.asRight[(List[ResendRequest], BatchAcc)].pure[F]
        case (one :: rest, acc) =>
          execute(one).map { result =>
            val next = acc.record(one, result)
            result match {
              case Left(error)
                  if !next.completed && (isClusterTerminalError(error) || isOutageError(error)) =>
                Right(next)
              case Left(error) if next.completed && isOutageError(error) =>
                Right(rest.foldLeft(next)((sofar, remaining) => sofar.record(remaining, Left(error))))
              case _ =>
                Left((rest, next))
            }
          }
      }
      .map(_.finish)

  final private case class BatchAcc(
      read: Long,
      produced: Long,
      failuresRev: List[ResendRecordFailure],
      rangeFailuresRev: List[ResendRangeFailure],
      firstError: Option[KuiError],
      completed: Boolean
  ) {
    def record(request: ResendRequest, result: Either[KuiError, ResendResult]): BatchAcc =
      result match {
        case Right(done) =>
          copy(
            read = read + done.read,
            produced = produced + done.produced,
            failuresRev = done.failures.foldLeft(failuresRev)((acc, failure) =>
              ResendRecordFailure(request.source.partition, failure.sourceOffset, failure.error) :: acc
            ),
            completed = true
          )
        case Left(error) =>
          copy(
            rangeFailuresRev = ResendRangeFailure(request.source, error) :: rangeFailuresRev,
            firstError = firstError.orElse(Some(error))
          )
      }

    def finish: Either[KuiError, ResendBatchResult] = {
      val result = ResendBatchResult(
        read = read,
        produced = produced,
        failures = failuresRev.reverse,
        rangeFailures = rangeFailuresRev.reverse
      )
      // A zero-written result still carries per-record failures or a completed empty range.
      // Only all-Left requests have no receipt to lose; never decide this from produced alone.
      if completed then result.asRight[KuiError] else firstError.toLeft(result)
    }
  }

  private object BatchAcc {
    val empty: BatchAcc = BatchAcc(0L, 0L, Nil, Nil, None, completed = false)
  }

  final private case class ReadAcc(
      recordsRev: List[RawRecord],
      completedEnd: Boolean,
      failed: Option[KuiError]
  ) {
    def step(event: ScanEvent, offsets: OffsetRange): ReadAcc =
      if failed.isDefined then this
      else
        event match {
          case ScanEvent.Record(record) =>
            if offsets.contains(record.offset) then copy(recordsRev = record :: recordsRev)
            else this
          case ScanEvent.Completed(ScanCompletion.End) =>
            copy(completedEnd = true)
          case ScanEvent.Completed(_) =>
            this
          case ScanEvent.Failed(error) =>
            // A failure part-way through the read is the whole request's failure; drop accumulated records
            // immediately so memory is freed without waiting for completion.
            ReadAcc(Nil, completedEnd = false, failed = Some(error))
        }

    def finish: Either[KuiError, List[RawRecord]] =
      failed match {
        // A failure part-way through the read is the whole request's failure: copying the first
        // half of a range without saying so would leave the destination in a state the operator
        // did not ask for and cannot see.
        case Some(error) => error.asLeft[List[RawRecord]]
        case None if !completedEnd =>
          ApplicationError
            .Refused(
              ErrorCode.InvalidState,
              "the source range was not completely read; no records were written; use a smaller range"
            )
            .asLeft[List[RawRecord]]
        case None =>
          recordsRev.reverse.asRight[KuiError]
      }
  }

  private object ReadAcc {
    val empty: ReadAcc = ReadAcc(Nil, completedEnd = false, failed = None)
  }

  private def summarizeWrite(
      source: List[RawRecord],
      outcomes: List[Either[KuiError, ProducedAt]]
  ): ResendResult = {
    @tailrec
    def loop(
        remainingSource: List[RawRecord],
        remainingOutcomes: List[Either[KuiError, ProducedAt]],
        read: Long,
        produced: Long,
        failuresRev: List[ResendFailure]
    ): ResendResult =
      remainingSource match {
        case record :: sourceTail =>
          remainingOutcomes match {
            case Right(_) :: outcomeTail =>
              loop(sourceTail, outcomeTail, read + 1L, produced + 1L, failuresRev)
            case Left(error) :: outcomeTail =>
              loop(
                sourceTail,
                outcomeTail,
                read + 1L,
                produced,
                ResendFailure(record.offset, error) :: failuresRev
              )
            case Nil =>
              loop(sourceTail, Nil, read + 1L, produced, failuresRev)
          }
        case Nil =>
          remainingOutcomes match {
            case Right(_) :: outcomeTail =>
              loop(Nil, outcomeTail, read, produced + 1L, failuresRev)
            case Left(_) :: outcomeTail =>
              loop(Nil, outcomeTail, read, produced, failuresRev)
            case Nil =>
              ResendResult(
                read = read,
                produced = produced,
                failures = if failuresRev.isEmpty then Nil else failuresRev.reverse
              )
          }
      }

    loop(source, outcomes, 0L, 0L, Nil)
  }
}
