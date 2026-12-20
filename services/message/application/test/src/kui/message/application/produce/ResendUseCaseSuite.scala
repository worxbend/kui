package kui.message.application.produce

import java.time.Instant

import cats.data.NonEmptyList
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import munit.CatsEffectSuite

import kui.kernel.browse.PollBudget
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{ClusterId, Offset, OffsetRange, PartitionId, TopicName}
import kui.message.application.{RawHeader, RawRecord, RecordSource, ScanCompletion, ScanEvent}
import kui.message.domain.{
  BrowseRequest,
  Destination,
  ProducedAt,
  ResendRequest,
  ResendResult,
  SourceRange,
  TimestampType
}
import kui.security.audit.{MutationKind, MutationOutcome}

/** Copying records into another topic.
  *
  * The feature's whole claim is **byte for byte**, so that is what these assert: the exact raw key, value,
  * and header byte arrays (including non-UTF-8 bytes, tombstones, and null-value headers) travel into the
  * producer untouched, `CreateTime` timestamps are preserved while `LogAppendTime`/`NoTimestamp` timestamps
  * are dropped, and failure/validation boundaries behave deterministically.
  */
final class ResendUseCaseSuite extends CatsEffectSuite {

  import ProduceRig.*

  private val budget: PollBudget =
    PollBudget.unsafe(
      maxRecords = 1000,
      maxBytes = 1024L * 1024L,
      deadline = scala.concurrent.duration.Duration(30, "seconds")
    )

  /** Bytes that are not valid UTF-8. A resend has to carry these unchanged, and it is the case that fails the
    * moment anybody puts a `new String(...)` on this path.
    */
  private val invalidUtf8: Array[Byte] = Array[Byte](0xc3.toByte, 0x28.toByte, 0xa0.toByte)

  private def record(
      offset: Long,
      value: Option[Array[Byte]] = Some(invalidUtf8),
      key: Option[Array[Byte]] = Some(Array[Byte](1, 2, 3)),
      headers: List[RawHeader] = List(RawHeader("trace", Some(Array[Byte](9, 9)))),
      timestamp: Instant = Instant.parse("2026-09-04T09:00:00Z"),
      timestampType: TimestampType = TimestampType.CreateTime
  ): RawRecord =
    RawRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(offset),
      timestamp = timestamp,
      timestampType = timestampType,
      key = key,
      value = value,
      headers = headers,
      keySize = key.fold(0)(_.length),
      valueSize = value.fold(0)(_.length),
      headersSize = headers.map(h => h.key.length + h.value.fold(0)(_.length)).sum
    )

  private def requestOf(
      from: Long = 10L,
      until: Long = 13L,
      keepHeaders: Boolean = true,
      destinationPartition: Option[PartitionId] = None
  ): ResendRequest =
    ResendRequest
      .of(
        cluster = Cluster,
        source = SourceRange(
          Topic,
          PartitionId.unsafe(0),
          OffsetRange.from(Offset.unsafe(from), Offset.unsafe(until)).getOrElse(fail("bad fixture range"))
        ),
        destination = Destination(ReplayTopic, destinationPartition),
        keepHeaders = keepHeaders
      )
      .getOrElse(fail("the fixture request is not valid"))

  private def rig(
      readOnly: Boolean = false,
      source: List[RawRecord] = List(record(10L), record(11L), record(12L)),
      limits: ResendLimits = ResendLimits.Default,
      scanBudget: PollBudget = budget,
      partitions: Either[KuiError, Int] = Right(4),
      failFrom: Option[Int] = None,
      recordSource: Option[RecordSource[IO]] = None
  ): IO[(ResendUseCase[IO], FakeProducers, RecordingAudit)] =
    for {
      producers <- FakeProducers.make(partitions = partitions, failFrom = failFrom)
      audit <- RecordingAudit.make
      guard <- guardFor(new Profiles(readOnly), audit)
      records = recordSource.getOrElse(new FakeRecords(source))
    } yield (
      ResendUseCase.make[IO](producers, records, guard, scanBudget, limits),
      producers,
      audit
    )

  // -----------------------------------------------------------------------------------------------

  test("an incomplete source scan writes nothing") {
    for {
      (resend, producers, _) <- rig(scanBudget = budget.consume(999, 0))
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(written, Nil)
    }
  }

  test("byte-budget exhaustion refuses the copy before any write") {
    for {
      (resend, producers, _) <- rig(scanBudget = budget.consume(0, budget.bytesLeft - 1L))
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(written, Nil)
    }
  }

  test("a complete sparse range at the record budget remains copyable") {
    for {
      (resend, producers, _) <- rig(
        source = List(record(10L), record(12L)),
        scanBudget = budget.consume(998, 0)
      )
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Right(ResendResult(read = 2L, produced = 2L, failures = Nil)))
      assertEquals(written.size, 2)
    }
  }

  test("copiesTheBytesExactly") {
    for {
      (resend, producers, _) <- rig()
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Right(ResendResult(read = 3L, produced = 3L, failures = Nil)))
      assertEquals(written.length, 3)
      assert(
        written.forall(one => java.util.Arrays.equals(one.value.orNull, invalidUtf8)),
        "the payload changed on the way through; a resend that re-encodes is not a resend"
      )
      assert(
        written.forall(one => java.util.Arrays.equals(one.key.orNull, Array[Byte](1, 2, 3))),
        "the key changed on the way through"
      )
      assertEquals(written.map(_.topic), List.fill(3)(ReplayTopic))
    }
  }

  test("headersTravelWithTheRecord") {
    for {
      (resend, producers, _) <- rig()
      _ <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
    } yield {
      assertEquals(written.head.headers.map(_.key), List("trace"))
      assert(java.util.Arrays.equals(written.head.headers.head.value.orNull, Array[Byte](9, 9)))
    }
  }

  test("headersAreDroppedWhenTheRequestSaysSo") {
    // A real choice an operator makes: a replayed record often carries the retry counters and dead-letter
    // stamps of the machinery that failed it, and feeding those back in is how a record loops forever.
    for {
      (resend, producers, _) <- rig()
      _ <- resend.resend(ProduceRig.Caller, requestOf(keepHeaders = false))
      written <- producers.sent.get
    } yield assertEquals(written.head.headers, Nil)
  }

  test("rawBytesTombstonesNullHeadersAndTimestampsFollowExactReplayRules") {
    val nonUtf8Key = Array[Byte](0xff.toByte, 0xfe.toByte, 0x00.toByte)
    val binaryHeader = Array[Byte](0x80.toByte, 0x81.toByte)
    val createTs = Instant.parse("2026-09-04T09:00:01Z")
    val appendTs = Instant.parse("2026-09-04T09:00:02Z")
    val noTs = Instant.EPOCH

    val source = List(
      record(
        offset = 10L,
        key = Some(nonUtf8Key),
        value = Some(invalidUtf8),
        headers = List(RawHeader("bin", Some(binaryHeader)), RawHeader("empty-val", None)),
        timestamp = createTs,
        timestampType = TimestampType.CreateTime
      ),
      record(
        offset = 11L,
        key = Some(nonUtf8Key),
        value = None, // tombstone
        headers = Nil,
        timestamp = appendTs,
        timestampType = TimestampType.LogAppendTime
      ),
      record(
        offset = 12L,
        key = None,
        value = Some(Array.emptyByteArray),
        headers = List(RawHeader("blank", Some(Array.emptyByteArray))),
        timestamp = noTs,
        timestampType = TimestampType.NoTimestamp
      )
    )

    for {
      (resend, producers, _) <- rig(source = source)
      answer <- resend.resend(ProduceRig.Caller, requestOf(from = 10L, until = 13L))
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Right(ResendResult(read = 3L, produced = 3L, failures = Nil)))
      assertEquals(written.length, 3)

      // Record 0: CreateTime preserves timestamp, binary key/value/headers and null header value preserved.
      assert(written(0).key.exists(_ eq nonUtf8Key), "key byte array must be forwarded without re-encoding")
      assert(
        written(0).value.exists(_ eq invalidUtf8),
        "value byte array must be forwarded without re-encoding"
      )
      assertEquals(written(0).timestamp, Some(createTs))
      assertEquals(written(0).headers.map(_.key), List("bin", "empty-val"))
      assert(written(0).headers(0).value.exists(_ eq binaryHeader))
      assertEquals(written(0).headers(1).value, None)

      // Record 1: tombstone value stays None; LogAppendTime drops timestamp.
      assertEquals(written(1).value, None)
      assertEquals(written(1).timestamp, None)

      // Record 2: empty byte array stays Some(empty), distinct from tombstone; NoTimestamp drops timestamp.
      assertEquals(written(2).key, None)
      assert(written(2).value.exists(_.isEmpty))
      assertEquals(written(2).timestamp, None)
      assert(written(2).headers.head.value.exists(_.isEmpty))
    }
  }

  test("partialPerRecordFailuresAreReportedBySourceOffsetBesideCommittedWrites") {
    for {
      (resend, producers, audit) <- rig(failFrom = Some(1))
      answer <- resend.resend(ProduceRig.Caller, requestOf(from = 10L, until = 13L))
      written <- producers.sent.get
      entries <- audit.entries.get
    } yield {
      assertEquals(written.length, 3)
      answer match {
        case Right(result) =>
          assertEquals(result.read, 3L)
          assertEquals(result.produced, 1L)
          assertEquals(result.failures.map(_.sourceOffset), List(Offset.unsafe(11L), Offset.unsafe(12L)))
          assertEquals(result.failures.map(_.error.code), List(ErrorCode.Unsupported, ErrorCode.Unsupported))
        case Left(error) => fail(s"expected partial ResendResult, got $error")
      }
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("outOfRangeDestinationPartitionFailsBeforeReadingAnySourceRecords") {
    for {
      scans <- Ref.of[IO, Int](0)
      countingSource = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.eval(scans.update(_ + 1)).drain
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      (resend, producers, _) <- rig(partitions = Right(4), recordSource = Some(countingSource))
      answer <- resend.resend(
        ProduceRig.Caller,
        requestOf(destinationPartition = Some(PartitionId.unsafe(4)))
      )
      scanCount <- scans.get
      written <- producers.sent.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(answer.left.map(_.details.flatMap(_.field)), Left(List("partition")))
      assertEquals(scanCount, 0)
      assertEquals(written, Nil)
    }
  }

  test("validExplicitDestinationPartitionIsForwardedToProducer") {
    val targetPartition = PartitionId.unsafe(2)
    for {
      (resend, producers, _) <- rig(partitions = Right(4))
      answer <- resend.resend(ProduceRig.Caller, requestOf(destinationPartition = Some(targetPartition)))
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Right(ResendResult(read = 3L, produced = 3L, failures = Nil)))
      assertEquals(written.map(_.partition), List.fill(3)(Some(targetPartition)))
    }
  }

  test("midScanFailureAbortsTheCopyAndWritesNothing") {
    val boom: KuiError = ApplicationError.NotFound("topic", Topic.value, ErrorCode.TopicNotFound)
    val failingSource = new RecordSource[IO] {
      override def scan(
          request: BrowseRequest,
          budget: PollBudget,
          upperOffsets: Map[PartitionId, Offset]
      ): Stream[IO, ScanEvent] =
        Stream.emits(List(ScanEvent.Record(record(10L)), ScanEvent.Failed(boom)))
      def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
        Stream.empty
      def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
        IO.pure(Right(Map.empty))
    }

    for {
      (resend, producers, audit) <- rig(recordSource = Some(failingSource))
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      written <- producers.sent.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer, Left(boom))
      assertEquals(written, Nil)
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("recordsOutsideTheRequestedWindowAreNotCopied") {
    // The read is bounded by a limit, not by an offset, so retention or a chatty partition can hand back
    // more than was asked for. Copying those would replay records the operator did not name.
    for {
      (resend, producers, _) <- rig(source = List(record(9L), record(10L), record(11L), record(99L)))
      answer <- resend.resend(ProduceRig.Caller, requestOf(from = 10L, until = 12L))
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Right(ResendResult(read = 2L, produced = 2L, failures = Nil)))
      assertEquals(written.length, 2)
    }
  }

  test("readAndWrittenAreReportedSeparately") {
    // They differ whenever retention removed part of the source under the copy. Reporting only the second
    // would make "there was nothing left to copy" and "the copy did nothing" the same sentence.
    for {
      (resend, _, _) <- rig(source = Nil)
      answer <- resend.resend(ProduceRig.Caller, requestOf())
    } yield assertEquals(answer, Right(ResendResult(0L, 0L, Nil)))
  }

  test("aRangeAboveTheCeilingIsRefusedAndSaysTheNumber") {
    for {
      (resend, producers, _) <- rig(limits = ResendLimits(maxRecords = 2L))
      answer <- resend.resend(ProduceRig.Caller, requestOf(from = 0L, until = 500L))
      opened <- producers.opened.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.Validation))
      assert(answer.swap.exists(_.message.contains("2")), s"the ceiling is not in the message: $answer")
      // And no producer was opened, so a refused resend costs a connection to nothing.
      assertEquals(opened, 0)
    }
  }

  test("readOnlyClusterIsRefusedBeforeAnythingIsReadOrOpened") {
    for {
      (resend, producers, audit) <- rig(readOnly = true)
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      opened <- producers.opened.get
      written <- producers.sent.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(opened, 0)
      assertEquals(written, Nil)
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(entries.map(_.kind), List(MutationKind.Resend))
    }
  }

  test("theAuditRecordNamesTheSourcePartitionAndTheDestination") {
    for {
      (resend, _, audit) <- rig()
      _ <- resend.resend(ProduceRig.Caller, requestOf())
      entries <- audit.entries.get
    } yield {
      assertEquals(entries.length, 1)
      assertEquals(entries.head.resource, s"${Topic.value}:0")
      assertEquals(entries.head.detail.get("destination"), Some(ReplayTopic.value))
      assertEquals(entries.head.detail.get("from"), Some("10"))
      assertEquals(entries.head.detail.get("until"), Some("13"))
    }
  }

  test("copyingAPartitionOntoItselfIsRefusedByTheDomain") {
    // It would append every record it reads and then read what it appended. The domain refuses it, so no
    // use case can be written that does it by accident.
    val same = ResendRequest.of(
      cluster = Cluster,
      source = SourceRange(
        Topic,
        PartitionId.unsafe(0),
        OffsetRange.from(Offset.unsafe(0L), Offset.unsafe(5L)).getOrElse(fail("bad fixture range"))
      ),
      destination = Destination(Topic, Some(PartitionId.unsafe(0))),
      keepHeaders = true
    )

    assertEquals(same.left.map(_.code), Left(ErrorCode.Validation))
    assertEquals(same.left.map(_.details.flatMap(_.field)), Left(List("destination")))
  }

  test("an empty source range does not re-acquire a producer or invoke producer.send") {
    for {
      sendCalls <- Ref.of[IO, Int](0)
      opened <- Ref.of[IO, Int](0)
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource
            .eval(opened.update(_ + 1))
            .as(
              Right(new RecordProducer[IO] {
                def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] = IO.pure(Right(4))
                def send(
                    records: List[RawProducerRecord]
                ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                  sendCalls.update(_ + 1).as(Right(Nil))
              })
            )
      }
      audit <- RecordingAudit.make
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, new FakeRecords(Nil), guard, budget)
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      openCount <- opened.get
      sends <- sendCalls.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer, Right(ResendResult(0L, 0L, Nil)))
      assertEquals(openCount, 1, "producer should only be opened once for fail-fast destination validation")
      assertEquals(sends, 0, "producer.send must not be called for an empty range")
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Succeeded))
    }
  }

  test("cancelling resend during source scan leaves no Unknown audit and holds no producer open") {
    for {
      audit <- RecordingAudit.make
      activeProducers <- Ref.of[IO, Int](0)
      scanStarted <- Deferred[IO, Unit]
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource
            .make(activeProducers.update(_ + 1))(_ => activeProducers.update(_ - 1))
            .as(
              Right(new RecordProducer[IO] {
                def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] = IO.pure(Right(4))
                def send(
                    records: List[RawProducerRecord]
                ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                  IO.raiseError(new AssertionError("send must not run"))
              })
            )
      }
      blockingSource = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.eval(scanStarted.complete(()) >> IO.never[ScanEvent])
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, blockingSource, guard, budget)
      fiber <- resend.resend(ProduceRig.Caller, requestOf()).start
      _ <- scanStarted.get
      heldDuringScan <- activeProducers.get
      _ <- fiber.cancel
      heldAfterCancel <- activeProducers.get
      entries <- audit.entries.get
    } yield {
      assertEquals(heldDuringScan, 0, "producer must not be held open during records.scan")
      assertEquals(heldAfterCancel, 0)
      assertEquals(entries, Nil)
    }
  }

  test("cancelling resend during producer.send records MutationOutcome.Unknown") {
    for {
      audit <- RecordingAudit.make
      sendStarted <- Deferred[IO, Unit]
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource.pure(
            Right(new RecordProducer[IO] {
              def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] = IO.pure(Right(4))
              def send(
                  records: List[RawProducerRecord]
              ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                sendStarted.complete(()) >> IO.never
            })
          )
      }
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, new FakeRecords(List(record(10L))), guard, budget)
      fiber <- resend.resend(ProduceRig.Caller, requestOf()).start
      _ <- sendStarted.get
      _ <- fiber.cancel
      entries <- audit.entries.get
    } yield assertEquals(entries.map(_.outcome), List(MutationOutcome.Unknown))
  }

  test("resendBatch validates destination partitionCount once across multi-partition ranges") {
    val requests = NonEmptyList.of(
      ResendRequest
        .of(
          cluster = Cluster,
          source = SourceRange(
            Topic,
            PartitionId.unsafe(0),
            OffsetRange.from(Offset.unsafe(10L), Offset.unsafe(12L)).getOrElse(fail("bad range"))
          ),
          destination = Destination(ReplayTopic, None),
          keepHeaders = true
        )
        .getOrElse(fail("bad req 0")),
      ResendRequest
        .of(
          cluster = Cluster,
          source = SourceRange(
            Topic,
            PartitionId.unsafe(1),
            OffsetRange.from(Offset.unsafe(20L), Offset.unsafe(22L)).getOrElse(fail("bad range"))
          ),
          destination = Destination(ReplayTopic, None),
          keepHeaders = true
        )
        .getOrElse(fail("bad req 1")),
      ResendRequest
        .of(
          cluster = Cluster,
          source = SourceRange(
            Topic,
            PartitionId.unsafe(2),
            OffsetRange.from(Offset.unsafe(30L), Offset.unsafe(32L)).getOrElse(fail("bad range"))
          ),
          destination = Destination(ReplayTopic, None),
          keepHeaders = true
        )
        .getOrElse(fail("bad req 2"))
    )

    for {
      opened <- Ref.of[IO, Int](0)
      partitionCountCalls <- Ref.of[IO, Int](0)
      sendCalls <- Ref.of[IO, Int](0)
      activeProducers <- Ref.of[IO, Int](0)
      producersHeldDuringScan <- Ref.of[IO, List[Int]](Nil)
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource
            .make(opened.update(_ + 1) *> activeProducers.update(_ + 1))(_ => activeProducers.update(_ - 1))
            .as(
              Right(new RecordProducer[IO] {
                def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] =
                  partitionCountCalls.update(_ + 1).as(Right(4))
                def send(
                    records: List[RawProducerRecord]
                ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                  sendCalls
                    .update(_ + 1)
                    .as(
                      Right(
                        records.indices.toList.map(i =>
                          Right(ProducedAt(PartitionId.unsafe(0), Offset.unsafe(100L + i), Instant.EPOCH))
                        )
                      )
                    )
              })
            )
      }
      multiPartitionRecords = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] = {
          val p = request.partitions.map(_.head).getOrElse(PartitionId.unsafe(0))
          val base = (p.value + 1) * 10L
          Stream.eval(activeProducers.get.flatMap(n => producersHeldDuringScan.update(_ :+ n))).drain ++
            Stream.emits(
              List(
                ScanEvent.Record(record(base).copy(partition = p)),
                ScanEvent.Record(record(base + 1L).copy(partition = p)),
                ScanEvent.Completed(ScanCompletion.End)
              )
            )
        }
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      audit <- RecordingAudit.make
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, multiPartitionRecords, guard, budget)
      answer <- resend.resendBatch(ProduceRig.Caller, requests)
      totalOpened <- opened.get
      metadataCalls <- partitionCountCalls.get
      sends <- sendCalls.get
      heldDuringScan <- producersHeldDuringScan.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer, Right(ResendBatchResult(read = 6L, produced = 6L, Nil, Nil)))
      assertEquals(metadataCalls, 1, "destination partitionCount must be queried once per batch")
      assertEquals(sends, 3)
      assertEquals(
        totalOpened,
        4,
        "1 validation producer + 3 send producers instead of 2N = 6 producer lifecycles"
      )
      assertEquals(heldDuringScan, List(0, 0, 0), "no producer may be held open during any scan")
      assertEquals(
        entries.map(_.resource),
        List(s"${Topic.value}:0", s"${Topic.value}:1", s"${Topic.value}:2")
      )
      assertEquals(entries.map(_.outcome), List.fill(3)(MutationOutcome.Succeeded))
    }
  }

  test("resendBatch enforces aggregate ResendLimits before opening any producer or writing audit records") {
    val twoOfTwo = NonEmptyList.of(
      requestOf(from = 0L, until = 2L),
      requestOf(from = 10L, until = 12L)
    )
    for {
      (resend, producers, audit) <- rig(limits = ResendLimits(maxRecords = 3L))
      answer <- resend.resendBatch(ProduceRig.Caller, twoOfTwo)
      opened <- producers.opened.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(opened, 0)
      assertEquals(entries, Nil)
    }
  }

  test("resendBatch short-circuits read-only cluster on first range with zero producers opened") {
    val batch = NonEmptyList.of(
      requestOf(from = 10L, until = 12L),
      requestOf(from = 20L, until = 22L),
      requestOf(from = 30L, until = 32L)
    )
    for {
      (resend, producers, audit) <- rig(readOnly = true)
      answer <- resend.resendBatch(ProduceRig.Caller, batch)
      opened <- producers.opened.get
      entries <- audit.entries.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(opened, 0)
      assertEquals(entries.size, 1)
      assertEquals(entries.map(_.outcome), List(MutationOutcome.Refused))
    }
  }

  test("resendBatch short-circuits post-receipt outage and fans out synthetic range failures") {
    val outage = InfrastructureError.Unreachable("kafka", "broker unreachable")
    val batch = NonEmptyList.of(
      requestOf(from = 10L, until = 12L),
      requestOf(from = 20L, until = 22L),
      requestOf(from = 30L, until = 32L)
    )
    for {
      sendAttempt <- Ref.of[IO, Int](0)
      scans <- Ref.of[IO, Int](0)
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource.pure(
            Right(new RecordProducer[IO] {
              def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] = IO.pure(Right(4))
              def send(
                  records: List[RawProducerRecord]
              ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                sendAttempt.getAndUpdate(_ + 1).map {
                  case 0 =>
                    Right(
                      records.indices.toList.map(i =>
                        Right(ProducedAt(PartitionId.unsafe(0), Offset.unsafe(100L + i), Instant.EPOCH))
                      )
                    )
                  case _ => Left(outage)
                }
            })
          )
      }
      source = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.eval(scans.getAndUpdate(_ + 1)).flatMap { idx =>
            val base = (idx + 1) * 10L
            Stream.emits(
              List(ScanEvent.Record(record(base)), ScanEvent.Completed(ScanCompletion.End))
            )
          }
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      audit <- RecordingAudit.make
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, source, guard, budget)
      answer <- resend.resendBatch(ProduceRig.Caller, batch)
      scanCount <- scans.get
    } yield {
      assertEquals(scanCount, 2, "third range must not be scanned after broker outage on second range")
      answer match {
        case Right(result) =>
          assertEquals(result.read, 1L)
          assertEquals(result.produced, 1L)
          assertEquals(
            result.rangeFailures.map(_.source),
            List(batch.toList(1).source, batch.toList(2).source)
          )
          assertEquals(result.rangeFailures.map(_.error), List(outage, outage))
        case Left(err) => fail(s"expected partial ResendBatchResult, got $err")
      }
    }
  }

  test("resendBatch reuses cached partitionCount to reject invalid destination partition on later range") {
    val batch = NonEmptyList.of(
      requestOf(from = 10L, until = 11L, destinationPartition = Some(PartitionId.unsafe(1))),
      requestOf(from = 11L, until = 12L, destinationPartition = Some(PartitionId.unsafe(9)))
    )
    for {
      partitionCountCalls <- Ref.of[IO, Int](0)
      scans <- Ref.of[IO, Int](0)
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          Resource.pure(
            Right(new RecordProducer[IO] {
              def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] =
                partitionCountCalls.update(_ + 1).as(Right(4))
              def send(
                  records: List[RawProducerRecord]
              ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                IO.pure(
                  Right(
                    records.indices.toList.map(i =>
                      Right(ProducedAt(PartitionId.unsafe(1), Offset.unsafe(100L + i), Instant.EPOCH))
                    )
                  )
                )
            })
          )
      }
      source = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.eval(scans.update(_ + 1)).drain ++
            Stream.emits(List(ScanEvent.Record(record(10L)), ScanEvent.Completed(ScanCompletion.End)))
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      audit <- RecordingAudit.make
      guard <- guardFor(new Profiles(readOnly = false), audit)
      resend = ResendUseCase.make[IO](producers, source, guard, budget)
      answer <- resend.resendBatch(ProduceRig.Caller, batch)
      metadataCalls <- partitionCountCalls.get
      scanCount <- scans.get
    } yield {
      assertEquals(metadataCalls, 1)
      assertEquals(scanCount, 1, "second range must fail validation before scanning")
      answer match {
        case Right(result) =>
          assertEquals(result.read, 1L)
          assertEquals(result.produced, 1L)
          assertEquals(result.rangeFailures.map(_.error.code), List(ErrorCode.Validation))
        case Left(err) => fail(s"expected partial ResendBatchResult, got $err")
      }
    }
  }

  test("read short-circuits immediately on ScanEvent.Failed without pulling trailing stream elements") {
    val boom: KuiError = ApplicationError.NotFound("topic", Topic.value, ErrorCode.TopicNotFound)
    for {
      pulledAfterFailure <- Ref.of[IO, Boolean](false)
      failingSource = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.emits(List(ScanEvent.Record(record(10L)), ScanEvent.Failed(boom))) ++
            Stream.eval(pulledAfterFailure.set(true).as(ScanEvent.Record(record(11L))))
        def browse(request: BrowseRequest, budget: PollBudget): Stream[IO, Either[KuiError, RawRecord]] =
          Stream.empty
        def assignedStarts(request: BrowseRequest): IO[Either[KuiError, Map[PartitionId, Offset]]] =
          IO.pure(Right(Map.empty))
      }
      (resend, producers, _) <- rig(recordSource = Some(failingSource))
      answer <- resend.resend(ProduceRig.Caller, requestOf())
      pulledTrailing <- pulledAfterFailure.get
      written <- producers.sent.get
    } yield {
      assertEquals(answer, Left(boom))
      assertEquals(pulledTrailing, false, "stream must stop immediately after ScanEvent.Failed")
      assertEquals(written, Nil)
    }
  }
}
