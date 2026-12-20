package kui.message.infrastructure

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.DurationInt

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream

import kui.kernel.browse.PollBudget
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.serde.{SerdeName, SerdeUse, Target}
import kui.kernel.{ClusterId, Offset, OffsetRange, PartitionId, TopicName}
import kui.message.application.produce.{
  MutationGuard,
  ProduceUseCase,
  RawProducerRecord,
  RecordProducer,
  RecordProducers,
  ResendUseCase
}
import kui.message.application.{RawRecord, RecordSource, ScanCompletion, ScanEvent}
import kui.message.domain.ports.{BrowseCluster, ClusterProfileSource, SerdeSource}
import kui.message.domain.{
  BrowseRequest,
  Decoded,
  Destination,
  ProduceRequest,
  ProducedAt,
  ResendRequest,
  ResendResult,
  SourceRange,
  TimestampType
}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class ClusterBulkheadSuite extends KuiIOSuite {

  private val clusterA = ClusterId.unsafe("cluster-a")
  private val clusterB = ClusterId.unsafe("cluster-b")
  private val unknown = ClusterId.unsafe("unknown")

  private def fullError(cluster: ClusterId): KuiError =
    InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, s"full:${cluster.value}", Nil)

  test("clamps non-positive concurrency limit to one and skips evaluating open when saturated") {
    val thunkEvaluations = new AtomicInteger(0)
    for {
      bulkhead <- ClusterBulkhead.make[IO](
        maxConcurrentPerCluster = 0,
        isKnownCluster = _ == clusterA,
        onFull = fullError
      )
      entered <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      fiber <- bulkhead
        .acquire(clusterA)(Resource.pure[IO, Either[KuiError, String]](Right("held")))
        .use(res => entered.complete(()) >> release.get.as(res))
        .start
      _ <- entered.get
      saturated <- bulkhead
        .acquire(clusterA) {
          val _ = thunkEvaluations.incrementAndGet()
          Resource.pure[IO, Either[KuiError, String]](Right("should-not-run"))
        }
        .use(IO.pure)
      _ <- release.complete(())
      held <- fiber.joinWithNever
    } yield {
      assertEquals(held, Right("held"))
      assertEquals(saturated, Left(fullError(clusterA)))
      assertEquals(thunkEvaluations.get(), 0)
    }
  }

  test("isolates sibling clusters, bypasses unknown clusters, and releases permits on error or cancel") {
    val known = Set(clusterA, clusterB)
    for {
      bulkhead <- ClusterBulkhead.make[IO](
        maxConcurrentPerCluster = 1,
        isKnownCluster = known.contains,
        onFull = fullError
      )
      started <- Deferred[IO, Unit]
      failed <- bulkhead
        .acquire(clusterA)(
          Resource.eval(IO.raiseError[Either[KuiError, String]](new IllegalStateException("boom")))
        )
        .use(IO.pure)
        .attempt
      canceledFiber <- bulkhead
        .acquire(clusterA)(Resource.eval(started.complete(()) >> IO.never[Either[KuiError, String]]))
        .use(IO.pure)
        .start
      _ <- started.get
      _ <- canceledFiber.cancel
      clusterARecovered <- bulkhead
        .acquire(clusterA)(Resource.pure[IO, Either[KuiError, String]](Right("a-ok")))
        .use(IO.pure)
      clusterBOk <- bulkhead
        .acquire(clusterB)(Resource.pure[IO, Either[KuiError, String]](Right("b-ok")))
        .use(IO.pure)
      unknownResult <- bulkhead
        .acquire(unknown)(
          Resource.pure[IO, Either[KuiError, String]](
            ApplicationError.NotFound("cluster", unknown.value, ErrorCode.ClusterNotFound).asLeft
          )
        )
        .use(IO.pure)
    } yield {
      assert(failed.isLeft)
      assertEquals(clusterARecovered, Right("a-ok"))
      assertEquals(clusterBOk, Right("b-ok"))
      assertEquals(unknownResult.left.map(_.code), Left(ErrorCode.ClusterNotFound))
    }
  }

  test(
    "a 1-permit producer ClusterBulkhead allows concurrent produce while resend is blocked in records.scan"
  ) {
    val sourceTopic = TopicName.unsafe("orders.dlq")
    val destTopic = TopicName.unsafe("orders.v1")
    val sampleRaw = RawRecord(
      partition = PartitionId.unsafe(0),
      offset = Offset.unsafe(10L),
      timestamp = Instant.parse("2026-09-04T09:00:00Z"),
      timestampType = TimestampType.CreateTime,
      key = Some("k1".getBytes("UTF-8")),
      value = Some("v1".getBytes("UTF-8")),
      headers = Nil,
      keySize = 2,
      valueSize = 2,
      headersSize = 0
    )
    val resendReq = ResendRequest
      .of(
        cluster = clusterA,
        source = SourceRange(
          sourceTopic,
          PartitionId.unsafe(0),
          OffsetRange.from(Offset.unsafe(10L), Offset.unsafe(11L)).getOrElse(fail("valid range"))
        ),
        destination = Destination(destTopic, None),
        keepHeaders = true
      )
      .getOrElse(fail("valid resend request"))
    val produceReq = ProduceRequest
      .of(
        cluster = clusterA,
        topic = destTopic,
        partition = None,
        key = Some("k-live"),
        value = Some("v-live"),
        headers = Nil,
        keySerde = None,
        valueSerde = None,
        keySerdeProperties = Map.empty,
        valueSerdeProperties = Map.empty,
        count = Some(1)
      )
      .getOrElse(fail("valid produce request"))

    val profiles: ClusterProfileSource[IO] = (id: ClusterId) =>
      IO.pure(Right(BrowseCluster(id, "Cluster A", readOnly = false, Instant.EPOCH, stale = false)))
    val serdes: SerdeSource[IO] = new SerdeSource[IO] {
      def decode(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          bytes: Option[Array[Byte]]
      ) = IO.pure((Decoded.absent(SerdeName.Fallback), None))
      def serialize(
          cluster: ClusterId,
          topic: TopicName,
          target: Target,
          requested: Option[SerdeName],
          properties: Map[String, String],
          text: Option[String]
      ) = IO.pure(Right(text.map(_.getBytes("UTF-8"))))
      def choices(cluster: ClusterId, topic: TopicName, target: Target, use: SerdeUse) =
        IO.pure(Right(Nil))
    }

    for {
      bulkhead <- ClusterBulkhead.make[IO](
        maxConcurrentPerCluster = 1,
        isKnownCluster = _ == clusterA,
        onFull = fullError
      )
      sent <- Ref.of[IO, List[RawProducerRecord]](Nil)
      scanEntered <- Deferred[IO, Unit]
      releaseScan <- Deferred[IO, Unit]
      producers = new RecordProducers[IO] {
        def forCluster(cluster: ClusterId): Resource[IO, Either[KuiError, RecordProducer[IO]]] =
          bulkhead.acquire(cluster)(
            Resource.pure(
              Right(new RecordProducer[IO] {
                def partitionCount(topic: TopicName): IO[Either[KuiError, Int]] = IO.pure(Right(4))
                def send(
                    records: List[RawProducerRecord]
                ): IO[Either[KuiError, List[Either[KuiError, ProducedAt]]]] =
                  sent
                    .update(_ ++ records)
                    .as(
                      Right(
                        records.zipWithIndex.map((_, idx) =>
                          Right(
                            ProducedAt(
                              PartitionId.unsafe(0),
                              Offset.unsafe(idx.toLong),
                              Instant.parse("2026-09-04T09:00:00Z")
                            )
                          )
                        )
                      )
                    )
              })
            )
          )
      }
      blockingRecords = new RecordSource[IO] {
        override def scan(
            request: BrowseRequest,
            budget: PollBudget,
            upperOffsets: Map[PartitionId, Offset]
        ): Stream[IO, ScanEvent] =
          Stream.exec(scanEntered.complete(()).void >> releaseScan.get) ++
            Stream.emits(List(ScanEvent.Record(sampleRaw), ScanEvent.Completed(ScanCompletion.End)))
        def browse(request: BrowseRequest, budget: PollBudget) = Stream.empty
        def assignedStarts(request: BrowseRequest) = IO.pure(Right(Map.empty))
      }
      logger <- FakeStructuredLogger[IO]
      audit = new AuditSink[IO] {
        def record(entry: MutationRecord): IO[Unit] = IO.unit
      }
      guard = MutationGuard.make[IO](profiles, audit, logger)
      produce = ProduceUseCase.make[IO](producers, serdes, guard)
      resend = ResendUseCase.make[IO](
        producers,
        blockingRecords,
        guard,
        PollBudget.unsafe(100, 1L << 20, 30.seconds)
      )
      resendFiber <- resend.resend(Principal.Anonymous, resendReq).start
      _ <- scanEntered.get
      produceResult <- produce.produce(Principal.Anonymous, produceReq)
      _ <- releaseScan.complete(())
      resendResult <- resendFiber.joinWithNever
      allSent <- sent.get
    } yield {
      assert(produceResult.isRight, s"concurrent produce should succeed during resend scan: $produceResult")
      assertEquals(resendResult, Right(ResendResult(read = 1L, produced = 1L, failures = Nil)))
      assertEquals(allSent.size, 2)
    }
  }
}
