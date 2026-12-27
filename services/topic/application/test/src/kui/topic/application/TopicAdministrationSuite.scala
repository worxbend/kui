package kui.topic.application

import java.time.Instant

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.log4cats.StructuredLogger

import kui.cache.{Snapshot, SnapshotCell}
import kui.kernel.error.{ErrorCode, InfrastructureError}
import kui.kernel.{ClusterId, PartitionId, Secret, TopicName}
import kui.security.Principal
import kui.security.audit.{AuditSink, MutationKind, MutationOutcome, MutationRecord}
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}
import kui.topic.domain.*

/** What has to be true of topic administration before it is allowed near a cluster.
  *
  * The three things ADR-047 requires and the one ADR-045 does, asserted as behaviour rather than as
  * documentation: a read-only cluster is refused **without the writer being called at all**, every attempt
  * leaves exactly one audit record, and a destructive change can only be made against a token that names it.
  */
final class TopicAdministrationSuite extends munit.CatsEffectSuite {

  private val cluster: ClusterId = ClusterId.unsafe("local")
  private val orders: TopicName = TopicName.unsafe("orders.v1")
  private val at: Instant = Instant.parse("2026-09-04T09:00:00Z")

  /** A writer that records what it was asked to do, and does none of it.
    *
    * The recording is the assertion. "The cluster is refused before any Kafka client is touched" is not
    * observable from a return value — a refusal and a failed write look the same to the caller — so it is
    * asserted by this list being empty.
    */
  final class FakeWriter(
      val calls: Ref[IO, List[String]],
      answer: Either[TopicError, Unit],
      autoCreate: Option[Boolean]
  ) extends TopicWriter[IO] {

    private def record(what: String): IO[Either[TopicError, Unit]] =
      calls.update(_ :+ what).as(answer)

    def create(id: ClusterId, spec: NewTopicSpec): IO[Either[TopicError, Unit]] =
      record(s"create:${spec.name.value}")

    def alterConfig(
        id: ClusterId,
        topic: TopicName,
        change: TopicConfigChange
    ): IO[Either[TopicError, Unit]] = record(s"alterConfig:${topic.value}")

    def increasePartitions(id: ClusterId, topic: TopicName, target: Int): IO[Either[TopicError, Unit]] =
      record(s"increasePartitions:${topic.value}:$target")

    def delete(id: ClusterId, topic: TopicName): IO[Either[TopicError, Unit]] =
      record(s"delete:${topic.value}")

    def deleteById(id: ClusterId, topic: TopicName, topicId: String): IO[Either[TopicError, Unit]] =
      if topicId == "AAAAAAAAAAAAAAAAAAAAAQ" then record(s"delete:${topic.value}")
      else IO.pure(Left(TopicError.Rejected("unexpected topic identity")))

    def autoCreateEnabled(id: ClusterId): IO[Option[Boolean]] = IO.pure(autoCreate)
  }

  private def profiles(readOnly: Boolean): ClusterProfiles[IO] = new ClusterProfiles[IO] {
    def all: IO[List[ClusterRef]] = IO.pure(List(ClusterRef(cluster, "Local", readOnly)))
    def get(id: ClusterId): IO[Option[ClusterRef]] = all.map(_.find(_.id == id))
    def onChange(handler: Set[ClusterId] => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
  }

  private def dynamicProfiles(refs: Ref[IO, List[ClusterRef]]): ClusterProfiles[IO] =
    new ClusterProfiles[IO] {
      def all: IO[List[ClusterRef]] = refs.get
      def get(id: ClusterId): IO[Option[ClusterRef]] = refs.get.map(_.find(_.id == id))
      def onChange(handler: Set[ClusterId] => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
    }

  private def snapshots(refreshes: Ref[IO, List[ClusterId]]): TopicSnapshots[IO] = new TopicSnapshots[IO] {
    def of(id: ClusterId): IO[Option[SnapshotCell[IO, TopicSnapshot]]] =
      IO.pure(Some(new SnapshotCell[IO, TopicSnapshot] {
        private val snapshot = Snapshot.online(TopicSnapshot.empty(at), at)
        def get: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
        def refresh: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
        def invalidate: IO[Snapshot[TopicSnapshot]] = IO.pure(snapshot)
        def updates: Stream[IO, Snapshot[TopicSnapshot]] = Stream.emit(snapshot)
      }))

    def requestRefresh(id: ClusterId): IO[Boolean] = refreshes.update(_ :+ id).as(true)
  }

  /** The verified principal these mutations are made by: the anonymous one a deployment without
    * authentication produces.
    */
  private val Caller: Principal = Principal.Anonymous

  private def sink(records: Ref[IO, List[MutationRecord]]): AuditSink[IO] = new AuditSink[IO] {
    def record(entry: MutationRecord): IO[Unit] = records.update(_ :+ entry)
  }

  /** A topic with `count` partitions, each holding `perPartition` records. */
  private def topicOf(count: Int, perPartition: Long): TopicDetail =
    TopicDetail.of(
      orders,
      isInternal = false,
      topicId = Some("AAAAAAAAAAAAAAAAAAAAAQ"),
      partitions = (0 until count).toList.map(index =>
        PartitionView
          .from(
            partition = PartitionId.unsafe(index),
            leader = Some(kui.kernel.BrokerId.unsafe(1)),
            replicas = List(kui.kernel.BrokerId.unsafe(1)),
            inSync = List(kui.kernel.BrokerId.unsafe(1)),
            earliestOffset = Some(0L),
            latestOffset = Some(perPartition),
            sizeBytes = None
          )
          .getOrElse(fail("the fixture built a partition the domain refuses"))
      )
    )

  private case class Fixture(
      admin: TopicAdminUseCase[IO],
      writer: FakeWriter,
      records: Ref[IO, List[MutationRecord]],
      refreshes: Ref[IO, List[ClusterId]],
      logger: FakeStructuredLogger[IO]
  )

  private def fixture(
      readOnly: Boolean = false,
      topics: List[TopicDetail] = List(topicOf(3, 5L)),
      writeAnswer: Either[TopicError, Unit] = Right(()),
      autoCreate: Option[Boolean] = Some(false),
      adminOverride: Option[TopicAdmin[IO]] = None
  ): IO[Fixture] =
    for {
      logger <- FakeStructuredLogger[IO]
      defaultReads <- FakeTopicAdmin.of(topics)
      reads = adminOverride.getOrElse(defaultReads)
      calls <- Ref.of[IO, List[String]](Nil)
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      writer = new FakeWriter(calls, writeAnswer, autoCreate)
      profileSource = profiles(readOnly)
      guard = MutationGuard.make[IO](profileSource, snapshots(refreshes), sink(records), logger)
      tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    } yield Fixture(
      TopicAdminUseCase.make[IO](reads, writer, profileSource, guard, tokens, logger),
      writer,
      records,
      refreshes,
      logger
    )

  // ------------------------------------------------------------------- ADR-047: the read-only refusal

  test("aReadOnlyClusterIsRefusedBeforeTheWriterIsTouchedAtAll") {
    for {
      f <- fixture(readOnly = true)
      spec = NewTopicSpec.of(orders, Some(3), Some(1), Map.empty).getOrElse(fail("spec"))
      answer <- f.admin.create(Caller, cluster, spec)
      calls <- f.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ReadOnly))
      // The whole point. Not "the write failed" — the write was never attempted.
      assertEquals(calls, Nil)
    }
  }

  test("aRefusedMutationIsStillAudited") {
    // An attempt to change a read-only cluster is exactly the kind of thing an audit trail exists to have
    // noticed.
    for {
      f <- fixture(readOnly = true)
      _ <- f.admin.alterConfig(
        Caller,
        cluster,
        orders,
        TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))
      )
      records <- f.records.get
    } yield {
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(records.map(_.kind), List(MutationKind.AlterTopicConfig))
      assertEquals(records.map(_.resource), List(orders.value))
    }
  }

  test("aPlanIsRefusedOnAReadOnlyClusterToo") {
    // So that the screen never renders a plan the operator is not allowed to apply, and never teaches them
    // that the refusal at the end is a bug.
    for {
      f <- fixture(readOnly = true)
      partitions <- f.admin.planPartitions(cluster, orders, 6)
      deletion <- f.admin.planDelete(cluster, orders)
      calls <- f.writer.calls.get
    } yield {
      assertEquals(partitions.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(deletion.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(calls, Nil)
    }
  }

  test("aSuccessfulMutationIsAuditedOnceAndAsksForAReScrape") {
    // The re-scrape is what stops an operator being sent back to a topic list that will not contain the
    // topic they just made for up to a minute — which reads as a create that silently failed.
    for {
      f <- fixture()
      spec = NewTopicSpec
        .of(TopicName.unsafe("new.topic"), Some(3), Some(1), Map.empty)
        .getOrElse(fail("spec"))
      answer <- f.admin.create(Caller, cluster, spec)
      records <- f.records.get
      refreshes <- f.refreshes.get
    } yield {
      assertEquals(answer, Right(CreatedTopic(cluster, TopicName.unsafe("new.topic"), Some(3), None)))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(refreshes, List(cluster))
    }
  }

  test("theAuditRecordCarriesTheConfigurationKeysAndNeverTheirValues") {
    // ADR-023: an audit log is routinely more widely readable than the thing it describes, and a topic
    // configuration can carry a credential on the clusters that use one.
    for {
      f <- fixture()
      change = TopicConfigChange
        .of(Map("retention.ms" -> "604800000", "ssl.keystore.password" -> "hunter2"), Set("cleanup.policy"))
        .getOrElse(fail("change"))
      _ <- f.admin.alterConfig(Caller, cluster, orders, change)
      records <- f.records.get
    } yield {
      val detail = records.flatMap(_.detail.values).mkString(" ")
      assert(detail.contains("retention.ms"), detail)
      assert(detail.contains("cleanup.policy"), detail)
      assert(!detail.contains("hunter2"), detail)
    }
  }

  // ------------------------------------------------------------------------ ADR-045: the plan token

  test("aPartitionIncreaseCannotBeAppliedWithoutAPlan") {
    for {
      f <- fixture()
      answer <- f.admin.applyPartitions(Caller, cluster, orders, "not-a-token")
      calls <- f.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(calls, Nil)
    }
  }

  test("aPlanForOneTopicCannotBeAppliedToAnother") {
    // The token binds the cluster and the topic. Without that, a plan read for a staging topic could be
    // confirmed against the production topic of the same name in another tab.
    for {
      f <- fixture()
      planned <- f.admin.planPartitions(cluster, orders, 6)
      token = planned.getOrElse(fail("plan")).token
      elsewhere <- f.admin.applyPartitions(Caller, cluster, TopicName.unsafe("payments.v1"), token)
      calls <- f.writer.calls.get
    } yield {
      assertEquals(elsewhere.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(calls, Nil)
    }
  }

  test("aDeletionPlanCannotBeUsedToGrowTheTopic") {
    // The operation is inside the signature, so the two flows cannot be crossed.
    for {
      f <- fixture()
      planned <- f.admin.planDelete(cluster, orders)
      token = planned.getOrElse(fail("plan")).token
      crossed <- f.admin.applyPartitions(Caller, cluster, orders, token)
      calls <- f.writer.calls.get
    } yield {
      assertEquals(crossed.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(calls, Nil)
    }
  }

  test("aPartitionPlanIsReResolvedAgainstTheClusterBeforeItIsApplied") {
    // The count can move in the five minutes a token is valid for. A token for twelve must not be applied
    // to a topic somebody else has already grown to sixteen, and the re-plan is what refuses that.
    for {
      planning <- fixture(topics = List(topicOf(3, 5L)))
      planned <- planning.admin.planPartitions(cluster, orders, 6)
      token = planned.getOrElse(fail("plan")).token
      grown <- fixture(topics = List(topicOf(6, 5L)))
      answer <- grown.admin.applyPartitions(Caller, cluster, orders, token)
      calls <- grown.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(calls, Nil)
    }
  }

  test("appliedPartitionsWriteExactlyTheTargetThatWasPlanned") {
    for {
      f <- fixture()
      planned <- f.admin.planPartitions(cluster, orders, 12)
      answer <- f.admin.applyPartitions(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- f.writer.calls.get
      records <- f.records.get
    } yield {
      assertEquals(answer.map(_.target), Right(12))
      assertEquals(calls, List("increasePartitions:orders.v1:12"))
      assertEquals(records.map(_.kind), List(MutationKind.IncreasePartitions))
    }
  }

  List(
    ("changed partition count", List(topicOf(4, 7L)), ErrorCode.InvalidState),
    ("missing topic", Nil, ErrorCode.TopicNotFound)
  ).foreach { case (reason, changed, expectedCode) =>
    test(s"deletion rechecks signed state: $reason") {
      for {
        original <- fixture(topics = List(topicOf(3, 7L)))
        planned <- original.admin.planDelete(cluster, orders)
        current <- fixture(topics = changed)
        answer <- current.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
        calls <- current.writer.calls.get
      } yield {
        assertEquals(answer.left.map(_.code), Left(expectedCode))
        assertEquals(calls, Nil)
      }
    }
  }

  test("deletion of a topic with producer traffic succeeds and audits both record counts") {
    // The livelock `delete-v2` had: the token signed every partition's exact offset range, so any record
    // produced between preview and confirmation refused the confirmation, and every retry was re-planned
    // and refused again. The identity is what makes a confirmation safe; the record count is shown, carried
    // for the audit, and never compared.
    for {
      original <- fixture(topics = List(topicOf(3, 7L)))
      planned <- original.admin.planDelete(cluster, orders)
      current <- fixture(topics = List(topicOf(3, 8L)))
      answer <- current.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- current.writer.calls.get
      records <- current.records.get
    } yield {
      assertEquals(planned.map(_.plan.records), Right(Some(21L)))
      // The receipt reports what was actually deleted, not what the preview showed.
      assertEquals(answer.map(_.records), Right(Some(24L)))
      assertEquals(calls, List("delete:orders.v1"))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(records.flatMap(_.detail.get("records")), List("24"))
      assertEquals(records.flatMap(_.detail.get("plannedRecords")), List("21"))
    }
  }

  test("retention moving the offsets between preview and confirmation does not block a deletion") {
    val detail = topicOf(3, 5L)
    val moved = detail.copy(partitions =
      detail.partitions.map(p =>
        PartitionView
          .from(
            p.partition,
            p.leader,
            List(kui.kernel.BrokerId.unsafe(1)),
            List(kui.kernel.BrokerId.unsafe(1)),
            Some(5L),
            Some(10L),
            None
          )
          .getOrElse(fail("partition"))
      )
    )
    for {
      original <- fixture()
      planned <- original.admin.planDelete(cluster, orders)
      current <- fixture(topics = List(moved))
      answer <- current.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- current.writer.calls.get
      records <- current.records.get
    } yield {
      assertEquals(
        answer.map(plan => (plan.topic, plan.partitions, plan.records, plan.autoCreateEnabled)),
        Right((orders, 3, Some(15L), Some(false)))
      )
      assertEquals(calls, List("delete:orders.v1"))
      // Same count either side of the move, so there is nothing to reconcile in the audit record.
      assertEquals(records.flatMap(_.detail.get("plannedRecords")), Nil)
    }
  }

  test("deletion rechecks auto-create state") {
    for {
      original <- fixture(autoCreate = Some(false))
      planned <- original.admin.planDelete(cluster, orders)
      current <- fixture(autoCreate = Some(true))
      answer <- current.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- current.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
    }
  }

  test("deletion refuses a topic recreated under the same name, whose identity differs") {
    for {
      original <- fixture()
      planned <- original.admin.planDelete(cluster, orders)
      current <- fixture(topics = List(topicOf(3, 5L).copy(topicId = Some("AAAAAAAAAAAAAAAAAAAAAg"))))
      answer <- current.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- current.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
    }
  }

  test("deletion refuses a topic whose identity is unavailable") {
    for {
      unknownId <- fixture(topics = List(topicOf(3, 5L).copy(topicId = None)))
      noIdentity <- unknownId.admin.planDelete(cluster, orders)
      calls <- unknownId.writer.calls.get
    } yield {
      assertEquals(noIdentity.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
    }
  }

  test("a topic with a leaderless partition is previewed with an unknown count and can be deleted") {
    // A leaderless partition has no readable offsets, so the count is genuinely unknown. The identity and
    // the partition count are still known, and they are all a safe confirmation needs; refusing the plan
    // would make exactly the broken topic an operator most wants gone impossible to delete.
    val detail = topicOf(3, 5L)
    val leaderless = detail.copy(partitions =
      detail.partitions.map(p =>
        if p.partition.value == 1 then
          PartitionView
            .from(
              p.partition,
              leader = None,
              replicas = List(kui.kernel.BrokerId.unsafe(1)),
              inSync = Nil,
              earliestOffset = None,
              latestOffset = None,
              sizeBytes = None
            )
            .getOrElse(fail("partition"))
        else p
      )
    )
    val degraded = TopicDetail.of(orders, isInternal = false, leaderless.partitions, topicId = detail.topicId)

    for {
      f <- fixture(topics = List(degraded))
      planned <- f.admin.planDelete(cluster, orders)
      plan = planned.getOrElse(fail(s"the plan was refused: $planned")).plan
      answer <- f.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- f.writer.calls.get
      records <- f.records.get
    } yield {
      assertEquals(plan.partitions, 3)
      assertEquals(plan.records, None)
      assert(
        !plan.warnings.map(_.code).contains(PlanWarning.RecordsLost),
        "an unknown count must not be rendered as a number of lost records"
      )
      assertEquals(answer.map(_.records), Right(None))
      assertEquals(calls, List("delete:orders.v1"))
      assertEquals(records.flatMap(_.detail.get("records")), List(TopicAdminUseCase.UnknownRecords))
      assertEquals(records.flatMap(_.detail.get("plannedRecords")), Nil)
    }
  }

  test("a confirmation minted in the delete-v2 format is refused and nothing is deleted") {
    // Tokens outstanding at upgrade carry the old detail. They verify — same key, same subject — and must
    // then be refused as a changed precondition rather than misread as the new format.
    val legacyDetail = "delete-v2;AAAAAAAAAAAAAAAAAAAAAQ;3;15;false;0:0:5,1:0:5,2:0:5"
    val tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    // Far enough ahead that the refusal can only be the format, never the expiry.
    val expiresAt = at.plus(java.time.Duration.ofDays(3650L))

    for {
      f <- fixture()
      legacy <- tokens.mint(cluster, orders, TopicMutation.Delete, legacyDetail, expiresAt, Caller.name.value)
      answer <- f.admin.applyDelete(Caller, cluster, orders, legacy)
      calls <- f.writer.calls.get
      records <- f.records.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
      assertEquals(records, Nil)
    }
  }

  test("aDeletionPlanCountsTheRecordsAndTheReceiptRepeatsThem") {
    // With no traffic between preview and confirmation, the receipt reports the number the operator weighed
    // the decision against — and the topic is gone by then, so it cannot be re-read.
    for {
      f <- fixture(topics = List(topicOf(3, 7L)), autoCreate = Some(true))
      planned <- f.admin.planDelete(cluster, orders)
      plan = planned.getOrElse(fail("plan")).plan
      answer <- f.admin.applyDelete(Caller, cluster, orders, planned.getOrElse(fail("plan")).token)
      calls <- f.writer.calls.get
      records <- f.records.get
    } yield {
      assertEquals(plan.records, Some(21L))
      assertEquals(plan.autoCreateEnabled, Some(true))
      assertEquals(answer.map(_.records), Right(Some(21L)))
      assert(
        answer.exists(_.warnings.map(_.code).contains(PlanWarning.AutoCreate)),
        "the receipt must repeat the warning that the topic can come straight back"
      )
      assertEquals(calls, List("delete:orders.v1"))
      assertEquals(
        records.map(_.detail),
        List(Map("partitions" -> "3", "records" -> "21", "autoCreateEnabled" -> "true"))
      )
    }
  }

  test("aClusterKUIDoesNotHaveIsNotFoundAndIsRecorded") {
    for {
      f <- fixture()
      spec = NewTopicSpec.of(orders, None, None, Map.empty).getOrElse(fail("spec"))
      answer <- f.admin.create(Caller, ClusterId.unsafe("elsewhere"), spec)
      records <- f.records.get
      calls <- f.writer.calls.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(calls, Nil)
    }
  }

  test("post-write read-back failures in create and alterConfig log at warn while preserving responses") {
    val failingReadBack = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
        IO.pure(Left(TopicError.Unreachable("Timeout", retryable = true)))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(TopicError.Unreachable("Timeout", retryable = true)))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Left(TopicError.Unreachable("Timeout", retryable = true)))
    }

    for {
      f <- fixture(adminOverride = Some(failingReadBack))
      spec = NewTopicSpec.of(orders, Some(6), Some(3), Map.empty).getOrElse(fail("spec"))
      created <- f.admin.create(Caller, cluster, spec)
      change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))
      altered <- f.admin.alterConfig(Caller, cluster, orders, change)
      entries <- f.logger.entries
    } yield {
      assertEquals(created, Right(CreatedTopic(cluster, orders, Some(6), None)))
      assertEquals(altered, Right(TopicConfigView.Entries(Nil)))
      val warns = entries.filter(_.level == "warn")
      assertEquals(warns.size, 2)
      assert(warns.exists(_.message.contains("post-create detail read-back failed")), warns.toString)
      assert(warns.exists(_.message.contains("post-alter config read-back failed")), warns.toString)
      assert(warns.forall(_.message.contains("Unreachable")), warns.toString)
    }
  }

  test("alterConfigWithReadBack surfaces post-write read-back failures inside Right(Left(error))") {
    val readBackError = TopicError.Unreachable("Timeout", retryable = true)
    val failingReadBack = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.pure(Left(readBackError))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(readBackError))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Left(readBackError))
    }

    for {
      f <- fixture(adminOverride = Some(failingReadBack))
      change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))
      answer <- f.admin.alterConfigWithReadBack(Caller, cluster, orders, change)
      calls <- f.writer.calls.get
      entries <- f.logger.entries
    } yield {
      assertEquals(calls, List(s"alterConfig:${orders.value}"))
      assertEquals(answer, Right(Left(InfrastructureError.Timeout("kafka: Timeout", 0L))))
      val warns = entries.filter(_.level == "warn")
      assertEquals(warns.size, 1)
      assert(warns.exists(_.message.contains("post-alter config read-back failed")), warns.toString)
    }
  }

  test("alterConfigWithReadBack returns Right(Right(view)) on read-back success and Left on write failure") {
    for {
      ok <- fixture()
      change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))
      succeeded <- ok.admin.alterConfigWithReadBack(Caller, cluster, orders, change)
      ro <- fixture(readOnly = true)
      refused <- ro.admin.alterConfigWithReadBack(Caller, cluster, orders, change)
    } yield {
      assertEquals(succeeded, Right(Right(TopicConfigView.Entries(Nil))))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.ReadOnly))
    }
  }

  test("applyPartitions and applyDelete refuse and audit before touching Kafka if cluster turns read-only") {
    for {
      planning <- fixture(topics = List(topicOf(3, 5L)), autoCreate = Some(false))
      partPlan <- planning.admin.planPartitions(cluster, orders, 6)
      delPlan <- planning.admin.planDelete(cluster, orders)
      partToken = partPlan.getOrElse(fail("partition plan")).token
      delToken = delPlan.getOrElse(fail("delete plan")).token

      kafkaCalls <- Ref.of[IO, List[String]](Nil)
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      logger <- FakeStructuredLogger[IO]
      refs <- Ref.of[IO, List[ClusterRef]](List(ClusterRef(cluster, "Local", readOnly = true)))
      profileSource = dynamicProfiles(refs)

      spyAdmin = new TopicAdmin[IO] {
        def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
          kafkaCalls.update(_ :+ "admin.scrape").as(Left(TopicError.NotFound(orders)))
        def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
          kafkaCalls.update(_ :+ "admin.detail").as(Left(TopicError.NotFound(orders)))
        def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
          kafkaCalls.update(_ :+ "admin.config").as(Left(TopicError.NotFound(orders)))
      }
      spyWriter = new TopicWriter[IO] {
        def create(id: ClusterId, spec: NewTopicSpec): IO[Either[TopicError, Unit]] =
          kafkaCalls.update(_ :+ "writer.create").as(Right(()))
        def alterConfig(
            id: ClusterId,
            topic: TopicName,
            change: TopicConfigChange
        ): IO[Either[TopicError, Unit]] =
          kafkaCalls.update(_ :+ "writer.alterConfig").as(Right(()))
        def increasePartitions(id: ClusterId, topic: TopicName, target: Int): IO[Either[TopicError, Unit]] =
          kafkaCalls.update(_ :+ "writer.increasePartitions").as(Right(()))
        def delete(id: ClusterId, topic: TopicName): IO[Either[TopicError, Unit]] =
          kafkaCalls.update(_ :+ "writer.delete").as(Right(()))
        def deleteById(id: ClusterId, topic: TopicName, topicId: String): IO[Either[TopicError, Unit]] =
          kafkaCalls.update(_ :+ "writer.deleteById").as(Right(()))
        def autoCreateEnabled(id: ClusterId): IO[Option[Boolean]] =
          kafkaCalls.update(_ :+ "writer.autoCreateEnabled").as(Some(false))
      }

      guard = MutationGuard.make[IO](profileSource, snapshots(refreshes), sink(records), logger)
      tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
      useCase = TopicAdminUseCase.make[IO](spyAdmin, spyWriter, profileSource, guard, tokens, logger)

      partRefused <- useCase.applyPartitions(Caller, cluster, orders, partToken)
      delRefused <- useCase.applyDelete(Caller, cluster, orders, delToken)
      callsAfterReadOnly <- kafkaCalls.get
      recordsAfterReadOnly <- records.get

      // Also verify unknown/removed cluster refuses and audits Failed without touching Kafka.
      // Use a fresh token verifier so single-use redemption from the read-only check does not mask
      // the unknown-cluster refusal (SEC-11).
      _ <- refs.set(Nil)
      tokens2 = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
      useCase2 = TopicAdminUseCase.make[IO](spyAdmin, spyWriter, profileSource, guard, tokens2, logger)
      partMissing <- useCase2.applyPartitions(Caller, cluster, orders, partToken)
      delMissing <- useCase2.applyDelete(Caller, cluster, orders, delToken)
      callsAfterMissing <- kafkaCalls.get
      allRecords <- records.get
    } yield {
      assertEquals(partRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(delRefused.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(callsAfterReadOnly, Nil, "read-only apply must never touch TopicAdmin or TopicWriter")
      assertEquals(
        recordsAfterReadOnly.map(_.outcome),
        List(MutationOutcome.Refused, MutationOutcome.Refused)
      )
      assertEquals(
        recordsAfterReadOnly.map(_.kind),
        List(MutationKind.IncreasePartitions, MutationKind.DeleteTopic)
      )

      assertEquals(partMissing.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(delMissing.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(callsAfterMissing, Nil, "unknown-cluster apply must never touch TopicAdmin or TopicWriter")
      assertEquals(
        allRecords.map(_.outcome),
        List(
          MutationOutcome.Refused,
          MutationOutcome.Refused,
          MutationOutcome.Failed,
          MutationOutcome.Failed
        )
      )
    }
  }

  test(
    "ensureWritable does not misclassify ReadOnly or ClusterNotFound if cluster flips writable concurrently"
  ) {
    for {
      planning <- fixture(topics = List(topicOf(3, 5L)), autoCreate = Some(false))
      partPlan <- planning.admin.planPartitions(cluster, orders, 6)
      delPlan <- planning.admin.planDelete(cluster, orders)
      partToken = partPlan.getOrElse(fail("partition plan")).token
      delToken = delPlan.getOrElse(fail("delete plan")).token

      // Scripted profiles:
      //   lookup 0 -> read-only (applyPartitions)
      //   lookup 1 -> missing   (applyDelete)
      //   lookup >= 2 -> writable (if ensureWritable did a second lookup, it would flip and misclassify!)
      lookups <- Ref.of[IO, Int](0)
      scriptedProfiles = new ClusterProfiles[IO] {
        def all: IO[List[ClusterRef]] = IO.pure(List(ClusterRef(cluster, "Local", readOnly = false)))
        def get(id: ClusterId): IO[Option[ClusterRef]] =
          lookups.getAndUpdate(_ + 1).map {
            case 0 => Some(ClusterRef(cluster, "Local", readOnly = true))
            case 1 => None
            case _ => Some(ClusterRef(cluster, "Local", readOnly = false))
          }
        def onChange(handler: Set[ClusterId] => IO[Unit]): IO[IO[Unit]] = IO.pure(IO.unit)
      }
      records <- Ref.of[IO, List[MutationRecord]](Nil)
      refreshes <- Ref.of[IO, List[ClusterId]](Nil)
      logger <- FakeStructuredLogger[IO]
      reads <- FakeTopicAdmin.of(List(topicOf(3, 5L)))
      calls <- Ref.of[IO, List[String]](Nil)
      writer = new FakeWriter(calls, Right(()), Some(false))
      guard = MutationGuard.make[IO](scriptedProfiles, snapshots(refreshes), sink(records), logger)
      tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
      useCase = TopicAdminUseCase.make[IO](reads, writer, scriptedProfiles, guard, tokens, logger)

      roAnswer <- useCase.applyPartitions(Caller, cluster, orders, partToken)
      missingAnswer <- useCase.applyDelete(Caller, cluster, orders, delToken)
      totalLookups <- lookups.get
      writerCalls <- calls.get
      audited <- records.get
    } yield {
      assertEquals(totalLookups, 2)
      assertEquals(roAnswer.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(missingAnswer.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(writerCalls, Nil)
      assertEquals(audited.map(_.outcome), List(MutationOutcome.Refused, MutationOutcome.Failed))
    }
  }

  test("planDelete rejects zero-UUID, empty, delimiter-bearing, and control-char topicIds") {
    val invalidIds = List(
      "empty" -> "",
      "zero UUID" -> "AAAAAAAAAAAAAAAAAAAAAA",
      "semicolon delimiter" -> "abc;def",
      "pipe delimiter" -> "abc|def",
      "control character" -> "abc\ndef"
    )

    invalidIds.traverse_ { case (label, badId) =>
      for {
        f <- fixture(topics = List(topicOf(3, 5L).copy(topicId = Some(badId))))
        planned <- f.admin.planDelete(cluster, orders)
        calls <- f.writer.calls.get
      } yield {
        assertEquals(planned.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(calls, Nil, label)
      }
    }
  }

  test(
    "applyDelete rejects signed delete-v3 tokens with invalid topicId, partitions, autoCreate, or records"
  ) {
    val tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    val expiresAt = at.plus(java.time.Duration.ofDays(3650L))
    val malformedPayloads = List(
      "zero UUID" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAA;3;false;15",
      "empty topicId" -> "delete-v3;;3;false;15",
      "control char topicId" -> "delete-v3;bad\nid;3;false;15",
      "zero partitions" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAQ;0;false;15",
      "negative partitions" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAQ;-3;false;15",
      "invalid autoCreate" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAQ;3;maybe;15",
      "negative plannedRecords" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAQ;3;false;-1",
      "non-numeric plannedRecords" -> "delete-v3;AAAAAAAAAAAAAAAAAAAAAQ;3;false;many"
    )

    malformedPayloads.traverse_ { case (label, payload) =>
      for {
        f <- fixture()
        signed <- tokens.mint(cluster, orders, TopicMutation.Delete, payload, expiresAt, Caller.name.value)
        answer <- f.admin.applyDelete(Caller, cluster, orders, signed)
        calls <- f.writer.calls.get
        audited <- f.records.get
      } yield {
        assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(calls, Nil, label)
        assertEquals(audited, Nil, label)
      }
    }
  }

  test("post-commit read-back exceptions in create and alterConfigWithReadBack never fail committed writes") {
    val secretBoom = new RuntimeException("secret-pass@kafka-1.internal:9093")
    val raisingReadBack = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.raiseError(secretBoom)
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.raiseError(secretBoom)
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.raiseError(secretBoom)
    }

    for {
      f <- fixture(adminOverride = Some(raisingReadBack))
      spec = NewTopicSpec.of(orders, Some(6), Some(3), Map.empty).getOrElse(fail("spec"))
      created <- f.admin.create(Caller, cluster, spec)
      change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))
      alteredWithReadBack <- f.admin.alterConfigWithReadBack(Caller, cluster, orders, change)
      altered <- f.admin.alterConfig(Caller, cluster, orders, change)
      calls <- f.writer.calls.get
      records <- f.records.get
      entries <- f.logger.entries
    } yield {
      assertEquals(created, Right(CreatedTopic(cluster, orders, Some(6), None)))
      assertEquals(
        alteredWithReadBack,
        Right(Left(InfrastructureError.Unreachable("kafka", "RuntimeException")))
      )
      assertEquals(altered, Right(TopicConfigView.Entries(Nil)))
      assertEquals(
        calls,
        List(s"create:${orders.value}", s"alterConfig:${orders.value}", s"alterConfig:${orders.value}")
      )
      assertEquals(
        records.map(_.outcome),
        List(MutationOutcome.Succeeded, MutationOutcome.Succeeded, MutationOutcome.Succeeded)
      )
      val warns = entries.filter(_.level == "warn")
      assertEquals(warns.size, 3)
      assert(warns.exists(_.message.contains("post-create detail read-back failed (RuntimeException)")))
      assert(warns.exists(_.message.contains("post-alter config read-back failed (RuntimeException)")))
      assert(
        warns.forall(entry => !entry.message.contains("secret-pass") && entry.throwable.isEmpty),
        s"raw exception message leaked into read-back warning: $warns"
      )
    }
  }

  test(
    "failing warning logger during post-commit read-back failure never converts committed writes into 500"
  ) {
    val readBackError = TopicError.Unreachable("Timeout", retryable = true)
    val typedFailureAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.pure(Left(readBackError))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(readBackError))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Left(readBackError))
    }
    val raisingAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
        IO.raiseError(new IllegalStateException("pool closed"))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.raiseError(new IllegalStateException("pool closed"))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.raiseError(new IllegalStateException("pool closed"))
    }
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("log sink down"))

    def makeUseCase(admin: TopicAdmin[IO]): IO[(TopicAdminUseCase[IO], Ref[IO, List[MutationRecord]])] =
      for {
        calls <- Ref.of[IO, List[String]](Nil)
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        refreshes <- Ref.of[IO, List[ClusterId]](Nil)
        writer = new FakeWriter(calls, Right(()), Some(false))
        profileSource = profiles(readOnly = false)
        guard =
          MutationGuard.make[IO](profileSource, snapshots(refreshes), sink(records), failingLogger)
        tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
      } yield (
        TopicAdminUseCase.make[IO](admin, writer, profileSource, guard, tokens, failingLogger),
        records
      )

    val spec = NewTopicSpec.of(orders, Some(4), Some(2), Map.empty).getOrElse(fail("spec"))
    val change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))

    for {
      (typedUseCase, typedRecords) <- makeUseCase(typedFailureAdmin)
      typedCreated <- typedUseCase.create(Caller, cluster, spec)
      typedAltered <- typedUseCase.alterConfigWithReadBack(Caller, cluster, orders, change)
      typedAudit <- typedRecords.get

      (raisingUseCase, raisingRecords) <- makeUseCase(raisingAdmin)
      raisingCreated <- raisingUseCase.create(Caller, cluster, spec)
      raisingAltered <- raisingUseCase.alterConfigWithReadBack(Caller, cluster, orders, change)
      raisingAudit <- raisingRecords.get
    } yield {
      assertEquals(typedCreated, Right(CreatedTopic(cluster, orders, Some(4), None)))
      assertEquals(typedAltered, Right(Left(InfrastructureError.Timeout("kafka: Timeout", 0L))))
      assertEquals(typedAudit.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Succeeded))

      assertEquals(raisingCreated, Right(CreatedTopic(cluster, orders, Some(4), None)))
      assertEquals(
        raisingAltered,
        Right(Left(InfrastructureError.Unreachable("kafka", "IllegalStateException")))
      )
      assertEquals(raisingAudit.map(_.outcome), List(MutationOutcome.Succeeded, MutationOutcome.Succeeded))
    }
  }

  test("deletion with unknown autoCreate round-trips AutoCreateBinding.Unknown and audits unknown") {
    for {
      f <- fixture(topics = List(topicOf(3, 5L)), autoCreate = None)
      planned <- f.admin.planDelete(cluster, orders)
      plannedValue = planned.getOrElse(fail(s"plan failed: $planned"))
      applied <- f.admin.applyDelete(Caller, cluster, orders, plannedValue.token)
      calls <- f.writer.calls.get
      records <- f.records.get
    } yield {
      assertEquals(plannedValue.plan.autoCreateEnabled, None)
      assert(!plannedValue.plan.warnings.map(_.code).contains(PlanWarning.AutoCreate))
      assertEquals(
        applied.map(plan => (plan.topic, plan.partitions, plan.records, plan.autoCreateEnabled)),
        Right((orders, 3, Some(15L), None))
      )
      assertEquals(calls, List("delete:orders.v1"))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(
        records.map(_.detail),
        List(
          Map(
            "partitions" -> "3",
            "records" -> "15",
            "autoCreateEnabled" -> TopicAdminUseCase.UnknownRecords
          )
        )
      )
    }
  }

  test("deletion refuses autoCreate drift from unknown to enabled or disabled") {
    List(
      "unknown -> enabled" -> Some(true),
      "unknown -> disabled" -> Some(false)
    ).traverse_ { case (label, drifted) =>
      for {
        original <- fixture(topics = List(topicOf(3, 5L)), autoCreate = None)
        planned <- original.admin.planDelete(cluster, orders)
        token = planned.getOrElse(fail(s"plan failed: $planned")).token
        current <- fixture(topics = List(topicOf(3, 5L)), autoCreate = drifted)
        answer <- current.admin.applyDelete(Caller, cluster, orders, token)
        calls <- current.writer.calls.get
      } yield {
        assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(calls, Nil, label)
      }
    }
  }

  test("create reports broker-observed partitions and replication factor when read-back succeeds") {
    for {
      f <- fixture(topics = List(topicOf(3, 5L)))
      spec = NewTopicSpec.of(orders, None, None, Map.empty).getOrElse(fail("spec"))
      answer <- f.admin.create(Caller, cluster, spec)
    } yield assertEquals(answer, Right(CreatedTopic(cluster, orders, Some(3), Some(1))))
  }

  test(
    "planPartitions, planDelete, and post-commit read-back failures survive F-failing and synchronously throwing loggers"
  ) {
    val syncBoom = new IllegalStateException("sync logger failure")
    val throwingLogger = new StructuredLogger[IO] {
      def trace(message: => String): IO[Unit] = throw syncBoom
      def debug(message: => String): IO[Unit] = throw syncBoom
      def info(message: => String): IO[Unit] = throw syncBoom
      def warn(message: => String): IO[Unit] = throw syncBoom
      def error(message: => String): IO[Unit] = throw syncBoom
      def trace(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def debug(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def info(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def warn(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def error(t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def trace(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def debug(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def info(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def warn(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def error(ctx: Map[String, String])(message: => String): IO[Unit] = throw syncBoom
      def trace(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def debug(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def info(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def warn(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
      def error(ctx: Map[String, String], t: Throwable)(message: => String): IO[Unit] = throw syncBoom
    }
    val failingLogger = new FailingStructuredLogger[IO](new IllegalStateException("async logger failure"))
    val readBackError = TopicError.Unreachable("Timeout", retryable = true)
    val failingReadBackAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.pure(Left(readBackError))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(readBackError))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Left(readBackError))
    }

    val spec = NewTopicSpec.of(orders, Some(4), Some(2), Map.empty).getOrElse(fail("spec"))
    val change = TopicConfigChange.of(Map("retention.ms" -> "1000"), Set.empty).getOrElse(fail("change"))

    List("F-failing" -> failingLogger, "sync-throwing" -> throwingLogger).traverse_ { case (label, logger) =>
      for {
        reads <- FakeTopicAdmin.of(List(topicOf(3, 5L)))
        calls <- Ref.of[IO, List[String]](Nil)
        records <- Ref.of[IO, List[MutationRecord]](Nil)
        refreshes <- Ref.of[IO, List[ClusterId]](Nil)
        writer = new FakeWriter(calls, Right(()), Some(false))
        profileSource = profiles(readOnly = false)
        guard = MutationGuard.make[IO](profileSource, snapshots(refreshes), sink(records), logger)
        tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
        planUseCase = TopicAdminUseCase.make[IO](reads, writer, profileSource, guard, tokens, logger)
        readBackUseCase =
          TopicAdminUseCase.make[IO](failingReadBackAdmin, writer, profileSource, guard, tokens, logger)

        partPlan <- planUseCase.planPartitions(cluster, orders, 6)
        delPlan <- planUseCase.planDelete(cluster, orders)
        created <- readBackUseCase.create(Caller, cluster, spec)
        altered <- readBackUseCase.alterConfigWithReadBack(Caller, cluster, orders, change)
      } yield {
        assertEquals(partPlan.map(_.plan.target), Right(6), label)
        assertEquals(delPlan.map(_.plan.partitions), Right(3), label)
        assertEquals(created, Right(CreatedTopic(cluster, orders, Some(4), None)), label)
        assertEquals(altered, Right(Left(InfrastructureError.Timeout("kafka: Timeout", 0L))), label)
      }
    }
  }

  test("applyPartitions refuses concurrent intermediate partition growth with InvalidState") {
    for {
      planning <- fixture(topics = List(topicOf(3, 5L)))
      planned <- planning.admin.planPartitions(cluster, orders, 6)
      token = planned.getOrElse(fail("plan")).token
      // Topic concurrently grew from 3 -> 5 (still < target 6, so PartitionPlan.of succeeds, but baseline drifted).
      grown <- fixture(topics = List(topicOf(5, 5L)))
      answer <- grown.admin.applyPartitions(Caller, cluster, orders, token)
      calls <- grown.writer.calls.get
      records <- grown.records.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
      assertEquals(records, Nil)
    }
  }

  test("applyPartitions refuses topic recreated with a different topicId with InvalidState") {
    for {
      planning <- fixture(topics = List(topicOf(3, 5L)))
      planned <- planning.admin.planPartitions(cluster, orders, 6)
      token = planned.getOrElse(fail("plan")).token
      recreated <- fixture(topics = List(topicOf(3, 5L).copy(topicId = Some("AAAAAAAAAAAAAAAAAAAAAg"))))
      answer <- recreated.admin.applyPartitions(Caller, cluster, orders, token)
      calls <- recreated.writer.calls.get
      records <- recreated.records.get
    } yield {
      assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(calls, Nil)
      assertEquals(records, Nil)
    }
  }

  test("applyPartitions supports absent topicId when unchanged and refuses when topicId appears") {
    for {
      planning <- fixture(topics = List(topicOf(3, 5L).copy(topicId = None)))
      planned <- planning.admin.planPartitions(cluster, orders, 6)
      token = planned.getOrElse(fail("plan")).token
      sameWithoutId <- fixture(topics = List(topicOf(3, 5L).copy(topicId = None)))
      succeeded <- sameWithoutId.admin.applyPartitions(Caller, cluster, orders, token)
      callsWhenUnchanged <- sameWithoutId.writer.calls.get
      recreatedWithId <- fixture(topics = List(topicOf(3, 5L)))
      refused <- recreatedWithId.admin.applyPartitions(Caller, cluster, orders, token)
      callsWhenChanged <- recreatedWithId.writer.calls.get
    } yield {
      assertEquals(succeeded.map(p => (p.current, p.target)), Right((3, 6)))
      assertEquals(callsWhenUnchanged, List("increasePartitions:orders.v1:6"))
      assertEquals(refused.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(callsWhenChanged, Nil)
    }
  }

  test("applyPartitions refuses legacy plain-integer and malformed partitions-v2 tokens with InvalidState") {
    val tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    val expiresAt = at.plus(java.time.Duration.ofDays(3650L))
    val malformedPayloads = List(
      "legacy integer" -> "6",
      "wrong version" -> "partitions-v1;AAAAAAAAAAAAAAAAAAAAAQ;3;6",
      "invalid topicId" -> "partitions-v2;not-a-uuid;3;6",
      "zero UUID topicId" -> "partitions-v2;AAAAAAAAAAAAAAAAAAAAAA;3;6",
      "negative current" -> "partitions-v2;AAAAAAAAAAAAAAAAAAAAAQ;-1;6",
      "non-increasing target" -> "partitions-v2;AAAAAAAAAAAAAAAAAAAAAQ;6;6",
      "target above ceiling" -> s"partitions-v2;AAAAAAAAAAAAAAAAAAAAAQ;3;${NewTopicSpec.MaxPartitions + 1}"
    )

    malformedPayloads.traverse_ { case (label, payload) =>
      for {
        f <- fixture()
        signed <- tokens.mint(
          cluster,
          orders,
          TopicMutation.IncreasePartitions,
          payload,
          expiresAt,
          Caller.name.value
        )
        answer <- f.admin.applyPartitions(Caller, cluster, orders, signed)
        calls <- f.writer.calls.get
        audited <- f.records.get
      } yield {
        assertEquals(answer.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(calls, Nil, label)
        assertEquals(audited, Nil, label)
      }
    }
  }

  test("planDelete and applyDelete enforce canonical 22-char Base64URL 16-byte non-zero Kafka UUIDs") {
    val tokens = TopicPlanToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    val expiresAt = at.plus(java.time.Duration.ofDays(3650L))
    val invalidUuids = List(
      "short string" -> "not-a-uuid",
      "padded base64url" -> "AAAAAAAAAAAAAAAAAAAAAQ==",
      "23-char string" -> "AAAAAAAAAAAAAAAAAAAAAQ1",
      "non-canonical all-zero trailing bits" -> "AAAAAAAAAAAAAAAAAAAAAB",
      "non-canonical non-zero trailing bits" -> "AAAAAAAAAAAAAAAAAAAAAR",
      "standard base64 plus" -> "AAAAAAAAAAAAAAAAAAAA+Q",
      "standard base64 slash" -> "AAAAAAAAAAAAAAAAAAAA/Q",
      "whitespace in id" -> "AAAAAAAAAAAAAAAAAAAA Q"
    )

    val invalidChecks = invalidUuids.traverse_ { case (label, badId) =>
      for {
        f <- fixture(topics = List(topicOf(3, 5L).copy(topicId = Some(badId))))
        planned <- f.admin.planDelete(cluster, orders)
        signed <- tokens.mint(
          cluster,
          orders,
          TopicMutation.Delete,
          s"delete-v3;$badId;3;false;15",
          expiresAt,
          Caller.name.value
        )
        applied <- f.admin.applyDelete(Caller, cluster, orders, signed)
        calls <- f.writer.calls.get
        audited <- f.records.get
      } yield {
        assert(!TopicAdminUseCase.isValidTopicId(badId), label)
        assertEquals(planned.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(applied.left.map(_.code), Left(ErrorCode.InvalidState), label)
        assertEquals(calls, Nil, label)
        assertEquals(audited, Nil, label)
      }
    }

    val validUrlSafeId = "_-AAAAAAAAAAAAAAAAAAAQ"
    val validCheck = for {
      f <- fixture(topics = List(topicOf(3, 5L).copy(topicId = Some(validUrlSafeId))))
      planned <- f.admin.planDelete(cluster, orders)
    } yield {
      assert(TopicAdminUseCase.isValidTopicId(validUrlSafeId))
      assertEquals(planned.map(_.plan.partitions), Right(3))
    }

    invalidChecks *> validCheck
  }

  test("alterConfigResult normalizes read-back sorting and distinguishes ReadBackUnavailable from Left") {
    def entry(name: String, value: String): TopicConfigEntry =
      TopicConfigEntry(
        name = name,
        value = Some(value),
        source = ConfigSource.DynamicTopic,
        isSensitive = false,
        isReadOnly = false,
        documentation = None,
        synonyms = Nil
      )

    val unsortedEntries = List(
      entry("segment.bytes", "1048576"),
      entry("cleanup.policy", "compact"),
      entry("retention.ms", "604800000")
    )
    val unsortedAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
        IO.pure(Left(TopicError.NotFound(orders)))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(TopicError.NotFound(orders)))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Right(TopicConfigView.Entries(unsortedEntries)))
    }
    val notPermittedAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] =
        IO.pure(Left(TopicError.NotFound(orders)))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(TopicError.NotFound(orders)))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Right(TopicConfigView.NotPermitted("describeConfigs denied")))
    }
    val readBackErr = TopicError.Unreachable("Timeout", retryable = true)
    val failingReadBackAdmin = new TopicAdmin[IO] {
      def scrape(id: ClusterId): IO[Either[TopicError, ScrapeResult]] = IO.pure(Left(readBackErr))
      def detail(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicDetail]] =
        IO.pure(Left(readBackErr))
      def config(id: ClusterId, topic: TopicName): IO[Either[TopicError, TopicConfigView]] =
        IO.pure(Left(readBackErr))
    }

    val change = TopicConfigChange.of(Map("retention.ms" -> "604800000"), Set.empty).getOrElse(fail("change"))

    for {
      sortedFixture <- fixture(adminOverride = Some(unsortedAdmin))
      res <- sortedFixture.admin.alterConfigResult(Caller, cluster, orders, change)
      legacy <- sortedFixture.admin.alterConfigWithReadBack(Caller, cluster, orders, change)
      plain <- sortedFixture.admin.alterConfig(Caller, cluster, orders, change)

      deniedFixture <- fixture(adminOverride = Some(notPermittedAdmin))
      denied <- deniedFixture.admin.alterConfigResult(Caller, cluster, orders, change)

      unavailableFixture <- fixture(adminOverride = Some(failingReadBackAdmin))
      unavailable <- unavailableFixture.admin.alterConfigResult(Caller, cluster, orders, change)

      readOnlyFixture <- fixture(readOnly = true)
      refused <- readOnlyFixture.admin.alterConfigResult(Caller, cluster, orders, change)
    } yield {
      val expectedNames = List("cleanup.policy", "retention.ms", "segment.bytes")
      res match {
        case Right(ConfigAlterResult.ReadBack(TopicConfigView.Entries(entries))) =>
          assertEquals(entries.map(_.name), expectedNames)
        case other =>
          fail(s"expected sorted ReadBack, got $other")
      }
      legacy match {
        case Right(Right(TopicConfigView.Entries(entries))) =>
          assertEquals(entries.map(_.name), expectedNames)
        case other =>
          fail(s"expected sorted legacy read-back, got $other")
      }
      plain match {
        case Right(TopicConfigView.Entries(entries)) =>
          assertEquals(entries.map(_.name), expectedNames)
        case other =>
          fail(s"expected sorted alterConfig view, got $other")
      }
      assertEquals(
        denied,
        Right(ConfigAlterResult.ReadBack(TopicConfigView.NotPermitted("describeConfigs denied")))
      )
      assertEquals(
        unavailable,
        Right(ConfigAlterResult.ReadBackUnavailable(InfrastructureError.Timeout("kafka: Timeout", 0L)))
      )
      assertEquals(refused.left.map(_.code), Left(ErrorCode.ReadOnly))
    }
  }
}
