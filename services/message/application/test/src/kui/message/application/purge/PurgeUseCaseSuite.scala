package kui.message.application.purge

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref}

import kui.kernel.error.{ErrorCode, KuiError}
import kui.kernel.{ClusterId, Offset, PartitionId, Secret, TopicName}
import kui.message.application.produce.{MutationGuard, ProduceRig}
import kui.message.domain.ports.RecordDeleter
import kui.message.domain.{PlannedPurge, PurgeResult}
import kui.security.Principal
import kui.security.audit.{MutationAuditPolicy, MutationKind, MutationOutcome, MutationRecord}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

/** The two-phase purge, which is the operation ADR-045 was written for and had no suite of its own.
  *
  * Two mutations, applied one at a time against `./mill services.message.__.test`, each leaving it at 183/183
  * green:
  *
  *   - `Either.cond(planned.nonEmpty, …)` made unconditional, so a token planned against an already-empty
  *     topic is sent to Kafka — "a call that can still fail and can never help", in the code's own words;
  *   - the audit detail's `sortBy(_.partition.value)` reversed, so two records of one purge render
  *     differently and a diff between them means nothing.
  *
  * The read-only refusal in `plan` could not be mutated cleanly — removing it leaves `writable` unused and
  * `-Werror` rejects the compile — so it is asserted here rather than measured.
  */
final class PurgeUseCaseSuite extends KuiIOSuite {

  private val Caller: Principal = Principal.Anonymous

  private def planned(partition: Int, low: Long, high: Long): PlannedPurge =
    PlannedPurge(PartitionId.unsafe(partition), Offset.unsafe(low), Offset.unsafe(high))

  /** A deleter that answers a fixed set of watermarks and remembers what it was asked to delete. */
  final private class FakeDeleter(
      val asked: Ref[IO, List[Map[PartitionId, Offset]]],
      val topicIdCalls: Ref[IO, Int],
      watermarksOf: List[PlannedPurge],
      val identity: Ref[IO, String],
      val scriptedTopicIds: Ref[IO, List[String]]
  ) extends RecordDeleter[IO] {

    def topicId(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, String]] =
      topicIdCalls.update(_ + 1) >>
        scriptedTopicIds
          .modify {
            case head :: tail => (tail, Some(head))
            case Nil => (Nil, None)
          }
          .flatMap {
            case Some(next) => IO.pure(Right(next))
            case None => identity.get.map(Right(_))
          }

    def watermarks(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, List[PlannedPurge]]] =
      IO.pure(Right(watermarksOf))

    def cleanupPolicy(cluster: ClusterId, topic: TopicName): IO[Option[String]] = IO.pure(Some("delete"))

    def deleteBefore(
        cluster: ClusterId,
        topic: TopicName,
        offsets: Map[PartitionId, Offset]
    ): IO[Either[KuiError, PurgeResult]] =
      asked.update(_ :+ offsets).as(Right(PurgeResult(offsets, Map.empty)))
  }

  private case class Rig(
      purge: PurgeUseCase[IO],
      deleter: FakeDeleter,
      tokens: PurgeToken[IO],
      records: Ref[IO, List[MutationRecord]]
  )

  private def rig(watermarks: List[PlannedPurge], readOnly: Boolean = false, known: Boolean = true): IO[Rig] =
    for {
      logger <- FakeStructuredLogger[IO]
      audit <- ProduceRig.RecordingAudit.make
      asked <- Ref.of[IO, List[Map[PartitionId, Offset]]](Nil)
      topicIdCalls <- Ref.of[IO, Int](0)
      identity <- Ref.of[IO, String]("original-topic-uuid")
      scriptedTopicIds <- Ref.of[IO, List[String]](Nil)
      deleter = new FakeDeleter(asked, topicIdCalls, watermarks, identity, scriptedTopicIds)
      profiles = new ProduceRig.Profiles(readOnly, known)
      guard = MutationGuard.make[IO](profiles, audit, logger)
      tokens = PurgeToken.make[IO](Secret("a key long enough for HMAC-SHA256".getBytes("UTF-8")))
    } yield Rig(
      PurgeUseCase.make[IO](deleter, profiles, guard, tokens, logger),
      deleter,
      tokens,
      audit.entries
    )

  test("recreating a topic with identical offsets invalidates its purge token") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      _ <- built.deleter.identity.set("replacement-topic-uuid")
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token)
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(asked, Nil)
    }
  }

  test("topic UUID changing mid-plan fails closed with InvalidState") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      _ <- built.deleter.scriptedTopicIds.set(List("uuid-before-watermarks", "uuid-after-watermarks"))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      records <- built.records.get
    } yield {
      assertEquals(offer.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(records, Nil)
    }
  }

  test("topic UUID changing between token check and deleteBefore fails closed inside guard") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      _ <- built.deleter.scriptedTopicIds.set(List("original-topic-uuid", "replacement-topic-uuid"))
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token)
      asked <- built.deleter.asked.get
      records <- built.records.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(asked, Nil)
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(records.map(_.kind), List(MutationKind.Purge))
    }
  }

  test("a purge deletes exactly the offsets the plan named, and records them in partition order") {
    val expectedOffsets = Map(
      PartitionId.unsafe(0) -> Offset.unsafe(100L),
      PartitionId.unsafe(1) -> Offset.unsafe(500L),
      PartitionId.unsafe(2) -> Offset.unsafe(900L)
    )
    for {
      built <- rig(List(planned(2, 0L, 900L), planned(0, 0L, 100L), planned(1, 0L, 500L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token)
      asked <- built.deleter.asked.get
      records <- built.records.get
    } yield {
      applied match {
        case Left(error) => fail(s"the purge must be applied: $error")
        case Right((appliedPlan, result)) =>
          assertEquals(appliedPlan.topic, ProduceRig.Topic)
          assertEquals(appliedPlan.partitions.map(_.partition.value), List(0, 1, 2))
          assertEquals(appliedPlan.records, 1500L)
          assertEquals(result, PurgeResult(expectedOffsets, Map.empty))
      }
      // Exactly the offsets the plan named, and not a recomputation: records that arrived after the
      // operator agreed to lose the figure they read must not be included.
      assertEquals(asked, List(expectedOffsets))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(records.head.detail.get("deletedBefore"), Some("0:100,1:500,2:900"))
      assertEquals(records.head.detail.get("records"), Some("1500"))
    }
  }

  test("a token planned against a topic with no records is refused rather than sent to Kafka") {
    for {
      built <- rig(List(planned(0, 40L, 40L), planned(1, 12L, 12L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token)
      asked <- built.deleter.asked.get
      records <- built.records.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.InvalidState))
      // Nothing reached the broker, and nothing was audited: there was no mutation to record.
      assertEquals(asked, Nil)
      assertEquals(records, Nil)
    }
  }

  test("planning a purge on a read-only cluster is refused before a plan is ever rendered") {
    for {
      built <- rig(List(planned(0, 0L, 100L)), readOnly = true)
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      records <- built.records.get
    } yield {
      assertEquals(offer.left.map(_.code), Left(ErrorCode.ReadOnly))
      // A plan changes nothing, so there is no attempted mutation to record; the apply is what is audited.
      assertEquals(records, Nil)
    }
  }

  test("a token minted for one topic does not apply to another") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.ReplayTopic, token)
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(asked, Nil)
    }
  }

  test("applying a purge on a read-only cluster refuses before any Kafka AdminClient RPC") {
    for {
      built <- rig(List(planned(0, 0L, 100L)), readOnly = true)
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, "forged.token")
      topicIdCalls <- built.deleter.topicIdCalls.get
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.ReadOnly))
      assertEquals(topicIdCalls, 0)
      assertEquals(asked, Nil)
    }
  }

  test("a purge refused on a read-only cluster leaves exactly one refused record, as a produce does") {
    // The early refusal used to answer on its own, ahead of the guard that is the only writer of audit
    // records: the most destructive operation in the service was the one whose refusals went unrecorded.
    val expected = MutationAuditPolicy.readOnlyRefusal("Quickstart (local)", MutationKind.Purge.operation)

    for {
      built <- rig(List(planned(0, 0L, 100L)), readOnly = true)
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, "forged.token")
      records <- built.records.get
      topicIdCalls <- built.deleter.topicIdCalls.get
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(
        applied.left.map(error => (error.code, error.message)),
        Left((expected.code, expected.message))
      )
      assertEquals(records.map(_.outcome), List(MutationOutcome.Refused))
      assertEquals(records.map(_.kind), List(MutationKind.Purge))
      assertEquals(records.map(_.resource), List(ProduceRig.Topic.value))
      assertEquals(records.flatMap(_.detail.get("reason")), List(expected.message))
      assertEquals(topicIdCalls, 0)
      assertEquals(asked, Nil)
    }
  }

  test("a purge against a cluster this deployment does not have is a 404, recorded once as a failure") {
    for {
      built <- rig(List(planned(0, 0L, 100L)), known = false)
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, "forged.token")
      records <- built.records.get
      topicIdCalls <- built.deleter.topicIdCalls.get
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.ClusterNotFound))
      assertEquals(applied.left.map(_.code.httpStatus), Left(404))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Failed))
      assertEquals(records.map(_.kind), List(MutationKind.Purge))
      assertEquals(topicIdCalls, 0)
      assertEquals(asked, Nil)
    }
  }

  test("a purge refused for its token on a writable cluster still leaves no record of its own") {
    // Recording the early refusal must not start recording every refused apply: a forged token is
    // turned away before there is an attempted mutation to speak of, exactly as before.
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, "not.valid")
      records <- built.records.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(records, Nil)
    }
  }

  test("applying a purge with a forged or oversized token refuses before calling describeTopics") {
    val oversized = s"${"A" * (PurgeToken.DefaultMaxBytes + 1)}.sig"
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      forgedResult <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, "not.valid")
      oversizedResult <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, oversized)
      topicIdCalls <- built.deleter.topicIdCalls.get
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(forgedResult.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(oversizedResult.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(topicIdCalls, 0)
      assertEquals(asked, Nil)
    }
  }

  test("applying a token minted for another topic refuses before calling describeTopics") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      _ <- built.deleter.topicIdCalls.set(0)
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.ReplayTopic, token)
      topicIdCalls <- built.deleter.topicIdCalls.get
      asked <- built.deleter.asked.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.Validation))
      assertEquals(topicIdCalls, 0)
      assertEquals(asked, Nil)
    }
  }

  test("planning a purge on a high-partition topic refuses instead of handing back an unverifiable token") {
    val manyPartitions = (0 until 500).toList.map(p => planned(p, 1000L, 200000L))
    for {
      built <- rig(manyPartitions)
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
    } yield assertEquals(offer.left.map(_.code), Left(ErrorCode.InvalidState))
  }

  test(
    "a signed token containing only zero-width partitions is refused without calling deleteBefore or auditing"
  ) {
    for {
      built <- rig(List(planned(0, 40L, 40L), planned(1, 12L, 12L)))
      now <- IO.realTimeInstant
      zeroWidthToken <- built.tokens.mint(
        ProduceRig.Cluster,
        ProduceRig.Topic,
        List(planned(0, 40L, 40L), planned(1, 12L, 12L)),
        now.plus(PurgeToken.Ttl),
        "original-topic-uuid",
        Caller.name.value
      )
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, zeroWidthToken)
      asked <- built.deleter.asked.get
      records <- built.records.get
    } yield {
      assertEquals(applied.left.map(_.code), Left(ErrorCode.InvalidState))
      assertEquals(asked, Nil)
      assertEquals(records, Nil)
    }
  }

  test("a signed token mixing empty and non-empty partitions audits only the partitions actually deleted") {
    for {
      built <- rig(List(planned(0, 40L, 40L), planned(1, 10L, 60L)))
      now <- IO.realTimeInstant
      mixedToken <- built.tokens.mint(
        ProduceRig.Cluster,
        ProduceRig.Topic,
        List(planned(0, 40L, 40L), planned(1, 10L, 60L)),
        now.plus(PurgeToken.Ttl),
        "original-topic-uuid",
        Caller.name.value
      )
      applied <- built.purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, mixedToken)
      asked <- built.deleter.asked.get
      records <- built.records.get
    } yield {
      assert(applied.isRight, s"expected mixed purge to succeed: $applied")
      assertEquals(asked, List(Map(PartitionId.unsafe(1) -> Offset.unsafe(60L))))
      assertEquals(records.map(_.outcome), List(MutationOutcome.Succeeded))
      assertEquals(records.head.detail.get("partitions"), Some("1"))
      assertEquals(records.head.detail.get("records"), Some("50"))
      assertEquals(records.head.detail.get("deletedBefore"), Some("1:60"))
    }
  }

  test("plan succeeds even when its auxiliary info logger fails asynchronously or throws synchronously") {
    def brokenInfoLogger(syncThrow: Boolean): org.typelevel.log4cats.StructuredLogger[IO] = {
      def failLog: IO[Unit] =
        if syncThrow then throw new RuntimeException("sync info logger failure")
        else IO.raiseError(new RuntimeException("async info logger failure"))

      new org.typelevel.log4cats.StructuredLogger[IO] {
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = failLog
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = failLog
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def warn(message: => String): IO[Unit] = IO.unit
        def warn(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def info(message: => String): IO[Unit] = failLog
        def info(t: Throwable)(message: => String): IO[Unit] = failLog
        def debug(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
      }
    }

    import cats.syntax.all.*
    List(false, true).traverse_ { syncThrow =>
      for {
        built <- rig(List(planned(0, 0L, 100L)))
        profiles = new ProduceRig.Profiles(readOnly = false, known = true)
        audit <- ProduceRig.RecordingAudit.make
        logger = brokenInfoLogger(syncThrow)
        guard = MutationGuard.make[IO](profiles, audit, logger)
        purge = PurgeUseCase.make[IO](built.deleter, profiles, guard, built.tokens, logger)
        offer <- purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      } yield assert(offer.isRight, s"expected purge plan to succeed with syncThrow=$syncThrow: $offer")
    }
  }

  test("cancelling purge apply during pre-dispatch topicId check leaves no Unknown audit record") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      topicIdCalls <- Ref.of[IO, Int](0)
      secondTopicIdBlocked <- Deferred[IO, Unit]
      blockingDeleter = new RecordDeleter[IO] {
        def topicId(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, String]] =
          topicIdCalls.updateAndGet(_ + 1).flatMap {
            case 1 => IO.pure(Right("original-topic-uuid"))
            case _ => secondTopicIdBlocked.complete(()) >> IO.never
          }
        def watermarks(cluster: ClusterId, topic: TopicName) = IO.pure(Right(Nil))
        def cleanupPolicy(cluster: ClusterId, topic: TopicName) = IO.pure(Some("delete"))
        def deleteBefore(cluster: ClusterId, topic: TopicName, offsets: Map[PartitionId, Offset]) =
          IO.raiseError(new AssertionError("deleteBefore must not run"))
      }
      logger <- FakeStructuredLogger[IO]
      audit <- ProduceRig.RecordingAudit.make
      profiles = new ProduceRig.Profiles(readOnly = false)
      guard = MutationGuard.make[IO](profiles, audit, logger)
      purge = PurgeUseCase.make[IO](blockingDeleter, profiles, guard, built.tokens, logger)
      fiber <- purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token).start
      _ <- secondTopicIdBlocked.get
      _ <- fiber.cancel
      records <- audit.entries.get
    } yield assertEquals(records, Nil)
  }

  test("cancelling purge apply during deleteBefore records MutationOutcome.Unknown") {
    for {
      built <- rig(List(planned(0, 0L, 100L)))
      offer <- built.purge.plan(ProduceRig.Cluster, ProduceRig.Topic)
      token = offer.getOrElse(fail("the plan must be offered")).token
      deleteStarted <- Deferred[IO, Unit]
      blockingDeleter = new RecordDeleter[IO] {
        def topicId(cluster: ClusterId, topic: TopicName): IO[Either[KuiError, String]] =
          IO.pure(Right("original-topic-uuid"))
        def watermarks(cluster: ClusterId, topic: TopicName) = IO.pure(Right(Nil))
        def cleanupPolicy(cluster: ClusterId, topic: TopicName) = IO.pure(Some("delete"))
        def deleteBefore(cluster: ClusterId, topic: TopicName, offsets: Map[PartitionId, Offset]) =
          deleteStarted.complete(()) >> IO.never
      }
      logger <- FakeStructuredLogger[IO]
      audit <- ProduceRig.RecordingAudit.make
      profiles = new ProduceRig.Profiles(readOnly = false)
      guard = MutationGuard.make[IO](profiles, audit, logger)
      purge = PurgeUseCase.make[IO](blockingDeleter, profiles, guard, built.tokens, logger)
      fiber <- purge.apply(Caller, ProduceRig.Cluster, ProduceRig.Topic, token).start
      _ <- deleteStarted.get
      _ <- fiber.cancel
      records <- audit.entries.get
    } yield assertEquals(records.map(_.outcome), List(MutationOutcome.Unknown))
  }
}
