package kui.alerts.infrastructure

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{Deferred, IO, Ref}
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*

import kui.alerts.domain.*
import kui.config.store.*
import kui.kernel.error.{ApplicationError, ErrorCode, InfrastructureError, KuiError}
import kui.kernel.{BrokerId, ClusterId, GroupId, UserName}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.{FailingStructuredLogger, FakeStructuredLogger}

final class DurableAlertStoreSuite extends KuiIOSuite {

  private val cluster = ClusterId.unsafe("prod-eu")
  private val at = Instant.parse("2026-09-21T12:00:00Z")
  private val reader = Principal(UserName.unsafe("ada@example.com"), Set.empty, PrincipalKind.Session)

  private def event: AlertEvent =
    AlertEvent.open(
      AlertKey(AlertRule.DiskUsage, "broker-1:/var/lib/kafka"),
      AlertSeverity.Warning,
      at,
      "Broker 1 disk usage is high",
      "82% used"
    )

  private def opening(opened: AlertEvent): Evaluation =
    Evaluation(
      opened = List(opened),
      refreshed = Nil,
      resolved = Nil,
      state = AlertRuleState.empty,
      reports = AlertRule.All.map(RuleReport(_, RuleOutcome.evaluated))
    )

  test("a continuing alert stays read after the store is reconstructed") {
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, opening(event), at)
      marked <- first.feed(cluster, reader, 100, Some(at.plusSeconds(30)))
      _ = assertEquals(marked.unreadCount, 0)
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      restored <- second.feed(cluster, reader, 100, None)
      _ = assertEquals(restored.events.map(_.id), List(event.id))
      _ = assertEquals(restored.lastReadAt, Some(at.plusSeconds(30)))
      _ = assertEquals(restored.unreadCount, 0)
    } yield ()
  }

  test("an acknowledgement and its actor survive reconstruction") {
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, opening(event), at)
      acknowledged <- first.acknowledge(cluster, event.id, at.plusSeconds(45), "ada")
      _ = assert(acknowledged.exists(!_.isOpen), acknowledged)
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      restored <- second.feed(cluster, reader, 100, None)
      resolution = restored.events.headOption.flatMap(_.resolution)
      _ = assertEquals(resolution.map(_.kind), Some(AlertResolutionKind.Acknowledged))
      _ = assertEquals(resolution.flatMap(_.by), Some("ada"))
    } yield ()
  }

  test("an evaluation losing its write race retries without clearing the acknowledgement") {
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      entered <- Deferred[IO, Unit]
      resume <- Deferred[IO, Unit]
      armed <- Ref.of[IO, Boolean](false)
      delayed = new ConfigStore[IO] {
        def get(key: StoreKey) = metadata.get(key)
        def list(section: StoreSection) = metadata.list(section)
        def health = metadata.health
        def changes = metadata.changes
        def delete(key: StoreKey, version: Long, by: String) = metadata.delete(key, version, by)
        def put(key: StoreKey, payload: Json, baseVersion: Option[Long], updatedBy: String) =
          armed.getAndSet(false).flatMap { pause =>
            (if pause then entered.complete(()).void *> resume.get else IO.unit) *>
              metadata.put(key, payload, baseVersion, updatedBy)
          }
      }
      store = DurableAlertStore[IO](delayed, 7.days, logger)
      acknowledger = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      _ <- armed.set(true)
      writer <- store
        .record(cluster, Evaluation(Nil, Nil, List(event.id), AlertRuleState.empty, Nil), at.plusSeconds(60))
        .start
      _ <- entered.get
      acknowledged <- acknowledger.acknowledge(cluster, event.id, at.plusSeconds(30), "ada")
      _ <- resume.complete(())
      _ <- writer.joinWithNever
      feed <- store.feed(cluster, reader, 10, None)
    } yield assertEquals(feed.events, acknowledged.toOption.toList)
  }

  test("a cleared condition can open a new unread event later") {
    val clearedAt = at.plusSeconds(60)
    val reopened = AlertEvent.open(event.key, event.severity, at.plusSeconds(120), event.title, event.detail)

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      _ <- store.feed(cluster, reader, 100, Some(at.plusSeconds(30)))
      _ <- store.record(
        cluster,
        Evaluation(Nil, Nil, List(event.id), AlertRuleState.empty, Nil),
        clearedAt
      )
      _ <- store.record(cluster, opening(reopened), reopened.openedAt)
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      feed <- restored.feed(cluster, reader, 100, None)
      _ = assertEquals(feed.unreadCount, 1)
      _ = assert(feed.events.exists(_.id == reopened.id), feed.events)
    } yield ()
  }

  test("a concurrent opening for an already-open condition becomes a refresh") {
    val racing = AlertEvent.open(
      event.key,
      AlertSeverity.Critical,
      at.plusSeconds(1),
      "Disk usage is critical",
      "95% used"
    )

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      _ <- store.record(cluster, opening(racing), racing.openedAt)
      feed <- store.feed(cluster, reader, 100, None)
      _ = assertEquals(feed.events.map(_.id), List(event.id))
      _ = assertEquals(feed.events.headOption.map(_.lastSeenAt), Some(racing.openedAt))
      _ = assertEquals(feed.events.headOption.map(_.severity), Some(AlertSeverity.Critical))
      _ = assertEquals(feed.events.headOption.map(_.title), Some(racing.title))
      _ = assertEquals(feed.events.headOption.map(_.detail), Some(racing.detail))
      _ = assertEquals(feed.openCount, 1)
    } yield ()
  }

  test("an older delayed evaluation cannot move the durable projection backwards") {
    val newer = at.plusSeconds(120)
    val stale = at.plusSeconds(60)

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      _ <- store.record(
        cluster,
        Evaluation(Nil, List(event), Nil, AlertRuleState.empty, Nil),
        newer
      )
      _ <- store.record(
        cluster,
        Evaluation(Nil, List(event), Nil, AlertRuleState.empty, Nil),
        stale
      )
      feed <- store.feed(cluster, reader, 100, None)
      _ = assertEquals(feed.evaluatedAt, Some(newer))
      _ = assertEquals(feed.events.headOption.map(_.lastSeenAt), Some(newer))
    } yield ()
  }

  test("an unsupported durable projection fails closed instead of reopening alerts") {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    val unsupported = Json.obj("formatVersion" -> Json.fromInt(999))

    for {
      metadata <- TestConfigStore.create
      _ <- metadata.put(key, unsupported, None, "test")
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- store.feed(cluster, reader, 100, None).attempt
      _ = assert(result.isLeft, result)
      _ = assert(
        result.swap.toOption.exists(_.getMessage.contains("unsupported alert formatVersion")),
        result
      )
    } yield ()
  }

  // -----------------------------------------------------------------------------------------------
  // Change stream filtering and desynchronization reload
  // -----------------------------------------------------------------------------------------------

  test("changes emits cluster ids for alert upserts and deletes and filters non-alert or invalid keys") {
    val other = ClusterId.unsafe("staging-us")
    val emptyProjection = Json.obj(
      "formatVersion" -> Json.fromInt(DurableAlertStore.CurrentFormatVersion),
      "events" -> Json.arr(),
      "ruleState" -> Json.obj("rebalancingSince" -> Json.obj()),
      "evaluatedAt" -> Json.Null,
      "reports" -> Json.arr()
    )
    val alertsRecord =
      StoreRecord.create(StoreKey(StoreSection.Alerts, cluster.value), emptyProjection, "t", at)
    val clusterRecord = StoreRecord.create(StoreKey(StoreSection.Cluster, cluster.value), Json.obj(), "t", at)
    val invalidAlertRecord =
      StoreRecord.create(StoreKey(StoreSection.Alerts, "NOT_A_VALID_CLUSTER!"), emptyProjection, "t", at)
    val emitted = Stream.emits[IO, StoreChange](
      List(
        StoreChange.Upserted(clusterRecord),
        StoreChange.Upserted(alertsRecord),
        StoreChange.Upserted(invalidAlertRecord),
        StoreChange.Deleted(StoreKey(StoreSection.Settings, "global"), 1L, at),
        StoreChange.Deleted(StoreKey(StoreSection.Alerts, other.value), 2L, at)
      )
    )

    for {
      metadata <- TestConfigStore.withChanges(emitted)
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      clusters <- store.changes.compile.toList
    } yield assertEquals(clusters, List(cluster, other))
  }

  test("changes logs a warning and reloads all alert clusters on Desynchronized") {
    val alpha = ClusterId.unsafe("alpha")
    val beta = ClusterId.unsafe("beta")

    for {
      metadata <- TestConfigStore.withChanges(Stream.emit[IO, StoreChange](StoreChange.Desynchronized(42L)))
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(beta, opening(event), at)
      _ <- store.record(alpha, opening(event), at)
      _ <- metadata.put(StoreKey(StoreSection.Cluster, "ignored"), Json.obj(), None, "test")
      _ <- metadata.put(StoreKey(StoreSection.Alerts, "INVALID_SLUG!"), Json.obj(), None, "test")
      reloaded <- store.changes.compile.toList
      entries <- logger.entries
    } yield {
      assertEquals(reloaded, List(alpha, beta))
      assert(
        entries.exists(entry => entry.level == "warn" && entry.message.contains("lost 42 changes")),
        entries
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Acknowledge error handling, contention retries, and actor truncation
  // -----------------------------------------------------------------------------------------------

  test("acknowledge returns 409 InvalidState for unknown and already-closed events") {
    val missingId = AlertEventId.of(AlertKey(AlertRule.OfflinePartitions, ""), at.plusSeconds(99))

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      unknown <- store.acknowledge(cluster, missingId, at.plusSeconds(10), "ada")
      _ = assertEquals(unknown.left.map(_.code), Left(ErrorCode.InvalidState))
      _ = assertEquals(unknown.left.map(_.code.httpStatus), Left(409))
      firstAck <- store.acknowledge(cluster, event.id, at.plusSeconds(20), "ada")
      _ = assert(firstAck.isRight, firstAck)
      secondAck <- store.acknowledge(cluster, event.id, at.plusSeconds(30), "grace")
      _ = assertEquals(secondAck.left.map(_.code), Left(ErrorCode.InvalidState))
      _ = assertEquals(secondAck.left.map(_.code.httpStatus), Left(409))
    } yield ()
  }

  test("acknowledge retries on ConfigVersionConflict and succeeds when the event remains open") {
    val secondEvent = AlertEvent.open(
      AlertKey.cluster(AlertRule.OfflinePartitions),
      AlertSeverity.Critical,
      at.plusSeconds(5),
      "Offline partitions",
      "1 offline"
    )

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      conflictsLeft <- Ref.of[IO, Int](2)
      flaky = new ConfigStore[IO] {
        def get(key: StoreKey) = metadata.get(key)
        def list(section: StoreSection) = metadata.list(section)
        def health = metadata.health
        def changes = metadata.changes
        def delete(key: StoreKey, version: Long, by: String) = metadata.delete(key, version, by)
        def put(key: StoreKey, payload: Json, baseVersion: Option[Long], updatedBy: String) =
          conflictsLeft.modify(n => if n > 0 then (n - 1, true) else (0, false)).flatMap { failOnce =>
            if failOnce then IO.pure(Left(TestConfigStore.conflict))
            else metadata.put(key, payload, baseVersion, updatedBy)
          }
      }
      writer = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- writer.record(cluster, opening(event), at)
      _ <- writer.record(cluster, opening(secondEvent), at.plusSeconds(5))
      acknowledger = DurableAlertStore[IO](flaky, 7.days, logger)
      ack <- acknowledger.acknowledge(cluster, event.id, at.plusSeconds(30), "ada")
      remaining <- conflictsLeft.get
    } yield {
      assertEquals(remaining, 0)
      assertEquals(ack.map(_.id), Right(event.id))
      assertEquals(ack.map(_.resolution.map(_.kind)), Right(Some(AlertResolutionKind.Acknowledged)))
    }
  }

  test("acknowledge returns ConfigVersionConflict after exhausting MaxWriteAttempts") {
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      attempts <- Ref.of[IO, Int](0)
      alwaysConflict = new ConfigStore[IO] {
        def get(key: StoreKey) = metadata.get(key)
        def list(section: StoreSection) = metadata.list(section)
        def health = metadata.health
        def changes = metadata.changes
        def delete(key: StoreKey, version: Long, by: String) = metadata.delete(key, version, by)
        def put(key: StoreKey, payload: Json, baseVersion: Option[Long], updatedBy: String) =
          attempts.update(_ + 1).as(Left(TestConfigStore.conflict))
      }
      seeder = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- seeder.record(cluster, opening(event), at)
      acknowledger = DurableAlertStore[IO](alwaysConflict, 7.days, logger)
      result <- acknowledger.acknowledge(cluster, event.id, at.plusSeconds(30), "ada")
      tried <- attempts.get
    } yield {
      assertEquals(tried, DurableAlertStore.MaxWriteAttempts)
      assertEquals(result.left.map(_.code), Left(ErrorCode.ConfigVersionConflict))
    }
  }

  test("acknowledge truncates actor names exceeding 512 characters and round-trips cleanly") {
    val longActor = "a" * 600

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, opening(event), at)
      acknowledged <- first.acknowledge(cluster, event.id, at.plusSeconds(15), longActor)
      _ = assertEquals(acknowledged.toOption.flatMap(_.resolution).flatMap(_.by).map(_.length), Some(512))
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      feed <- restored.feed(cluster, reader, 10, None)
      storedActor = feed.events.headOption.flatMap(_.resolution).flatMap(_.by)
    } yield assertEquals(storedActor, Some("a" * 512))
  }

  test("acknowledge rejects blank actors without mutating stored alert state") {
    val blankActors = List("", "   ", "\t\n ", (" " * (AlertProjection.MaxActorLength + 10)) + "ada")

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      results <- blankActors.foldLeft(IO.pure(List.empty[Either[KuiError, AlertEvent]])) { (acc, actor) =>
        acc.flatMap(seen => store.acknowledge(cluster, event.id, at.plusSeconds(15), actor).map(seen :+ _))
      }
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      feed <- restored.feedResult(cluster, reader, 10, None)
    } yield {
      results.foreach { result =>
        assertEquals(result.left.map(_.code), Left(ErrorCode.Validation), clue = result)
      }
      val stored = feed.fold(err => fail(s"unexpected read failure: $err"), identity)
      assertEquals(stored.openCount, 1)
      assertEquals(stored.events.map(_.id), List(event.id))
      assert(stored.events.forall(_.isOpen))
    }
  }

  test(
    "long log-directory disk alerts (1500+ and 4096 chars) round-trip cleanly without KUI-STORE-ENVELOPE"
  ) {
    val limits = AlertLimits(1, 1, 5.minutes, 80, 90)
    val path1600 = "/" + ("segment/" * 200)
    val path4096 = "/" + ("d" * 4095)
    val facts = ClusterFacts(
      FactReading.Read(PartitionFacts(0, 0, complete = true)),
      FactReading.Read(Set.empty),
      FactReading.Read(
        List(
          LogDirectoryFact(BrokerId.unsafe(1), path1600, Some(85)),
          LogDirectoryFact(BrokerId.unsafe(2), path4096, Some(95))
        )
      )
    )
    val evaluation = AlertRules.evaluate(at, limits, facts, Nil, AlertRuleState.empty)

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, evaluation, at)
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- second.feedResult(cluster, reader, 10, None)
    } yield {
      val feed = result.fold(err => fail(s"expected round-trip success, got $err"), identity)
      assertEquals(feed.events.size, 2)
      assertEquals(
        feed.events.map(_.key.subject).toSet,
        Set(s"broker-1:$path1600", s"broker-2:$path4096")
      )
      feed.events.foreach { restoredEvent =>
        assertEquals(restoredEvent.id, AlertEventId.of(restoredEvent.key, restoredEvent.openedAt))
        assert(restoredEvent.title.nonEmpty && restoredEvent.title.length <= AlertProjection.MaxTitleLength)
        assert(restoredEvent.detail.length <= AlertProjection.MaxDetailLength)
      }
    }
  }

  test(
    "overlong (>4200-char) log directory alerts and directly constructed unbounded events round-trip cleanly"
  ) {
    import DurableAlertStore.given

    val limits = AlertLimits(1, 1, 5.minutes, 80, 90)
    val sharedPrefix = "/" + ("nested/" * 700) // 4901 chars
    val pathA = s"${sharedPrefix}disk-a"
    val pathB = s"${sharedPrefix}disk-b"
    val factsOpen = ClusterFacts(
      FactReading.Read(PartitionFacts(0, 0, complete = true)),
      FactReading.Read(Set.empty),
      FactReading.Read(
        List(
          LogDirectoryFact(BrokerId.unsafe(1), pathA, Some(85)),
          LogDirectoryFact(BrokerId.unsafe(1), pathB, Some(95))
        )
      )
    )
    val evalOpen = AlertRules.evaluate(at, limits, factsOpen, Nil, AlertRuleState.empty)

    val directUnbounded = AlertEvent.open(
      AlertKey(AlertRule.DiskUsage, s"broker-9:/${"x" * 5000}"),
      AlertSeverity.Warning,
      at.plusSeconds(5),
      "t" * 2000,
      "d" * 5000
    )

    val directEncoded = io.circe.Encoder[AlertEvent].apply(directUnbounded)
    val directDecoded = io.circe.Decoder[AlertEvent].decodeJson(directEncoded)
    val decodedDirect = directDecoded.fold(err => fail(s"expected direct codec round-trip: $err"), identity)
    assert(decodedDirect.key.subject.length <= AlertProjection.MaxSubjectLength)
    assertEquals(decodedDirect.id, AlertEventId.of(decodedDirect.key, decodedDirect.openedAt))

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, evalOpen, at)
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      restored1 <- second.feedResult(cluster, reader, 10, None)
      snapshot <- second.evaluationSnapshot(cluster)
      evalNext = AlertRules.evaluate(
        at.plusSeconds(60),
        limits,
        ClusterFacts(
          FactReading.Read(PartitionFacts(0, 0, complete = true)),
          FactReading.Read(Set.empty),
          FactReading.Read(
            List(
              LogDirectoryFact(BrokerId.unsafe(1), pathA, Some(92)),
              LogDirectoryFact(BrokerId.unsafe(1), pathB, Some(25))
            )
          )
        ),
        snapshot._1,
        snapshot._2
      )
      _ <- second.record(cluster, evalNext, at.plusSeconds(60))
      _ <- second.record(
        cluster,
        Evaluation(List(directUnbounded), Nil, Nil, AlertRuleState.empty, Nil),
        at.plusSeconds(120)
      )
      third = DurableAlertStore[IO](metadata, 7.days, logger)
      restored2 <- third.feedResult(cluster, reader, 10, None)
      openCount <- third.openCountResult(cluster)
    } yield {
      val feed1 = restored1.fold(err => fail(s"expected first round-trip success, got $err"), identity)
      assertEquals(feed1.events.size, 2)
      assertEquals(feed1.openCount, 2)
      feed1.events.foreach { restoredEvent =>
        assert(restoredEvent.key.subject.length <= AlertProjection.MaxSubjectLength)
        assertEquals(restoredEvent.id, AlertEventId.of(restoredEvent.key, restoredEvent.openedAt))
      }

      val feed2 = restored2.fold(err => fail(s"expected second round-trip success, got $err"), identity)
      assertEquals(feed2.events.size, 3)
      assertEquals(feed2.openCount, 2)
      assertEquals(openCount, Right(2))
      feed2.events.foreach { restoredEvent =>
        assert(restoredEvent.key.subject.length <= AlertProjection.MaxSubjectLength)
        assertEquals(restoredEvent.id, AlertEventId.of(restoredEvent.key, restoredEvent.openedAt))
      }
    }
  }

  test(
    "an event with an empty title and a NotEvaluated report with an empty error message round-trip cleanly"
  ) {
    val emptyTitleEvent = AlertEvent.open(
      AlertKey(AlertRule.OfflinePartitions, ""),
      AlertSeverity.Critical,
      at,
      "",
      "x" * (AlertProjection.MaxDetailLength + 500)
    )
    val emptyErrorReport = RuleReport(
      AlertRule.DiskUsage,
      RuleOutcome.NotEvaluated(InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "", Nil))
    )

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(
        cluster,
        Evaluation(List(emptyTitleEvent), Nil, Nil, AlertRuleState.empty, List(emptyErrorReport)),
        at
      )
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- restored.feedResult(cluster, reader, 10, None)
    } yield {
      val feed = result.fold(err => fail(s"expected round-trip success, got $err"), identity)
      assertEquals(feed.events.map(_.title), List(AlertRule.OfflinePartitions.wire))
      assertEquals(feed.events.map(_.detail.length), List(AlertProjection.MaxDetailLength))
      assertEquals(
        feed.reports,
        List(
          RuleReport(
            AlertRule.DiskUsage,
            RuleOutcome.NotEvaluated(
              InfrastructureError.Remote(
                ErrorCode.UpstreamUnavailable,
                ErrorCode.UpstreamUnavailable.wire,
                Nil
              )
            )
          )
        )
      )
    }
  }

  // -----------------------------------------------------------------------------------------------
  // ruleState, boundRuleState, retention, 500-event cap, and RuleOutcome round-trip
  // -----------------------------------------------------------------------------------------------

  test("ruleState round-trips and bounds rebalancingSince to MaxRebalancingGroups") {
    val totalGroups = DurableAlertStore.MaxRebalancingGroups + 15
    val entries = (0 until totalGroups).map { i =>
      val name = f"group-$i%04d"
      GroupId.unsafe(name) -> at.plusSeconds(i.toLong)
    }.toMap
    val state = AlertRuleState(entries)

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      initial <- first.ruleState(cluster)
      _ = assertEquals(initial, AlertRuleState.empty)
      _ <- first.record(cluster, Evaluation(Nil, Nil, Nil, state, Nil), at)
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      restored <- second.ruleState(cluster)
    } yield {
      assertEquals(restored.rebalancingSince.size, DurableAlertStore.MaxRebalancingGroups)
      assert(restored.rebalancingSince.contains(GroupId.unsafe("group-0000")))
      assert(restored.rebalancingSince.contains(GroupId.unsafe("group-1999")))
      assert(!restored.rebalancingSince.contains(GroupId.unsafe("group-2000")))
    }
  }

  test("record evicts events older than retention and caps stored events at MaxEventsPerCluster") {
    val retention = 1.hour
    val tooOld = AlertEvent.open(
      AlertKey(AlertRule.DiskUsage, "broker-old"),
      AlertSeverity.Warning,
      at.minusSeconds(3601),
      "Old disk alert",
      "81% used"
    )
    val atBoundary = AlertEvent.open(
      AlertKey(AlertRule.DiskUsage, "broker-boundary"),
      AlertSeverity.Warning,
      at.minusSeconds(3600),
      "Boundary disk alert",
      "81% used"
    )
    val overflow = (0 until (InMemoryAlertStore.MaxEventsPerCluster + 25)).toList.map { i =>
      AlertEvent.open(
        AlertKey(AlertRule.DiskUsage, s"broker-$i"),
        AlertSeverity.Warning,
        at.plusMillis(i.toLong),
        s"Disk alert $i",
        "85% used"
      )
    }

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, retention, logger)
      _ <- store.record(
        cluster,
        Evaluation(List(tooOld, atBoundary), Nil, Nil, AlertRuleState.empty, Nil),
        at
      )
      afterRetention <- store.feed(cluster, reader, 100, None)
      _ = assertEquals(afterRetention.events.map(_.id), List(atBoundary.id))
      latestAt = at.plusSeconds(10)
      _ <- store.record(cluster, Evaluation(overflow, Nil, Nil, AlertRuleState.empty, Nil), latestAt)
      capped <- store.feed(cluster, reader, 600, None)
    } yield {
      assertEquals(capped.total, InMemoryAlertStore.MaxEventsPerCluster)
      assertEquals(capped.events.size, InMemoryAlertStore.MaxEventsPerCluster)
      assertEquals(capped.events.head.id, overflow.last.id)
      assert(!capped.events.exists(_.id == atBoundary.id))
    }
  }

  test("reports round-trip both Evaluated with unmeasured subjects and NotEvaluated outcomes") {
    val reports = List(
      RuleReport(AlertRule.OfflinePartitions, RuleOutcome.Evaluated(3)),
      RuleReport(
        AlertRule.DiskUsage,
        RuleOutcome.NotEvaluated(
          InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "broker down", Nil)
        )
      )
    )

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, Evaluation(Nil, Nil, Nil, AlertRuleState.empty, reports), at)
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      feed <- restored.feed(cluster, reader, 10, None)
    } yield assertEquals(feed.reports, reports)
  }

  test(
    "NotEvaluated outcomes round-trip on the sealed KuiError side matching KuiError.isInfrastructure"
  ) {
    val reports = List(
      RuleReport(
        AlertRule.OfflinePartitions,
        RuleOutcome.NotEvaluated(ApplicationError.Forbidden("missing cluster describe ACL"))
      ),
      RuleReport(
        AlertRule.UnderReplicatedPartitions,
        RuleOutcome.NotEvaluated(ApplicationError.Unsupported("older broker API"))
      ),
      RuleReport(
        AlertRule.StuckRebalance,
        RuleOutcome.NotEvaluated(InfrastructureError.Unreachable("kafka-admin", "refused"))
      ),
      RuleReport(
        AlertRule.DiskUsage,
        RuleOutcome.NotEvaluated(InfrastructureError.Timeout("describeLogDirs", 5000L))
      )
    )

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, Evaluation(Nil, Nil, Nil, AlertRuleState.empty, reports), at)
      restored = DurableAlertStore[IO](metadata, 7.days, logger)
      feed <- restored.feed(cluster, reader, 10, None)
    } yield {
      assertEquals(feed.reports.size, reports.size)
      feed.reports.zip(reports).foreach { case (decoded, original) =>
        assertEquals(decoded.rule, original.rule)
        (decoded.outcome, original.outcome) match {
          case (RuleOutcome.NotEvaluated(got), RuleOutcome.NotEvaluated(expected)) =>
            assertEquals(got.code, expected.code)
            assertEquals(got.message, expected.message)
            assertEquals(
              got.isInstanceOf[InfrastructureError],
              KuiError.isInfrastructure(got.code),
              s"ADT side mismatch for ${got.code}: $got"
            )
            assertEquals(
              got.isInstanceOf[ApplicationError],
              !KuiError.isInfrastructure(got.code),
              s"ApplicationError mismatch for ${got.code}: $got"
            )
          case other => fail(s"expected NotEvaluated outcomes, got $other")
        }
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Fail-closed JSON decode guards
  // -----------------------------------------------------------------------------------------------

  private def projectionJson(
      events: Json = Json.arr(),
      ruleState: Json = Json.obj("rebalancingSince" -> Json.obj()),
      evaluatedAt: Json = at.asJson,
      reports: Json = Json.arr()
  ): Json =
    Json.obj(
      "formatVersion" -> Json.fromInt(DurableAlertStore.CurrentFormatVersion),
      "events" -> events,
      "ruleState" -> ruleState,
      "evaluatedAt" -> evaluatedAt,
      "reports" -> reports
    )

  private def eventJson(
      id: String = event.id.value,
      rule: String = event.key.rule.wire,
      subject: String = event.key.subject,
      severity: String = event.severity.wire,
      openedAt: Instant = event.openedAt,
      lastSeenAt: Instant = event.lastSeenAt,
      title: String = event.title,
      detail: String = event.detail,
      resolution: Json = Json.Null
  ): Json =
    Json.obj(
      "id" -> Json.fromString(id),
      "rule" -> Json.fromString(rule),
      "subject" -> Json.fromString(subject),
      "severity" -> Json.fromString(severity),
      "openedAt" -> openedAt.asJson,
      "lastSeenAt" -> lastSeenAt.asJson,
      "title" -> Json.fromString(title),
      "detail" -> Json.fromString(detail),
      "resolution" -> resolution
    )

  private def assertFailsClosed(payload: Json, expectedFragment: String): IO[Unit] = {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    for {
      metadata <- TestConfigStore.create
      _ <- metadata.put(key, payload, None, "test")
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- store.feed(cluster, reader, 10, None).attempt
    } yield {
      assert(result.isLeft, s"expected fail-closed decode error containing '$expectedFragment', got $result")
      assert(
        result.swap.toOption.exists(_.getMessage.contains(expectedFragment)),
        s"expected '$expectedFragment' in failure message, got $result"
      )
    }
  }

  test("codec fails closed when events exceed MaxEventsPerCluster") {
    val tooMany = (0 to InMemoryAlertStore.MaxEventsPerCluster).toList.map { i =>
      val item = AlertEvent.open(
        AlertKey(AlertRule.DiskUsage, s"b-$i"),
        AlertSeverity.Warning,
        at.plusMillis(i.toLong),
        "disk",
        "85%"
      )
      eventJson(
        id = item.id.value,
        subject = item.key.subject,
        openedAt = item.openedAt,
        lastSeenAt = item.lastSeenAt,
        title = item.title,
        detail = item.detail
      )
    }
    assertFailsClosed(projectionJson(events = Json.fromValues(tooMany)), "events contains 501 entries")
  }

  test("codec fails closed when reports exceed AlertRule.All.size") {
    val extraReports = List.fill(AlertRule.All.size + 1)(
      Json.obj(
        "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
        "outcome" -> Json.obj("kind" -> Json.fromString("evaluated"), "unmeasuredSubjects" -> Json.fromInt(0))
      )
    )
    assertFailsClosed(
      projectionJson(reports = Json.fromValues(extraReports)),
      s"reports contains ${AlertRule.All.size + 1} entries"
    )
  }

  test("codec fails closed when an event id does not match its key and openedAt") {
    val wrongId = AlertEventId.of(AlertKey.cluster(AlertRule.OfflinePartitions), at.plusSeconds(1))
    assertFailsClosed(
      projectionJson(events = Json.arr(eventJson(id = wrongId.value))),
      "id does not match the event key and openedAt"
    )
  }

  test("codec fails closed when lastSeenAt is before openedAt") {
    assertFailsClosed(
      projectionJson(events = Json.arr(eventJson(lastSeenAt = event.openedAt.minusSeconds(1)))),
      "lastSeenAt is before openedAt"
    )
  }

  private def assertStoreEnvelopeFailure(payload: Json, expectedFragment: String): IO[Unit] = {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    for {
      metadata <- TestConfigStore.create
      _ <- metadata.put(key, payload, None, "test")
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- store.feedResult(cluster, reader, 10, None)
    } yield result match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.StoreEnvelope, error)
        assert(
          error.message.contains(expectedFragment),
          s"expected '$expectedFragment' in '${error.message}'"
        )
      case Right(feed) =>
        fail(s"expected StoreEnvelope failure containing '$expectedFragment', got $feed")
    }
  }

  test("codec fails closed with StoreEnvelope when resolution.at is before openedAt") {
    val payload = projectionJson(
      events = Json.arr(
        eventJson(
          resolution = Json.obj(
            "at" -> event.openedAt.minusSeconds(1).asJson,
            "kind" -> Json.fromString(AlertResolutionKind.Cleared.wire),
            "by" -> Json.Null
          )
        )
      )
    )
    assertStoreEnvelopeFailure(payload, "resolution.at is before openedAt")
  }

  test("codec fails closed with StoreEnvelope on duplicate event ids, open keys, or report rules") {
    val duplicateIds = projectionJson(events = Json.arr(eventJson(), eventJson()))

    val reopenedSameKey = AlertEvent.open(
      event.key,
      AlertSeverity.Critical,
      at.plusSeconds(30),
      "Broker 1 disk usage is critical",
      "92% used"
    )
    val twoOpenSameKey = projectionJson(
      events = Json.arr(
        eventJson(),
        eventJson(
          id = reopenedSameKey.id.value,
          severity = reopenedSameKey.severity.wire,
          openedAt = reopenedSameKey.openedAt,
          lastSeenAt = reopenedSameKey.lastSeenAt,
          title = reopenedSameKey.title,
          detail = reopenedSameKey.detail
        )
      )
    )

    val duplicateRuleReports = projectionJson(
      reports = Json.arr(
        Json.obj(
          "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
          "outcome" -> Json
            .obj("kind" -> Json.fromString("evaluated"), "unmeasuredSubjects" -> Json.fromInt(0))
        ),
        Json.obj(
          "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
          "outcome" -> Json.obj(
            "kind" -> Json.fromString("evaluated"),
            "unmeasuredSubjects" -> Json.fromInt(1)
          )
        )
      )
    )

    val closedThenReopened = projectionJson(
      events = Json.arr(
        eventJson(
          resolution = Json.obj(
            "at" -> at.plusSeconds(15).asJson,
            "kind" -> Json.fromString(AlertResolutionKind.Cleared.wire),
            "by" -> Json.Null
          )
        ),
        eventJson(
          id = reopenedSameKey.id.value,
          severity = reopenedSameKey.severity.wire,
          openedAt = reopenedSameKey.openedAt,
          lastSeenAt = reopenedSameKey.lastSeenAt,
          title = reopenedSameKey.title,
          detail = reopenedSameKey.detail
        )
      )
    )

    val validCheck = {
      val key = StoreKey(StoreSection.Alerts, cluster.value)
      for {
        metadata <- TestConfigStore.create
        _ <- metadata.put(key, closedThenReopened, None, "test")
        logger <- FakeStructuredLogger[IO]
        store = DurableAlertStore[IO](metadata, 7.days, logger)
        feed <- store.feedResult(cluster, reader, 10, None)
      } yield {
        assert(feed.isRight, feed)
        assertEquals(feed.map(_.openCount), Right(1))
        assertEquals(feed.map(_.total), Right(2))
      }
    }

    assertStoreEnvelopeFailure(duplicateIds, "duplicate alert event ids") *>
      assertStoreEnvelopeFailure(twoOpenSameKey, "multiple open alerts for the same key") *>
      assertStoreEnvelopeFailure(duplicateRuleReports, "duplicate alert rules") *>
      validCheck
  }

  test("codec fails closed on negative unmeasuredSubjects, unknown error code, and unknown outcome kind") {
    val negativeUnmeasured = projectionJson(
      reports = Json.arr(
        Json.obj(
          "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
          "outcome" -> Json.obj(
            "kind" -> Json.fromString("evaluated"),
            "unmeasuredSubjects" -> Json.fromInt(-1)
          )
        )
      )
    )
    val unknownErrorCode = projectionJson(
      reports = Json.arr(
        Json.obj(
          "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
          "outcome" -> Json.obj(
            "kind" -> Json.fromString("not-evaluated"),
            "code" -> Json.fromString("KUI-NO-SUCH-CODE"),
            "message" -> Json.fromString("boom")
          )
        )
      )
    )
    val unknownOutcome = projectionJson(
      reports = Json.arr(
        Json.obj(
          "rule" -> Json.fromString(AlertRule.DiskUsage.wire),
          "outcome" -> Json.obj("kind" -> Json.fromString("mystery"))
        )
      )
    )

    assertFailsClosed(negativeUnmeasured, "unmeasuredSubjects must be non-negative") *>
      assertFailsClosed(unknownErrorCode, "unknown error code 'KUI-NO-SUCH-CODE'") *>
      assertFailsClosed(unknownOutcome, "unknown rule outcome 'mystery'")
  }

  test(
    "codec fails closed when resolution actor exceeds MaxActorLength or rebalancingSince has invalid group"
  ) {
    val oversizedActor = projectionJson(
      events = Json.arr(
        eventJson(
          resolution = Json.obj(
            "at" -> at.plusSeconds(10).asJson,
            "kind" -> Json.fromString(AlertResolutionKind.Acknowledged.wire),
            "by" -> Json.fromString("x" * 513)
          )
        )
      )
    )
    val badGroup = projectionJson(
      ruleState = Json.obj("rebalancingSince" -> Json.obj("" -> at.asJson))
    )

    assertFailsClosed(oversizedActor, "by exceeds 512 characters") *>
      assertFailsClosed(badGroup, "rebalancingSince contains an invalid group id")
  }

  private def resolutionJson(kind: AlertResolutionKind, by: Json): Json =
    projectionJson(
      events = Json.arr(
        eventJson(
          resolution = Json.obj(
            "at" -> at.plusSeconds(10).asJson,
            "kind" -> Json.fromString(kind.wire),
            "by" -> by
          )
        )
      )
    )

  test("codec fails closed on a cleared resolution naming an actor") {
    assertFailsClosed(
      resolutionJson(AlertResolutionKind.Cleared, Json.fromString("mallory")),
      "a cleared resolution must not name an actor"
    )
  }

  test("codec fails closed on an acknowledged resolution with a missing or blank actor") {
    val expected = "an acknowledged resolution must name a non-blank actor"
    assertFailsClosed(resolutionJson(AlertResolutionKind.Acknowledged, Json.Null), expected) *>
      assertFailsClosed(resolutionJson(AlertResolutionKind.Acknowledged, Json.fromString("")), expected) *>
      assertFailsClosed(resolutionJson(AlertResolutionKind.Acknowledged, Json.fromString("   ")), expected)
  }

  test("codec still accepts coherent cleared and acknowledged resolutions") {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    val payloads = List(
      resolutionJson(AlertResolutionKind.Cleared, Json.Null) -> None,
      resolutionJson(AlertResolutionKind.Acknowledged, Json.fromString("ada")) -> Some("ada")
    )

    payloads.foldLeft(IO.unit) { case (tested, (payload, expectedBy)) =>
      tested *> (for {
        metadata <- TestConfigStore.create
        _ <- metadata.put(key, payload, None, "test")
        logger <- FakeStructuredLogger[IO]
        store = DurableAlertStore[IO](metadata, 7.days, logger)
        feed <- store.feedResult(cluster, reader, 10, None)
      } yield {
        val resolution = feed.toOption.flatMap(_.events.headOption).flatMap(_.resolution)
        assert(resolution.exists(_.isCoherent), feed)
        assertEquals(resolution.flatMap(_.by), expectedBy)
      })
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Typed error channel on feed reads
  // -----------------------------------------------------------------------------------------------

  test("feedResult returns a malformed durable record as KUI-STORE-ENVELOPE instead of raising") {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    for {
      metadata <- TestConfigStore.create
      _ <- metadata.put(key, Json.obj("formatVersion" -> Json.fromInt(999)), None, "test")
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- store.feedResult(cluster, reader, 10, None).attempt
    } yield {
      assert(result.isRight, s"feedResult must not raise: $result")
      val error = result.toOption.flatMap(_.swap.toOption)
      assertEquals(error.map(_.code), Some(ErrorCode.StoreEnvelope))
      assert(error.exists(_.message.contains("unsupported alert formatVersion")), error)
    }
  }

  test("feedResult surfaces a backing-store read failure as its own typed error") {
    val unavailable: KuiError = InfrastructureError.Remote(ErrorCode.UpstreamUnavailable, "topic down", Nil)
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      failing = new ConfigStore[IO] {
        def get(key: StoreKey) = metadata.get(key)
        def list(section: StoreSection) = metadata.list(section)
        def health = metadata.health
        def changes = metadata.changes
        def delete(key: StoreKey, version: Long, by: String) = metadata.delete(key, version, by)
        def put(key: StoreKey, payload: Json, baseVersion: Option[Long], updatedBy: String) =
          if key.section == StoreSection.Alerts then metadata.put(key, payload, baseVersion, updatedBy)
          else IO.pure(Left(unavailable))
      }
      store = DurableAlertStore[IO](failing, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      marked <- store.feedResult(cluster, reader, 10, Some(at.plusSeconds(5))).attempt
    } yield {
      assert(marked.isRight, s"feedResult must not raise: $marked")
      assertEquals(marked.toOption.flatMap(_.swap.toOption).map(_.code), Some(ErrorCode.UpstreamUnavailable))
    }
  }

  test("feed keeps raising for callers of the original port, and feedResult agrees on success") {
    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- store.record(cluster, opening(event), at)
      viaFeed <- store.feed(cluster, reader, 10, None)
      viaResult <- store.feedResult(cluster, reader, 10, None)
    } yield assertEquals(viaResult, Right(viaFeed))
  }

  test("evaluationSnapshot reads AlertProjection once without touching UserStateStore") {
    val group = GroupId.unsafe("orders-consumer")
    val state = AlertRuleState(Map(group -> at.minusSeconds(120)))

    for {
      metadata <- TestConfigStore.create
      reads <- Ref.of[IO, List[StoreKey]](Nil)
      counting = new ConfigStore[IO] {
        def get(key: StoreKey): IO[Option[StoreRecord]] =
          reads.update(_ :+ key) *> metadata.get(key)
        def list(section: StoreSection): IO[List[StoreRecord]] = metadata.list(section)
        def put(
            key: StoreKey,
            payload: Json,
            baseVersion: Option[Long],
            updatedBy: String
        ): IO[Either[KuiError, StoreRecord]] = metadata.put(key, payload, baseVersion, updatedBy)
        def delete(key: StoreKey, version: Long, by: String): IO[Either[KuiError, Unit]] =
          metadata.delete(key, version, by)
        def changes: Stream[IO, StoreChange] = metadata.changes
        def health: IO[StoreHealth] = metadata.health
      }
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](counting, 7.days, logger)
      _ <- store.record(
        cluster,
        Evaluation(List(event), Nil, Nil, state, AlertRule.All.map(RuleReport(_, RuleOutcome.evaluated))),
        at
      )
      _ <- reads.set(Nil)
      snapshot <- store.evaluationSnapshot(cluster)
      keysRead <- reads.get
    } yield {
      assertEquals(snapshot._1.map(_.id), List(event.id))
      assertEquals(snapshot._2, state)
      assertEquals(keysRead, List(StoreKey(StoreSection.Alerts, cluster.value)))
    }
  }

  test("openCountResult reads AlertProjection once without touching UserStateStore") {
    val second = AlertEvent.open(
      AlertKey.cluster(AlertRule.OfflinePartitions),
      AlertSeverity.Critical,
      at.plusSeconds(10),
      "Offline partitions",
      "1 offline"
    )
    val third = AlertEvent.open(
      AlertKey(AlertRule.DiskUsage, "broker-2:/var/lib/kafka"),
      AlertSeverity.Warning,
      at.plusSeconds(20),
      "Broker 2 disk usage is high",
      "85% used"
    )

    for {
      metadata <- TestConfigStore.create
      reads <- Ref.of[IO, List[StoreKey]](Nil)
      counting = new ConfigStore[IO] {
        def get(key: StoreKey): IO[Option[StoreRecord]] =
          reads.update(_ :+ key) *> metadata.get(key)
        def list(section: StoreSection): IO[List[StoreRecord]] = metadata.list(section)
        def put(
            key: StoreKey,
            payload: Json,
            baseVersion: Option[Long],
            updatedBy: String
        ): IO[Either[KuiError, StoreRecord]] = metadata.put(key, payload, baseVersion, updatedBy)
        def delete(key: StoreKey, version: Long, by: String): IO[Either[KuiError, Unit]] =
          metadata.delete(key, version, by)
        def changes: Stream[IO, StoreChange] = metadata.changes
        def health: IO[StoreHealth] = metadata.health
      }
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](counting, 7.days, logger)
      emptyCount <- store.openCountResult(cluster)
      _ = assertEquals(emptyCount, Right(0))
      _ <- store.record(
        cluster,
        Evaluation(
          List(event, second, third),
          Nil,
          Nil,
          AlertRuleState.empty,
          AlertRule.All.map(RuleReport(_, RuleOutcome.evaluated))
        ),
        at.plusSeconds(20)
      )
      _ <- store.acknowledge(cluster, second.id, at.plusSeconds(30), "ada")
      _ <- reads.set(Nil)
      count <- store.openCountResult(cluster)
      keysRead <- reads.get
      fullFeed <- store.feed(cluster, reader, 1, None)
      zeroFeed <- store.feed(cluster, reader, 0, None)
    } yield {
      assertEquals(count, Right(2))
      assertEquals(keysRead, List(StoreKey(StoreSection.Alerts, cluster.value)))
      assertEquals(fullFeed.openCount, 2)
      assertEquals(fullFeed.openByRule, Map(AlertRule.DiskUsage -> 2))
      assertEquals(fullFeed.total, 3)
      assertEquals(fullFeed.events.size, 1)
      assertEquals(zeroFeed.events, Nil)
      assertEquals(zeroFeed.openCount, 2)
      assertEquals(zeroFeed.openByRule, Map(AlertRule.DiskUsage -> 2))
      assertEquals(zeroFeed.total, 3)
    }
  }

  test("openCountResult surfaces malformed durable records as KUI-STORE-ENVELOPE without raising") {
    val key = StoreKey(StoreSection.Alerts, cluster.value)
    for {
      metadata <- TestConfigStore.create
      _ <- metadata.put(key, Json.obj("formatVersion" -> Json.fromInt(999)), None, "test")
      logger <- FakeStructuredLogger[IO]
      store = DurableAlertStore[IO](metadata, 7.days, logger)
      result <- store.openCountResult(cluster).attempt
    } yield {
      assert(result.isRight, s"openCountResult must not raise: $result")
      assertEquals(result.toOption.flatMap(_.left.toOption).map(_.code), Some(ErrorCode.StoreEnvelope))
    }
  }

  test("acknowledging with an earlier wall-clock instant clamps resolution.at and round-trips cleanly") {
    val skewedAt = at.minusSeconds(5)

    for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
      first = DurableAlertStore[IO](metadata, 7.days, logger)
      _ <- first.record(cluster, opening(event), at)
      blankResult <- first.acknowledge(cluster, event.id, skewedAt, "   ")
      _ = assertEquals(blankResult.left.map(_.code), Left(ErrorCode.Validation))
      acknowledged <- first.acknowledge(cluster, event.id, skewedAt, "ada")
      second = DurableAlertStore[IO](metadata, 7.days, logger)
      restored <- second.feedResult(cluster, reader, 100, None)
      openCount <- second.openCountResult(cluster)
    } yield {
      val closed = acknowledged.fold(err => fail(s"expected acknowledgement success, got $err"), identity)
      assertEquals(closed.resolution.map(_.at), Some(event.openedAt))
      assertEquals(closed.resolution.map(_.kind), Some(AlertResolutionKind.Acknowledged))
      assertEquals(closed.resolution.flatMap(_.by), Some("ada"))

      val feed =
        restored.fold(err => fail(s"expected clean round-trip without StoreEnvelope, got $err"), identity)
      assertEquals(feed.openCount, 0)
      assertEquals(feed.events.headOption.flatMap(_.resolution).map(_.at), Some(event.openedAt))
      assertEquals(openCount, Right(0))
    }
  }

  test(
    "failing or synchronously-throwing logger never corrupts feedResult, openCountResult, changes, or lift"
  ) {
    val badKey = StoreKey(StoreSection.Alerts, cluster.value)
    val other = ClusterId.unsafe("staging-us")
    val raisingLogger = new FailingStructuredLogger[IO](new RuntimeException("log disk full"))
    val throwingLogger: org.typelevel.log4cats.StructuredLogger[IO] =
      new org.typelevel.log4cats.StructuredLogger[IO] {
        private def syncBoom: Nothing = throw new IllegalStateException("sync logger blowup")
        def error(ctx: Map[String, String])(msg: => String): IO[Unit] = syncBoom
        def error(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = syncBoom
        def warn(ctx: Map[String, String])(msg: => String): IO[Unit] = syncBoom
        def warn(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = syncBoom
        def info(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def info(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def debug(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String])(msg: => String): IO[Unit] = IO.unit
        def trace(ctx: Map[String, String], t: Throwable)(msg: => String): IO[Unit] = IO.unit
        def error(t: Throwable)(message: => String): IO[Unit] = syncBoom
        def warn(t: Throwable)(message: => String): IO[Unit] = syncBoom
        def info(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def debug(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def trace(t: Throwable)(message: => String): IO[Unit] = IO.unit
        def error(message: => String): IO[Unit] = syncBoom
        def warn(message: => String): IO[Unit] = syncBoom
        def info(message: => String): IO[Unit] = IO.unit
        def debug(message: => String): IO[Unit] = IO.unit
        def trace(message: => String): IO[Unit] = IO.unit
      }

    def checkWith(logger: org.typelevel.log4cats.StructuredLogger[IO]): IO[Unit] =
      for {
        metadata <- TestConfigStore.withChanges(Stream.emit[IO, StoreChange](StoreChange.Desynchronized(7L)))
        _ <- metadata.put(badKey, Json.obj("formatVersion" -> Json.fromInt(999)), None, "test")
        _ <- metadata.put(StoreKey(StoreSection.Alerts, other.value), projectionJson(), None, "test")
        store = DurableAlertStore[IO](metadata, 7.days, logger)
        feedRes <- store.feedResult(cluster, reader, 10, None)
        countRes <- store.openCountResult(cluster)
        lifted <- store.feed(cluster, reader, 10, None).attempt
        reloaded <- store.changes.compile.toList
      } yield {
        assertEquals(feedRes.left.map(_.code), Left(ErrorCode.StoreEnvelope))
        assertEquals(countRes.left.map(_.code), Left(ErrorCode.StoreEnvelope))
        assert(
          lifted.left.exists(_.getMessage.contains("unsupported alert formatVersion")),
          s"lift must raise DurableAlertStoreFailure instead of logger failure, got $lifted"
        )
        assertEquals(reloaded, List(cluster, other))
      }

    checkWith(raisingLogger) *> checkWith(throwingLogger)
  }
}

final private class TestConfigStore private (
    records: Ref[IO, Map[StoreKey, StoreRecord]],
    changeStream: Stream[IO, StoreChange]
) extends ConfigStore[IO] {
  def get(key: StoreKey): IO[Option[StoreRecord]] = records.get.map(_.get(key))
  def list(section: StoreSection): IO[List[StoreRecord]] =
    records.get.map(_.values.filter(_.key.section == section).toList.sortBy(_.key.render))
  def put(
      key: StoreKey,
      payload: Json,
      baseVersion: Option[Long],
      updatedBy: String
  ): IO[Either[KuiError, StoreRecord]] =
    records.modify { held =>
      val current = held.get(key)
      if current.map(_.version) != baseVersion then held -> Left(TestConfigStore.conflict)
      else {
        val next = current.fold(StoreRecord.create(key, payload, updatedBy, TestConfigStore.At))(
          StoreRecord.next(_, payload, updatedBy, TestConfigStore.At)
        )
        held.updated(key, next) -> Right(next)
      }
    }
  def delete(key: StoreKey, baseVersion: Long, updatedBy: String): IO[Either[KuiError, Unit]] =
    records.update(_ - key).as(Right(()))
  def changes: Stream[IO, StoreChange] = changeStream
  def health: IO[StoreHealth] = IO.pure(StoreHealth.Healthy(0L, TestConfigStore.At, Nil))
}

private object TestConfigStore {
  val At: Instant = Instant.parse("2026-09-21T10:00:00Z")
  val conflict: KuiError = kui.kernel.error.ApplicationError.Remote(
    kui.kernel.error.ErrorCode.ConfigVersionConflict,
    "conflict",
    Nil
  )
  def create: IO[TestConfigStore] = withChanges(Stream.never)
  def withChanges(changeStream: Stream[IO, StoreChange]): IO[TestConfigStore] =
    Ref.of[IO, Map[StoreKey, StoreRecord]](Map.empty).map(new TestConfigStore(_, changeStream))
}
