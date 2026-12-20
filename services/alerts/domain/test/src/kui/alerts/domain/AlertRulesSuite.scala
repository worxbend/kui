package kui.alerts.domain

import scala.concurrent.duration.DurationInt

import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Prop}

import kui.kernel.{BrokerId, GroupId}

/** The four rules, one fact at a time.
  *
  * Every case here calls the product's own fold. There is no rule re-expressed in the test file and no
  * threshold comparison written out beside the one being asserted: `AlertRules.evaluate` is what the
  * evaluation loop calls, and it is what these cases call, so a rule deleted from the source cannot be
  * satisfied by a copy of it living here.
  */
final class AlertRulesSuite extends ScalaCheckSuite {

  import AlertFixtures.*

  // ----------------------------------------------------------------------- the counting rules

  test("a cluster with one offline partition opens exactly one event carrying its severity and category") {
    val evaluation = firstPass(partitions(offline = 1, underReplicated = 0))

    val opened = evaluation.opened.filter(_.key.rule == AlertRule.OfflinePartitions)

    assertEquals(opened.size, 1, clue = evaluation.opened.map(_.title))
    assertEquals(opened.head.severity, AlertSeverity.Critical)
    assertEquals(opened.head.category, AlertCategory.Partition)
    // The glyph and the tone are what the two fields are *for*: a screen keys on them and they must not
    // both come from severity — SCREENS-V4 §3.9 is a correction of exactly that.
    assertEquals(opened.head.category.glyph, "partition")
    assertEquals(opened.head.severity.tone, "danger")
    assertEquals(opened.head.title, "1 partition offline")
  }

  test("a threshold raised above the fact closes no event and opens none") {
    val raised = limits.copy(offlinePartitions = 5, underReplicatedPartitions = 5)

    val evaluation = AlertRules.evaluate(
      now,
      raised,
      partitions(offline = 4, underReplicated = 4),
      Nil,
      AlertRuleState.empty
    )

    assertEquals(evaluation.opened, Nil)
    assertEquals(evaluation.resolved, Nil)
    // And the rules did run: an operator who raised a threshold gets "nothing above it", not "KUI could
    // not look". The difference is the whole reason `RuleOutcome` has three shapes.
    assertEquals(
      evaluation.reports.filter(_.outcome == RuleOutcome.Evaluated(0)).map(_.rule).toSet,
      AlertRule.All.toSet
    )
  }

  test("the same count on the next pass refreshes the open event instead of opening a second") {
    val first = firstPass(partitions(offline = 3, underReplicated = 0))
    val open = first.opened

    val second =
      AlertRules.evaluate(
        now.plusSeconds(60),
        limits,
        partitions(offline = 3, underReplicated = 0),
        open,
        first.state
      )

    assertEquals(second.opened, Nil)
    assertEquals(second.refreshed.map(_.id), open.map(_.id))
    assertEquals(second.resolved, Nil)
  }

  test("a count that falls back under its threshold resolves the event that was open") {
    val first = firstPass(partitions(offline = 3, underReplicated = 0))

    val second = AlertRules.evaluate(now.plusSeconds(60), limits, healthy, first.opened, first.state)

    assertEquals(second.resolved, first.opened.map(_.id))
    assertEquals(second.opened, Nil)
  }

  test("an incomplete topic sweep evaluates neither counting rule and closes nothing") {
    // A sweep that described most of the topics and found no offline partition has established nothing
    // about the ones it could not read. Firing would be wrong; answering "all clear" would be worse.
    val first = firstPass(partitions(offline = 4, underReplicated = 0))

    val second = AlertRules.evaluate(
      now.plusSeconds(60),
      limits,
      partitions(offline = 0, underReplicated = 0, complete = false),
      first.opened,
      first.state
    )

    assertEquals(second.opened, Nil)
    assertEquals(second.resolved, Nil, clue = "an unreadable rule must never close an event")

    val counting = second.reports.filter(report => CountingRules.contains(report.rule))
    assertEquals(counting.size, 2)
    assert(counting.forall(_.outcome.isInstanceOf[RuleOutcome.NotEvaluated]))
  }

  test("an unreadable partition fact leaves the disk rule free to run") {
    val facts = healthy.copy(
      partitions = FactReading.Unreadable(refused),
      logDirectories = FactReading.Read(List(directory("/var/lib/kafka", Some(95))))
    )

    val evaluation = firstPass(facts)

    assertEquals(evaluation.opened.map(_.key.rule), List(AlertRule.DiskUsage))
    assertEquals(
      evaluation.reports.find(_.rule == AlertRule.DiskUsage).map(_.outcome),
      Some(RuleOutcome.Evaluated(0))
    )
  }

  // ----------------------------------------------------------------------- the rebalance rule

  test("a group rebalancing for less than rebalanceDuration opens nothing and one past it opens one") {
    val first = firstPass(rebalancing(payments))

    // The first sighting is the clock's start: KUI does not know how long it had been going on before,
    // and an event that claimed to would be inventing the number that made it fire.
    assertEquals(first.opened, Nil)

    val shortOf = AlertRules.evaluate(
      now.plus(java.time.Duration.ofMinutes(4)),
      limits,
      rebalancing(payments),
      Nil,
      first.state
    )
    assertEquals(shortOf.opened, Nil, clue = "four minutes is under the five-minute threshold")

    val past = AlertRules.evaluate(
      now.plus(java.time.Duration.ofMinutes(6)),
      limits,
      rebalancing(payments),
      Nil,
      first.state
    )

    assertEquals(past.opened.size, 1)
    assertEquals(past.opened.head.key, AlertKey(AlertRule.StuckRebalance, payments.value))
    assertEquals(past.opened.head.severity, AlertSeverity.Warning)
    assertEquals(past.opened.head.category, AlertCategory.Rebalance)
  }

  test("the rebalance event says the age is measured from KUI's own first sighting") {
    // Kafka publishes no rebalance start time. The number in the detail line is therefore weaker than a
    // reader would assume, so the line says which number it is rather than leaving them to assume.
    val first = firstPass(rebalancing(payments))

    val past = AlertRules.evaluate(
      now.plus(java.time.Duration.ofMinutes(7)),
      limits,
      rebalancing(payments),
      Nil,
      first.state
    )

    assertEquals(
      past.opened.head.detail,
      "at least 7 minutes since KUI first saw it rebalancing · threshold 5 minutes"
    )
  }

  test("a group that stops rebalancing loses its sighting, so returning restarts the clock") {
    val first = firstPass(rebalancing(payments))
    val stopped = AlertRules.evaluate(now.plusSeconds(60), limits, healthy, Nil, first.state)

    assertEquals(stopped.state.rebalancingSince.get(payments), None)

    val returned = AlertRules.evaluate(
      now.plus(java.time.Duration.ofMinutes(20)),
      limits,
      rebalancing(payments),
      Nil,
      stopped.state
    )

    assertEquals(returned.opened, Nil, clue = "a rebalance that started twenty minutes late is not stuck")
  }

  test("a listing that failed keeps the sightings rather than restarting every group's clock") {
    val first = firstPass(rebalancing(payments))

    val blind = AlertRules.evaluate(
      now.plusSeconds(60),
      limits,
      healthy.copy(rebalancingGroups = FactReading.Unreadable(refused)),
      Nil,
      first.state
    )

    assertEquals(blind.state.rebalancingSince.get(payments), Some(now))
    assertEquals(blind.opened, Nil)
  }

  test("two stuck groups are two events, keyed on the group") {
    val orders = GroupId.unsafe("orders-consumer")
    val first = firstPass(rebalancing(payments, orders))

    val past = AlertRules.evaluate(
      now.plus(java.time.Duration.ofMinutes(6)),
      limits,
      rebalancing(payments, orders),
      Nil,
      first.state
    )

    assertEquals(past.opened.map(_.key.subject).toSet, Set(payments.value, orders.value))
  }

  // ----------------------------------------------------------------------- the disk rule

  test("a directory past the warning threshold opens a warning and past the critical one opens a critical") {
    val warning = firstPass(directories(directory("/var/lib/kafka", Some(diskWarningPercent))))
    val critical = firstPass(directories(directory("/var/lib/kafka", Some(diskCriticalPercent))))

    assertEquals(warning.opened.map(_.severity), List(AlertSeverity.Warning))
    assertEquals(critical.opened.map(_.severity), List(AlertSeverity.Critical))
    assertEquals(critical.opened.head.category, AlertCategory.Storage)
    assertEquals(critical.opened.head.detail, "threshold 90% · broker-1:/var/lib/kafka")
  }

  test("a directory one percent under the warning threshold opens nothing") {
    val evaluation = firstPass(directories(directory("/var/lib/kafka", Some(diskWarningPercent - 1))))

    assertEquals(evaluation.opened, Nil)
  }

  test("a directory whose broker reported no capacity opens nothing and is counted as unmeasured") {
    // The used bytes alone cannot say whether they are most of a disk or a rounding error on one.
    // Filling the gap with anything at all would put a severity on a screen no measurement supports.
    val evaluation = firstPass(
      directories(
        directory("/var/lib/kafka", None),
        directory("/mnt/data", Some(95))
      )
    )

    assertEquals(evaluation.opened.map(_.key.subject), List("broker-1:/mnt/data"))
    assertEquals(
      evaluation.reports.find(_.rule == AlertRule.DiskUsage).map(_.outcome),
      Some(RuleOutcome.Evaluated(1))
    )
  }

  // ----------------------------------------------------------------------- the shape of a pass
  test("unknown and missing disks preserve open alerts while measured healthy disks clear") {
    val first = firstPass(
      directories(
        directory("/unknown", Some(95)),
        directory("/missing", Some(95)),
        directory("/healthy", Some(95))
      )
    )
    val next = AlertRules.evaluate(
      now.plusSeconds(60),
      limits,
      directories(directory("/unknown", None), directory("/healthy", Some(20))),
      first.opened,
      first.state
    )
    assertEquals(next.resolved, first.opened.filter(_.key.subject.endsWith("/healthy")).map(_.id))
    assertEquals(next.refreshed, Nil)
  }

  test(
    "overlong (>4200-char) log directory paths bound deterministically, stay distinct, refresh, and clear"
  ) {
    val sharedPrefix = "/" + ("segment/" * 600) // 4801 chars
    val pathAlpha = s"${sharedPrefix}alpha"
    val pathBeta = s"${sharedPrefix}beta"

    val opened = firstPass(
      directories(
        directory(pathAlpha, Some(85)),
        directory(pathBeta, Some(95))
      )
    )

    assertEquals(opened.opened.size, 2)
    opened.opened.foreach { event =>
      assert(event.key.subject.length <= AlertKey.MaxSubjectLength, clue = event.key.subject.length)
      assertEquals(event.id, AlertEventId.of(event.key, event.openedAt))
      assertEquals(AlertKey.boundSubject(event.key.subject), event.key.subject)
    }
    assertEquals(opened.opened.map(_.key.subject).toSet.size, 2)
    assertEquals(opened.opened.map(_.id).toSet.size, 2)

    val refreshed = AlertRules.evaluate(
      now.plusSeconds(60),
      limits,
      directories(
        directory(pathAlpha, Some(92)),
        directory(pathBeta, Some(20))
      ),
      opened.opened,
      opened.state
    )

    val expectedAlphaKey = AlertKey(AlertRule.DiskUsage, AlertKey.boundSubject(s"broker-1:$pathAlpha"))
    val expectedBetaKey = AlertKey(AlertRule.DiskUsage, AlertKey.boundSubject(s"broker-1:$pathBeta"))

    assertEquals(refreshed.opened, Nil)
    assertEquals(refreshed.refreshed.map(_.key), List(expectedAlphaKey))
    assertEquals(refreshed.refreshed.map(_.severity), List(AlertSeverity.Critical))
    assertEquals(
      refreshed.resolved,
      opened.opened.filter(_.key == expectedBetaKey).map(_.id)
    )
  }

  test("every rule appears in the report of every pass, whatever it found") {
    val evaluation = firstPass(healthy)

    assertEquals(evaluation.reports.map(_.rule), AlertRule.All)
  }

  test("an event's id survives a second pass, so a screen's acknowledge link does not go stale") {
    val first = firstPass(partitions(offline = 2, underReplicated = 0))
    val second =
      AlertRules.evaluate(
        now.plusSeconds(120),
        limits,
        partitions(offline = 2, underReplicated = 0),
        first.opened,
        first.state
      )

    assertEquals(second.opened, Nil)
    assertEquals(second.refreshed.map(_.id), first.opened.map(_.id))
  }

  test("a duration reads to one unit and rounds down, so 'at least' is true rather than nearly true") {
    assertEquals(AlertRules.humanise(90.seconds), "1 minute")
    assertEquals(AlertRules.humanise(119.minutes), "1 hour")
    assertEquals(AlertRules.humanise(47.hours), "1 day")
    assertEquals(AlertRules.humanise(2.seconds), "2 seconds")
  }

  private val genGroup: Gen[GroupId] =
    Gen
      .oneOf("payments-consumer", "orders-consumer", "billing-consumer", "audit-consumer")
      .map(GroupId.unsafe)

  private val genDirectory: Gen[LogDirectoryFact] =
    for {
      brokerId <- Gen.oneOf(1, 2, 3).map(BrokerId.unsafe)
      path <- Gen.oneOf("/var/lib/kafka", "/mnt/data", "/srv/logs")
      percent <- Gen.frequency(1 -> Gen.const(None), 4 -> Gen.chooseNum(0, 100).map(Some(_)))
    } yield LogDirectoryFact(brokerId, path, percent)

  private val genFacts: Gen[ClusterFacts] =
    for {
      parts <- Gen.frequency(
        1 -> Gen.const(FactReading.Unreadable(refused)),
        4 -> (for {
          off <- Gen.chooseNum(0, 5)
          urp <- Gen.chooseNum(0, 5)
          complete <- Gen.frequency(1 -> Gen.const(false), 3 -> Gen.const(true))
        } yield FactReading.Read(PartitionFacts(off, urp, complete)))
      )
      groups <- Gen.frequency(
        1 -> Gen.const(FactReading.Unreadable(refused)),
        4 -> Gen
          .listOfN(4, genGroup)
          .flatMap(xs => Gen.chooseNum(0, xs.size).map(n => FactReading.Read(xs.take(n).toSet)))
      )
      dirs <- Gen.frequency(
        1 -> Gen.const(FactReading.Unreadable(refused)),
        4 -> Gen
          .listOfN(5, genDirectory)
          .flatMap(xs => Gen.chooseNum(0, xs.size).map(n => FactReading.Read(xs.take(n))))
      )
    } yield ClusterFacts(parts, groups, dirs)

  private val genLimits: Gen[AlertLimits] =
    for {
      off <- Gen.chooseNum(1, 3)
      urp <- Gen.chooseNum(1, 3)
      rebalanceMins <- Gen.chooseNum(1, 10)
      warn <- Gen.chooseNum(50, 85)
      crit <- Gen.chooseNum(warn + 1, 99)
    } yield AlertLimits(off, urp, rebalanceMins.minutes, warn, crit)

  private val genOpenEvents: Gen[List[AlertEvent]] =
    for {
      keys <- Gen.someOf(
        List(
          AlertKey.cluster(AlertRule.OfflinePartitions),
          AlertKey.cluster(AlertRule.UnderReplicatedPartitions),
          AlertKey(AlertRule.StuckRebalance, "payments-consumer"),
          AlertKey(AlertRule.StuckRebalance, "orders-consumer"),
          AlertKey(AlertRule.DiskUsage, "broker-1:/var/lib/kafka"),
          AlertKey(AlertRule.DiskUsage, "broker-2:/mnt/data")
        )
      )
    } yield keys.toList.map(k => AlertEvent.open(k, AlertSeverity.Warning, now.minusSeconds(600), "open", ""))

  private val genRuleState: Gen[AlertRuleState] =
    for {
      groups <- Gen.someOf(
        List("payments-consumer", "orders-consumer", "billing-consumer").map(GroupId.unsafe)
      )
      ages <- Gen.listOfN(groups.size, Gen.chooseNum(0L, 900L))
    } yield AlertRuleState(groups.toList.zip(ages).map { case (g, age) => g -> now.minusSeconds(age) }.toMap)

  property("AlertRules.evaluate always reports all rules with disjoint opened/refreshed/resolved outputs") {
    Prop.forAll(genLimits, genFacts, genOpenEvents, genRuleState) { (lim, facts, open, state) =>
      val evaluation = AlertRules.evaluate(now, lim, facts, open, state)
      val openKeys = open.filter(_.isOpen).map(_.key).toSet
      val openIds = open.filter(_.isOpen).map(_.id).toSet
      val openedKeys = evaluation.opened.map(_.key).toSet
      val refreshedKeys = evaluation.refreshed.map(_.key).toSet
      val openedIds = evaluation.opened.map(_.id).toSet
      val refreshedIds = evaluation.refreshed.map(_.id).toSet
      val resolvedIds = evaluation.resolved.toSet

      assertEquals(evaluation.reports.map(_.rule), AlertRule.All)
      assertEquals(openedKeys.intersect(openKeys), Set.empty[AlertKey])
      assertEquals(openedKeys.intersect(refreshedKeys), Set.empty[AlertKey])
      assert(refreshedKeys.subsetOf(openKeys))
      assert(refreshedIds.subsetOf(openIds))
      assert(resolvedIds.subsetOf(openIds))
      assertEquals(refreshedIds.intersect(resolvedIds), Set.empty[AlertEventId])
      assertEquals(openedIds.intersect(resolvedIds), Set.empty[AlertEventId])
    }
  }

  property(
    "AlertRules.evaluate never opens, refreshes, or resolves alerts for unreadable rules or unmeasured disks"
  ) {
    Prop.forAll(genLimits, genFacts, genOpenEvents, genRuleState) { (lim, facts, open, state) =>
      val evaluation = AlertRules.evaluate(now, lim, facts, open, state)
      val notEvaluatedRules = evaluation.reports.collect {
        case RuleReport(rule, RuleOutcome.NotEvaluated(_)) => rule
      }.toSet
      val openById = open.map(e => e.id -> e).toMap

      assert(evaluation.opened.forall(e => !notEvaluatedRules.contains(e.key.rule)))
      assert(evaluation.refreshed.forall(e => !notEvaluatedRules.contains(e.key.rule)))
      assert(
        evaluation.resolved.forall(id =>
          openById.get(id).forall(e => !notEvaluatedRules.contains(e.key.rule))
        )
      )

      facts.rebalancingGroups match {
        case FactReading.Unreadable(_) => assertEquals(evaluation.state, state)
        case FactReading.Read(_) => ()
      }

      val measuredDiskSubjects = facts.logDirectories.toOption.toList.flatten
        .filter(_.usedPercent.nonEmpty)
        .map(_.label)
        .toSet

      evaluation.resolved.foreach { id =>
        openById.get(id).foreach { event =>
          if event.key.rule == AlertRule.DiskUsage then
            assert(
              measuredDiskSubjects.contains(event.key.subject),
              s"resolved unmeasured or absent disk alert ${event.key.subject}"
            )
        }
      }
    }
  }

  private val CountingRules: Set[AlertRule] =
    Set(AlertRule.OfflinePartitions, AlertRule.UnderReplicatedPartitions)
}
