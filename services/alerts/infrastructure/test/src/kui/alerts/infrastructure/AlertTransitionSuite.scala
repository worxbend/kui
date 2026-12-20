package kui.alerts.infrastructure

import java.time.Instant

import scala.concurrent.duration.DurationInt

import cats.effect.{IO, Resource}

import kui.alerts.application.AlertStore
import kui.alerts.domain.*
import kui.cache.CacheMetrics
import kui.kernel.{BrokerId, ClusterId, GroupId, UserName}
import kui.security.{Principal, PrincipalKind}
import kui.testkit.KuiIOSuite
import kui.testkit.fakes.FakeStructuredLogger

final class AlertTransitionSuite extends KuiIOSuite {
  private val cluster = ClusterId.unsafe("prod")
  private val at = Instant.parse("2026-09-21T12:00:00Z")
  private val reader = Principal(UserName.unsafe("ada"), Set.empty, PrincipalKind.Session)
  private val limits = AlertLimits(1, 1, 5.minutes, 80, 90)
  private def facts(percent: Int): ClusterFacts = ClusterFacts(
    FactReading.Read(PartitionFacts(0, 0, true)),
    FactReading.Read(Set.empty),
    FactReading.Read(List(LogDirectoryFact(BrokerId.unsafe(1), "/disk", Some(percent))))
  )
  private val stores: List[(String, Resource[IO, AlertStore[IO]])] = List(
    "memory" -> InMemoryAlertStore.resource[IO](7.days, CacheMetrics.noop[IO]).map(identity[AlertStore[IO]]),
    "durable" -> Resource.eval(for {
      metadata <- TestConfigStore.create
      logger <- FakeStructuredLogger[IO]
    } yield DurableAlertStore[IO](metadata, 7.days, logger): AlertStore[IO])
  )

  stores.foreach { (name, resource) =>
    test(s"$name: a warning escalates with new details under the same event identity") {
      resource.use { store =>
        val first = AlertRules.evaluate(at, limits, facts(82), Nil, AlertRuleState.empty)
        val next = AlertRules.evaluate(at.plusSeconds(60), limits, facts(95), first.opened, first.state)
        for {
          _ <- store.record(cluster, first, at)
          _ <- store.record(cluster, next, at.plusSeconds(60))
          feed <- store.feed(cluster, reader, 10, None)
        } yield {
          assertEquals(feed.events.map(_.id), first.opened.map(_.id))
          assertEquals(feed.events.head.openedAt, at)
          assertEquals(feed.events.head.lastSeenAt, at.plusSeconds(60))
          assertEquals(feed.events.head.severity, AlertSeverity.Critical)
          assert(feed.events.head.title.contains("95%"))
          assert(feed.events.head.detail.contains("90%"))
        }
      }
    }

    List(10, 95).foreach { percent =>
      test(s"$name: evaluation computed before acknowledgement cannot overwrite it ($percent percent)") {
        resource.use { store =>
          val first = AlertRules.evaluate(at, limits, facts(82), Nil, AlertRuleState.empty)
          val delayed =
            AlertRules.evaluate(at.plusSeconds(60), limits, facts(percent), first.opened, first.state)
          for {
            _ <- store.record(cluster, first, at)
            acknowledged <- store.acknowledge(cluster, first.opened.head.id, at.plusSeconds(30), "ada")
            _ <- store.record(cluster, delayed, at.plusSeconds(60))
            feed <- store.feed(cluster, reader, 10, None)
          } yield assertEquals(feed.events, acknowledged.toOption.toList)
        }
      }
    }

    test(s"$name: stale or duplicate-timestamp evaluation cannot move projection backwards") {
      resource.use { store =>
        val first = AlertRules.evaluate(at, limits, facts(82), Nil, AlertRuleState.empty)
        val newer = at.plusSeconds(120)
        val stale = at.plusSeconds(60)
        val later = AlertRules.evaluate(newer, limits, facts(95), first.opened, first.state)
        val delayed = AlertRules.evaluate(stale, limits, facts(82), first.opened, first.state)
        val duplicate = AlertRules.evaluate(newer, limits, facts(10), first.opened, first.state)
        for {
          _ <- store.record(cluster, first, at)
          _ <- store.record(cluster, later, newer)
          _ <- store.record(cluster, delayed, stale)
          _ <- store.record(cluster, duplicate, newer)
          feed <- store.feed(cluster, reader, 10, None)
        } yield {
          assertEquals(feed.evaluatedAt, Some(newer))
          assertEquals(feed.events.headOption.map(_.lastSeenAt), Some(newer))
          assertEquals(feed.events.headOption.map(_.severity), Some(AlertSeverity.Critical))
          assertEquals(feed.openCount, 1)
        }
      }
    }

    test(
      s"$name: concurrent open events for the same condition coalesce to earliest identity and latest detail"
    ) {
      resource.use { store =>
        val key = AlertKey(AlertRule.DiskUsage, "broker-1:/disk")
        val earlier = AlertEvent.open(key, AlertSeverity.Warning, at, "82% full", "warn")
        val racing = AlertEvent.open(key, AlertSeverity.Critical, at.plusSeconds(5), "95% full", "crit")
        for {
          _ <- store.record(cluster, Evaluation(List(earlier), Nil, Nil, AlertRuleState.empty, Nil), at)
          _ <- store.record(
            cluster,
            Evaluation(List(racing), Nil, Nil, AlertRuleState.empty, Nil),
            racing.openedAt
          )
          feed <- store.feed(cluster, reader, 10, None)
        } yield {
          assertEquals(feed.events.map(_.id), List(earlier.id))
          assertEquals(feed.events.headOption.map(_.openedAt), Some(at))
          assertEquals(feed.events.headOption.map(_.lastSeenAt), Some(racing.openedAt))
          assertEquals(feed.events.headOption.map(_.severity), Some(AlertSeverity.Critical))
          assertEquals(feed.events.headOption.map(_.title), Some("95% full"))
          assertEquals(feed.openCount, 1)
        }
      }
    }

    test(s"$name: actor names truncate at MaxActorLength, ruleState/reports cap, and negative limit clamps") {
      resource.use { store =>
        val first = AlertRules.evaluate(at, limits, facts(82), Nil, AlertRuleState.empty)
        val longActor = "a" * (AlertProjection.MaxActorLength + 100)
        val hugeState = AlertRuleState(
          (0 until (AlertProjection.MaxRebalancingGroups + 10))
            .map(i => GroupId.unsafe(f"g-$i%04d") -> at.plusSeconds(i.toLong))
            .toMap
        )
        val extraReports =
          AlertRule.All.map(RuleReport(_, RuleOutcome.evaluated)) ++
            List.fill(3)(RuleReport(AlertRule.DiskUsage, RuleOutcome.evaluated))
        for {
          _ <- store.record(
            cluster,
            first.copy(state = hugeState, reports = extraReports),
            at
          )
          acked <- store.acknowledge(cluster, first.opened.head.id, at.plusSeconds(10), longActor)
          state <- store.ruleState(cluster)
          negativePage <- store.feed(cluster, reader, -5, None)
        } yield {
          assertEquals(
            acked.toOption.flatMap(_.resolution).flatMap(_.by).map(_.length),
            Some(AlertProjection.MaxActorLength)
          )
          assertEquals(state.rebalancingSince.size, AlertProjection.MaxRebalancingGroups)
          assertEquals(negativePage.events, Nil)
          assertEquals(negativePage.total, 1)
          assertEquals(negativePage.reports.size, AlertRule.All.size)
        }
      }
    }
  }
}
