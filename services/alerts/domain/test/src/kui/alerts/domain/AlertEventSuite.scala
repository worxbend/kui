package kui.alerts.domain

import java.time.Instant
import java.util.Locale

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** The event's identity, its tone and the order a feed draws it in. */
final class AlertEventSuite extends ScalaCheckSuite {

  import AlertFixtures.*

  private val key = AlertKey(AlertRule.DiskUsage, "broker-1:/var/lib/kafka/data")

  test("an id is derived from the key and the opening instant, so two passes name one event") {
    assertEquals(AlertEventId.of(key, now), AlertEventId.of(key, now))
  }

  test("subjects that share a sanitised spelling still have distinct ids") {
    val nested = AlertKey(AlertRule.DiskUsage, "broker-1:/a/b")
    val dashed = AlertKey(AlertRule.DiskUsage, "broker-1:/a-b")

    assertNotEquals(AlertEventId.of(nested, now), AlertEventId.of(dashed, now))
  }

  test("a long subject produces a bounded id that the acknowledgement path accepts") {
    val long = AlertKey(AlertRule.DiskUsage, s"broker-1:/${"segment/" * 100}")
    val id = AlertEventId.of(long, now).value

    assert(id.length <= AlertEventId.MaxLength, clue = s"${id.length}: $id")
    assertEquals(AlertEventId.from(id).map(_.value), Some(id))
  }

  test("short path-safe subjects keep their existing wire representation") {
    val cluster = AlertEventId.of(AlertKey.cluster(AlertRule.OfflinePartitions), now).value
    val group = AlertEventId.of(AlertKey(AlertRule.StuckRebalance, "payments-consumer"), now).value

    assertEquals(cluster, s"offline-partitions.cluster.${now.toEpochMilli}")
    assertEquals(group, s"stuck-rebalance.payments-consumer.${now.toEpochMilli}")
  }

  test("the parser still accepts ids issued by the earlier sanitised representation") {
    val legacy = s"disk-usage.broker-1--var-lib-kafka-data.${now.toEpochMilli}"

    assertEquals(AlertEventId.from(legacy).map(_.value), Some(legacy))
  }

  test("a condition that clears and returns is a second event with its own age") {
    assertNotEquals(AlertEventId.of(key, now), AlertEventId.of(key, now.plusSeconds(1)))
  }

  test("an id is one path segment, so a log directory's slashes cannot become a 404") {
    val id = AlertEventId.of(key, now).value

    assert(!id.contains('/'), clue = id)
    assert(!id.contains(':'), clue = id)
    assertEquals(AlertEventId.from(id).map(_.value), Some(id))
  }

  test("an id with a character this service never issues is refused rather than looked up") {
    assertEquals(AlertEventId.from("disk-usage/../../etc/passwd"), None)
    assertEquals(AlertEventId.from(""), None)
    assertEquals(AlertEventId.from("   "), None)
    assertEquals(AlertEventId.from("x" * (AlertEventId.MaxLength + 1)), None)
    assertEquals(
      AlertEventId.from("  " + "a" * AlertEventId.MaxLength + "  ").map(_.value),
      Some("a" * AlertEventId.MaxLength)
    )
  }

  test("AlertEventId.of switches from legacy to hashed at exact MaxLength and for reserved subjects") {
    val rule = AlertRule.DiskUsage
    val ts = now.toEpochMilli.toString
    val overhead = rule.wire.length + 1 + 1 + ts.length
    val maxLegacySubjectLen = AlertEventId.MaxLength - overhead

    val exactLegacy = AlertKey(rule, "a" * maxLegacySubjectLen)
    val oneOverLegacy = AlertKey(rule, "a" * (maxLegacySubjectLen + 1))

    val exactId = AlertEventId.of(exactLegacy, now).value
    val overId = AlertEventId.of(oneOverLegacy, now).value

    assertEquals(exactId.length, AlertEventId.MaxLength)
    assertEquals(exactId, s"${rule.wire}.${exactLegacy.subject}.$ts")
    assert(overId.startsWith(s"${rule.wire}._h.${"a" * 80}."), clue = overId)
    assert(overId.length <= AlertEventId.MaxLength, clue = overId)
    assertEquals(AlertEventId.from(overId).map(_.value), Some(overId))

    val clusterLiteral = AlertEventId.of(AlertKey(rule, "cluster"), now).value
    val clusterEmpty = AlertEventId.of(AlertKey.cluster(rule), now).value
    val hashPrefixLiteral = AlertEventId.of(AlertKey(rule, "_h.fake"), now).value

    assertNotEquals(clusterLiteral, clusterEmpty)
    assert(clusterLiteral.startsWith(s"${rule.wire}._h.cluster."), clue = clusterLiteral)
    assert(hashPrefixLiteral.startsWith(s"${rule.wire}._h._h.fake."), clue = hashPrefixLiteral)

    // Two 4,200-char subjects differing only at the last character must hash to distinct bounded ids.
    val prefix4199 = "/var/lib/kafka/" + ("x" * (4199 - 15))
    val idA = AlertEventId.of(AlertKey(rule, prefix4199 + "a"), now)
    val idB = AlertEventId.of(AlertKey(rule, prefix4199 + "b"), now)
    assertNotEquals(idA, idB)
    assert(idA.value.length <= AlertEventId.MaxLength)
    assertEquals(AlertEventId.from(idA.value), Some(idA))
  }

  property("AlertEventId.of always emits a valid bounded id accepted by AlertEventId.from") {
    val genSubject = Gen.oneOf(
      Gen.const(""),
      Gen.const("cluster"),
      Gen.const("_h.something"),
      Gen.alphaNumStr,
      Gen.asciiPrintableStr,
      Gen.listOfN(300, Gen.oneOf('a', 'Z', '0', '/', ':', ' ', '_', '-', '.', '\u00e9')).map(_.mkString)
    )
    forAll(Gen.oneOf(AlertRule.All), genSubject, Gen.chooseNum(0L, 4_000_000_000_000L)) {
      (rule, subject, epochMs) =>
        val id = AlertEventId.of(AlertKey(rule, subject), Instant.ofEpochMilli(epochMs))
        assert(id.value.length <= AlertEventId.MaxLength, clue = id.value)
        assertEquals(AlertEventId.from(id.value), Some(id))
    }
  }

  test("a resolved row is drawn in the success tone whatever severity it opened at") {
    // The fourth dot in SCREENS-V4 §3.8, and the reason `AlertSeverity` has no `Success` case: the row is
    // telling the reader it is over, which is a fact about the resolution and not about the severity.
    val critical = AlertEvent.open(key, AlertSeverity.Critical, now, "full", "detail")

    assertEquals(critical.tone, "danger")
    assertEquals(critical.resolvedBy(now, AlertResolutionKind.Cleared, None).tone, AlertEvent.ResolvedTone)
    assertEquals(AlertEvent.ResolvedTone, "success")
  }

  test("an open event has no resolution and a resolved one names how it closed") {
    val event = AlertEvent.open(key, AlertSeverity.Warning, now, "full", "detail")

    assert(event.isOpen)

    val acknowledged = event.resolvedBy(now, AlertResolutionKind.Acknowledged, Some("ada"))

    assert(!acknowledged.isOpen)
    assertEquals(acknowledged.resolution.map(_.kind), Some(AlertResolutionKind.Acknowledged))
    assertEquals(acknowledged.resolution.flatMap(_.by), Some("ada"))
  }

  test("a cleared resolution names nobody, because nobody did it") {
    val cleared =
      AlertEvent
        .open(key, AlertSeverity.Warning, now, "full", "detail")
        .resolvedBy(now, AlertResolutionKind.Cleared, None)

    assertEquals(cleared.resolution.flatMap(_.by), None)
  }

  test("the cleared and acknowledged constructors produce coherent resolutions by construction") {
    val event = AlertEvent.open(key, AlertSeverity.Warning, now, "full", "detail")

    val cleared = event.cleared(now)
    val acknowledged = event.acknowledged(now, "ada")

    assertEquals(cleared.resolution, Some(AlertResolution(now, AlertResolutionKind.Cleared, None)))
    assertEquals(
      acknowledged.resolution,
      Some(AlertResolution(now, AlertResolutionKind.Acknowledged, Some("ada")))
    )
    assert(cleared.resolution.exists(_.isCoherent))
    assert(acknowledged.resolution.exists(_.isCoherent))
    assertEquals(cleared, event.resolvedBy(now, AlertResolutionKind.Cleared, None))
    assertEquals(acknowledged, event.resolvedBy(now, AlertResolutionKind.Acknowledged, Some("ada")))
  }

  test("a resolution whose actor disagrees with its kind is incoherent and refused by from") {
    assert(!AlertResolution(now, AlertResolutionKind.Cleared, Some("actor")).isCoherent)
    assert(!AlertResolution(now, AlertResolutionKind.Acknowledged, None).isCoherent)
    assert(!AlertResolution(now, AlertResolutionKind.Acknowledged, Some("   ")).isCoherent)

    assert(AlertResolution.from(now, AlertResolutionKind.Cleared, Some("actor")).isLeft)
    assert(AlertResolution.from(now, AlertResolutionKind.Acknowledged, None).isLeft)
    assert(AlertResolution.from(now, AlertResolutionKind.Acknowledged, Some("")).isLeft)
    assert(AlertResolution.from(now, AlertResolutionKind.Acknowledged, Some(" \t ")).isLeft)
    assertEquals(
      AlertResolution.from(now, AlertResolutionKind.Cleared, None),
      Right(AlertResolution.cleared(now))
    )
    assertEquals(
      AlertResolution.from(now, AlertResolutionKind.Acknowledged, Some("ada")),
      Right(AlertResolution.acknowledged(now, "ada"))
    )
  }

  test("the feed's order is newest first and is stable for two events opened in one millisecond") {
    val older =
      AlertEvent.open(AlertKey.cluster(AlertRule.OfflinePartitions), AlertSeverity.Critical, now, "a", "")
    val newer = AlertEvent.open(key, AlertSeverity.Warning, now.plusSeconds(30), "b", "")
    val twin = AlertEvent.open(
      AlertKey(AlertRule.StuckRebalance, "payments"),
      AlertSeverity.Warning,
      now,
      "c",
      ""
    )

    assertEquals(List(older, newer, twin).sorted.head, newer)
    assertEquals(List(older, twin).sorted, List(twin, older).sorted)
  }

  test(
    "event ordering is total at Instant.MIN, Instant.MAX, Long.MinValue millis, and sub-millisecond nanos"
  ) {
    val ord = summon[Ordering[AlertEvent]]
    val baseId = AlertEventId.of(key, now)

    def eventAt(instant: Instant, id: AlertEventId = baseId): AlertEvent =
      AlertEvent(id, key, AlertSeverity.Warning, instant, instant, "title", "detail", None)

    val atMin = eventAt(Instant.MIN)
    val atMax = eventAt(Instant.MAX)
    val atLongMinMilli = eventAt(Instant.ofEpochMilli(Long.MinValue))
    val atNow = eventAt(now)
    val atNowPlusNanos = eventAt(
      now.plusNanos(500),
      AlertEventId.of(AlertKey(AlertRule.StuckRebalance, "zzz-later-id"), now)
    )
    val atNowEarlierId = eventAt(
      now,
      AlertEventId.of(AlertKey(AlertRule.DiskUsage, "aaa-earlier-id"), now)
    )

    assert(ord.compare(atMax, atMin) < 0)
    assert(ord.compare(atMin, atMax) > 0)
    assert(ord.compare(atNow, atLongMinMilli) < 0)
    assert(ord.compare(atNowPlusNanos, atNowEarlierId) < 0)
    assertEquals(
      List(atMin, atNow, atLongMinMilli, atMax, atNowPlusNanos).sorted,
      List(atMax, atNowPlusNanos, atNow, atLongMinMilli, atMin)
    )
  }

  private val orderingInstantGen: Gen[Instant] =
    Gen.oneOf(
      Gen.const(Instant.MIN),
      Gen.const(Instant.MAX),
      Gen.const(Instant.ofEpochMilli(Long.MinValue)),
      Gen.const(Instant.EPOCH),
      for {
        seconds <- Gen.choose(-10_000_000L, 10_000_000L)
        nanos <- Gen.choose(0, 999_999_999)
      } yield Instant.ofEpochSecond(seconds, nanos.toLong)
    )

  private val orderingEventGen: Gen[AlertEvent] =
    for {
      openedAt <- orderingInstantGen
      rule <- Gen.oneOf(AlertRule.All)
      subject <- Gen.alphaNumStr.map(_.take(20))
      eventKey = AlertKey(rule, subject)
      id = AlertEventId.of(eventKey, now)
    } yield AlertEvent(id, eventKey, AlertSeverity.Warning, openedAt, openedAt, "t", "d", None)

  property("AlertEvent Ordering satisfies reflexivity, antisymmetry, and transitivity") {
    val ord = summon[Ordering[AlertEvent]]
    forAll(orderingEventGen, orderingEventGen, orderingEventGen) { (a, b, c) =>
      assertEquals(ord.compare(a, a), 0)
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
      if ord.lteq(a, b) && ord.lteq(b, c) then assert(ord.lteq(a, c))
      if ord.lteq(b, a) && ord.lteq(a, c) then assert(ord.lteq(b, c))
      if ord.lteq(a, c) && ord.lteq(c, b) then assert(ord.lteq(a, b))
    }
  }

  test("every severity maps to a design tone and every category to a glyph, with no two the same") {
    assertEquals(AlertSeverity.All.map(_.tone).distinct.size, AlertSeverity.All.size)
    assertEquals(AlertCategory.All.map(_.glyph).distinct.size, AlertCategory.All.size)
    assertEquals(AlertSeverity.All.map(_.wire), List("warning", "critical"))
  }

  test("two rules share a severity and differ by category, which is what SCREENS-V4 §3.9 corrects") {
    // The notifications panel draws a rebalance arrow and a disk in the same warning tone. A product that
    // picked the glyph from the severity could not draw that capture, and this is the pair that proves
    // the two fields are independent here.
    val rebalance = firstPassRebalance()
    val disk = firstPass(directories(directory("/var/lib/kafka", Some(diskWarningPercent)))).opened.head

    assertEquals(rebalance.severity, disk.severity)
    assertNotEquals(rebalance.category.glyph, disk.category.glyph)
  }

  test("every wire spelling round-trips, so a stored event decodes to the case it was written from") {
    assertEquals(AlertSeverity.All.flatMap(s => AlertSeverity.fromWire(s.wire)), AlertSeverity.All)
    assertEquals(AlertCategory.All.flatMap(c => AlertCategory.fromWire(c.wire)), AlertCategory.All)
    assertEquals(AlertRule.All.flatMap(r => AlertRule.fromWire(r.wire)), AlertRule.All)
    assertEquals(AlertSeverity.fromWire("nonsense"), None)
  }

  test("stored alert vocabulary is decoded independently of the host locale") {
    val previous = Locale.getDefault
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"))
      assertEquals(AlertSeverity.fromWire("CRITICAL"), Some(AlertSeverity.Critical))
      assertEquals(AlertCategory.fromWire("PARTITION"), Some(AlertCategory.Partition))
      assertEquals(AlertRule.fromWire("OFFLINE-PARTITIONS"), Some(AlertRule.OfflinePartitions))
      assertEquals(AlertResolutionKind.fromWire("CLEARED"), Some(AlertResolutionKind.Cleared))
    } finally Locale.setDefault(previous)
  }

  private def firstPassRebalance(): AlertEvent = {
    val seen = firstPass(rebalancing(payments))

    AlertRules
      .evaluate(now.plus(java.time.Duration.ofMinutes(6)), limits, rebalancing(payments), Nil, seen.state)
      .opened
      .head
  }
}
