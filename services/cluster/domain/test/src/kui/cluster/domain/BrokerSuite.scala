package kui.cluster.domain

import scala.collection.immutable.TreeSet

import cats.data.NonEmptyList
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.{BrokerId, Host, Port}
import kui.testkit.KuiSuite

/** The broker set and the four things about `describeCluster` that look wrong and are not.
  *
  * Tests 4 to 7 exist to stop a later reader "tightening" an invariant that Kafka itself does not hold. Each
  * of them is a state a reference product got wrong at least once, and each would present as an outage on a
  * perfectly healthy cluster.
  */
final class BrokerSuite extends KuiSuite {

  import TopologyFixtures.*

  private def describe(
      brokers: NonEmptyList[Broker],
      controller: Option[Broker] = None,
      kafkaClusterId: Option[kui.kernel.KafkaClusterId] = Some(kui.kernel.KafkaClusterId.unsafe("abc")),
      authorized: Option[Set[String]] = None
  ) =
    ClusterDescription.from(kafkaClusterId, controller, ControllerMode.KRaft, brokers, authorized)

  test("rackIsNoneRatherThanBlank") {
    assert(BrokerRack.from("").isLeft)
    assert(BrokerRack.from("   ").isLeft)
    assertEquals(BrokerRack.from(" eu-west-1a ").map(_.value), Right("eu-west-1a"))
  }

  test("brokersAreOrderedById") {
    val unsorted = List(broker(3), broker(1), broker(2))

    assertEquals(unsorted.sorted.map(_.id.value), List(1, 2, 3))
  }

  test("descriptionRejectsDuplicateBrokerIds") {
    val duplicated = NonEmptyList.of(broker(1), broker(1), broker(2))
    val result = describe(duplicated)

    assertEquals(result.left.toOption.map(_.details.size), Some(1))
    assert(result.left.toOption.exists(_.message.contains("1")))
  }

  test("descriptionAcceptsAControllerThatIsNotAmongTheBrokers") {
    // KRaft's dedicated controller: `process.roles=controller`, never present in `nodes()`.
    val result = describe(NonEmptyList.of(broker(1), broker(2)), controller = Some(broker(9)))

    assertEquals(result.map(_.controller.map(_.id.value)), Right(Some(9)))
  }

  test("descriptionAcceptsNoController") {
    // A controller failover in progress. `describeCluster().controller()` is `null`.
    assertEquals(describe(NonEmptyList.one(broker(1))).map(_.controller), Right(None))
  }

  test("descriptionAcceptsNoKafkaClusterId") {
    assertEquals(
      describe(NonEmptyList.one(broker(1)), kafkaClusterId = None).map(_.kafkaClusterId),
      Right(None)
    )
  }

  test("descriptionAcceptsNoAuthorizedOperations") {
    // ACLs disabled, or a broker older than 2.3.
    assertEquals(describe(NonEmptyList.one(broker(1))).map(_.authorizedOperations), Right(None))
  }

  private val genDistinctBroker: Gen[Broker] =
    for {
      id <- Gen.choose(1, 2)
      host <- Gen.oneOf("broker-a.example", "broker-b.example")
      port <- Gen.oneOf(9092, 9093)
      rack <- Gen.option(Gen.oneOf("eu-west-1a", "eu-west-1b").map(BrokerRack.unsafe))
    } yield Broker(BrokerId.unsafe(id), Host.unsafe(host), Port.unsafe(port), rack)

  property("brokerOrderingSatisfiesAntisymmetryTransitivityAndEqualsConsistency") {
    val ord = summon[Ordering[Broker]]
    forAll(genDistinctBroker, genDistinctBroker, genDistinctBroker) { (a, b, c) =>
      assertEquals(ord.compare(a, a), 0)
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
      assertEquals(ord.compare(a, b) == 0, a == b)
      if ord.lteq(a, b) && ord.lteq(b, c) then assert(ord.lteq(a, c))
    }
  }

  test("brokerTreeSetDoesNotCollapseDistinctBrokersWithSameId") {
    val a = Broker(BrokerId.unsafe(1), Host.unsafe("a.example"), Port.unsafe(9092), None)
    val b = Broker(BrokerId.unsafe(1), Host.unsafe("b.example"), Port.unsafe(9092), None)
    val c = Broker(BrokerId.unsafe(1), Host.unsafe("a.example"), Port.unsafe(9093), None)
    val d =
      Broker(BrokerId.unsafe(1), Host.unsafe("a.example"), Port.unsafe(9092), Some(BrokerRack.unsafe("r1")))

    val set = TreeSet(a, b, c, d)
    assertEquals(set.size, 4)
    assertEquals(set.toSet, Set(a, b, c, d))
  }

  private val genConfigSource: Gen[ConfigSource] = Gen.oneOf(ConfigSource.values.toIndexedSeq)

  private val genConfigSynonym: Gen[ConfigSynonym] =
    for {
      name <- Gen.oneOf("log.retention.ms", "num.partitions")
      value <- Gen.option(Gen.oneOf("100", "200"))
      source <- genConfigSource
    } yield ConfigSynonym(name, value, source)

  private val genConfigEntry: Gen[ConfigEntry] =
    for {
      name <- Gen.oneOf("log.retention.ms", "num.partitions")
      value <- Gen.option(Gen.oneOf("100", "200"))
      source <- genConfigSource
      isSensitive <- Gen.oneOf(true, false)
      isReadOnly <- Gen.oneOf(true, false)
      isDefault <- Gen.oneOf(true, false)
      documentation <- Gen.option(Gen.oneOf("doc-a", "doc-b"))
      synonyms <- Gen.choose(0, 2).flatMap(n => Gen.listOfN(n, genConfigSynonym))
    } yield ConfigEntry(name, value, source, isSensitive, isReadOnly, isDefault, documentation, synonyms)

  property("configEntryOrderingSatisfiesAntisymmetryTransitivityAndEqualsConsistency") {
    val ord = summon[Ordering[ConfigEntry]]
    forAll(genConfigEntry, genConfigEntry, genConfigEntry) { (a, b, c) =>
      assertEquals(ord.compare(a, a), 0)
      assertEquals(math.signum(ord.compare(a, b)), -math.signum(ord.compare(b, a)))
      assertEquals(ord.compare(a, b) == 0, a == b)
      if ord.lteq(a, b) && ord.lteq(b, c) then assert(ord.lteq(a, c))
    }
  }

  test("configEntryTreeSetDoesNotCollapseDistinctEntriesWithSameName") {
    val base = ConfigEntry(
      name = "log.retention.ms",
      value = Some("100"),
      source = ConfigSource.DynamicBroker,
      isSensitive = false,
      isReadOnly = false,
      isDefault = false,
      documentation = Some("retention"),
      synonyms = List(ConfigSynonym("log.retention.ms", Some("50"), ConfigSource.Default))
    )
    val diffValue = base.copy(value = Some("200"))
    val diffSource = base.copy(source = ConfigSource.StaticBroker)
    val diffSynonyms = base.copy(synonyms = Nil)

    val set = TreeSet(base, diffValue, diffSource, diffSynonyms)
    assertEquals(set.size, 4)
    assertEquals(set.toSet, Set(base, diffValue, diffSource, diffSynonyms))
  }

  test("configEntrySanitizedAndToStringRedactSensitiveValuesAndSynonyms") {
    val canary = "super-secret-canary-42"
    val synonymCanary = "old-secret-canary-99"
    val rawSensitive = ConfigEntry(
      name = "ssl.keystore.password",
      value = Some(canary),
      source = ConfigSource.StaticBroker,
      isSensitive = true,
      isReadOnly = true,
      isDefault = false,
      documentation = Some("Keystore password"),
      synonyms = List(ConfigSynonym("ssl.keystore.password", Some(synonymCanary), ConfigSource.StaticBroker))
    )

    assert(!rawSensitive.toString.contains(canary), rawSensitive.toString)
    assert(!rawSensitive.toString.contains(synonymCanary), rawSensitive.toString)

    val cleaned = rawSensitive.sanitized
    assertEquals(cleaned.value, None)
    assertEquals(cleaned.synonyms.map(_.value), List(None))

    val plain = ConfigEntry(
      name = "log.retention.ms",
      value = Some("604800000"),
      source = ConfigSource.DynamicBroker,
      isSensitive = false,
      isReadOnly = false,
      isDefault = false,
      documentation = None,
      synonyms = List(ConfigSynonym("log.retention.ms", Some("3600000"), ConfigSource.Default))
    )
    assertEquals(plain.sanitized, plain)
    assert(plain.toString.contains("604800000"), plain.toString)
  }
}
