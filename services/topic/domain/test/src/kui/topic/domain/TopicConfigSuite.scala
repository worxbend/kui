package kui.topic.domain

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.TopicName
import kui.testkit.KuiSuite

/** The configuration entry, whose two hard rules are both about not inventing information. */
final class TopicConfigSuite extends KuiSuite {

  private def entry(
      name: String,
      value: Option[String],
      source: ConfigSource = ConfigSource.DynamicTopic,
      sensitive: Boolean = false,
      synonyms: List[ConfigSynonym] = Nil
  ): TopicConfigEntry =
    TopicConfigEntry(
      name,
      value,
      source,
      sensitive,
      isReadOnly = false,
      documentation = None,
      synonyms = synonyms
    )

  private val default: ConfigSynonym = ConfigSynonym("retention.ms", Some("604800000"), ConfigSource.Default)

  test("defaultComesFromTheDefaultSourceSynonym") {
    val overridden = entry("retention.ms", Some("86400000"), synonyms = List(default))

    assertEquals(overridden.defaultValue, Some("604800000"))
    assert(overridden.isOverridden)
  }

  test("noSynonymsMeansNoDefault") {
    assertEquals(entry("retention.ms", Some("86400000")).defaultValue, None)
  }

  test("aSensitiveEntryHasNeitherAValueNorADefault") {
    val secret = entry(
      "ssl.keystore.password",
      value = None,
      sensitive = true,
      synonyms = List(ConfigSynonym("ssl.keystore.password", Some("hunter2"), ConfigSource.Default))
    )

    assertEquals(secret.value, None)
    assertEquals(secret.defaultValue, None)
    assert(
      !secret.isOverridden,
      "'overridden' is not knowable without the value, and a bold row would be a guess"
    )
  }

  test("aValueEqualToItsDefaultIsNotOverridden") {
    assert(!entry("retention.ms", Some("604800000"), synonyms = List(default)).isOverridden)
  }

  test("toStringRedactsSensitiveValuesAndSynonymsWhilePreservingPlainEntries") {
    val secret = entry(
      "ssl.keystore.password",
      value = Some("top-secret-value"),
      sensitive = true,
      synonyms = List(ConfigSynonym("ssl.keystore.password", Some("hunter2"), ConfigSource.Default))
    )
    val plain = entry("retention.ms", Some("604800000"), synonyms = List(default))

    val secretRendered = secret.toString
    assert(!secretRendered.contains("top-secret-value"), secretRendered)
    assert(!secretRendered.contains("hunter2"), secretRendered)
    assert(secretRendered.contains("ssl.keystore.password"), secretRendered)
    assert(secretRendered.contains("***"), secretRendered)

    val plainRendered = plain.toString
    assert(plainRendered.contains("604800000"), plainRendered)
  }

  test("isOverriddenWithoutSynonymsIsTrueOnlyForDynamicTopic") {
    ConfigSource.values.foreach { source =>
      val current = entry("retention.ms", Some("86400000"), source = source, synonyms = Nil)
      assertEquals(current.defaultValue, None, source.toString)
      assertEquals(current.isOverridden, source == ConfigSource.DynamicTopic, source.toString)

      val sensitive =
        entry("ssl.keystore.password", Some("secret"), source = source, sensitive = true, synonyms = Nil)
      assert(!sensitive.isOverridden, s"sensitive entry must never report overridden for $source")
    }
  }

  test("aMissingValueWithADefaultSynonymIsConsideredOverriddenUnlessSensitive") {
    val plain = entry("retention.ms", value = None, source = ConfigSource.Default, synonyms = List(default))
    assert(plain.isOverridden)

    val sensitive = entry(
      "retention.ms",
      value = None,
      source = ConfigSource.DynamicTopic,
      sensitive = true,
      synonyms = List(default)
    )
    assert(!sensitive.isOverridden)
  }

  test("configSourceTokensCoverEveryCaseUniquely") {
    val expected = Map(
      ConfigSource.DynamicTopic -> "dynamic-topic",
      ConfigSource.DynamicDefaultBroker -> "dynamic-default-broker",
      ConfigSource.StaticBroker -> "static-broker",
      ConfigSource.Default -> "default",
      ConfigSource.Unknown -> "unknown"
    )

    assertEquals(expected.keySet, ConfigSource.values.toSet)
    ConfigSource.values.foreach(source => assertEquals(source.token, expected(source)))
    assertEquals(ConfigSource.values.map(_.token).distinct.length, ConfigSource.values.length)
  }

  test("topicConfigSupportsLookupOverriddenFilteringAndEmptyCheck") {
    val topic = TopicName.unsafe("orders")
    val empty = TopicConfig.of(topic, Nil)
    assert(empty.isEmpty)
    assertEquals(empty.get("retention.ms"), None)
    assertEquals(empty.overridden, Nil)

    val dynamic = entry("retention.ms", Some("86400000"), source = ConfigSource.DynamicTopic)
    val brokerDefault = entry("cleanup.policy", Some("delete"), source = ConfigSource.Default)
    val sameAsDefault =
      entry(
        "segment.bytes",
        Some("1073741824"),
        source = ConfigSource.DynamicTopic,
        synonyms = List(ConfigSynonym("segment.bytes", Some("1073741824"), ConfigSource.Default))
      )

    val config = TopicConfig.of(topic, List(sameAsDefault, dynamic, brokerDefault))
    assert(!config.isEmpty)
    assertEquals(config.entries.map(_.name), List("cleanup.policy", "retention.ms", "segment.bytes"))
    assertEquals(config.get("retention.ms"), Some(dynamic))
    assertEquals(config.get("missing.key"), None)
    assertEquals(config.overridden, List(dynamic))
  }

  test("topicConfigViewSortsEntriesAndDistinguishesPermittedFromNotPermitted") {
    val z = entry("z.key", Some("1"))
    val a = entry("a.key", Some("2"))

    val populated = TopicConfigView.of(List(z, a))
    assert(populated.isPermitted)
    assertEquals(populated.entries, List(a, z))

    val emptyPermitted = TopicConfigView.of(Nil)
    assert(emptyPermitted.isPermitted)
    assertEquals(emptyPermitted.entries, Nil)

    val denied = TopicConfigView.NotPermitted("DESCRIBE_CONFIGS denied")
    assert(!denied.isPermitted)
    assertEquals(denied.entries, Nil)
  }

  property("entriesAreSortedByName") {
    forAll(Gen.listOf(Gen.identifier)) { names =>
      val config = TopicConfig.of(TopicName.unsafe("orders"), names.distinct.map(n => entry(n, Some("x"))))

      assertEquals(config.entries.map(_.name), names.distinct.sorted)
    }
  }
}
