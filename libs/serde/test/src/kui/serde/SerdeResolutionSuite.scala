package kui.serde

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.error.ErrorCode
import kui.kernel.{ClusterId, TopicName}
import kui.serde.SerdeResolution.{PatternRule, Rules}
import kui.testkit.KuiSuite

/** The resolution order, one assertion per step. */
final class SerdeResolutionSuite extends KuiSuite {

  private val available: Set[SerdeName] =
    Set(SerdeName.String, SerdeName.Json, SerdeName.Hex, SerdeName.SchemaRegistry)

  private def topic(name: String): TopicName = TopicName.unsafe(name)

  private val rules = Rules(
    patterns = List(PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Value)),
    defaultKey = None,
    defaultValue = Some(SerdeName.Json)
  )

  test("the order, in one place") {
    // A pattern that matches wins over the cluster default.
    assertEquals(
      SerdeResolution.resolve(rules, available, topic("orders-v2"), Target.Value, None),
      Right(SerdeName.SchemaRegistry)
    )
    // No pattern matches, so the cluster default answers.
    assertEquals(
      SerdeResolution.resolve(rules, available, topic("payments"), Target.Value, None),
      Right(SerdeName.Json)
    )
    // An explicit choice beats both.
    assertEquals(
      SerdeResolution.resolve(rules, available, topic("orders-v2"), Target.Value, Some(SerdeName.Hex)),
      Right(SerdeName.Hex)
    )
    // Nothing configured at all still resolves: String is the terminal case.
    assertEquals(
      SerdeResolution.resolve(Rules.empty, available, topic("anything"), Target.Value, None),
      Right(SerdeName.String)
    )
  }

  test("a pattern for one target does not apply to the other") {
    // The rule above is a value pattern. A key on the same topic gets the key default, which is unset, so
    // the terminal case answers.
    assertEquals(
      SerdeResolution.resolve(rules, available, topic("orders-v2"), Target.Key, None),
      Right(SerdeName.String)
    )
  }

  test("an explicit name this cluster does not have is an error, not a silent fallback") {
    // The user asked for something specific. Quietly giving them something else is how they conclude their
    // data is wrong rather than their choice.
    val result =
      SerdeResolution.resolve(rules, available, topic("orders-v2"), Target.Value, Some(SerdeName.Base64))
    assertEquals(result.swap.toOption.map(_.code), Some(ErrorCode.Unsupported))
    assert(result.swap.exists(_.message.contains("Base64")))
  }

  test("a configured serde that is not available falls through rather than failing the browse") {
    // The Schema Registry is down: `SchemaRegistry` is configured for `orders.*` and not in `available`.
    // Browsing continues through the fallback, with the marker on each row (ADR-035, exit criterion 8).
    val withoutRegistry = available - SerdeName.SchemaRegistry
    assertEquals(
      SerdeResolution.resolve(rules, withoutRegistry, topic("orders-v2"), Target.Value, None),
      Right(SerdeName.Json)
    )
  }

  test("patterns are evaluated in configuration order, and the first match wins") {
    val ordered = Rules(
      patterns = List(
        PatternRule("orders.*".r, SerdeName.Json, Target.Value),
        PatternRule("orders-v2".r, SerdeName.Hex, Target.Value)
      ),
      defaultKey = None,
      defaultValue = None
    )
    // The more specific pattern is second, so it never runs. That is the documented behaviour and the
    // reason patterns are a `List` and not a `Map`: map iteration order is the classic silent difference
    // between a developer's machine and production.
    assertEquals(
      SerdeResolution.resolve(ordered, available, topic("orders-v2"), Target.Value, None),
      Right(SerdeName.Json)
    )
    assertEquals(
      SerdeResolution.resolve(
        ordered.copy(patterns = ordered.patterns.reverse),
        available,
        topic("orders-v2"),
        Target.Value,
        None
      ),
      Right(SerdeName.Hex)
    )
  }

  private val topics: Gen[TopicName] =
    Gen.oneOf("orders-v2", "payments", "a", "orders", "x.y.z").map(TopicName.unsafe)

  private val targets: Gen[Target] = Gen.oneOf(Target.Key, Target.Value)

  property("with no explicit name, resolution always succeeds") {
    forAll(topics, targets) { (t, target) =>
      SerdeResolution.resolve(rules, available, t, target, None).isRight &&
      SerdeResolution.resolve(Rules.empty, available, t, target, None).isRight
    }
  }

  property("with no explicit name, the answer is always one this cluster has") {
    forAll(topics, targets) { (t, target) =>
      SerdeResolution.resolve(rules, available, t, target, None).exists(available.contains)
    }
  }

  property("resolution is deterministic") {
    forAll(topics, targets) { (t, target) =>
      SerdeResolution.resolve(rules, available, t, target, None) ==
        SerdeResolution.resolve(rules, available, t, target, None)
    }
  }

  private val genSerdeName: Gen[SerdeName] =
    Gen.oneOf(
      SerdeName.String,
      SerdeName.Json,
      SerdeName.Hex,
      SerdeName.Base64,
      SerdeName.SchemaRegistry
    )

  private val genPatternText: Gen[String] =
    for {
      prefix <- Gen.oneOf("", "(?i)", "(?m)", "(?is)")
      pattern <- Gen.oneOf("orders.*", "payments-[0-9]+", "^audit\\..*$", "events\\.v[12]")
    } yield s"$prefix$pattern"

  private val genRuleSpec: Gen[(String, SerdeName, Target)] =
    for {
      pattern <- genPatternText
      serde <- genSerdeName
      target <- targets
    } yield (pattern, serde, target)

  private def makeRule(pattern: String, serde: SerdeName, target: Target): PatternRule =
    PatternRule(pattern.r, serde, target)

  private val genRulesSpec: Gen[(List[(String, SerdeName, Target)], Option[SerdeName], Option[SerdeName])] =
    for {
      specs <- Gen.chooseNum(0, 4).flatMap(n => Gen.listOfN(n, genRuleSpec))
      defaultKey <- Gen.option(genSerdeName)
      defaultValue <- Gen.option(genSerdeName)
    } yield (specs, defaultKey, defaultValue)

  test("PatternRule, Rules, and SerdeProfile compare equal structurally across distinct Regex instances") {
    val _ = summon[CanEqual[PatternRule, PatternRule]]
    val _ = summon[CanEqual[Rules, Rules]]
    val _ = summon[CanEqual[SerdeProfile, SerdeProfile]]

    val r1 = PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Value)
    val r2 = PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Value)
    assertEquals(r1, r2)
    assertEquals(r1.hashCode, r2.hashCode)
    assertEquals(Set(r1, r2).size, 1)
    assertEquals(Map(r1 -> "matched").get(r2), Some("matched"))

    val differentPattern = PatternRule("payments.*".r, SerdeName.SchemaRegistry, Target.Value)
    val differentFlags = PatternRule("(?i)orders.*".r, SerdeName.SchemaRegistry, Target.Value)
    val differentFlagsCopy = PatternRule("(?i)orders.*".r, SerdeName.SchemaRegistry, Target.Value)
    val differentSerde = PatternRule("orders.*".r, SerdeName.Json, Target.Value)
    val differentTarget = PatternRule("orders.*".r, SerdeName.SchemaRegistry, Target.Key)

    assertEquals(differentFlags, differentFlagsCopy)
    assertEquals(differentFlags.hashCode, differentFlagsCopy.hashCode)
    assertNotEquals(r1, differentPattern)
    assertNotEquals(r1, differentFlags)
    assertNotEquals(r1, differentSerde)
    assertNotEquals(r1, differentTarget)
    assert(!r1.equals("not a pattern rule"))

    val rules1 = Rules(List(r1), Some(SerdeName.String), Some(SerdeName.Json))
    val rules2 = Rules(List(r2), Some(SerdeName.String), Some(SerdeName.Json))
    assertEquals(rules1, rules2)
    assertEquals(rules1.hashCode, rules2.hashCode)
    assertEquals(Set(rules1, rules2).size, 1)
    assertEquals(Map(rules1 -> 1).get(rules2), Some(1))

    val cluster = ClusterId.unsafe("prod")
    val profile1 = SerdeProfile(cluster, 7L, rules1, Map("schema.registry.url" -> "http://sr:8081"))
    val profile2 = SerdeProfile(cluster, 7L, rules2, Map("schema.registry.url" -> "http://sr:8081"))
    assertEquals(profile1, profile2)
    assertEquals(profile1.hashCode, profile2.hashCode)
    assertEquals(Set(profile1, profile2).size, 1)
    assertEquals(Map(profile1 -> "cached").get(profile2), Some("cached"))
  }

  property(
    "PatternRule, Rules, and SerdeProfile satisfy equals/hashCode/Set/Map laws across distinct Regex instances"
  ) {
    forAll(genRulesSpec, Gen.chooseNum(1L, 100L)) { (spec, version) =>
      val ruleSpecs = spec._1
      val defaultKey = spec._2
      val defaultValue = spec._3

      val aRules = Rules(
        ruleSpecs.map((p, s, t) => makeRule(p, s, t)),
        defaultKey,
        defaultValue
      )
      val bRules = Rules(
        ruleSpecs.map((p, s, t) => makeRule(p, s, t)),
        defaultKey,
        defaultValue
      )
      val cRules = Rules(
        ruleSpecs.map((p, s, t) => makeRule(p, s, t)),
        defaultKey,
        defaultValue
      )

      // Reflexivity, symmetry, transitivity, hashCode consistency, Set/Map behavior on Rules
      assertEquals(aRules, aRules)
      assertEquals(aRules, bRules)
      assertEquals(bRules, aRules)
      assertEquals(bRules, cRules)
      assertEquals(aRules, cRules)
      assertEquals(aRules.hashCode, bRules.hashCode)
      assertEquals(Set(aRules, bRules, cRules).size, 1)
      assertEquals(Map(aRules -> "v").get(bRules), Some("v"))

      // Same laws transitively on SerdeProfile
      val cluster = ClusterId.unsafe("prod")
      val p1 = SerdeProfile(cluster, version, aRules, Map("k" -> "v"))
      val p2 = SerdeProfile(cluster, version, bRules, Map("k" -> "v"))
      val p3 = SerdeProfile(cluster, version, cRules, Map("k" -> "v"))
      assertEquals(p1, p1)
      assertEquals(p1, p2)
      assertEquals(p2, p1)
      assertEquals(p2, p3)
      assertEquals(p1, p3)
      assertEquals(p1.hashCode, p2.hashCode)
      assertEquals(Set(p1, p2, p3).size, 1)
      assertEquals(Map(p1 -> version).get(p2), Some(version))
    }
  }
}
