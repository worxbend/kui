package kui.topic.domain

import java.time.Instant

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.TopicName
import kui.kernel.error.{ErrorCode, KuiError}
import kui.testkit.KuiSuite

/** The rules that hold before anything reaches a cluster.
  *
  * They are here rather than in a route suite because every one of them is a statement about the operation
  * and not about HTTP: "a partition count can only go up" is true of a `curl`, of a future MCP tool and of
  * the screen, and a rule asserted only through a route is a rule the next caller can walk around.
  */
final class TopicAdministrationSuite extends KuiSuite {

  private val orders: TopicName = TopicName.unsafe("orders.v1")
  private val now: Instant = Instant.parse("2026-09-04T09:00:00Z")

  private val nonBlankKeyGen: Gen[String] =
    for {
      head <- Gen.alphaLowerChar
      tail <- Gen.listOfN(6, Gen.oneOf(Gen.alphaLowerChar, Gen.const('.')))
    } yield (head :: tail).mkString

  private val blankStringGen: Gen[String] =
    Gen.listOf(Gen.oneOf(' ', '\t', '\n')).map(_.mkString)

  private def assertValidationError[A](
      result: Either[KuiError, A],
      expectedField: String,
      clue: String = ""
  ): KuiError =
    result match {
      case Left(error) =>
        assertEquals(error.code, ErrorCode.Validation, clue)
        assertEquals(error.details.flatMap(_.field), List(expectedField), clue)
        error
      case Right(value) =>
        fail(s"expected validation refusal on '$expectedField' ($clue), got Right($value)")
    }

  // ------------------------------------------------------------------------------------ create

  test("absentPartitionsMeanTheBrokerDefaultAndNotOne") {
    // The whole point of the `Option`. A spec that filled in `1` here would create single-replica,
    // single-partition topics on a cluster whose operator had deliberately configured otherwise, and
    // nothing downstream could tell that KUI, rather than the operator, had chosen.
    val spec = NewTopicSpec.of(orders, None, None, Map.empty)

    assertEquals(spec.map(_.partitions), Right(None))
    assertEquals(spec.map(_.replicationFactor), Right(None))
  }

  test("aPartitionCountOutsideTheBoundsIsRefusedRatherThanClamped") {
    // Refused, not clamped: silently creating a hundred partitions when ten thousand and one were asked
    // for is a topic the operator did not ask for and cannot tell apart from one they did.
    List(0, -1, NewTopicSpec.MaxPartitions + 1).foreach { count =>
      val _ = assertValidationError(
        NewTopicSpec.of(orders, Some(count), None, Map.empty),
        "partitions",
        s"$count partitions should be refused"
      )
    }

    assertEquals(
      NewTopicSpec.of(orders, Some(NewTopicSpec.MaxPartitions), None, Map.empty).map(_.partitions),
      Right(Some(NewTopicSpec.MaxPartitions))
    )
  }

  test("aReplicationFactorAboveKafkasOwnCeilingIsRefused") {
    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, Some(NewTopicSpec.MaxReplicationFactor + 1), Map.empty),
      "replicationFactor"
    )
    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, Some(0), Map.empty),
      "replicationFactor"
    )
    assertEquals(
      NewTopicSpec.of(orders, None, Some(3), Map.empty).map(_.replicationFactor),
      Right(Some(3.toShort))
    )
  }

  test("anUnknownConfigurationKeyIsTheBrokersToRefuseAndNotThisModules") {
    // Deliberate: Kafka's set of topic settings changes with every release, so a list held here would go
    // stale and start refusing settings the broker accepts. Only a *blank* key is refused, because that
    // one cannot be a setting on any broker.
    assertEquals(
      NewTopicSpec.of(orders, None, None, Map("not.a.real.kafka.setting" -> "7")).map(_.config),
      Right(Map("not.a.real.kafka.setting" -> "7"))
    )
    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, None, Map(" " -> "7")),
      "config"
    )
  }

  test("newTopicSpecEnforcesConfigEntryKeyValueAndControlCharacterBounds") {
    val maxEntries = (1 to NewTopicSpec.MaxConfigEntries).map(i => s"k.$i" -> "v").toMap
    assert(NewTopicSpec.of(orders, None, None, maxEntries).isRight)

    val tooManyEntries = maxEntries + (s"k.${NewTopicSpec.MaxConfigEntries + 1}" -> "v")
    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, None, tooManyEntries),
      "config",
      "entry count above MaxConfigEntries"
    )

    val maxKey = "a" * NewTopicSpec.MaxConfigKeyLength
    val maxValue = "b" * NewTopicSpec.MaxConfigValueLength
    assert(NewTopicSpec.of(orders, None, None, Map(maxKey -> maxValue)).isRight)

    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, None, Map((maxKey + "x") -> "1")),
      "config",
      "key length above MaxConfigKeyLength"
    )
    val _ = assertValidationError(
      NewTopicSpec.of(orders, None, None, Map("retention.ms" -> (maxValue + "x"))),
      "config",
      "value length above MaxConfigValueLength"
    )

    List("a\u0000b", "a\u001fb", "a\u007fb", "a\nb", "a\rb", "a\tb").foreach { badKey =>
      val _ = assertValidationError(
        NewTopicSpec.of(orders, None, None, Map(badKey -> "1")),
        "config",
        s"control character key $badKey"
      )
    }
  }

  property("newTopicSpecAcceptsAllInBoundDimensionsAndNonBlankConfig") {
    val gen = for {
      name <- TopicGenerators.topicName
      partitions <- Gen.option(Gen.choose(1, NewTopicSpec.MaxPartitions))
      rf <- Gen.option(Gen.choose(1, NewTopicSpec.MaxReplicationFactor))
      keys <- Gen.listOfN(3, nonBlankKeyGen).map(_.distinct)
      values <- Gen.listOfN(keys.size, Gen.alphaNumStr)
    } yield (name, partitions, rf, keys.zip(values).toMap)

    forAll(gen) { case (name, partitions, rf, config) =>
      NewTopicSpec.of(name, partitions, rf, config) match {
        case Right(spec) =>
          assertEquals(spec.name, name)
          assertEquals(spec.partitions, partitions)
          assertEquals(spec.replicationFactor, rf.map(_.toShort))
          assertEquals(spec.config, config)
        case Left(error) =>
          fail(s"expected valid NewTopicSpec, got $error")
      }
    }
  }

  property("newTopicSpecRefusesOutOfBoundsPartitionsAndReplicationFactors") {
    val badPartitions = Gen.oneOf(
      Gen.choose(Int.MinValue, 0),
      Gen.choose(NewTopicSpec.MaxPartitions + 1, NewTopicSpec.MaxPartitions + 100_000)
    )
    val badRf = Gen.oneOf(
      Gen.choose(Int.MinValue, 0),
      Gen.choose(NewTopicSpec.MaxReplicationFactor + 1, NewTopicSpec.MaxReplicationFactor + 100_000)
    )

    forAll(badPartitions, badRf, blankStringGen) { (p, rf, blank) =>
      val _ = assertValidationError(NewTopicSpec.of(orders, Some(p), None, Map.empty), "partitions")
      val _ = assertValidationError(NewTopicSpec.of(orders, None, Some(rf), Map.empty), "replicationFactor")
      val _ = assertValidationError(NewTopicSpec.of(orders, None, None, Map(blank -> "v")), "config")
    }
  }

  // ------------------------------------------------------------------------------ configuration

  test("aKeyCannotBeSetAndRemovedByTheSameChange") {
    val error = assertValidationError(
      TopicConfigChange.of(Map("retention.ms" -> "1"), Set("retention.ms")),
      "config"
    )
    assert(
      error.message.contains("retention.ms"),
      // Kafka's own error for sending both names neither the key nor the caller's mistake.
      error.message
    )
  }

  test("anEmptyStringIsAValueAndNotARemoval") {
    // The reason `remove` is a separate field. Several Kafka settings accept an empty value, so a shape
    // that read "" as "put it back to the default" would make a real value unreachable.
    val change = TopicConfigChange.of(Map("some.setting" -> ""), Set.empty)

    assertEquals(change.map(_.set), Right(Map("some.setting" -> "")))
    assertEquals(change.map(_.remove), Right(Set.empty[String]))
  }

  test("aChangeThatChangesNothingIsRefused") {
    val _ = assertValidationError(TopicConfigChange.of(Map.empty, Set.empty), "config")
  }

  test("topicConfigChangeEnforcesConfigEntryKeyValueAndControlCharacterBounds") {
    val half = TopicConfigChange.MaxConfigEntries / 2
    val exactSet = (1 to half).map(i => s"set.$i" -> "v").toMap
    val exactRemove = (1 to (TopicConfigChange.MaxConfigEntries - half)).map(i => s"rem.$i").toSet
    assert(TopicConfigChange.of(exactSet, exactRemove).isRight)

    val _ = assertValidationError(
      TopicConfigChange.of(exactSet, exactRemove + "rem.extra"),
      "config",
      "combined set + remove above MaxConfigEntries"
    )
    val _ = assertValidationError(
      TopicConfigChange.of(
        (1 to (TopicConfigChange.MaxConfigEntries + 1)).map(i => s"s.$i" -> "v").toMap,
        Set.empty
      ),
      "config",
      "set entries above MaxConfigEntries"
    )
    val _ = assertValidationError(
      TopicConfigChange.of(
        Map.empty,
        (1 to (TopicConfigChange.MaxConfigEntries + 1)).map(i => s"r.$i").toSet
      ),
      "config",
      "remove entries above MaxConfigEntries"
    )

    val maxKey = "k" * TopicConfigChange.MaxConfigKeyLength
    val maxValue = "v" * TopicConfigChange.MaxConfigValueLength
    assert(TopicConfigChange.of(Map(maxKey -> maxValue), Set.empty).isRight)
    assert(TopicConfigChange.of(Map.empty, Set(maxKey)).isRight)

    val _ = assertValidationError(
      TopicConfigChange.of(Map((maxKey + "x") -> "1"), Set.empty),
      "config",
      "set key above MaxConfigKeyLength"
    )
    val _ = assertValidationError(
      TopicConfigChange.of(Map.empty, Set(maxKey + "x")),
      "config",
      "remove key above MaxConfigKeyLength"
    )
    val _ = assertValidationError(
      TopicConfigChange.of(Map("retention.ms" -> (maxValue + "x")), Set.empty),
      "config",
      "set value above MaxConfigValueLength"
    )

    List("a\u0000b", "a\nb", "a\tb", "a\u007fb").foreach { badKey =>
      val _ = assertValidationError(
        TopicConfigChange.of(Map(badKey -> "1"), Set.empty),
        "config",
        s"control char in set key $badKey"
      )
      val _ = assertValidationError(
        TopicConfigChange.of(Map.empty, Set(badKey)),
        "config",
        s"control char in remove key $badKey"
      )
    }
  }

  test("topicConfigChangeOfEntriesEnforcesCombinedCeilingBeforeDeduplicatingRemove") {
    val set200 = (1 to 200).map(i => s"set.$i" -> "v").toMap
    val unique50 = (1 to 50).map(i => s"rem.$i").toList
    // 200 set + 150 submitted remove (only 50 unique) exceeds MaxConfigEntries (256) even though 200 + 50 = 250.
    val duplicateRemove150 = List.fill(3)(unique50).flatten

    val err = assertValidationError(
      TopicConfigChange.ofEntries(set200, duplicateRemove150),
      "config",
      "combined set + duplicate remove above MaxConfigEntries"
    )
    assert(err.message.contains(TopicConfigChange.MaxConfigEntries.toString), err.message)

    // Exactly MaxConfigEntries submitted entries (200 set + 56 duplicate remove) succeeds and deduplicates remove.
    val exactDuplicateRemove = List.fill(TopicConfigChange.MaxConfigEntries - 200)("rem.dup")
    val accepted = TopicConfigChange.ofEntries(set200, exactDuplicateRemove)
    assertEquals(accepted.map(_.set), Right(set200))
    assertEquals(accepted.map(_.remove), Right(Set("rem.dup")))

    // One more duplicate pushes submitted entries to MaxConfigEntries + 1 and is refused.
    val _ = assertValidationError(
      TopicConfigChange.ofEntries(set200, "rem.dup" :: exactDuplicateRemove),
      "config",
      "combined set + duplicate remove at MaxConfigEntries + 1"
    )

    // Overlap and empty checks still hold through ofEntries.
    val _ = assertValidationError(
      TopicConfigChange.ofEntries(Map("retention.ms" -> "1"), List("retention.ms", "retention.ms")),
      "config",
      "overlap through ofEntries"
    )
    val _ = assertValidationError(
      TopicConfigChange.ofEntries(Map.empty, Nil),
      "config",
      "empty change through ofEntries"
    )
  }

  property("topicConfigChangeAcceptsDisjointNonEmptyChangesAndRefusesOverlapsOrBlanks") {
    val gen = for {
      setKeys <- Gen.listOfN(3, nonBlankKeyGen).map(_.distinct)
      removeKeys <- Gen.listOfN(3, nonBlankKeyGen).map(_.distinct.filterNot(setKeys.contains))
      blank <- blankStringGen
    } yield (setKeys, removeKeys, blank)

    forAll(gen) { case (setKeys, removeKeys, blank) =>
      val setMap = setKeys.map(_ -> "val").toMap
      val removeSet = removeKeys.toSet

      if setMap.nonEmpty || removeSet.nonEmpty then {
        TopicConfigChange.of(setMap, removeSet) match {
          case Right(change) =>
            assertEquals(change.set, setMap)
            assertEquals(change.remove, removeSet)
          case Left(error) =>
            fail(s"expected valid TopicConfigChange, got $error")
        }
      }

      setKeys.headOption.foreach { shared =>
        val error = assertValidationError(
          TopicConfigChange.of(setMap, removeSet + shared),
          "config"
        )
        assert(error.message.contains(shared), error.message)
      }

      val _ = assertValidationError(TopicConfigChange.of(Map(blank -> "1"), Set.empty), "config")
      val _ = assertValidationError(TopicConfigChange.of(Map.empty, Set(blank)), "config")
    }
  }

  // --------------------------------------------------------------------------------- partitions

  test("aPartitionCountCanOnlyEverGoUp") {
    // Kafka has no call that removes a partition. Refusing here rather than letting the broker refuse is
    // what puts a sentence about the operator's topic on the screen instead of an exception's class name.
    val _ = assertValidationError(PartitionPlan.of(orders, current = 6, target = 6, now), "partitions")
    val _ = assertValidationError(PartitionPlan.of(orders, current = 6, target = 3, now), "partitions")
    assertEquals(PartitionPlan.of(orders, current = 6, target = 12, now).map(_.added), Right(6))
    assertEquals(PartitionPlan.of(orders, current = 0, target = 1, now).map(_.added), Right(1))
    assertEquals(
      PartitionPlan
        .of(orders, current = NewTopicSpec.MaxPartitions - 1, target = NewTopicSpec.MaxPartitions, now)
        .map(_.added),
      Right(1)
    )
  }

  test("partitionPlanRefusesNegativeCurrentAndAvoidsInvertedRangeAtOrAboveMaxPartitions") {
    List(
      (-5, 0),
      (-1, 1),
      (Int.MinValue, 1),
      (Int.MinValue, Int.MaxValue)
    ).foreach { case (current, target) =>
      val _ = assertValidationError(
        PartitionPlan.of(orders, current = current, target = target, now),
        "partitions",
        s"negative current=$current target=$target"
      )
    }

    val atMax = assertValidationError(
      PartitionPlan.of(
        orders,
        current = NewTopicSpec.MaxPartitions,
        target = NewTopicSpec.MaxPartitions + 1,
        now
      ),
      "partitions",
      "current == MaxPartitions"
    )
    val expectedAtMax = atMax.details.flatMap(_.restrictions).mkString
    assert(!expectedAtMax.contains("between 10001 and 10000"), expectedAtMax)
    assert(expectedAtMax.contains(s"at most ${NewTopicSpec.MaxPartitions}"), expectedAtMax)
    assert(expectedAtMax.contains(NewTopicSpec.MaxPartitions.toString), expectedAtMax)

    val aboveMax = assertValidationError(
      PartitionPlan.of(
        orders,
        current = NewTopicSpec.MaxPartitions + 5,
        target = NewTopicSpec.MaxPartitions + 10,
        now
      ),
      "partitions",
      "current > MaxPartitions"
    )
    val expectedAboveMax = aboveMax.details.flatMap(_.restrictions).mkString
    assert(!expectedAboveMax.contains("between"), expectedAboveMax)
    assert(expectedAboveMax.contains(s"at most ${NewTopicSpec.MaxPartitions}"), expectedAboveMax)
    assert(expectedAboveMax.contains((NewTopicSpec.MaxPartitions + 5).toString), expectedAboveMax)
  }

  test("everyPartitionPlanCarriesTheKeyRoutingWarning") {
    // The one that changes behaviour for ever, and the reason this operation is classified destructive.
    // It is on the *plan*, not in the documentation, because an operator confirms the plan.
    val plan = PartitionPlan.of(orders, current = 3, target = 6, now)

    assertEquals(plan.map(_.warnings.map(_.code)), Right(List(PlanWarning.KeyRouting)))
    assert(plan.exists(_.warnings.exists(_.message.contains("cannot be undone"))))
  }

  property("partitionPlanValidatesStrictIncreaseWithinMaxPartitions") {
    val validGen = for {
      current <- Gen.choose(0, NewTopicSpec.MaxPartitions - 1)
      target <- Gen.choose(current + 1, NewTopicSpec.MaxPartitions)
    } yield (current, target)

    forAll(validGen) { case (current, target) =>
      PartitionPlan.of(orders, current, target, now) match {
        case Right(plan) =>
          assertEquals(plan.current, current)
          assertEquals(plan.target, target)
          assertEquals(plan.added, target - current)
          assert(plan.added > 0 && plan.added <= NewTopicSpec.MaxPartitions)
          assertEquals(plan.warnings.map(_.code), List(PlanWarning.KeyRouting))
        case Left(error) =>
          fail(s"expected valid PartitionPlan($current -> $target), got $error")
      }
    }
  }

  property("partitionPlanRefusesNegativeCurrentNonIncreasesAndTargetsAboveMaxWithNonInvertedRanges") {
    val invalidGen = Gen.oneOf(
      for {
        current <- Gen.choose(Int.MinValue, -1)
        target <- Gen.choose(Int.MinValue, Int.MaxValue)
      } yield (current, target),
      for {
        current <- Gen.choose(0, NewTopicSpec.MaxPartitions + 100)
        target <- Gen.oneOf(
          Gen.choose(Int.MinValue, current),
          Gen.choose(NewTopicSpec.MaxPartitions + 1, NewTopicSpec.MaxPartitions + 100_000)
        )
      } yield (current, target)
    )
    val betweenPattern = """between (-?\d+) and (-?\d+)""".r

    forAll(invalidGen) { case (current, target) =>
      val error = assertValidationError(PartitionPlan.of(orders, current, target, now), "partitions")
      error.details.flatMap(_.restrictions).foreach { msg =>
        betweenPattern.findFirstMatchIn(msg).foreach { matched =>
          val low = matched.group(1).toLong
          val high = matched.group(2).toLong
          assert(low <= high, s"inverted range '$msg' for current=$current target=$target")
        }
      }
    }
  }

  // ------------------------------------------------------------------------------------ delete

  test("aDeletionPlanSaysWhenTheTopicWillComeStraightBack") {
    // The behaviour KUI's own message browser was bitten by: with auto-creation on, the first client to
    // name the topic recreates it with the broker's defaults and none of its configuration.
    val plan =
      DeletionPlan.of(orders, partitions = 3, records = Some(16L), autoCreateEnabled = Some(true), now)

    assert(plan.warnings.map(_.code).contains(PlanWarning.AutoCreate))
    assert(
      plan.warnings.exists(_.message.contains("auto.create.topics.enable=true")),
      plan.warnings.map(_.message).toString
    )
  }

  test("notCheckingAndCheckingAndFindingItOffAreDifferentAnswers") {
    // "We did not check" must not be rendered as a promise that the topic stays deleted.
    val unknown = DeletionPlan.of(orders, 3, Some(0L), autoCreateEnabled = None, now)
    val off = DeletionPlan.of(orders, 3, Some(0L), autoCreateEnabled = Some(false), now)

    assert(unknown.warnings.map(_.code).contains(PlanWarning.AutoCreateUnknown))
    assert(!off.warnings.map(_.code).contains(PlanWarning.AutoCreateUnknown))
    assert(!off.warnings.map(_.code).contains(PlanWarning.AutoCreate))
  }

  test("anUncountableTopicGetsNoRecordWarningRatherThanAMadeUpNumber") {
    // `records = None` means at least one partition could not be counted. A number smaller than the truth,
    // shown to somebody deciding whether to delete, is worse than no number at all.
    val plan = DeletionPlan.of(orders, 3, records = None, autoCreateEnabled = Some(false), now)

    assertEquals(plan.warnings, Nil)
    assertEquals(plan.records, None)
  }

  test("theRecordCountWarningReadsAsASentenceForOneAndForMany") {
    val one = DeletionPlan.of(orders, 1, Some(1L), Some(false), now).warnings.map(_.message).mkString
    val many = DeletionPlan.of(orders, 3, Some(16L), Some(false), now).warnings.map(_.message).mkString

    assert(one.contains("1 record across 1 partition are"), one)
    assert(many.contains("16 records across 3 partitions are"), many)
  }

  // ------------------------------------------------------------------------------------ markers

  test("newTopicSpecAndTopicConfigChangeRedactConfigValuesInToString") {
    val spec = NewTopicSpec
      .of(
        orders,
        Some(3),
        Some(2),
        Map("retention.ms" -> "604800000", "ssl.keystore.password" -> "super-secret-create")
      )
      .getOrElse(fail("valid spec"))
    val change = TopicConfigChange
      .of(
        Map("cleanup.policy" -> "compact", "ssl.key.password" -> "super-secret-alter"),
        Set("segment.bytes")
      )
      .getOrElse(fail("valid change"))

    val specStr = spec.toString
    assert(specStr.contains("retention.ms=***"), specStr)
    assert(specStr.contains("ssl.keystore.password=***"), specStr)
    assert(!specStr.contains("604800000"), specStr)
    assert(!specStr.contains("super-secret-create"), specStr)

    val changeStr = change.toString
    assert(changeStr.contains("cleanup.policy=***"), changeStr)
    assert(changeStr.contains("ssl.key.password=***"), changeStr)
    assert(changeStr.contains("segment.bytes"), changeStr)
    assert(!changeStr.contains("compact"), changeStr)
    assert(!changeStr.contains("super-secret-alter"), changeStr)
  }

  test("everyMutationIsClassifiedAndOnlyTheIrreversibleOnesAreDestructive") {
    // The classification M5's read-only policy and M6's RBAC both key on (ADR-047). Create and configure
    // change a cluster and can be undone by doing the opposite; growing and deleting cannot.
    assertEquals(
      TopicMutation.All.filter(_.destructive).map(_.operation).sorted,
      List("topic.delete", "topic.partitions.increase")
    )
    assertEquals(TopicMutation.All.map(_.operation).distinct.size, TopicMutation.All.size)
  }
}
