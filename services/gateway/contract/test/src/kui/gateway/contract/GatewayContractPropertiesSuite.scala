package kui.gateway.contract

import java.time.Instant

import scala.collection.immutable.ListMap

import io.circe.parser.decode
import io.circe.syntax.*
import io.circe.{Decoder, Encoder}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.contracts.Section
import kui.contracts.capability.CapabilityState
import kui.contracts.cluster.{ClusterRowDto, ClusterSecurityDto}
import kui.gateway.contract.dto.*
import kui.kernel.group.GroupState
import kui.kernel.{ClusterId, GroupId, ServiceId, Subject, TopicName}

/** Property-based and boundary tests for gateway contract aggregations and Circe codecs. */
final class GatewayContractPropertiesSuite extends ScalaCheckSuite {

  private val genIdentifier: Gen[String] =
    for {
      first <- Gen.alphaLowerChar
      middle <- Gen.listOfN(6, Gen.oneOf(Gen.alphaLowerChar, Gen.numChar, Gen.const('-')))
      last <- Gen.oneOf(Gen.alphaLowerChar, Gen.numChar)
    } yield (first :: (middle :+ last)).mkString

  private val genTopicName: Gen[TopicName] =
    for {
      first <- Gen.alphaChar
      len <- Gen.choose(0, 16)
      rest <- Gen.listOfN(len, Gen.oneOf(Gen.alphaNumChar, Gen.const('.'), Gen.const('_'), Gen.const('-')))
    } yield TopicName.unsafe((first :: rest).mkString)

  private val genClusterId: Gen[ClusterId] =
    genIdentifier.map(ClusterId.unsafe)

  private val genServiceId: Gen[ServiceId] =
    genIdentifier.map(ServiceId.unsafe)

  private val genGroupId: Gen[GroupId] =
    genIdentifier.map(GroupId.unsafe)

  private val genSubject: Gen[Subject] =
    genIdentifier.map(s => Subject.unsafe(s"$s-value"))

  private val genGroupState: Gen[GroupState] =
    Gen.oneOf(GroupState.All)

  private val genInstantMillis: Gen[Instant] =
    Gen.choose(0L, 4102444800000L).map(Instant.ofEpochMilli)

  private val genSmallString: Gen[String] =
    Gen.choose(0, 24).flatMap(n => Gen.listOfN(n, Gen.alphaNumChar).map(_.mkString))

  private val genTopicMagnitude: Gen[TopicMagnitudeDto] =
    for {
      name <- genTopicName
      partitions <- Gen.choose(0, 10000)
    } yield TopicMagnitudeDto(name, partitions)

  private val genTopicTotals: Gen[TopicTotalsDto] =
    for {
      rows <- Gen.choose(0, 15).flatMap(n => Gen.listOfN(n, genTopicMagnitude))
      extra <- Gen.oneOf(Gen.const(0L), Gen.choose(1L, 50L))
    } yield TopicTotalsDto.of(rows, rows.size.toLong + extra)

  private val genGroupTotals: Gen[GroupTotalsDto] =
    for {
      size <- Gen.choose(0, 20)
      states <- Gen.listOfN(size, genGroupState)
      lags <- Gen.listOfN(size, Gen.option(Gen.choose(0L, 1000000L)))
      extra <- Gen.oneOf(Gen.const(0L), Gen.choose(1L, 50L))
    } yield GroupTotalsDto.of(states, lags, size.toLong + extra)

  private val genPrincipalDto: Gen[PrincipalDto] =
    for {
      name <- genSmallString
      roles <- Gen.choose(0, 5).flatMap(n => Gen.listOfN(n, genSmallString))
      kind <- Gen.oneOf("anonymous", "session", "basic", "oidc", "ldap")
    } yield PrincipalDto(name, roles, kind)

  private val genPermissionDto: Gen[PermissionDto] =
    for {
      clusters <- Gen.choose(0, 4).flatMap(n => Gen.listOfN(n, genIdentifier))
      resource <- Gen.oneOf("TOPIC", "CONSUMER", "SCHEMA", "CONNECT", "ACL", "AUDIT", "KSQL")
      value <- Gen.option(genSmallString)
      actions <- Gen.choose(0, 5).flatMap(n => Gen.listOfN(n, genSmallString))
      defaultRole <- Gen.oneOf(true, false)
    } yield PermissionDto(clusters, resource, value, actions, defaultRole)

  private val genAuthMeResponse: Gen[AuthMeResponse] =
    for {
      principal <- genPrincipalDto
      csrfToken <- genSmallString
      authType <- Gen.oneOf("disabled", "basic", "oidc", "ldap")
      permissions <- Gen.choose(0, 6).flatMap(n => Gen.listOfN(n, genPermissionDto))
    } yield AuthMeResponse(principal, csrfToken, authType, permissions)

  private val genBuildInfoDto: Gen[BuildInfoDto] =
    for {
      version <- genSmallString
      gitCommit <- genSmallString
      gitCommitShort <- genSmallString
      gitDirty <- Gen.oneOf(true, false)
      builtAt <- genInstantMillis
      scalaVersion <- genSmallString
      jdkVersion <- genSmallString
    } yield BuildInfoDto(version, gitCommit, gitCommitShort, gitDirty, builtAt, scalaVersion, jdkVersion)

  private val genAppInfo: Gen[AppInfo] =
    for {
      build <- genBuildInfoDto
      authType <- Gen.oneOf("disabled", "basic", "oidc")
      basePath <- Gen.oneOf("", "/", "/kui")
      services <- Gen.choose(0, 6).flatMap(n => Gen.listOfN(n, genIdentifier))
      features <- Gen.mapOfN(4, Gen.zip(genIdentifier, Gen.oneOf(true, false)))
    } yield AppInfo(build, authType, basePath, services, features)

  private val genSearchResultsDto: Gen[SearchResultsDto] =
    for {
      topics <- Gen
        .choose(0, 5)
        .flatMap(n => Gen.listOfN(n, Gen.zip(genClusterId, genTopicName).map((c, t) => TopicHitDto(c, t))))
      groups <- Gen
        .choose(0, 5)
        .flatMap(n => Gen.listOfN(n, Gen.zip(genClusterId, genGroupId).map((c, g) => GroupHitDto(c, g))))
      subjects <- Gen
        .choose(0, 5)
        .flatMap(n => Gen.listOfN(n, Gen.zip(genClusterId, genSubject).map((c, s) => SubjectHitDto(c, s))))
    } yield SearchResultsDto(topics, groups, subjects)

  private val genSearchAnswerDto: Gen[SearchAnswerDto] =
    for {
      results <- genSearchResultsDto
      partial <- Gen.choose(0, 4).flatMap(n => Gen.listOfN(n, genServiceId))
    } yield SearchAnswerDto(results, partial)

  private def roundTrips[A: {Encoder, Decoder}](value: A)(using CanEqual[A, A]): Boolean =
    decode[A](value.asJson.noSpaces) == Right(value)

  // --- TopicTotalsDto.of properties and boundaries ---------------------------------------------

  property("TopicTotalsDto.of maintains top-N size, ordering, tie-breaking, and completeness invariants") {
    val genInput = for {
      rows <- Gen.choose(0, 20).flatMap(n => Gen.listOfN(n, genTopicMagnitude))
      topicCount <- Gen.oneOf(Gen.const(rows.size.toLong), Gen.choose(rows.size.toLong + 1L, 1000L))
    } yield (rows, topicCount)

    forAll(genInput) { case (rows, topicCount) =>
      val totals = TopicTotalsDto.of(rows, topicCount)
      val expectedComplete = rows.size.toLong == topicCount

      val ordered = totals.largest
        .sliding(2)
        .forall {
          case List(left, right) =>
            left.partitionCount > right.partitionCount ||
            (left.partitionCount == right.partitionCount && left.name.value <= right.name.value)
          case _ => true
        }

      val expectedLargest =
        rows.sortBy(r => (-r.partitionCount, r.name.value)).take(TopicTotalsDto.LargestShown)

      totals.topicCount == topicCount &&
      totals.countedTopics == rows.size &&
      totals.largest.size <= TopicTotalsDto.LargestShown &&
      totals.largest.size == rows.size.min(TopicTotalsDto.LargestShown) &&
      ordered &&
      totals.largest == expectedLargest &&
      totals.partitionCount.isDefined == expectedComplete &&
      totals.partitionCount == Option.when(expectedComplete)(rows.map(_.partitionCount).sum)
    }
  }

  test("TopicTotalsDto.of breaks partitionCount ties ascending by topic name and truncates to LargestShown") {
    val rows = List(
      TopicMagnitudeDto(TopicName.unsafe("zeta"), 12),
      TopicMagnitudeDto(TopicName.unsafe("alpha"), 12),
      TopicMagnitudeDto(TopicName.unsafe("delta"), 12),
      TopicMagnitudeDto(TopicName.unsafe("beta"), 12),
      TopicMagnitudeDto(TopicName.unsafe("gamma"), 12),
      TopicMagnitudeDto(TopicName.unsafe("epsilon"), 12),
      TopicMagnitudeDto(TopicName.unsafe("top"), 24)
    )

    val totals = TopicTotalsDto.of(rows, topicCount = rows.size.toLong)

    assertEquals(totals.topicCount, 7L)
    assertEquals(totals.countedTopics, 7)
    assertEquals(totals.partitionCount, Some(96))
    assertEquals(totals.largest.size, TopicTotalsDto.LargestShown)
    assertEquals(
      totals.largest.map(_.name.value),
      List("top", "alpha", "beta", "delta", "epsilon")
    )
  }

  test("TopicTotalsDto.of returns None partitionCount when the page is truncated or incomplete") {
    val page = List(
      TopicMagnitudeDto(TopicName.unsafe("a"), 10),
      TopicMagnitudeDto(TopicName.unsafe("b"), 20)
    )

    val truncated = TopicTotalsDto.of(page, topicCount = 50L)
    assertEquals(truncated.topicCount, 50L)
    assertEquals(truncated.countedTopics, 2)
    assertEquals(truncated.partitionCount, None)
    assertEquals(truncated.largest.map(_.name.value), List("b", "a"))

    val emptyComplete = TopicTotalsDto.of(Nil, topicCount = 0L)
    assertEquals(emptyComplete.partitionCount, Some(0))
    assertEquals(emptyComplete.largest, Nil)

    val emptyTruncated = TopicTotalsDto.of(Nil, topicCount = 3L)
    assertEquals(emptyTruncated.partitionCount, None)
  }

  property("TopicTotalsDto.from matches TopicTotalsDto.of and defaults totalItems=None to row count") {
    val genInput = for {
      rawRows <- Gen.choose(0, 20).flatMap(n => Gen.listOfN(n, Gen.zip(genTopicName, Gen.choose(0, 5000))))
      extra <- Gen.oneOf(Gen.const(0L), Gen.choose(1L, 200L))
    } yield (rawRows, rawRows.size.toLong + extra)

    forAll(genInput) { case (rawRows, explicitTotal) =>
      val magnitudes = rawRows.map { case (name, partitions) => TopicMagnitudeDto(name, partitions) }
      val withExplicit = TopicTotalsDto.from(rawRows, Some(explicitTotal))(_._1, _._2)
      val withNone = TopicTotalsDto.from(rawRows, None)(_._1, _._2)

      withExplicit == TopicTotalsDto.of(magnitudes, explicitTotal) &&
      withNone == TopicTotalsDto.of(magnitudes, rawRows.size.toLong) &&
      withNone.topicCount == rawRows.size.toLong &&
      withNone.partitionCount == Some(rawRows.map(_._2).sum)
    }
  }

  // --- GroupTotalsDto.of properties and boundaries ---------------------------------------------

  property("GroupTotalsDto.of preserves GroupState.All ordering, omits zeroes, and guards totalLag") {
    val genInput = for {
      size <- Gen.choose(0, 25)
      states <- Gen.listOfN(size, genGroupState)
      lags <- Gen.listOfN(size, Gen.option(Gen.choose(0L, 100000L)))
      groupCount <- Gen.oneOf(Gen.const(size.toLong), Gen.choose(size.toLong + 1L, 1000L))
    } yield (states, lags, groupCount)

    forAll(genInput) { case (states, lags, groupCount) =>
      val totals = GroupTotalsDto.of(states, lags, groupCount)
      val stateIndices = totals.byState.map(entry => GroupState.All.indexOf(entry.state))
      val strictlyOrdered = stateIndices.sliding(2).forall {
        case List(a, b) => a < b
        case _ => true
      }
      val expectedCompleteLag = lags.forall(_.isDefined) && states.size.toLong == groupCount

      totals.groupCount == groupCount &&
      strictlyOrdered &&
      totals.byState.forall(_.count > 0) &&
      totals.byState.map(_.count).sum == states.size &&
      totals.groupsWithoutLag == lags.count(_.isEmpty) &&
      totals.totalLag.isDefined == expectedCompleteLag &&
      totals.totalLag == Option.when(expectedCompleteLag)(lags.flatten.sum)
    }
  }

  test("GroupTotalsDto.of orders all states by GroupState.All and omits absent states") {
    val allReversed = GroupState.All.reverse
    val full = GroupTotalsDto.of(allReversed, allReversed.map(_ => Some(10L)), allReversed.size.toLong)

    assertEquals(full.byState.map(_.state), GroupState.All)
    assertEquals(full.byState.map(_.count), List.fill(GroupState.All.size)(1))
    assertEquals(full.totalLag, Some(10L * GroupState.All.size))
    assertEquals(full.groupsWithoutLag, 0)

    val truncatedWithAllLags = GroupTotalsDto.of(
      List(GroupState.Dead, GroupState.Stable),
      List(Some(5L), Some(7L)),
      groupCount = 10L
    )
    assertEquals(truncatedWithAllLags.byState.map(_.state), List(GroupState.Stable, GroupState.Dead))
    assertEquals(truncatedWithAllLags.totalLag, None)
    assertEquals(truncatedWithAllLags.groupsWithoutLag, 0)

    val emptyComplete = GroupTotalsDto.of(Nil, Nil, groupCount = 0L)
    assertEquals(emptyComplete.byState, Nil)
    assertEquals(emptyComplete.totalLag, Some(0L))
    assertEquals(emptyComplete.groupsWithoutLag, 0)
  }

  test("GroupTotalsDto.of guards totalLag and groupsWithoutLag when states and lags lengths differ") {
    val fewerLags = GroupTotalsDto.of(
      List(GroupState.Stable, GroupState.Dead),
      List(Some(5L)),
      groupCount = 2L
    )
    assertEquals(fewerLags.totalLag, None)
    assertEquals(fewerLags.groupsWithoutLag, 1)

    val fewerLagsWithNone = GroupTotalsDto.of(
      List(GroupState.Stable, GroupState.Dead, GroupState.Empty),
      List(None),
      groupCount = 3L
    )
    assertEquals(fewerLagsWithNone.totalLag, None)
    assertEquals(fewerLagsWithNone.groupsWithoutLag, 3)

    val noLagsForNonEmptyStates = GroupTotalsDto.of(
      List(GroupState.Stable, GroupState.Dead),
      Nil,
      groupCount = 2L
    )
    assertEquals(noLagsForNonEmptyStates.totalLag, None)
    assertEquals(noLagsForNonEmptyStates.groupsWithoutLag, 2)

    val moreLags = GroupTotalsDto.of(
      List(GroupState.Stable),
      List(Some(5L), Some(7L)),
      groupCount = 1L
    )
    assertEquals(moreLags.totalLag, None)
    assertEquals(moreLags.groupsWithoutLag, 0)

    val moreLagsWithNone = GroupTotalsDto.of(
      List(GroupState.Stable),
      List(Some(5L), None),
      groupCount = 1L
    )
    assertEquals(moreLagsWithNone.totalLag, None)
    assertEquals(moreLagsWithNone.groupsWithoutLag, 1)

    val extraLagsForEmptyStates = GroupTotalsDto.of(
      Nil,
      List(Some(42L)),
      groupCount = 0L
    )
    assertEquals(extraLagsForEmptyStates.totalLag, None)
    assertEquals(extraLagsForEmptyStates.groupsWithoutLag, 0)
  }

  property("GroupTotalsDto.from matches GroupTotalsDto.of and defaults totalItems=None to row count") {
    val genInput = for {
      rows <- Gen
        .choose(0, 25)
        .flatMap(n => Gen.listOfN(n, Gen.zip(genGroupState, Gen.option(Gen.choose(0L, 100000L)))))
      extra <- Gen.oneOf(Gen.const(0L), Gen.choose(1L, 200L))
    } yield (rows, rows.size.toLong + extra)

    forAll(genInput) { case (rows, explicitTotal) =>
      val states = rows.map(_._1)
      val lags = rows.map(_._2)
      val withExplicit = GroupTotalsDto.from(rows, Some(explicitTotal))(_._1, _._2)
      val withNone = GroupTotalsDto.from(rows, None)(_._1, _._2)
      val expectedCompleteLag = lags.forall(_.isDefined)

      withExplicit == GroupTotalsDto.of(states, lags, explicitTotal) &&
      withNone == GroupTotalsDto.of(states, lags, rows.size.toLong) &&
      withNone.groupCount == rows.size.toLong &&
      withNone.totalLag == Option.when(expectedCompleteLag)(lags.flatten.sum)
    }
  }

  // --- SearchResultsDto Monoid and truncation laws ---------------------------------------------

  property("SearchResultsDto.combine and Empty satisfy Monoid identity and associativity laws") {
    forAll(genSearchResultsDto, genSearchResultsDto, genSearchResultsDto) { (a, b, c) =>
      SearchResultsDto.combine(SearchResultsDto.Empty, a) == a &&
      SearchResultsDto.combine(a, SearchResultsDto.Empty) == a &&
      SearchResultsDto.combine(SearchResultsDto.combine(a, b), c) ==
        SearchResultsDto.combine(a, SearchResultsDto.combine(b, c))
    }
  }

  property("SearchResultsDto.take caps each kind independently, composes by min, and empties for limit <= 0") {
    forAll(genSearchResultsDto, Gen.choose(-10, 12), Gen.choose(-10, 12)) { (results, limitA, limitB) =>
      val takenA = SearchResultsDto.take(results, limitA)
      val nonPositiveOk =
        if limitA <= 0 then takenA == SearchResultsDto.Empty
        else
          takenA.topics == results.topics.take(limitA) &&
          takenA.groups == results.groups.take(limitA) &&
          takenA.subjects == results.subjects.take(limitA) &&
          takenA.topics.size <= limitA &&
          takenA.groups.size <= limitA &&
          takenA.subjects.size <= limitA

      val composed = SearchResultsDto.take(takenA, limitB)
      val expectedMin = math.max(0, math.min(math.max(0, limitA), math.max(0, limitB)))
      val compositionOk = composed == SearchResultsDto.take(results, expectedMin)

      val maxLen = results.topics.size.max(results.groups.size).max(results.subjects.size)
      val fullTakeOk = SearchResultsDto.take(results, maxLen) == results

      nonPositiveOk && compositionOk && fullTakeOk
    }
  }

  // --- Circe codec round-trip properties -------------------------------------------------------

  property("TopicTotalsDto round-trips through Circe JSON") {
    forAll(genTopicTotals)(roundTrips[TopicTotalsDto])
  }

  property("GroupTotalsDto round-trips through Circe JSON") {
    forAll(genGroupTotals)(roundTrips[GroupTotalsDto])
  }

  property("PrincipalDto round-trips through Circe JSON") {
    forAll(genPrincipalDto)(roundTrips[PrincipalDto])
  }

  property("PermissionDto round-trips through Circe JSON") {
    forAll(genPermissionDto)(roundTrips[PermissionDto])
  }

  property("AuthMeResponse round-trips through Circe JSON") {
    forAll(genAuthMeResponse)(roundTrips[AuthMeResponse])
  }

  property("AppInfo round-trips through Circe JSON") {
    forAll(genAppInfo)(roundTrips[AppInfo])
  }

  test("AppInfo Circe encoder serializes features in canonical sorted key order regardless of map order") {
    val build = BuildInfoDto(
      version = "0.1.0-SNAPSHOT",
      gitCommit = "0" * 40,
      gitCommitShort = "0" * 7,
      gitDirty = false,
      builtAt = Instant.EPOCH,
      scalaVersion = "3.9.0",
      jdkVersion = "21"
    )
    val pairs = List(
      "zeta" -> true,
      "alpha" -> false,
      "metrics" -> true,
      "cors" -> false,
      "ksql" -> true,
      "audit" -> false,
      "connect" -> true
    )
    val forward = AppInfo(build, AppInfo.AuthDisabled, "", List("cluster"), ListMap(pairs*))
    val reversed = AppInfo(build, AppInfo.AuthDisabled, "", List("cluster"), ListMap(pairs.reverse*))
    val hashed = AppInfo(build, AppInfo.AuthDisabled, "", List("cluster"), pairs.toMap)

    assertEquals(forward, reversed)
    assertEquals(forward, hashed)
    assertEquals(forward.asJson.noSpaces, reversed.asJson.noSpaces)
    assertEquals(forward.asJson.noSpaces, hashed.asJson.noSpaces)

    val encodedKeys = forward.asJson.hcursor.downField("features").keys.map(_.toList)
    assertEquals(encodedKeys, Some(pairs.map(_._1).sorted))
  }

  property("SearchAnswerDto round-trips through Circe JSON") {
    forAll(genSearchAnswerDto)(roundTrips[SearchAnswerDto])
  }

  // --- Backward-compatibility decoding defaults ------------------------------------------------

  test("AuthMeResponse decodes older payloads without permissions field as empty list") {
    val legacyJson =
      """{
        |  "principal": {"name": "anonymous", "roles": [], "kind": "anonymous"},
        |  "csrfToken": "tok-123",
        |  "authType": "disabled"
        |}""".stripMargin

    assertEquals(
      decode[AuthMeResponse](legacyJson),
      Right(AuthMeResponse(PrincipalDto("anonymous", Nil, "anonymous"), "tok-123", "disabled", Nil))
    )
  }

  test("PermissionDto decodes older payloads without defaultRole field as false") {
    val legacyJson =
      """{
        |  "clusters": ["prod-eu"],
        |  "resource": "TOPIC",
        |  "value": "orders.*",
        |  "actions": ["VIEW", "CREATE"]
        |}""".stripMargin

    assertEquals(
      decode[PermissionDto](legacyJson),
      Right(
        PermissionDto(List("prod-eu"), "TOPIC", Some("orders.*"), List("VIEW", "CREATE"), defaultRole = false)
      )
    )
  }

  test("TopicTotalsDto and GroupTotalsDto decode payloads omitting defaulted collection and count fields") {
    val minimalTopics = """{"topicCount": 4, "countedTopics": 4, "partitionCount": 12}"""
    assertEquals(
      decode[TopicTotalsDto](minimalTopics),
      Right(TopicTotalsDto(4L, 4, Some(12), Nil))
    )

    val minimalGroups = """{"groupCount": 2, "totalLag": null}"""
    assertEquals(
      decode[GroupTotalsDto](minimalGroups),
      Right(GroupTotalsDto(2L, Nil, None, 0))
    )
  }

  test("ClusterOverviewRow decodes older payloads omitting topics and consumerGroups as NotConfigured") {
    val cluster = ClusterRowDto(
      id = ClusterId.unsafe("prod-eu"),
      name = "Production EU",
      readOnly = false,
      bootstrapServers = "broker-1.example.com:9092",
      security = ClusterSecurityDto("PLAINTEXT", None, false, false),
      summary = Section.NotConfigured
    )
    val legacyRowJson = io.circe.Json
      .obj(
        "cluster" -> cluster.asJson,
        "capability" -> (CapabilityState.Available: CapabilityState).asJson
      )
      .noSpaces

    assertEquals(
      decode[ClusterOverviewRow](legacyRowJson),
      Right(
        ClusterOverviewRow(cluster, CapabilityState.Available, Section.NotConfigured, Section.NotConfigured)
      )
    )

    val topicsOnly = TopicTotalsDto.of(List(TopicMagnitudeDto(TopicName.unsafe("orders"), 6)), 1L)
    val at = Instant.parse("2026-09-03T10:11:12Z")
    val partialLegacyJson = io.circe.Json
      .obj(
        "cluster" -> cluster.asJson,
        "capability" -> (CapabilityState.Available: CapabilityState).asJson,
        "topics" -> (Section.Ok(topicsOnly, at): Section[TopicTotalsDto]).asJson
      )
      .noSpaces

    assertEquals(
      decode[ClusterOverviewRow](partialLegacyJson),
      Right(
        ClusterOverviewRow(
          cluster,
          CapabilityState.Available,
          Section.Ok(topicsOnly, at),
          Section.NotConfigured
        )
      )
    )
  }
}
