package kui.contracts.consumer

import java.time.Instant

import io.circe.parser.decode
import io.circe.syntax.*
import io.circe.{Codec, DecodingFailure, Json}
import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}
import sttp.tapir.{Codec as TapirCodec, CodecFormat, DecodeResult}

import kui.contracts.KernelDecodeFailure
import kui.contracts.capability.ReasonCode
import kui.contracts.consumer.GroupCodecs.given
import kui.kernel.group.{GroupProtocol, GroupState, LagAnomaly, ResetTarget}
import kui.kernel.{GroupId, TopicName}

/** Wire-contract coverage for every DTO in `kui.contracts.consumer`, [[GroupCodecs]], and [[GroupSortField]].
  */
final class ConsumerFragmentsSuite extends ScalaCheckSuite {

  private val instants: Gen[Instant] =
    Gen.choose(0L, 4102444800000L).map(Instant.ofEpochMilli)

  private val finiteDouble: Gen[Double] =
    Gen.choose(-100000.0d, 100000.0d)

  private val groupIds: Gen[GroupId] =
    Gen.oneOf("orders-consumer", "analytics.v2", "team/payments", "g" * 64).map(GroupId.unsafe)

  private val topicNames: Gen[TopicName] =
    Gen.oneOf("orders", "payments.v2", "events_dlq", "a-1").map(TopicName.unsafe)

  private val reasonCodes: Gen[ReasonCode] = Gen.oneOf(ReasonCode.values.toList)
  private val groupStates: Gen[GroupState] = Gen.oneOf(GroupState.All)
  private val groupProtocols: Gen[GroupProtocol] = Gen.oneOf(GroupProtocol.All)
  private val lagAnomalies: Gen[LagAnomaly] = Gen.oneOf(LagAnomaly.All)
  private val resetTargets: Gen[ResetTarget] = Gen.oneOf(ResetTarget.All)
  private val freshnesses: Gen[AssignmentFreshness] = Gen.oneOf(AssignmentFreshness.All)

  private val incompletes: Gen[IncompleteDto] = for {
    membersKnown <- Arbitrary.arbitrary[Boolean]
    offsetsKnown <- Arbitrary.arbitrary[Boolean]
    endOffsetsKnown <- Arbitrary.arbitrary[Boolean]
    note <- Gen.alphaNumStr
  } yield IncompleteDto(membersKnown, offsetsKnown, endOffsetsKnown, note)

  private val freshnessDtos: Gen[AssignmentFreshnessDto] = for {
    status <- freshnesses
    observedAt <- Gen.option(instants)
  } yield AssignmentFreshnessDto(status, observedAt)

  private val staleDtos: Gen[StaleDto] = for {
    fetchedAt <- instants
    reason <- reasonCodes
  } yield StaleDto(fetchedAt, reason)

  private val groupSummaries: Gen[GroupSummaryDto] = for {
    groupId <- groupIds
    state <- groupStates
    protocol <- groupProtocols
    isSimple <- Arbitrary.arbitrary[Boolean]
    members <- Gen.chooseNum(0, 500)
    topics <- Gen.chooseNum(0, 100)
    partitions <- Gen.chooseNum(0, 5000)
    coordinatorId <- Gen.option(Gen.chooseNum(0, 100))
    coordinatorHost <- Gen.option(Gen.oneOf("broker-1.internal", "10.0.0.1"))
    coordinatorPort <- Gen.option(Gen.chooseNum(1, 65535))
    totalLag <- Gen.option(Gen.chooseNum(0L, 10000000L))
    pace <- Gen.option(finiteDouble)
    excluded <- Gen.chooseNum(0, 100)
    incomplete <- Gen.option(incompletes)
  } yield GroupSummaryDto(
    groupId,
    state,
    protocol,
    isSimple,
    members,
    topics,
    partitions,
    coordinatorId,
    coordinatorHost,
    coordinatorPort,
    totalLag,
    pace,
    excluded,
    incomplete
  )

  private val partitionDtos: Gen[PartitionDto] = for {
    partition <- Gen.chooseNum(0, 1024)
    committed <- Gen.option(Gen.chooseNum(0L, 1000000L))
    begin <- Gen.option(Gen.chooseNum(0L, 1000000L))
    end <- Gen.option(Gen.chooseNum(0L, 1000000L))
    lag <- Gen.option(Gen.chooseNum(0L, 1000000L))
    anomalies <- Gen.chooseNum(0, 3).flatMap(n => Gen.listOfN(n, lagAnomalies))
    memberId <- Gen.option(Gen.alphaNumStr)
    host <- Gen.option(Gen.oneOf("/10.0.0.1", "/127.0.0.1"))
  } yield PartitionDto(partition, committed, begin, end, lag, anomalies, memberId, host)

  private val topicSubscriptions: Gen[TopicSubscriptionDto] = for {
    topic <- topicNames
    lag <- Gen.option(Gen.chooseNum(0L, 1000000L))
    excluded <- Gen.chooseNum(0, 64)
    partitions <- Gen.chooseNum(0, 3).flatMap(n => Gen.listOfN(n, partitionDtos))
  } yield TopicSubscriptionDto(topic, lag, excluded, partitions)

  private val memberDtos: Gen[MemberDto] = for {
    memberId <- Gen.alphaNumStr
    groupInstanceId <- Gen.option(Gen.alphaNumStr)
    clientId <- Gen.alphaNumStr
    host <- Gen.oneOf("/10.0.0.1", "/10.0.0.2")
    partitions <- Gen.chooseNum(0, 4).flatMap(n => Gen.listOfN(n, Gen.oneOf("orders-0", "payments-1")))
    rebalancing <- Arbitrary.arbitrary[Boolean]
  } yield MemberDto(memberId, groupInstanceId, clientId, host, partitions, rebalancing)

  private val topicConsumerRows: Gen[TopicConsumerRowDto] = for {
    group <- groupSummaries
    topicLag <- Gen.option(Gen.chooseNum(0L, 1000000L))
    partitions <- Gen.chooseNum(0, 1024)
    dormant <- Arbitrary.arbitrary[Boolean]
  } yield TopicConsumerRowDto(group, topicLag, partitions, dormant)

  private val topicConsumers: Gen[TopicConsumersDto] =
    Gen.chooseNum(0, 3).flatMap(n => Gen.listOfN(n, topicConsumerRows)).map(TopicConsumersDto(_))

  private def roundTrips[A: Codec](value: A)(using munit.Location, CanEqual[A, A]): Unit =
    assertEquals(decode[A](value.asJson.noSpaces), Right(value))

  // -- ScalaCheck round-trip properties for all 10 ConsumerFragments types --------------------------

  property("IncompleteDto round-trips through JSON") {
    forAll(incompletes)(roundTrips)
  }

  property("AssignmentFreshness round-trips through JSON and wire spelling") {
    forAll(freshnesses) { freshness =>
      roundTrips(freshness)
      assertEquals(AssignmentFreshness.from(freshness.wire), Right(freshness))
    }
  }

  property("AssignmentFreshnessDto round-trips through JSON") {
    forAll(freshnessDtos)(roundTrips)
  }

  property("StaleDto round-trips through JSON") {
    forAll(staleDtos)(roundTrips)
  }

  property("GroupSummaryDto round-trips through JSON") {
    forAll(groupSummaries)(roundTrips)
  }

  property("PartitionDto round-trips through JSON") {
    forAll(partitionDtos)(roundTrips)
  }

  property("TopicSubscriptionDto round-trips through JSON") {
    forAll(topicSubscriptions)(roundTrips)
  }

  property("MemberDto round-trips through JSON") {
    forAll(memberDtos)(roundTrips)
  }

  property("TopicConsumerRowDto round-trips through JSON") {
    forAll(topicConsumerRows)(roundTrips)
  }

  property("TopicConsumersDto round-trips through JSON") {
    forAll(topicConsumers)(roundTrips)
  }

  // -- Missing-required-field negative decode tests and defaulted lists -----------------------------

  test("missing required fields fail decoding rather than silently defaulting") {
    assert(decode[IncompleteDto]("{}").isLeft)
    assert(decode[AssignmentFreshnessDto]("{}").isLeft)
    assert(decode[StaleDto]("{}").isLeft)
    assert(decode[GroupSummaryDto]("{}").isLeft)
    assert(decode[PartitionDto]("{}").isLeft)
    assert(decode[TopicSubscriptionDto]("{}").isLeft)
    assert(decode[MemberDto]("{}").isLeft)
    assert(decode[TopicConsumerRowDto]("{}").isLeft)
    assert(decode[TopicConsumersDto]("{}").isLeft)

    val validIncomplete = IncompleteDto(true, false, true, "describe failed").asJson
    List("membersKnown", "offsetsKnown", "endOffsetsKnown", "note").foreach { field =>
      val without = validIncomplete.mapObject(_.remove(field))
      assert(without.as[IncompleteDto].isLeft, s"expected failure when '$field' is omitted")
    }

    val validSummary = GroupSummaryDto(
      groupId = GroupId.unsafe("orders-cg"),
      state = GroupState.Stable,
      protocol = GroupProtocol.Classic,
      isSimple = false,
      members = 2,
      topics = 1,
      partitions = 3,
      coordinatorId = Some(1),
      coordinatorHost = Some("broker-1"),
      coordinatorPort = Some(9092),
      totalLag = None,
      pace = None,
      excludedPartitions = 1,
      incomplete = None
    ).asJson
    List("groupId", "state", "protocol", "isSimple", "members", "topics", "partitions", "excludedPartitions")
      .foreach { field =>
        val without = validSummary.mapObject(_.remove(field))
        assert(without.as[GroupSummaryDto].isLeft, s"expected failure when '$field' is omitted")
      }

    // Absent totalLag/pace must encode as null, never 0.
    val summaryText = validSummary.noSpaces
    assert(summaryText.contains("\"totalLag\":null"), summaryText)
    assert(summaryText.contains("\"pace\":null"), summaryText)
  }

  test("omitted defaulted list fields decode to Nil when required sibling fields are present") {
    val partitionWithoutAnomalies =
      """{"partition":0,"committed":10,"begin":0,"end":12,"lag":2,"memberId":null,"host":null}"""
    assertEquals(
      decode[PartitionDto](partitionWithoutAnomalies).map(_.anomalies),
      Right(Nil)
    )

    val subWithoutPartitions = """{"topic":"orders","lag":0,"excludedPartitions":0}"""
    assertEquals(
      decode[TopicSubscriptionDto](subWithoutPartitions).map(_.partitions),
      Right(Nil)
    )

    val memberWithoutPartitions =
      """{"memberId":"m1","groupInstanceId":null,"clientId":"c1","host":"/10.0.0.1","rebalancing":false}"""
    assertEquals(
      decode[MemberDto](memberWithoutPartitions).map(_.partitions),
      Right(Nil)
    )
  }

  test("AssignmentFreshness rejects unknown wire strings in both from() and Circe") {
    assert(AssignmentFreshness.from("STALE").isLeft)
    decode[AssignmentFreshness](""""STALE"""") match {
      case Left(_: DecodingFailure) => ()
      case other => fail(s"expected DecodingFailure, got $other")
    }

    val oversized = "f" * 4096
    decode[AssignmentFreshness](Json.fromString(oversized).noSpaces) match {
      case Left(failure: DecodingFailure) =>
        assertEquals(failure.message, s"'${"f" * 128}... (4096 chars)' is not an assignment freshness")
      case other => fail(s"expected DecodingFailure for oversized AssignmentFreshness, got $other")
    }

    val withControls = "STALE\r\n\u001b"
    decode[AssignmentFreshness](Json.fromString(withControls).noSpaces) match {
      case Left(failure: DecodingFailure) =>
        assertEquals(failure.message, "'STALE\\r\\n\\u001b' is not an assignment freshness")
      case other => fail(s"expected DecodingFailure for control-char AssignmentFreshness, got $other")
    }
  }

  // -- GroupCodecs (Circe + Tapir KernelDecodeFailure) & GroupSortField -----------------------------

  property("GroupCodecs round-trip every GroupState, GroupProtocol, ResetTarget, and LagAnomaly") {
    forAll(groupStates, groupProtocols, resetTargets, lagAnomalies) { (state, protocol, target, anomaly) =>
      roundTrips(state)
      roundTrips(protocol)
      roundTrips(target)
      roundTrips(anomaly)

      val stateCodec = summon[TapirCodec[String, GroupState, CodecFormat.TextPlain]]
      assertEquals(stateCodec.decode(stateCodec.encode(state)), DecodeResult.Value(state))

      val protocolCodec = summon[TapirCodec[String, GroupProtocol, CodecFormat.TextPlain]]
      assertEquals(protocolCodec.decode(protocolCodec.encode(protocol)), DecodeResult.Value(protocol))

      val targetCodec = summon[TapirCodec[String, ResetTarget, CodecFormat.TextPlain]]
      assertEquals(targetCodec.decode(targetCodec.encode(target)), DecodeResult.Value(target))

      val anomalyCodec = summon[TapirCodec[String, LagAnomaly, CodecFormat.TextPlain]]
      assertEquals(anomalyCodec.decode(anomalyCodec.encode(anomaly)), DecodeResult.Value(anomaly))
    }
  }

  test("GroupCodecs reject invalid values with DecodingFailure in Circe and KernelDecodeFailure in Tapir") {
    def assertGroupReject[A](
        raw: String,
        expectedField: String
    )(using
        circeCodec: Codec[A],
        tapirCodec: TapirCodec[String, A, CodecFormat.TextPlain]
    ): Unit = {
      decode[A](Json.fromString(raw).noSpaces) match {
        case Left(failure: DecodingFailure) =>
          assert(failure.message.contains(expectedField), failure.message)
        case other =>
          fail(s"expected Circe DecodingFailure naming '$expectedField', got $other")
      }
      tapirCodec.decode(raw) match {
        case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
          assertEquals(original, raw)
          assertEquals(error.fieldName, expectedField)
        case other =>
          fail(s"expected Tapir KernelDecodeFailure($expectedField), got $other")
      }
    }

    assertGroupReject[GroupState]("RUNNING", "state")
    assertGroupReject[GroupProtocol]("NEXT_GEN", "protocol")
    assertGroupReject[ResetTarget]("NOW", "target")
    assertGroupReject[LagAnomaly]("UNKNOWN_ANOMALY", "anomaly")
  }

  test("GroupCodecs Tapir Schema givens list every wire value in their description") {
    import sttp.tapir.Schema

    val stateDesc = summon[Schema[GroupState]].description.getOrElse(fail("missing GroupState description"))
    GroupState.All.foreach(s => assert(stateDesc.contains(s.wire), stateDesc))

    val protocolDesc =
      summon[Schema[GroupProtocol]].description.getOrElse(fail("missing GroupProtocol description"))
    GroupProtocol.All.foreach(p => assert(protocolDesc.contains(p.wire), protocolDesc))

    val resetDesc =
      summon[Schema[ResetTarget]].description.getOrElse(fail("missing ResetTarget description"))
    ResetTarget.All.foreach(r => assert(resetDesc.contains(r.wire), resetDesc))

    val anomalyDesc =
      summon[Schema[LagAnomaly]].description.getOrElse(fail("missing LagAnomaly description"))
    LagAnomaly.All.foreach(a => assert(anomalyDesc.contains(a.wire), anomalyDesc))
  }

  test("GroupSortField round-trips every value, defines Id as Default, and emits KernelDecodeFailure") {
    assertEquals(GroupSortField.Default, GroupSortField.Id)
    assertEquals(GroupSortField.All.map(_.wire), List("id", "members", "topics", "lag", "state"))

    val tapirCodec = summon[TapirCodec[String, GroupSortField, CodecFormat.TextPlain]]
    GroupSortField.All.foreach { field =>
      assertEquals(GroupSortField.from(field.wire), Right(field))
      assertEquals(tapirCodec.encode(field), field.wire)
      assertEquals(tapirCodec.decode(field.wire), DecodeResult.Value(field))
    }

    List("ID", "unknown", "").foreach { bad =>
      GroupSortField.from(bad) match {
        case Left(err) => assertEquals(err.fieldName, "sort")
        case Right(v) => fail(s"expected Left for '$bad', got $v")
      }
      tapirCodec.decode(bad) match {
        case DecodeResult.Error(original, KernelDecodeFailure(error)) =>
          assertEquals(original, bad)
          assertEquals(error.fieldName, "sort")
        case other => fail(s"expected KernelDecodeFailure(sort) for '$bad', got $other")
      }
    }
  }
}
