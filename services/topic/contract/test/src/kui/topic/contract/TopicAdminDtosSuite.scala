package kui.topic.contract

import java.time.Instant

import scala.collection.immutable.{ListMap, TreeMap}

import io.circe.parser.parse
import io.circe.syntax.*
import io.circe.{Decoder, Encoder, Json}
import munit.FunSuite
import sttp.tapir.{Schema as TapirSchema, SchemaType}

import kui.kernel.{ClusterId, TopicName}
import kui.topic.contract.dto.*

/** The topic administration DTOs: that each codec round-trips, that the defaulted request fields really are
  * defaulted, and that the published Tapir schema describes exactly the fields the codec reads and writes.
  *
  * The schema half is the one that drifts silently. A field the encoder writes and the schema omits never
  * reaches the generated client's types; a field the decoder defaults and the schema marks required makes a
  * generated client refuse a body this server accepts.
  */
final class TopicAdminDtosSuite extends FunSuite {

  private val at = Instant.parse("2026-09-03T10:11:12Z")
  private val orders = TopicName.unsafe("orders")

  private def roundTrips[A: {Encoder, Decoder}](value: A): Unit =
    assertEquals(value.asJson.as[A], Right(value))

  private val partitionPlan = PartitionPlanDto(
    topic = orders,
    current = 3,
    target = 6,
    warnings = List(PlanWarningDto("key_routing_changes", "Keyed records will land on different partitions")),
    token = Some("signed-token"),
    expiresAt = Some(at.plusSeconds(300L)),
    computedAt = at
  )

  // ------------------------------------------------------------------------------------------ round trips

  test("every admin DTO round-trips through its codec") {
    roundTrips(CreateTopicRequest(orders, Some(6), None, Map("retention.ms" -> "1000")))
    roundTrips(CreatedTopicDto(ClusterId.unsafe("local"), orders, Some(6), Some(3)))
    roundTrips(UpdateTopicConfigRequest(Map("retention.ms" -> "1000"), List("cleanup.policy")))
    roundTrips(PartitionIncreaseRequest(12))
    roundTrips(PlanWarningDto("code", "message"))
    roundTrips(partitionPlan)
    roundTrips(partitionPlan.copy(token = None, expiresAt = None, warnings = Nil))
    roundTrips(
      DeletionPlanDto(orders, 6, Some(42L), None, Nil, Some("signed-token"), Some(at), at)
    )
    roundTrips(ConfirmRequest("signed-token"))
  }

  test("an absent config, set or remove decodes as empty") {
    assertEquals(
      parse("""{"name":"orders","partitions":null,"replicationFactor":null}""")
        .flatMap(_.as[CreateTopicRequest]),
      Right(CreateTopicRequest(orders, None, None, Map.empty))
    )
    assertEquals(
      parse("{}").flatMap(_.as[UpdateTopicConfigRequest]),
      Right(UpdateTopicConfigRequest(Map.empty, Nil))
    )
  }

  test("CreateTopicRequest and UpdateTopicConfigRequest encode 5+ entry Maps in canonical sorted key order") {
    val entries = List(
      "segment.ms" -> "86400000",
      "cleanup.policy" -> "compact",
      "retention.ms" -> "604800000",
      "min.insync.replicas" -> "2",
      "compression.type" -> "zstd",
      "max.message.bytes" -> "2097152"
    )
    val expectedKeys = entries.map(_._1).sorted

    val maps: List[Map[String, String]] = List(
      entries.toMap,
      TreeMap.from(entries),
      ListMap.from(entries),
      ListMap.from(entries.reverse)
    )

    val createEncoded = maps.map(cfg => CreateTopicRequest(orders, Some(6), Some(3), cfg).asJson)
    val createWire = createEncoded.map(_.noSpaces)
    assertEquals(
      createWire.distinct.size,
      1,
      s"CreateTopicRequest encoding depended on Map order: $createWire"
    )
    assertEquals(
      createEncoded.head.hcursor.downField("config").focus.flatMap(_.asObject).map(_.keys.toList),
      Some(expectedKeys)
    )
    createEncoded.foreach(json =>
      assertEquals(
        json.as[CreateTopicRequest],
        Right(CreateTopicRequest(orders, Some(6), Some(3), entries.toMap))
      )
    )

    val updateEncoded = maps.map(set => UpdateTopicConfigRequest(set, List("delete.retention.ms")).asJson)
    val updateWire = updateEncoded.map(_.noSpaces)
    assertEquals(
      updateWire.distinct.size,
      1,
      s"UpdateTopicConfigRequest encoding depended on Map order: $updateWire"
    )
    assertEquals(
      updateEncoded.head.hcursor.downField("set").focus.flatMap(_.asObject).map(_.keys.toList),
      Some(expectedKeys)
    )
    updateEncoded.foreach(json =>
      assertEquals(
        json.as[UpdateTopicConfigRequest],
        Right(UpdateTopicConfigRequest(entries.toMap, List("delete.retention.ms")))
      )
    )
  }

  test("a partition plan writes the partitions it adds, derived from the two counts") {
    val json = partitionPlan.asJson

    assertEquals(json.hcursor.get[Int]("added"), Right(3))
    // And it is not read back: `added` is derived, so a document whose `added` disagrees still decodes to
    // the plan its two counts describe.
    val tampered = json.deepMerge(Json.obj("added" -> Json.fromInt(99)))
    assertEquals(tampered.as[PartitionPlanDto].map(_.added), Right(3))
  }

  // ------------------------------------------------------------------------------------- schema alignment

  test("the partition plan schema publishes added, and requires it") {
    assertEquals(fieldIsOptional[PartitionPlanDto]("added"), false)
    assertEquals(fieldValue[PartitionPlanDto]("added", partitionPlan), Some(3))
  }

  test("the request fields the codec defaults are optional in the schema") {
    assertEquals(fieldIsOptional[CreateTopicRequest]("config"), true)
    assertEquals(fieldIsOptional[UpdateTopicConfigRequest]("set"), true)
    assertEquals(fieldIsOptional[UpdateTopicConfigRequest]("remove"), true)
    // And the field the codec does not default stays required, so "optional" is a decision per field.
    assertEquals(fieldIsOptional[CreateTopicRequest]("name"), false)
  }

  test("every field each DTO writes is a field its schema describes") {
    assertFieldsAlign(CreateTopicRequest(orders, Some(6), None, Map.empty))
    assertFieldsAlign(CreatedTopicDto(ClusterId.unsafe("local"), orders, Some(6), Some(3)))
    assertFieldsAlign(UpdateTopicConfigRequest(Map.empty, Nil))
    assertFieldsAlign(PartitionIncreaseRequest(12))
    assertFieldsAlign(PlanWarningDto("code", "message"))
    assertFieldsAlign(partitionPlan)
    assertFieldsAlign(DeletionPlanDto(orders, 6, Some(42L), None, Nil, None, None, at))
    assertFieldsAlign(ConfirmRequest("signed-token"))
  }

  // ------------------------------------------------------------------------------------- secret redaction

  test("admin request and plan DTOs redact config values and signed confirmation tokens in toString") {
    val secretValue = "SENTINEL-topic-config-secret"
    val signedToken = "SENTINEL-signed-plan-token.hmac"

    val createReq = CreateTopicRequest(
      orders,
      Some(6),
      Some(3),
      Map("ssl.key.password" -> secretValue, "cleanup.policy" -> "compact")
    )
    val createRendered = createReq.toString
    assert(!createRendered.contains(secretValue), createRendered)
    assert(!createRendered.contains("compact"), createRendered)
    assert(createRendered.contains("Map(cleanup.policy=***, ssl.key.password=***)"), createRendered)

    val updateReq = UpdateTopicConfigRequest(
      set = Map("ssl.key.password" -> secretValue, "retention.ms" -> "60000"),
      remove = List("cleanup.policy")
    )
    val updateRendered = updateReq.toString
    assert(!updateRendered.contains(secretValue), updateRendered)
    assert(!updateRendered.contains("60000"), updateRendered)
    assert(updateRendered.contains("Map(retention.ms=***, ssl.key.password=***)"), updateRendered)
    assert(updateRendered.contains("List(cleanup.policy)"), updateRendered)

    val partitionWithToken = partitionPlan.copy(token = Some(signedToken))
    assert(!partitionWithToken.toString.contains(signedToken), partitionWithToken.toString)
    assert(partitionWithToken.toString.contains("Some(***)"), partitionWithToken.toString)
    assert(
      partitionPlan.copy(token = None).toString.contains(",None,"),
      partitionPlan.copy(token = None).toString
    )

    val deletionWithToken =
      DeletionPlanDto(orders, 6, Some(42L), Some(true), Nil, Some(signedToken), Some(at), at)
    assert(!deletionWithToken.toString.contains(signedToken), deletionWithToken.toString)
    assert(deletionWithToken.toString.contains("Some(***)"), deletionWithToken.toString)
    assert(
      deletionWithToken.copy(token = None).toString.contains(",None,"),
      deletionWithToken.copy(token = None).toString
    )

    val confirm = ConfirmRequest(signedToken)
    assertEquals(confirm.toString, "ConfirmRequest(***)")
    assert(!confirm.toString.contains(signedToken), confirm.toString)
  }

  private def assertFieldsAlign[A: Encoder](value: A)(using schema: TapirSchema[A]): Unit = {
    val written = value.asJson.asObject.map(_.keys.toSet).getOrElse(fail("expected a JSON object"))
    assertEquals(schemaFields[A].toSet, written)
  }

  private def productOf[A](using schema: TapirSchema[A]): SchemaType.SProduct[A] =
    schema.schemaType match {
      case product: SchemaType.SProduct[A] @unchecked => product
      case other => fail(s"expected a product schema, got $other")
    }

  private def schemaFields[A: TapirSchema]: List[String] = productOf[A].fields.map(_.name.name)

  /** Whether the derived document marks this field optional — the property `required` is rendered from. */
  private def fieldIsOptional[A: TapirSchema](name: String): Boolean =
    productOf[A].fields
      .find(_.name.name == name)
      .map(_.schema.isOptional)
      .getOrElse(fail(s"$name is not a field of this schema"))

  private def fieldValue[A: TapirSchema](name: String, value: A): Option[Any] =
    productOf[A].fields
      .find(_.name.name == name)
      .flatMap(_.get(value))
}
