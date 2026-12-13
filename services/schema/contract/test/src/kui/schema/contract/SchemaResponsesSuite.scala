package kui.schema.contract

import scala.io.Source
import scala.util.Using

import io.circe.Json
import io.circe.parser.parse
import io.circe.syntax.*
import munit.FunSuite

import kui.schema.contract.dto.*

/** Codec round-trips, absent-field defaults, explicit `null` serialization, and golden-document parity for
  * every DTO in `SchemaDtos.scala` not already covered by `SchemaRequestDtosSuite`.
  */
final class SchemaResponsesSuite extends FunSuite {

  import SchemaDocuments.*

  private def golden(name: String): String =
    Using
      .resource(Option(getClass.getResourceAsStream(s"/golden/$name")).getOrElse {
        fail(s"golden/$name is missing from the test resources")
      })(stream => Source.fromInputStream(stream, "UTF-8").mkString)
      .stripLineEnd

  private def assertGolden(name: String, encoded: Json): Unit =
    assertNoDiff(
      encoded.spaces2,
      parse(golden(name)).fold(failure => fail(s"$name is not JSON: ${failure.message}"), _.spaces2)
    )

  all.foreach { (name, document) =>
    test(s"$name is exactly what the encoder rendered") {
      assertGolden(name, document)
    }
  }

  test("SchemaReferenceDto round-trips and requires all three fields") {
    val encoded = reference.asJson
    assertEquals(encoded.as[SchemaReferenceDto], Right(reference))
    assert(parse("""{"subject":"address-value","version":2}""").flatMap(_.as[SchemaReferenceDto]).isLeft)
    assert(parse("""{"name":"Address","version":2}""").flatMap(_.as[SchemaReferenceDto]).isLeft)
    assert(parse("""{"name":"Address","subject":"address-value"}""").flatMap(_.as[SchemaReferenceDto]).isLeft)
  }

  test("SubjectVersionsDto round-trips, defaults absent versions to Nil, and refuses absent subject") {
    assertGolden("subject-versions.json", subjectVersions.asJson)
    assertEquals(subjectVersions.asJson.as[SubjectVersionsDto], Right(subjectVersions))

    assertEquals(
      parse("""{"subject":"orders-value"}""").flatMap(_.as[SubjectVersionsDto]),
      Right(SubjectVersionsDto(ordersSubject, Nil))
    )
    assert(parse("""{"versions":[1,2]}""").flatMap(_.as[SubjectVersionsDto]).isLeft)
  }

  test("SubjectSummaryDto round-trips enriched and unenriched rows with explicit nulls and absent defaults") {
    assertGolden("subject-summary-enriched.json", subjectSummaryEnriched.asJson)
    assertEquals(subjectSummaryEnriched.asJson.as[SubjectSummaryDto], Right(subjectSummaryEnriched))

    val unenrichedJson = subjectSummaryUnenriched.asJson
    assertGolden("subject-summary-unenriched.json", unenrichedJson)
    assertEquals(unenrichedJson.as[SubjectSummaryDto], Right(subjectSummaryUnenriched))
    assertEquals(unenrichedJson.hcursor.downField("format").focus, Some(Json.Null))
    assertEquals(unenrichedJson.hcursor.downField("versionCount").focus, Some(Json.Null))
    assertEquals(unenrichedJson.hcursor.downField("compatibility").focus, Some(Json.Null))

    assertEquals(
      parse("""{"subject":"orders-value"}""").flatMap(_.as[SubjectSummaryDto]),
      Right(subjectSummaryUnenriched)
    )
    assert(parse("""{"format":"AVRO"}""").flatMap(_.as[SubjectSummaryDto]).isLeft)
  }

  test("SchemaDto round-trips, defaults absent references to Nil, and refuses missing required fields") {
    assertGolden("schema-version.json", schemaVersion.asJson)
    assertEquals(schemaVersion.asJson.as[SchemaDto], Right(schemaVersion))

    val withoutReferences =
      """{"subject":"orders-value","version":1,"id":7,"schemaType":"PROTOBUF","definition":"syntax = \"proto3\";"}"""
    assertEquals(
      parse(withoutReferences).flatMap(_.as[SchemaDto]),
      Right(SchemaDto(ordersSubject, 1, 7, "PROTOBUF", """syntax = "proto3";""", Nil))
    )

    assert(
      parse("""{"subject":"orders-value","version":1,"id":7,"schemaType":"AVRO"}""")
        .flatMap(_.as[SchemaDto])
        .isLeft
    )
  }

  test(
    "CompatibilityDto round-trips, defaults absent inheritedFromGlobal to false, and refuses absent level"
  ) {
    assertGolden("compatibility.json", compatibility.asJson)
    assertEquals(compatibility.asJson.as[CompatibilityDto], Right(compatibility))

    assertEquals(
      parse("""{"level":"BACKWARD"}""").flatMap(_.as[CompatibilityDto]),
      Right(CompatibilityDto("BACKWARD", inheritedFromGlobal = false))
    )
    assert(parse("""{"inheritedFromGlobal":true}""").flatMap(_.as[CompatibilityDto]).isLeft)
  }

  test("SetCompatibilityRequest round-trips and refuses absent level") {
    assertGolden("set-compatibility-request.json", setCompatibilityRequest.asJson)
    assertEquals(setCompatibilityRequest.asJson.as[SetCompatibilityRequest], Right(setCompatibilityRequest))
    assert(parse("""{}""").flatMap(_.as[SetCompatibilityRequest]).isLeft)
  }

  test("RegisteredVersionDto round-trips known and unknown versions with explicit null and absent default") {
    assertGolden("registered-version.json", registeredVersion.asJson)
    assertEquals(registeredVersion.asJson.as[RegisteredVersionDto], Right(registeredVersion))

    val unknownJson = registeredVersionUnknown.asJson
    assertGolden("registered-version-unknown.json", unknownJson)
    assertEquals(unknownJson.as[RegisteredVersionDto], Right(registeredVersionUnknown))
    assertEquals(unknownJson.hcursor.downField("version").focus, Some(Json.Null))

    assertEquals(
      parse("""{"subject":"orders-value","id":42}""").flatMap(_.as[RegisteredVersionDto]),
      Right(registeredVersionUnknown)
    )
    assert(parse("""{"subject":"orders-value","version":4}""").flatMap(_.as[RegisteredVersionDto]).isLeft)
  }

  test("CompatibilityCheckDto round-trips, defaults absent messages to Nil, and refuses absent compatible") {
    assertGolden("compatibility-check-compatible.json", compatibilityCheckCompatible.asJson)
    assertEquals(
      compatibilityCheckCompatible.asJson.as[CompatibilityCheckDto],
      Right(compatibilityCheckCompatible)
    )

    assertGolden("compatibility-check-incompatible.json", compatibilityCheckIncompatible.asJson)
    assertEquals(
      compatibilityCheckIncompatible.asJson.as[CompatibilityCheckDto],
      Right(compatibilityCheckIncompatible)
    )

    assertEquals(
      parse("""{"compatible":false}""").flatMap(_.as[CompatibilityCheckDto]),
      Right(CompatibilityCheckDto(compatible = false, messages = Nil))
    )
    assert(parse("""{"messages":["incompatible"]}""").flatMap(_.as[CompatibilityCheckDto]).isLeft)
  }
}
