package kui.cluster.contract

import io.circe.parser.parse
import io.circe.syntax.*
import munit.FunSuite
import sttp.tapir.Schema

import kui.cluster.contract.dto.{MessageBrowserSettingsDto, UiAppearanceDto}

/** Codec round-trips, wire field names, and malformed-input rejections for UI settings DTOs. */
final class UiSettingsDtosSuite extends FunSuite {

  test("uiAppearanceDtoRoundTripsWithExactWireFields") {
    val dto = UiAppearanceDto(theme = "dark", accent = "teal", density = "compact")
    val encoded = dto.asJson

    assertEquals(encoded.asObject.map(_.keys.toList), Some(List("theme", "accent", "density")))
    assertEquals(encoded.noSpaces, """{"theme":"dark","accent":"teal","density":"compact"}""")
    assertEquals(encoded.as[UiAppearanceDto], Right(dto))
  }

  test("uiAppearanceDtoRejectsMissingOrWronglyTypedFields") {
    val invalidPayloads = List(
      """{}""",
      """{"accent":"blue","density":"comfortable"}""",
      """{"theme":"auto","density":"comfortable"}""",
      """{"theme":"auto","accent":"blue"}""",
      """{"theme":1,"accent":"blue","density":"comfortable"}""",
      """{"theme":"auto","accent":null,"density":"comfortable"}""",
      """{"theme":"auto","accent":"blue","density":true}"""
    )

    invalidPayloads.foreach { raw =>
      val decoded = parse(raw).flatMap(_.as[UiAppearanceDto])
      assert(decoded.isLeft, s"expected decode failure for $raw, got $decoded")
    }
  }

  test("messageBrowserSettingsDtoRoundTripsWithExactWireFields") {
    val dto = MessageBrowserSettingsDto(pageSize = 250, mode = "infinite")
    val encoded = dto.asJson

    assertEquals(encoded.asObject.map(_.keys.toList), Some(List("pageSize", "mode")))
    assertEquals(encoded.noSpaces, """{"pageSize":250,"mode":"infinite"}""")
    assertEquals(encoded.as[MessageBrowserSettingsDto], Right(dto))
  }

  test("messageBrowserSettingsDtoRejectsMissingOrWronglyTypedFields") {
    val invalidPayloads = List(
      """{}""",
      """{"mode":"pages"}""",
      """{"pageSize":100}""",
      """{"pageSize":"not-a-number","mode":"pages"}""",
      """{"pageSize":true,"mode":"pages"}""",
      """{"pageSize":12.5,"mode":"pages"}""",
      """{"pageSize":null,"mode":"pages"}""",
      """{"pageSize":100,"mode":42}""",
      """{"pageSize":100,"mode":null}"""
    )

    invalidPayloads.foreach { raw =>
      val decoded = parse(raw).flatMap(_.as[MessageBrowserSettingsDto])
      assert(decoded.isLeft, s"expected decode failure for $raw, got $decoded")
    }
  }

  test("schemasCarryDescriptions") {
    assert(summon[Schema[UiAppearanceDto]].description.exists(_.nonEmpty))
    assert(summon[Schema[MessageBrowserSettingsDto]].description.exists(_.nonEmpty))
  }
}
