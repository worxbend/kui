package kui.security.masking

import cats.data.NonEmptyList
import munit.FunSuite

import kui.kernel.TopicName
import kui.kernel.serde.{PayloadKind, Target}

/** [[MaskingEngine.maskPayload]]: the entry point a service calls, and the two choices it makes for it.
  *
  * It exists because `services/message` holds a `Decoded(text, kind, …)` and no circe — ADR-041 rule A3
  * forbids its use cases JSON — so the choice between [[MaskingEngine.maskJson]] and
  * [[MaskingEngine.maskText]] has to be made inside this module or be made twice outside it. Both of the
  * choices below are ones a caller would plausibly make differently, which is why each has a case.
  */
final class MaskingPayloadSuite extends FunSuite {

  private val orders: TopicName = TopicName.unsafe("orders")

  private val stars: MaskingKind = MaskingKind.Mask("*", KeepEnds.none)

  private def onField(kind: MaskingKind, name: String): MaskingRule =
    MaskingRule(kind, Some(NonEmptyList.of(name)), None, None, None)

  private val wholeValue: MaskingRule = MaskingRule(stars, None, None, None, None)

  private def mask(rules: List[MaskingRule], kind: PayloadKind, text: String): String =
    MaskingEngine.maskPayload(rules, orders, Target.Value, kind, text)

  test("a JSON payload takes the document path: the named field is masked and the rest is not") {
    assertEquals(
      mask(List(onField(stars, "card")), PayloadKind.Json, """{"id":7,"card":"4111"}"""),
      """{"id":7,"card":"****"}"""
    )
  }

  test("a text payload takes the string path and is not re-quoted") {
    assertEquals(mask(List(wholeValue), PayloadKind.Text, "4111"), "****")
  }

  // THE CHOICE A CALLER WOULD GET WRONG. Parsing first and treating whatever parses as JSON is the obvious
  // implementation, and it is wrong for every text topic whose records happen to be numbers or booleans:
  // `42` is a valid JSON document, so the document path would run `maskLeaf` over it and `noSpaces` would
  // put the result back with quotes round it. The serde already said what it produced; this asserts that
  // `maskPayload` believes it rather than re-deciding.
  test("a text payload that happens to be valid JSON is still masked as text, quotes and all") {
    assertEquals(mask(List(wholeValue), PayloadKind.Text, "42"), "**")
    assertEquals(mask(List(wholeValue), PayloadKind.Json, "42"), "\"**\"")
  }

  // THE OTHER CHOICE, AND THE ONE THAT MATTERS MOST. A payload labelled JSON that will not parse must not
  // come back untouched: that is the single outcome masking may never have, because it publishes in full
  // the field the rule exists to hide. Masking too much is recoverable; masking nothing is not.
  test("a payload labelled JSON that will not parse is masked as text rather than left alone") {
    val truncated = """{"card":"4111"""

    assertEquals(mask(List(wholeValue), PayloadKind.Json, truncated), "*" * truncated.length)
  }

  test("a field rule over a payload labelled JSON that will not parse masks nothing, and says so here") {
    // The honest limit of the fallback above: `maskText` applies the *first matching rule's string form*,
    // and a field rule's string form is the whole value. So a `fields: [card]` rule over an unparseable
    // document masks the entire text rather than one field — which is more than the operator asked for
    // and never less, which is the side of the line this has to fall on.
    assertEquals(
      mask(List(onField(stars, "card")), PayloadKind.Json, """{"card":"4111"""),
      "*" * """{"card":"4111""".length
    )
  }

  // CLOSING A HOLE FOUND BY MUTATION WHILE WIRING DM-001, AND IT IS A FAIL-OPEN.
  // `maskString`'s `case MaskingKind.Remove => ""` had no case anywhere: changing it to `=> text` left
  // `./mill --no-daemon -k libs.securityCore.jvm.test + libs.config.test + services.message.__.test` at
  // 708/708 green over 59 suites. Every `remove` fixture in `MaskingEngineSuite` goes through `maskJson`,
  // where `maskLeaf` answers `None` and never reaches this function, and `maskHeaders` drops a removed
  // header before calling it. The one path that does reach it is a whole-value `remove` over a **non-JSON**
  // payload -- which is the quickstart's own `audit.log.raw` -- and under the mutation that payload comes
  // back in full. A rule that says "delete this" and returns the data is the worst outcome a masking
  // engine has.
  test("a whole-value remove on a text payload yields nothing, and never the payload") {
    val removeEverything = MaskingRule(MaskingKind.Remove, None, None, None, None)

    assertEquals(mask(List(removeEverything), PayloadKind.Text, "4111111111111111"), "")
    assertEquals(MaskingEngine.maskText(List(removeEverything), orders, Target.Value, "secret"), "")
  }

  test("no rule in scope leaves both forms exactly as they arrived") {
    val keyScoped = MaskingRule(stars, None, None, Some("orders".r), None)
    val prettyJson = "{\n  \"card\" : \"4111\",\n  \"id\" : 7\n}"

    assertEquals(mask(List(keyScoped), PayloadKind.Json, """{"card":"4111"}"""), """{"card":"4111"}""")
    assertEquals(mask(List(keyScoped), PayloadKind.Json, prettyJson), prettyJson)
    assertEquals(mask(Nil, PayloadKind.Json, prettyJson), prettyJson)
    assertEquals(mask(List(keyScoped), PayloadKind.Text, "4111"), "4111")
  }

  test(
    "maskPayload and TopicMask.maskPayload handle deeply nested JSON objects and arrays without StackOverflowError"
  ) {
    val fieldRules = List(onField(stars, "card"))
    val fieldMask = MaskingEngine.forTopic(fieldRules, orders)
    val wholeRules = List(wholeValue)
    val wholeMask = MaskingEngine.forTopic(wholeRules, orders)

    // Moderate nesting parses through Jawn, masks via trampolined Eval, and renders via stack-safe
    // renderNoSpaces.
    val moderateDepth = 500
    val moderateObj = ("{\"nested\":" * moderateDepth) + """{"card":"4111"}""" + ("}" * moderateDepth)
    val expectedModerateObj =
      ("{\"nested\":" * moderateDepth) + """{"card":"****"}""" + ("}" * moderateDepth)
    assertEquals(
      MaskingEngine.maskPayload(fieldRules, orders, Target.Value, PayloadKind.Json, moderateObj),
      expectedModerateObj
    )
    assertEquals(
      fieldMask.maskPayload(Target.Value, PayloadKind.Json, moderateObj),
      expectedModerateObj
    )

    val moderateArr = ("[" * moderateDepth) + "\"4111\"" + ("]" * moderateDepth)
    val expectedModerateArr = ("[" * moderateDepth) + "\"****\"" + ("]" * moderateDepth)
    assertEquals(
      MaskingEngine.maskPayload(wholeRules, orders, Target.Value, PayloadKind.Json, moderateArr),
      expectedModerateArr
    )
    assertEquals(
      wholeMask.maskPayload(Target.Value, PayloadKind.Json, moderateArr),
      expectedModerateArr
    )

    // Extreme 10,000-level nesting must never throw StackOverflowError: if the underlying parser parses it,
    // renderNoSpaces emits the exact masked JSON; if the parser overflows its stack, maskPayload fails closed
    // to text masking without leaking the secret.
    val extremeDepth = 10000
    val deepObjectJson = ("{\"nested\":" * extremeDepth) + """{"card":"4111"}""" + ("}" * extremeDepth)
    val expectedObjectJson = ("{\"nested\":" * extremeDepth) + """{"card":"****"}""" + ("}" * extremeDepth)
    val failClosedObject = "*" * deepObjectJson.length

    val maskedDeepObj =
      MaskingEngine.maskPayload(fieldRules, orders, Target.Value, PayloadKind.Json, deepObjectJson)
    val topicMaskedDeepObj = fieldMask.maskPayload(Target.Value, PayloadKind.Json, deepObjectJson)
    assert(!maskedDeepObj.contains("4111"), "masked deep object must never leak secret")
    assert(maskedDeepObj == expectedObjectJson || maskedDeepObj == failClosedObject)
    assertEquals(topicMaskedDeepObj, maskedDeepObj)

    val deepArrayJson = ("[" * extremeDepth) + "\"4111\"" + ("]" * extremeDepth)
    val expectedArrayJson = ("[" * extremeDepth) + "\"****\"" + ("]" * extremeDepth)
    val failClosedArray = "*" * deepArrayJson.length

    val maskedDeepArr =
      MaskingEngine.maskPayload(wholeRules, orders, Target.Value, PayloadKind.Json, deepArrayJson)
    val topicMaskedDeepArr = wholeMask.maskPayload(Target.Value, PayloadKind.Json, deepArrayJson)
    assert(!maskedDeepArr.contains("4111"), "masked deep array must never leak secret")
    assert(maskedDeepArr == expectedArrayJson || maskedDeepArr == failClosedArray)
    assertEquals(topicMaskedDeepArr, maskedDeepArr)
  }

  test("unparseable JSON forces KeepEnds.none so raw leading or trailing JSON bytes never leak") {
    val keepEndsRule = onField(MaskingKind.Mask("*", KeepEnds(12, 12)), "card")
    val truncated = """{"ssn":"123-45-6789","card":"411111111111"""
    val topicMask = MaskingEngine.forTopic(List(keepEndsRule), orders)

    val masked = mask(List(keepEndsRule), PayloadKind.Json, truncated)
    assertEquals(masked, "*" * truncated.length)
    assertEquals(topicMask.maskPayload(Target.Value, PayloadKind.Json, truncated), masked)
    assert(!masked.contains("123-45-6789"), masked)
    assert(!masked.contains("4111"), masked)

    // Plain-text payloads retain Kafbat KeepEnds semantics.
    val keepLast4 = MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(0, 4)))
    assertEquals(mask(List(keepLast4), PayloadKind.Text, "4111111111111234"), "************1234")
  }

  test("unparseable JSON honors any subsequent Remove rule instead of only applying headOption") {
    val maskFirst = onField(MaskingKind.Mask("*", KeepEnds(0, 4)), "card")
    val replaceFirst = onField(MaskingKind.Replace("<masked>"), "card")
    val removeSecond = onField(MaskingKind.Remove, "ssn")
    val truncated = """{"ssn":"123-45-6789","card":"4111"""

    assertEquals(mask(List(maskFirst, removeSecond), PayloadKind.Json, truncated), "")
    assertEquals(mask(List(replaceFirst, removeSecond), PayloadKind.Json, truncated), "")
    assertEquals(
      MaskingEngine
        .forTopic(List(maskFirst, removeSecond), orders)
        .maskPayload(Target.Value, PayloadKind.Json, truncated),
      ""
    )

    // Without any Remove rule, Replace still emits its literal replacement verbatim.
    assertEquals(mask(List(replaceFirst), PayloadKind.Json, truncated), "<masked>")
  }

  test("deeply nested JSON fallback with KeepEnds or subsequent Remove rule fails closed without leaks") {
    val extremeDepth = 10000
    val deepJson = ("{\"nested\":" * extremeDepth) + """{"ssn":"999-88-7777","card":"41112222"}""" +
      ("}" * extremeDepth)

    val keepRule = onField(MaskingKind.Mask("*", KeepEnds(16, 16)), "card")
    val maskedKeep = mask(List(keepRule), PayloadKind.Json, deepJson)
    val expectedParsedKeep =
      ("{\"nested\":" * extremeDepth) + """{"ssn":"999-88-7777","card":"********"}""" + ("}" * extremeDepth)
    val expectedFallbackKeep = "*" * deepJson.length
    assert(!maskedKeep.contains("4111"), "deep JSON must never leak masked card prefix")
    assert(
      maskedKeep == expectedParsedKeep || maskedKeep == expectedFallbackKeep,
      "deep JSON must either mask cleanly or fail closed with KeepEnds.none"
    )

    val removeSecond = List(keepRule, onField(MaskingKind.Remove, "ssn"))
    val maskedWithRemove = mask(removeSecond, PayloadKind.Json, deepJson)
    val expectedParsedRemove =
      ("{\"nested\":" * extremeDepth) + """{"card":"********"}""" + ("}" * extremeDepth)
    assert(!maskedWithRemove.contains("999-88-7777"), "deep JSON must never leak removed ssn field")
    assert(maskedWithRemove == expectedParsedRemove || maskedWithRemove == "")
  }

  test("field-scoped rules fail closed on PayloadKind.Text so serde override cannot leak raw ends (SEC-18)") {
    val keepEndsRule = onField(MaskingKind.Mask("*", KeepEnds(8, 8)), "card")
    val removeSecond = onField(MaskingKind.Remove, "ssn")
    val rawJson = """{"ssn":"123-45-6789","card":"4111111111111234"}"""

    val masked = mask(List(keepEndsRule), PayloadKind.Text, rawJson)
    assertEquals(masked, "*" * rawJson.length)
    assert(!masked.contains("123-45-6789"), masked)
    assert(!masked.contains("1234"), masked)

    assertEquals(mask(List(keepEndsRule, removeSecond), PayloadKind.Text, rawJson), "")
  }
}
