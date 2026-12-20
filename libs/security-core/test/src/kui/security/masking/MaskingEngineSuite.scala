package kui.security.masking

import cats.data.NonEmptyList
import io.circe.{parser, Json}
import munit.ScalaCheckSuite
import org.scalacheck.Prop.{forAll, propBoolean}
import org.scalacheck.{Arbitrary, Gen}

import kui.kernel.TopicName
import kui.kernel.serde.Target

/** DM-001: what an operator writes, and what the reader of a record then sees.
  *
  * `ScalaCheckSuite` directly rather than `libs/testkit`'s `KuiSuite`: `libs/testkit` depends on
  * `libs/security-core`, so this module cannot depend on it without a cycle.
  */
final class MaskingEngineSuite extends ScalaCheckSuite {

  private val topic: TopicName = TopicName.unsafe("orders")

  private def json(text: String): Json =
    parser.parse(text).fold(error => fail(s"the fixture is not JSON: $error"), identity)

  private def maskValue(rules: List[MaskingRule], document: String): String =
    MaskingEngine.maskJson(rules, topic, Target.Value, json(document)).noSpaces

  private val stars: MaskingKind = MaskingKind.Mask("*", KeepEnds.none)

  private def onField(kind: MaskingKind, name: String): MaskingRule =
    MaskingRule(kind, Some(NonEmptyList.of(name)), None, None, None)

  private def onPattern(kind: MaskingKind, pattern: String): MaskingRule =
    MaskingRule(kind, None, Some(pattern.r), None, None)

  // ---------------------------------------------------------------- the rule table

  test("remove deletes the key from a flat object") {
    assertEquals(
      maskValue(List(onField(MaskingKind.Remove, "secret")), """{"a":1,"secret":"x"}"""),
      """{"a":1}"""
    )
  }

  test("remove reaches into a nested object") {
    assertEquals(
      maskValue(List(onField(MaskingKind.Remove, "secret")), """{"outer":{"secret":"x","b":2}}"""),
      """{"outer":{"b":2}}"""
    )
  }

  test("remove drops the matching key from every element of an array of objects") {
    assertEquals(
      maskValue(
        List(onField(MaskingKind.Remove, "secret")),
        """{"rows":[{"secret":1},{"secret":2,"a":3}]}"""
      ),
      """{"rows":[{},{"a":3}]}"""
    )
  }

  test("mask replaces every character") {
    assertEquals(maskValue(List(onField(stars, "pin")), """{"pin":"1234"}"""), """{"pin":"****"}""")
  }

  test("replace substitutes the literal and makes the value a string") {
    assertEquals(
      maskValue(List(onField(MaskingKind.Replace("REDACTED"), "n")), """{"n":42}"""),
      """{"n":"REDACTED"}"""
    )
  }

  test("keep, from Kouncil: a card number showing its last four digits") {
    assertEquals(
      MaskingEngine.maskText(
        List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(0, 4)))),
        topic,
        Target.Value,
        "4111111111111111"
      ),
      "************1111"
    )
  }

  test("keep at both ends") {
    assertEquals(
      MaskingEngine
        .maskText(
          List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(2, 2)))),
          topic,
          Target.Value,
          "abcdefgh"
        ),
      "ab****gh"
    )
  }

  test("the replacement characters cycle, one per input character") {
    assertEquals(
      MaskingEngine
        .maskText(
          List(MaskingRule.everything(MaskingKind.Mask("xy", KeepEnds.none))),
          topic,
          Target.Value,
          "abcde"
        ),
      "xyxyx"
    )
  }

  test("keeping more than there is masks everything rather than silently doing nothing") {
    // A rule that quietly returns the input is worse than one that masks more than its author intended: the
    // first looks like it is working.
    //
    // THIS CASE CARRIED THAT SENTENCE OVER THE OPPOSITE ASSERTION FOR NINE WAVES. It expected `"abc"` --
    // the input, in full, from a rule written to hide it -- so the name described the promise and the
    // assertion pinned the bug. `maskKeepingEnds` now masks the whole value when the kept ends leave
    // nothing to mask, and this is what the name always said.
    assertEquals(
      MaskingEngine
        .maskText(
          List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(10, 10)))),
          topic,
          Target.Value,
          "abc"
        ),
      "***"
    )
  }

  test("two legal ends that overlap do not hand back the card number they were written to hide") {
    // W9-06/F4, closed at the engine. `MaskingConfig.MaxKeep` is 20 and was enforced per end, so
    // `keep: {prefix: 20, suffix: 20}` was a rule that loaded, read correctly to its author and returned a
    // sixteen-digit card number untouched -- measured in wave 9 against this function. The loader now
    // refuses that pair as well, and this is the half of the repair that does not depend on a loader:
    // `KeepEnds` is a plain pair of `Int`s and any caller can build one.
    assertEquals(
      MaskingEngine
        .maskText(
          List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(20, 20)))),
          topic,
          Target.Value,
          "4111111111111111"
        ),
      "*" * 16
    )
  }

  test("a mask whose ends leave nothing to mask still cycles the operator's own characters") {
    // The whole-value branch is a second place that writes replacement characters, so it is a second place
    // that can forget whose they are: `maskingCharsReplacement: "#"` has to survive it. Without a case
    // here the branch could quietly hard-code an asterisk and only a deployment would notice.
    assertEquals(
      MaskingEngine
        .maskText(
          List(MaskingRule.everything(MaskingKind.Mask("#", KeepEnds(9, 9)))),
          topic,
          Target.Value,
          "4242"
        ),
      "####"
    )
  }

  // ---------------------------------------------------------------- order and composition

  test("all matching rules apply to JSON, in configuration order") {
    val rules = List(
      onField(MaskingKind.Replace("first"), "f"),
      onField(MaskingKind.Mask("#", KeepEnds.none), "f")
    )
    assertEquals(maskValue(rules, """{"f":"original"}"""), """{"f":"#####"}""")
  }

  test("the configured order is the order applied, not the other way round") {
    val reversed = List(
      onField(MaskingKind.Mask("#", KeepEnds.none), "f"),
      onField(MaskingKind.Replace("first"), "f")
    )
    assertEquals(maskValue(reversed, """{"f":"original"}"""), """{"f":"first"}""")
  }

  test("only the first matching rule applies to a non-JSON value") {
    // There is no meaningful composition of "remove" and "keep the last four" over text with no structure,
    // and sequencing them produces results nobody can predict from reading the configuration.
    val rules = List(
      MaskingRule.everything(MaskingKind.Replace("FIRST")),
      MaskingRule.everything(MaskingKind.Replace("SECOND"))
    )
    assertEquals(MaskingEngine.maskText(rules, topic, Target.Value, "anything"), "FIRST")
  }

  // ---------------------------------------------------------------- scoping

  test("fields match at any depth, and only by exact name") {
    assertEquals(
      maskValue(List(onField(stars, "pin")), """{"a":{"b":{"pin":"12"}},"pinCode":"34"}"""),
      """{"a":{"b":{"pin":"**"}},"pinCode":"34"}"""
    )
  }

  test("a pattern rule uses the regex, not a substring test") {
    // `.*Number` must not match `numberOfItems`, and a substring test would.
    val rules = List(onPattern(stars, ".*Number"))
    assertEquals(
      maskValue(rules, """{"cardNumber":"41","numberOfItems":"7"}"""),
      """{"cardNumber":"**","numberOfItems":"7"}"""
    )
  }

  test("a rule with neither fields nor a pattern masks the whole value") {
    assertEquals(
      maskValue(List(MaskingRule.everything(MaskingKind.Replace("GONE"))), """{"a":1}"""),
      """"GONE""""
    )
  }

  test("a topic pattern scopes a rule to the topics it names") {
    val rule = MaskingRule(stars, Some(NonEmptyList.of("pin")), None, None, Some("payments.*".r))
    assertEquals(maskValue(List(rule), """{"pin":"12"}"""), """{"pin":"12"}""")
    assertEquals(
      MaskingEngine
        .maskJson(List(rule), TopicName.unsafe("payments-v2"), Target.Value, json("""{"pin":"12"}"""))
        .noSpaces,
      """{"pin":"**"}"""
    )
  }

  test("a key-scoped rule does not touch the value, and the other way round") {
    val keyOnly = MaskingRule(stars, Some(NonEmptyList.of("pin")), None, Some("orders".r), None)
    assertEquals(maskValue(List(keyOnly), """{"pin":"12"}"""), """{"pin":"12"}""")
    assertEquals(
      MaskingEngine.maskJson(List(keyOnly), topic, Target.Key, json("""{"pin":"12"}""")).noSpaces,
      """{"pin":"**"}"""
    )
  }

  // ---------------------------------------------------------------- the fast path

  test("applies is false when no rule can match, and the fast path agrees with the slow one") {
    val elsewhere = MaskingRule(stars, Some(NonEmptyList.of("pin")), None, None, Some("payments.*".r))
    assertEquals(MaskingEngine.applies(Nil, topic, Target.Value), false)
    assertEquals(MaskingEngine.applies(List(elsewhere), topic, Target.Value), false)
    assertEquals(MaskingEngine.applies(List(onField(stars, "pin")), topic, Target.Value), true)
  }

  property("when applies is false the document comes back untouched") {
    forAll(Gen.oneOf("""{"a":1}""", """{"pin":"12"}""", """[1,2,3]""")) { document =>
      val elsewhere = MaskingRule(stars, Some(NonEmptyList.of("pin")), None, None, Some("payments.*".r))
      val rules = List(elsewhere)
      !MaskingEngine.applies(rules, topic, Target.Value) ==> (maskValue(rules, document) == json(
        document
      ).noSpaces)
    }
  }

  // ---------------------------------------------------------------- headers

  test("header values are masked by name, and remove drops the header") {
    val headers = Map("authorization" -> "Bearer abc", "trace-id" -> "xyz")
    assertEquals(
      MaskingEngine.maskHeaders(List(onField(stars, "authorization")), topic, headers),
      Map("authorization" -> "**********", "trace-id" -> "xyz")
    )
    assertEquals(
      MaskingEngine.maskHeaders(List(onField(MaskingKind.Remove, "authorization")), topic, headers),
      Map("trace-id" -> "xyz")
    )
  }

  test("headers are untouched when no rule names them") {
    val headers = Map("trace-id" -> "xyz")
    assertEquals(MaskingEngine.maskHeaders(List(onField(stars, "pin")), topic, headers), headers)
    assertEquals(MaskingEngine.maskHeaders(Nil, topic, headers), headers)
  }

  test("maskHeaders chains multiple matching value rules, drops on Remove, and ignores key-only rules") {
    val headers = Map(
      "authorization" -> "Bearer secret-token",
      "x-token" -> "12345678",
      "x-drop" -> "bye",
      "trace-id" -> "keep"
    )
    val keyOnly = MaskingRule(
      MaskingKind.Replace("WRONG"),
      Some(NonEmptyList.of("trace-id", "authorization")),
      None,
      Some("orders".r),
      None
    )
    val rules = List(
      keyOnly,
      onField(MaskingKind.Replace("abcdef"), "authorization"),
      onField(MaskingKind.Mask("*", KeepEnds(0, 2)), "authorization"),
      onField(MaskingKind.Mask("#", KeepEnds(0, 2)), "x-token"),
      onField(MaskingKind.Remove, "x-drop"),
      onField(MaskingKind.Replace("SHOULD-NOT-RESURRECT"), "x-drop")
    )

    assertEquals(
      MaskingEngine.maskHeaders(rules, topic, headers),
      Map(
        "authorization" -> "****ef",
        "x-token" -> "######78",
        "trace-id" -> "keep"
      )
    )
  }

  test("whole-value JSON Remove collapses any JSON value to Json.Null") {
    val removeAll = List(MaskingRule.everything(MaskingKind.Remove))
    List("""{"a":1}""", """[1,2,3]""", """"secret"""", "42", "true", "null").foreach { raw =>
      assertEquals(
        MaskingEngine.maskJson(removeAll, topic, Target.Value, json(raw)),
        Json.Null,
        clue = raw
      )
    }
  }

  test("nested object and array Mask rules preserve Json.Null leaves while masking scalars") {
    val doc = json("""{"profile":{"name":"alice","age":30,"active":true,"note":null,"tags":["x",null,9]}}""")

    // Matched field whose value is a nested object containing arrays and nulls
    val fieldMasked = MaskingEngine.maskJson(List(onField(stars, "profile")), topic, Target.Value, doc)
    assertEquals(
      fieldMasked,
      json("""{"profile":{"name":"*****","age":"**","active":"****","note":null,"tags":["*",null,"*"]}}""")
    )

    // Whole-value Mask preserves Json.Null everywhere
    val wholeMasked = MaskingEngine.maskJson(
      List(MaskingRule.everything(stars)),
      topic,
      Target.Value,
      doc
    )
    assertEquals(wholeMasked, fieldMasked)
  }

  // ---------------------------------------------------------------- the properties that matter

  private val leafLengths: Json => List[Int] = json =>
    json.fold(
      jsonNull = Nil,
      jsonBoolean = flag => List(flag.toString.length),
      jsonNumber = number => List(number.toString.length),
      jsonString = text => List(text.length),
      jsonArray = values => values.toList.flatMap(v => leafLengths(v)),
      jsonObject = obj => obj.values.toList.flatMap(v => leafLengths(v))
    )

  private val jsonLeaf: Gen[Json] = Gen.oneOf(
    Gen.const(Json.Null),
    Arbitrary.arbitrary[Boolean].map(Json.fromBoolean),
    Gen.chooseNum(-100000, 100000).map(Json.fromInt),
    Gen.alphaNumStr.map(s => Json.fromString(s.take(12))),
    Gen.const(Json.fromString("🎉🎉🎉"))
  )

  private val fieldNameGen: Gen[String] =
    Gen.frequency(3 -> Gen.const("pin"), 1 -> Gen.const("secret"), 2 -> Gen.oneOf("a", "b", "rows", "other"))

  private def recursiveJson(maxDepth: Int): Gen[Json] =
    if maxDepth <= 0 then jsonLeaf
    else
      Gen.frequency(
        3 -> jsonLeaf,
        2 -> Gen
          .chooseNum(0, 3)
          .flatMap(n => Gen.listOfN(n, recursiveJson(maxDepth - 1)))
          .map(Json.fromValues),
        3 -> Gen
          .chooseNum(0, 3)
          .flatMap(n => Gen.listOfN(n, Gen.zip(fieldNameGen, recursiveJson(maxDepth - 1))))
          .map(entries => Json.obj(entries*))
      )

  private val documents: Gen[Json] = recursiveJson(3)

  property("no Mask rule ever lengthens a leaf") {
    // The leak this pins is a length side channel: a mask that padded a four-digit field out to sixteen
    // characters would tell the reader the field was not a card number. `Replace` is excluded on purpose —
    // its length is a literal the operator wrote and so reveals nothing about the data.
    forAll(documents, Gen.choose(0, 4), Gen.choose(0, 4)) { (document, prefix, suffix) =>
      val rules = List(onField(MaskingKind.Mask("*", KeepEnds(prefix, suffix)), "pin"))
      val masked = MaskingEngine.maskJson(rules, topic, Target.Value, document)
      leafLengths(masked).sum <= leafLengths(document).sum
    }
  }

  property("masking is idempotent, so a path that masks twice is still correct") {
    forAll(documents, Gen.choose(0, 4)) { (document, suffix) =>
      val rules = List(onField(MaskingKind.Mask("*", KeepEnds(0, suffix)), "pin"))
      val once = MaskingEngine.maskJson(rules, topic, Target.Value, document)
      MaskingEngine.maskJson(rules, topic, Target.Value, once) == once
    }
  }

  test("a surrogate pair is masked as one character, not as two halves") {
    // Masking half of an emoji produces invalid text, which then fails JSON encoding two layers away — in
    // the response, long after anyone could connect the failure to the rule that caused it.
    val masked =
      maskValue(List(onField(MaskingKind.Mask("*", KeepEnds(0, 1)), "pin")), """{"pin":"🎉🎉🎉"}""")
    assertEquals(masked, """{"pin":"**🎉"}""")
  }

  test("multi-codepoint surrogate and emoji masking keeps both ends and cycles emoji replacements") {
    assertEquals(
      MaskingEngine.maskText(
        List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(1, 1)))),
        topic,
        Target.Value,
        "🎉🎊🎈🎁"
      ),
      "🎉**🎁"
    )
    assertEquals(
      MaskingEngine.maskText(
        List(MaskingRule.everything(MaskingKind.Mask("🔒🔑", KeepEnds(1, 1)))),
        topic,
        Target.Value,
        "🎉abcdef🎁"
      ),
      "🎉🔒🔑🔒🔑🔒🔑🎁"
    )
    assertEquals(
      MaskingEngine.maskText(
        List(MaskingRule.everything(MaskingKind.Mask("🔒🔑", KeepEnds(10, 10)))),
        topic,
        Target.Value,
        "🎉🎊🎈"
      ),
      "🔒🔑🔒"
    )
  }

  test("deeply nested 10000-level JSON objects and arrays mask without StackOverflowError") {
    val depth = 10000

    val deepObject = (1 to depth).foldLeft(Json.obj("secret" -> Json.fromString("1234"))) { (acc, _) =>
      Json.obj("nested" -> acc)
    }
    val maskedObject =
      MaskingEngine.maskJson(List(onField(stars, "secret")), topic, Target.Value, deepObject)
    val leafObject = (1 to depth).foldLeft(maskedObject) { (curr, _) =>
      curr.asObject.flatMap(_("nested")).getOrElse(fail("missing nested object"))
    }
    assertEquals(leafObject, Json.obj("secret" -> Json.fromString("****")))

    val wholeMaskedObject =
      MaskingEngine.maskJson(List(MaskingRule.everything(stars)), topic, Target.Value, deepObject)
    val wholeLeafObject = (1 to depth).foldLeft(wholeMaskedObject) { (curr, _) =>
      curr.asObject.flatMap(_("nested")).getOrElse(fail("missing nested object"))
    }
    assertEquals(wholeLeafObject, Json.obj("secret" -> Json.fromString("****")))

    val deepArray = (1 to depth).foldLeft(Json.fromString("1234")) { (acc, _) =>
      Json.arr(acc)
    }
    val maskedArray =
      MaskingEngine.maskJson(List(MaskingRule.everything(stars)), topic, Target.Value, deepArray)
    val leafArray = (1 to depth).foldLeft(maskedArray) { (curr, _) =>
      curr.asArray.flatMap(_.headOption).getOrElse(fail("missing nested array"))
    }
    assertEquals(leafArray, Json.fromString("****"))

    assertEquals(
      MaskingEngine.renderNoSpaces(maskedObject),
      ("{\"nested\":" * depth) + """{"secret":"****"}""" + ("}" * depth)
    )
    assertEquals(
      MaskingEngine.renderNoSpaces(maskedArray),
      ("[" * depth) + "\"****\"" + ("]" * depth)
    )
  }

  test("a rule that keeps a negative number of characters masks everything and lengthens nothing") {
    // `maskKeepingEnds` clamps both ends, and only the two `.max(0)` clamps do anything: with either one
    // removed the masked value comes out *longer than the value it replaced* and keeps none of the
    // original, which is a mask that has changed the shape of the data it was hiding. `KeepEnds` is a
    // plain pair of `Int`s with no validation, so a negative is constructible by any caller.
    //
    // The two `.min` clamps beside them are inert, and measurably so: without them the arithmetic only
    // ever drives `maskedCount` below zero, which masks the whole value — exactly what the clamped path
    // returns, since it drives `maskedCount` to zero and takes the same branch. The case above ("keeping
    // more than there is masks everything") covers the reachable half of that pair.
    val negativePrefix =
      maskValue(List(onField(MaskingKind.Mask("*", KeepEnds(-1, 0)), "pin")), """{"pin":"1234"}""")
    val negativeSuffix =
      maskValue(List(onField(MaskingKind.Mask("*", KeepEnds(0, -1)), "pin")), """{"pin":"1234"}""")

    assertEquals(negativePrefix, """{"pin":"****"}""")
    assertEquals(negativeSuffix, """{"pin":"****"}""")
  }

  property("masking never fails, for any rule set and any document") {
    forAll(documents, Arbitrary.arbitrary[String]) { (document, name) =>
      val rules = List(onField(stars, name), onField(MaskingKind.Remove, name))
      MaskingEngine.maskJson(rules, topic, Target.Value, document).noSpaces.nonEmpty
    }
  }

  property("renderNoSpaces matches Circe Json.noSpaces byte-for-byte on arbitrary JSON trees") {
    forAll(documents) { document =>
      MaskingEngine.renderNoSpaces(document) == document.noSpaces
    }
  }

  test("renderNoSpaces matches Circe Json.noSpaces on empty containers, escapes, unicode, and numbers") {
    val edgeCases = List(
      """{}""",
      """[]""",
      """{"emptyObj":{},"emptyArr":[],"nil":null,"t":true,"f":false}""",
      """{"escaped":"a\"b\\c\nd\re\tf\u0000\u001b","emoji":"🔒🎉","num":1.25e+10,"neg":-0.0,"big":9007199254740991}""",
      """[{"k\"1":[1,2,{"a\nb":"c"}]}]"""
    )
    edgeCases.foreach { raw =>
      val parsed = json(raw)
      assertEquals(MaskingEngine.renderNoSpaces(parsed), parsed.noSpaces, clue = raw)
    }
  }

  test("unchanged JSON documents and untouched subtrees preserve structural sharing") {
    val untouchedBranch = json("""{"items":[1,2,{"keep":"ok"}],"flag":true}""")
    val document = Json.obj(
      "safe" -> untouchedBranch,
      "other" -> json("""{"nested":["a","b"]}""")
    )

    val noMatch = MaskingEngine.maskJson(List(onField(stars, "secret")), topic, Target.Value, document)
    assert(noMatch eq document, "expected unchanged JSON document to keep identical reference")

    val withSecret = Json.obj(
      "safe" -> untouchedBranch,
      "secret" -> Json.fromString("1234")
    )
    val masked = MaskingEngine.maskJson(List(onField(stars, "secret")), topic, Target.Value, withSecret)
    assertEquals(masked.hcursor.get[String]("secret").toOption, Some("****"))
    val maskedSafe = masked.asObject.flatMap(_("safe")).getOrElse(fail("missing safe branch"))
    assert(maskedSafe eq untouchedBranch, "expected untouched sibling subtree to keep identical reference")

    val removed =
      MaskingEngine.maskJson(List(onField(MaskingKind.Remove, "secret")), topic, Target.Value, withSecret)
    assertEquals(removed.asObject.map(_.keys.toList), Some(List("safe")))
    val removedSafe = removed.asObject.flatMap(_("safe")).getOrElse(fail("missing safe branch"))
    assert(removedSafe eq untouchedBranch, "expected untouched sibling to keep reference after key removal")

    val withNullSecret = Json.obj("safe" -> untouchedBranch, "secret" -> Json.Null)
    val maskedNull =
      MaskingEngine.maskJson(List(onField(stars, "secret")), topic, Target.Value, withNullSecret)
    assert(maskedNull eq withNullSecret, "expected masking a Json.Null leaf to keep object reference")

    val arrayDoc = Json.arr(untouchedBranch, withSecret, untouchedBranch)
    val unchangedArray =
      MaskingEngine.maskJson(List(onField(stars, "nonexistent")), topic, Target.Value, arrayDoc)
    assert(unchangedArray eq arrayDoc, "expected unchanged JSON array to keep identical reference")
    val maskedArray = MaskingEngine.maskJson(List(onField(stars, "secret")), topic, Target.Value, arrayDoc)
    val elements = maskedArray.asArray.getOrElse(fail("expected JSON array"))
    assert(elements(0) eq untouchedBranch, "expected unchanged prefix array element to keep reference")
    assert(elements(2) eq untouchedBranch, "expected unchanged suffix array element to keep reference")
    assertEquals(elements(1).hcursor.get[String]("secret").toOption, Some("****"))
  }

  test("multi-field rule and empty replacement chars mask all named fields correctly") {
    val rule = MaskingRule.onFields(MaskingKind.Mask("", KeepEnds(0, 2)), "pin", "cvv", "token")
    assertEquals(
      maskValue(List(rule), """{"pin":"1234","cvv":"987","token":"abcdef","keep":"visible"}"""),
      """{"pin":"**34","cvv":"*87","token":"****ef","keep":"visible"}"""
    )
  }

  test("forTopic pre-filtered TopicMask agrees with MaskingEngine across keys, values, and headers") {
    val keyRule = MaskingRule(stars, Some(NonEmptyList.of("keySecret")), None, Some("orders".r), None)
    val valueRule = MaskingRule(
      MaskingKind.Mask("#", KeepEnds(0, 2)),
      Some(NonEmptyList.of("card", "authorization")),
      None,
      None,
      Some("orders".r)
    )
    val removeHeader = MaskingRule(
      MaskingKind.Remove,
      Some(NonEmptyList.of("x-drop")),
      None,
      None,
      Some("orders".r)
    )
    val otherTopicRule = MaskingRule(stars, Some(NonEmptyList.of("card")), None, None, Some("payments".r))
    val rules = List(keyRule, valueRule, removeHeader, otherTopicRule)

    val ordersMask = MaskingEngine.forTopic(rules, topic)
    val unrelatedMask = MaskingEngine.forTopic(rules, TopicName.unsafe("audit"))

    assert(ordersMask.applies(Target.Key))
    assert(ordersMask.applies(Target.Value))
    assert(!unrelatedMask.applies(Target.Key))
    assert(!unrelatedMask.applies(Target.Value))

    val keyDoc = json("""{"keySecret":"abcd","card":"1234"}""")
    val valueDoc = json("""{"keySecret":"abcd","card":"1234"}""")
    assertEquals(
      ordersMask.maskJson(Target.Key, keyDoc),
      MaskingEngine.maskJson(rules, topic, Target.Key, keyDoc)
    )
    assertEquals(
      ordersMask.maskJson(Target.Value, valueDoc),
      MaskingEngine.maskJson(rules, topic, Target.Value, valueDoc)
    )
    assertEquals(
      ordersMask.maskText(Target.Value, "123456"),
      MaskingEngine.maskText(rules, topic, Target.Value, "123456")
    )
    assertEquals(
      ordersMask.maskPayload(Target.Value, kui.kernel.serde.PayloadKind.Json, valueDoc.noSpaces),
      MaskingEngine.maskPayload(
        rules,
        topic,
        Target.Value,
        kui.kernel.serde.PayloadKind.Json,
        valueDoc.noSpaces
      )
    )
    assertEquals(
      ordersMask.maskPayload(Target.Value, kui.kernel.serde.PayloadKind.Json, """{"broken"""),
      MaskingEngine.maskPayload(rules, topic, Target.Value, kui.kernel.serde.PayloadKind.Json, """{"broken""")
    )
    assertEquals(
      ordersMask.maskPayload(Target.Value, kui.kernel.serde.PayloadKind.Text, "123456"),
      MaskingEngine.maskPayload(rules, topic, Target.Value, kui.kernel.serde.PayloadKind.Text, "123456")
    )
    assertEquals(
      ordersMask.maskPayload(Target.Key, kui.kernel.serde.PayloadKind.Text, "123456"),
      MaskingEngine.maskPayload(rules, topic, Target.Key, kui.kernel.serde.PayloadKind.Text, "123456")
    )
    assertEquals(
      unrelatedMask.maskPayload(Target.Value, kui.kernel.serde.PayloadKind.Text, "123456"),
      "123456"
    )

    val headers = Map("authorization" -> "Bearer 12", "x-drop" -> "secret", "trace" -> "ok")
    assertEquals(
      ordersMask.maskHeaders(headers),
      MaskingEngine.maskHeaders(rules, topic, headers)
    )
    assertEquals(
      unrelatedMask.maskHeaders(headers),
      headers
    )
  }

  test("whole-value rules mask, replace, and remove all headers on matching topics") {
    val headers = Map("authorization" -> "Bearer secret", "trace-id" -> "xyz")

    val removeAll = List(MaskingRule.everything(MaskingKind.Remove))
    assertEquals(MaskingEngine.maskHeaders(removeAll, topic, headers), Map.empty)
    assertEquals(MaskingEngine.forTopic(removeAll, topic).maskHeaders(headers), Map.empty)

    val replaceAll = List(MaskingRule(MaskingKind.Replace("REDACTED"), None, None, None, Some("orders".r)))
    assertEquals(
      MaskingEngine.maskHeaders(replaceAll, topic, headers),
      Map("authorization" -> "REDACTED", "trace-id" -> "REDACTED")
    )
    assertEquals(
      MaskingEngine.forTopic(replaceAll, topic).maskHeaders(headers),
      Map("authorization" -> "REDACTED", "trace-id" -> "REDACTED")
    )
    assertEquals(
      MaskingEngine.maskHeaders(replaceAll, TopicName.unsafe("other"), headers),
      headers
    )

    val maskAll = List(MaskingRule.everything(MaskingKind.Mask("*", KeepEnds(0, 2))))
    assertEquals(
      MaskingEngine.maskHeaders(maskAll, topic, headers),
      Map("authorization" -> "***********et", "trace-id" -> "*yz")
    )

    val keyOnlyWhole = List(MaskingRule(MaskingKind.Remove, None, None, Some("orders".r), None))
    assertEquals(MaskingEngine.maskHeaders(keyOnlyWhole, topic, headers), headers)
    assertEquals(MaskingEngine.forTopic(keyOnlyWhole, topic).maskHeaders(headers), headers)
  }

  test("MaskingRule.onFieldPattern masks matching JSON fields and headers") {
    val rule = MaskingRule.onFieldPattern(stars, ".*Secret".r)
    assertEquals(
      maskValue(List(rule), """{"cardSecret":"4111","public":"ok"}"""),
      """{"cardSecret":"****","public":"ok"}"""
    )
    assertEquals(
      MaskingEngine.maskHeaders(List(rule), topic, Map("x-apiSecret" -> "abcd", "trace" -> "ok")),
      Map("x-apiSecret" -> "****", "trace" -> "ok")
    )
  }

  test("dual-selector rules with both fields and fieldsNamePattern fail closed by masking the union") {
    val dual = MaskingRule(
      kind = stars,
      fields = Some(NonEmptyList.of("pin")),
      fieldsNamePattern = Some(".*Secret".r),
      topicKeysPattern = None,
      topicValuesPattern = None
    )

    assertEquals(
      maskValue(List(dual), """{"pin":"1234","cardSecret":"9876","public":"ok"}"""),
      """{"pin":"****","cardSecret":"****","public":"ok"}"""
    )
    assertEquals(
      MaskingEngine.maskHeaders(
        List(dual),
        topic,
        Map("pin" -> "1234", "apiSecret" -> "9876", "trace" -> "ok")
      ),
      Map("pin" -> "****", "apiSecret" -> "****", "trace" -> "ok")
    )
  }

  test("regex StackOverflowError in field or topic matching fails closed toward masking") {
    val longName = "a" * 20000
    val fieldRule = MaskingRule.onFieldPattern(stars, "(a|b)*c".r)
    val doc = Json.obj(longName -> Json.fromString("secret"), "safe" -> Json.fromString("ok"))

    // On the JVM `(a|b)*c` overflows the regex stack on a 20k non-matching key and fails closed to masked;
    // on JS it does not overflow and returns false. Either way it must never throw StackOverflowError.
    val maskedDoc = MaskingEngine.maskJson(List(fieldRule), topic, Target.Value, doc)
    val maskedField = maskedDoc.hcursor.get[String](longName).toOption
    assert(
      maskedField.contains("******") || maskedField.contains("secret"),
      s"unexpected value: $maskedField"
    )
    assertEquals(maskedDoc.hcursor.get[String]("safe").toOption, Some("ok"))

    val maskedHeaders =
      MaskingEngine.maskHeaders(List(fieldRule), topic, Map(longName -> "secret", "safe" -> "ok"))
    assertEquals(maskedHeaders.get("safe"), Some("ok"))
    assert(
      maskedHeaders.get(longName).contains("******") || maskedHeaders.get(longName).contains("secret"),
      s"unexpected header: ${maskedHeaders.get(longName)}"
    )

    val scopedRule = MaskingRule(stars, None, None, None, Some("(a|b)*c".r))
    val longTopic = TopicName.unsafe(longName)
    val maskedText = MaskingEngine.maskText(List(scopedRule), longTopic, Target.Value, "secret")
    assert(maskedText == "******" || maskedText == "secret", s"unexpected text: $maskedText")
  }

  test("MaskingRule equals and hashCode satisfy structural equality laws and respect regex flags") {
    val _ = summon[CanEqual[MaskingRule, MaskingRule]]

    val a = MaskingRule(
      kind = MaskingKind.Remove,
      fields = Some(NonEmptyList.of("pin", "cvv")),
      fieldsNamePattern = Some("card.*".r),
      topicKeysPattern = Some("keys-.*".r),
      topicValuesPattern = Some("values-.*".r)
    )
    val b = MaskingRule(
      kind = MaskingKind.Remove,
      fields = Some(NonEmptyList.of("pin", "cvv")),
      fieldsNamePattern = Some("card.*".r),
      topicKeysPattern = Some("keys-.*".r),
      topicValuesPattern = Some("values-.*".r)
    )
    val c = MaskingRule(
      kind = MaskingKind.Remove,
      fields = Some(NonEmptyList.of("pin", "cvv")),
      fieldsNamePattern = Some("card.*".r),
      topicKeysPattern = Some("keys-.*".r),
      topicValuesPattern = Some("values-.*".r)
    )

    // Reflexivity, symmetry, transitivity, and hashCode consistency
    assertEquals(a, a)
    assertEquals(a, b)
    assertEquals(b, a)
    assertEquals(b, c)
    assertEquals(a, c)
    assertEquals(a.hashCode, b.hashCode)
    assertEquals(b.hashCode, c.hashCode)

    // Factory structural equality
    val p1 = MaskingRule.onFieldPattern(MaskingKind.Remove, "card.*".r)
    val p2 = MaskingRule.onFieldPattern(MaskingKind.Remove, "card.*".r)
    assertEquals(p1, p2)
    assertEquals(p1.hashCode, p2.hashCode)

    // Regex flag distinction
    val caseSensitive = MaskingRule.onFieldPattern(MaskingKind.Remove, "card.*".r)
    val caseInsensitive = MaskingRule.onFieldPattern(MaskingKind.Remove, "(?i)card.*".r)
    val caseInsensitiveCopy = MaskingRule.onFieldPattern(MaskingKind.Remove, "(?i)card.*".r)
    val multilineFlag = MaskingRule.onFieldPattern(MaskingKind.Remove, "(?m)card.*".r)

    assertEquals(caseSensitive, p1)
    assertEquals(caseSensitive.hashCode, p1.hashCode)
    assertEquals(caseInsensitive, caseInsensitiveCopy)
    assertEquals(caseInsensitive.hashCode, caseInsensitiveCopy.hashCode)
    assertNotEquals(caseSensitive, caseInsensitive)
    assertNotEquals(caseInsensitive, caseSensitive)
    assertNotEquals(caseInsensitive, multilineFlag)
    assertNotEquals(caseSensitive, multilineFlag)

    // Distinction on each field
    assertNotEquals(a, a.copy(kind = stars))
    assertNotEquals(a, a.copy(fields = Some(NonEmptyList.of("pin"))))
    assertNotEquals(a, a.copy(fields = None))
    assertNotEquals(a, a.copy(fieldsNamePattern = Some("other.*".r)))
    assertNotEquals(a, a.copy(fieldsNamePattern = None))
    assertNotEquals(a, a.copy(topicKeysPattern = Some("other-keys-.*".r)))
    assertNotEquals(a, a.copy(topicKeysPattern = None))
    assertNotEquals(a, a.copy(topicValuesPattern = Some("other-values-.*".r)))
    assertNotEquals(a, a.copy(topicValuesPattern = None))
    assert(!a.equals("not-a-masking-rule"))
  }

  test("renderNoSpaces matches Circe Json.noSpaces for all ISO control chars and all JsonNumber variants") {
    val allIsoControls = ((0x00 to 0x1f) ++ (0x7f to 0x9f)).map(_.toChar).mkString
    val trickyStrings = List(
      "",
      "plain ascii",
      allIsoControls,
      "quote\"slash\\back\bform\fnew\ncar\rtab\tend",
      "emoji 🎉🔒 and unicode café 日本語",
      "\u0000mid\u001fend\u007fnext\u009f"
    )
    val trickyNumbers: List[Json] = List(
      Json.fromInt(0),
      Json.fromInt(Int.MinValue),
      Json.fromInt(Int.MaxValue),
      Json.fromLong(Long.MinValue),
      Json.fromLong(Long.MaxValue),
      Json.fromDoubleOrNull(0.0),
      Json.fromDoubleOrNull(-0.0),
      Json.fromDoubleOrNull(3.141592653589793),
      Json.fromFloatOrNull(1.5f),
      Json.fromBigDecimal(BigDecimal("12345678901234567890.000100")),
      json("1.25e+10"),
      json("-0.0")
    )

    val combined = Json.obj(
      "strings" -> Json.fromValues(trickyStrings.map(Json.fromString)),
      "keys" -> Json.fromFields(trickyStrings.zipWithIndex.map((s, i) => (s, Json.fromInt(i)))),
      "numbers" -> Json.fromValues(trickyNumbers),
      "nested" -> Json.obj(
        "a" -> Json.obj("b" -> Json.arr(Json.Null, Json.True, Json.False)),
        "c" -> Json.arr()
      )
    )

    assertEquals(MaskingEngine.renderNoSpaces(combined), combined.noSpaces)
    trickyStrings.foreach { s =>
      val js = Json.fromString(s)
      assertEquals(MaskingEngine.renderNoSpaces(js), js.noSpaces, clue = s.map(_.toInt).mkString(","))
    }
    trickyNumbers.foreach { n =>
      assertEquals(MaskingEngine.renderNoSpaces(n), n.noSpaces, clue = n.toString)
    }
  }

  test("walkObject preserves untouched siblings and field order across Remove, Replace, and Mask") {
    val prefixBranch = json("""{"keep":1}""")
    val suffixBranch = json("""{"tail":[1,2,3]}""")
    val doc = Json.obj(
      "first" -> prefixBranch,
      "pin" -> Json.fromString("1234"),
      "last" -> suffixBranch
    )

    val masked = MaskingEngine.maskJson(List(onField(stars, "pin")), topic, Target.Value, doc)
    assertEquals(masked.asObject.map(_.keys.toList), Some(List("first", "pin", "last")))
    assertEquals(masked.hcursor.get[String]("pin").toOption, Some("****"))
    assert(masked.asObject.flatMap(_("first")).exists(_ eq prefixBranch))
    assert(masked.asObject.flatMap(_("last")).exists(_ eq suffixBranch))

    val replaced =
      MaskingEngine.maskJson(List(onField(MaskingKind.Replace("X"), "pin")), topic, Target.Value, doc)
    assertEquals(replaced.asObject.map(_.keys.toList), Some(List("first", "pin", "last")))
    assertEquals(replaced.hcursor.get[String]("pin").toOption, Some("X"))
    assert(replaced.asObject.flatMap(_("first")).exists(_ eq prefixBranch))
    assert(replaced.asObject.flatMap(_("last")).exists(_ eq suffixBranch))

    val removed = MaskingEngine.maskJson(List(onField(MaskingKind.Remove, "pin")), topic, Target.Value, doc)
    assertEquals(removed.asObject.map(_.keys.toList), Some(List("first", "last")))
    assert(removed.asObject.flatMap(_("first")).exists(_ eq prefixBranch))
    assert(removed.asObject.flatMap(_("last")).exists(_ eq suffixBranch))

    val primitiveArray = Json.arr(Json.fromInt(1), Json.fromString("a"), Json.True, Json.Null)
    val unchangedPrimArr =
      MaskingEngine.maskJson(List(onField(stars, "pin")), topic, Target.Value, primitiveArray)
    assert(unchangedPrimArr eq primitiveArray)
  }

  test("TopicMask.maskHeader masks, chains, removes, and preserves unmatched references") {
    val keyOnly = MaskingRule(
      MaskingKind.Replace("WRONG"),
      Some(NonEmptyList.of("trace-id", "authorization")),
      None,
      Some("orders".r),
      None
    )
    val rules = List(
      keyOnly,
      onField(MaskingKind.Replace("abcdef"), "authorization"),
      onField(MaskingKind.Mask("*", KeepEnds(0, 2)), "authorization"),
      onField(MaskingKind.Remove, "x-drop"),
      onField(MaskingKind.Replace("NEVER"), "x-drop"),
      onPattern(stars, "x-secret-.*")
    )

    val ordersMask = MaskingEngine.forTopic(rules, topic)
    val unrelatedMask = MaskingEngine.forTopic(
      List(MaskingRule(stars, Some(NonEmptyList.of("trace-id")), None, None, Some("payments".r))),
      topic
    )

    val untouched = new String("keep-me")
    val keptResult = ordersMask.maskHeader("trace-id", untouched)
    assertEquals(keptResult, Some("keep-me"))
    assert(keptResult.exists(_ eq untouched), "unmatched header value should preserve reference identity")

    val unrelatedResult = unrelatedMask.maskHeader("trace-id", untouched)
    assertEquals(unrelatedResult, Some("keep-me"))
    assert(unrelatedResult.exists(_ eq untouched), "empty valueRules should preserve reference identity")

    assertEquals(ordersMask.maskHeader("authorization", "Bearer 123"), Some("****ef"))
    assertEquals(ordersMask.maskHeader("x-drop", "secret"), None)
    assertEquals(ordersMask.maskHeader("x-secret-key", "abcd"), Some("****"))

    // Parity with TopicMask.maskHeaders
    val sample = Map(
      "trace-id" -> untouched,
      "authorization" -> "Bearer 123",
      "x-drop" -> "secret",
      "x-secret-key" -> "abcd"
    )
    val viaSingle = sample.flatMap((k, v) => ordersMask.maskHeader(k, v).map(k -> _))
    assertEquals(viaSingle, ordersMask.maskHeaders(sample))
  }
}
