package kui.filter

import java.nio.charset.StandardCharsets

import io.circe.Json
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.testkit.KuiSuite

/** ScalaCheck property coverage for pure `FilterId` invariants and `CelEnvironment.withinContainerBudget`
  * soundness against `CelEnvironment.asDynamic`.
  */
final class FilterPropertiesSuite extends KuiSuite {

  private val lowerHexChars: Gen[Char] =
    Gen.oneOf(('0' to '9') ++ ('a' to 'f'))

  private val validHexIdGen: Gen[String] =
    Gen.listOfN(16, lowerHexChars).map(_.mkString)

  private val invalidIdGen: Gen[String] = {
    val wrongLength = for {
      len <- Gen.oneOf(Gen.chooseNum(0, 15), Gen.chooseNum(17, 40))
      chars <- Gen.listOfN(len, lowerHexChars)
    } yield chars.mkString

    val withUppercase = for {
      base <- validHexIdGen
      idx <- Gen.chooseNum(0, 15)
      upper <- Gen.oneOf('A' to 'F')
    } yield base.updated(idx, upper)

    val withNonHex = for {
      base <- validHexIdGen
      idx <- Gen.chooseNum(0, 15)
      bad <- Gen.oneOf('g', 'z', '-', '_', ' ', '\n', '!', '@', 'İ')
    } yield base.updated(idx, bad)

    Gen.oneOf(wrongLength, withUppercase, withNonHex)
  }

  private val trickyStringGen: Gen[String] = {
    val atom = Gen.oneOf(
      "{",
      "}",
      "[",
      "]",
      ",",
      ":",
      "\"",
      "\\",
      "\\\"",
      "\\\\",
      " ",
      "\n",
      "\t",
      "abc",
      "123",
      "$enc",
      "true"
    )
    Gen.chooseNum(0, 8).flatMap(n => Gen.listOfN(n, atom).map(_.mkString))
  }

  private val jsonScalarGen: Gen[Json] = Gen.oneOf(
    Gen.const(Json.Null),
    Gen.oneOf(true, false).map(Json.fromBoolean),
    Gen.chooseNum(-10000L, 10000L).map(Json.fromLong),
    trickyStringGen.map(Json.fromString)
  )

  private def jsonValueGen(maxDepth: Int): Gen[Json] =
    if maxDepth <= 1 then jsonScalarGen
    else
      Gen.frequency(
        3 -> jsonScalarGen,
        2 -> jsonArrayGen(maxDepth - 1),
        2 -> jsonObjectGen(maxDepth - 1)
      )

  private def jsonArrayGen(maxDepth: Int): Gen[Json] =
    Gen.chooseNum(0, 4).flatMap(n => Gen.listOfN(n, jsonValueGen(maxDepth)).map(Json.fromValues))

  private def jsonObjectGen(maxDepth: Int): Gen[Json] =
    Gen
      .chooseNum(0, 4)
      .flatMap(n =>
        Gen.listOfN(n, Gen.zip(trickyStringGen, jsonValueGen(maxDepth))).map(entries => Json.obj(entries*))
      )

  private val jsonContainerGen: Gen[Json] =
    Gen.oneOf(jsonArrayGen(4), jsonObjectGen(4))

  private val jsonWhitespaceGen: Gen[String] =
    Gen.chooseNum(0, 4).flatMap(n => Gen.listOfN(n, Gen.oneOf(' ', '\t', '\n', '\r')).map(_.mkString))

  private def exactNodeCount(json: Json): Int =
    json.fold(
      jsonNull = 1,
      jsonBoolean = _ => 1,
      jsonNumber = _ => 1,
      jsonString = _ => 1,
      jsonArray = values => 1 + values.map(exactNodeCount).sum,
      jsonObject = obj => 1 + obj.values.map(exactNodeCount).sum
    )

  private def exactContainerDepth(json: Json): Int =
    json.fold(
      jsonNull = 0,
      jsonBoolean = _ => 0,
      jsonNumber = _ => 0,
      jsonString = _ => 0,
      jsonArray = values => 1 + values.map(exactContainerDepth).foldLeft(0)(math.max),
      jsonObject = obj => 1 + obj.values.map(exactContainerDepth).foldLeft(0)(math.max)
    )

  property("FilterId.of always produces 16 lowercase hex characters and round-trips through fromString") {
    forAll { (source: String) =>
      val id = FilterId.of(source)
      val raw = id.value
      raw.length == 16 &&
      raw.forall(c => (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) &&
      FilterId.of(source) == id &&
      FilterId.fromString(raw) == Some(id)
    }
  }

  property("FilterId.fromString accepts every 16-char lowercase hex string") {
    forAll(validHexIdGen) { raw =>
      FilterId.fromString(raw).map(_.value) == Some(raw)
    }
  }

  property("FilterId.fromString rejects wrong-length, uppercase, and non-hex strings") {
    forAll(invalidIdGen) { raw =>
      FilterId.fromString(raw).isEmpty
    }
  }

  property("withinContainerBudget never falsely rejects any valid JSON container that fits within maxNodes") {
    forAll(jsonContainerGen, jsonWhitespaceGen, jsonWhitespaceGen, Gen.chooseNum(0, 20)) {
      (json, leadWs, trailWs, slack) =>
        val rendered = s"$leadWs${json.noSpaces}$trailWs"
        val nodes = exactNodeCount(json)
        val depth = exactContainerDepth(json)
        val budget = nodes + slack
        CelEnvironment.withinContainerBudget(rendered, budget, depth) &&
        CelEnvironment.asDynamic(rendered, budget).isDefined
    }
  }

  property("when withinContainerBudget rejects an input, asDynamic also returns None") {
    forAll(jsonContainerGen, Gen.chooseNum(-2, 15)) { (json, maxNodes) =>
      val rendered = json.noSpaces
      val preflight = CelEnvironment.withinContainerBudget(rendered, maxNodes)
      val dynamic = CelEnvironment.asDynamic(rendered, maxNodes)
      if !preflight then dynamic.isEmpty
      else dynamic.isDefined == (exactNodeCount(json) <= maxNodes)
    }
  }

  property("JSON scalars are rejected by both withinContainerBudget and asDynamic") {
    forAll(jsonScalarGen, jsonWhitespaceGen, jsonWhitespaceGen) { (scalar, leadWs, trailWs) =>
      val rendered = s"$leadWs${scalar.noSpaces}$trailWs"
      !CelEnvironment.withinContainerBudget(rendered, CelEnvironment.DefaultMaxJsonNodes) &&
      CelEnvironment.asDynamic(rendered).isEmpty
    }
  }

  property("non-positive maxNodes or maxDepth always fails withinContainerBudget and asDynamic") {
    forAll(jsonContainerGen, Gen.chooseNum(-5, 0)) { (json, nonPositive) =>
      val rendered = json.noSpaces
      !CelEnvironment.withinContainerBudget(rendered, nonPositive) &&
      !CelEnvironment.withinContainerBudget(rendered, CelEnvironment.DefaultMaxJsonNodes, nonPositive) &&
      CelEnvironment.asDynamic(rendered, nonPositive).isEmpty
    }
  }

  property("utf8ByteLength matches String.getBytes(UTF_8).length across ASCII, multibyte, and surrogates") {
    val utfChunkGen: Gen[String] = Gen.oneOf(
      Gen.asciiChar.map(_.toString),
      Gen.choose(0x0080, 0x07ff).map(_.toChar.toString),
      Gen.oneOf(Gen.choose(0x0800, 0xd7ff), Gen.choose(0xe000, 0xffff)).map(_.toChar.toString),
      // Valid surrogate pair (4 UTF-8 bytes)
      Gen.choose(0x10000, 0x10ffff).map(cp => new String(Character.toChars(cp))),
      // Lone high surrogate and lone low surrogate (each replaced with 1-byte '?' by UTF-8 encoder)
      Gen.choose(0xd800, 0xdbff).map(_.toChar.toString),
      Gen.choose(0xdc00, 0xdfff).map(_.toChar.toString)
    )
    val mixedStringGen: Gen[String] =
      Gen.chooseNum(0, 40).flatMap(n => Gen.listOfN(n, utfChunkGen).map(_.mkString))

    forAll(mixedStringGen) { source =>
      CelFilterEngine.utf8ByteLength(source) == source.getBytes(StandardCharsets.UTF_8).length
    }
  }
}
