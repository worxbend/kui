package kui.metrics.infrastructure

import java.time.Instant

import scala.util.matching.Regex

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAllNoShrink

/** The label set of an exposition line, read from text an exporter KUI does not control.
  *
  * The parser used to read labels with `name="((?:[^"\\]|\\.)*)"`. `java.util.regex` matches a starred
  * alternation by recursing once per character, so a label value of a few thousand characters threw
  * `StackOverflowError` on JDK 25. That error is fatal to cats-effect: no `NonFatal` guard on the scrape path
  * caught it, and the runtime shut the whole process down. The regressions below are sized well past the
  * point the regex failed at (5,000 characters failed cold, 8,000 always did), and the properties pin the
  * scanner that replaced it to the regex's own answers wherever the regex had one.
  */
final class PrometheusExpositionLabelsSuite extends ScalaCheckSuite {

  private val at = Instant.parse("2026-09-06T12:00:00Z")

  /** The pattern and unescape the parser used before the scanner, kept here as the reference it must agree
    * with. The regex is safe at the sizes the properties generate, and only at those.
    */
  private val LegacyLabel: Regex = """([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"""".r

  private def legacyUnescape(value: String): String =
    value.replace("\\\\", "\\").replace("\\\"", "\"").replace("\\n", "\n")

  private def legacyLabelsOf(raw: String): Map[String, String] =
    LegacyLabel.findAllMatchIn(raw).map(matched => matched.group(1) -> legacyUnescape(matched.group(2))).toMap

  /** The labels the parser read off one sample line carrying `labels` between its braces. */
  private def labelsRead(labels: String): Map[String, String] =
    PrometheusExposition.parse(s"kafka_test_metric{$labels} 1.0") match {
      case List(sample) => sample.labels
      case other => fail(s"expected exactly one sample, got $other")
    }

  // -----------------------------------------------------------------------------------------------
  // Regressions: inputs the regex could not survive
  // -----------------------------------------------------------------------------------------------

  test("a 100,000-character label value is read whole rather than overflowing the stack") {
    val value = "x" * 100_000

    assertEquals(labelsRead(s"""path="$value""""), Map("path" -> value))
  }

  test("a label value made of 50,000 escaped quotes is read whole and unescaped") {
    val escaped = "\\\"" * 50_000

    assertEquals(
      labelsRead(s"""quoted="$escaped",name="BytesInPerSec""""),
      Map(
        "quoted" -> "\"" * 50_000,
        "name" -> "BytesInPerSec"
      )
    )
  }

  test("a line with a huge label value does not cost the throughput reading beside it") {
    // The failure this guards was never one lost line: the error escaped the scrape and stopped the
    // process. The long line is a family this parser does not read, and the line after it still counts.
    val body =
      s"""kafka_log_log_size{topic="${"t" * 100_000}",partition="0",} 12.0
         |kafka_server_brokertopicmetrics_bytesinpersec_oneminuterate 1024.0
         |""".stripMargin

    val sample = PrometheusExposition.brokerSampleAt(at, body).fold(why => fail(s"no sample: $why"), identity)

    assertEquals(sample.bytesInPerSecond, Some(1024.0))
    assertEquals(PrometheusExposition.parse(body).head.labels.get("topic").map(_.length), Some(100_000))
  }

  test("an unterminated value of any length ends the scan and keeps the labels read before it") {
    assertEquals(
      labelsRead(s"""name="BytesInPerSec",topic="${"o" * 100_000}"""),
      Map("name" -> "BytesInPerSec")
    )
    // An escaped quote does not close a value, and a lone backslash at the end has nothing to escape.
    assertEquals(labelsRead("""name="BytesInPerSec",topic="orders\"x"""), Map("name" -> "BytesInPerSec"))
    assertEquals(labelsRead("""name="BytesInPerSec",topic="orders\"""), Map("name" -> "BytesInPerSec"))
  }

  test("the JMX exporter's trailing comma, and whitespace between labels, are separators") {
    assertEquals(
      labelsRead("""name="BytesInPerSec",topic="orders","""),
      Map("name" -> "BytesInPerSec", "topic" -> "orders")
    )
    assertEquals(labelsRead(""" a="1", b="2" ,c="3" """), Map("a" -> "1", "b" -> "2", "c" -> "3"))
  }

  test("braces, commas and equals signs inside a value are part of the value") {
    assertEquals(labelsRead("""le="0.5",path="/a,b={c}" """), Map("le" -> "0.5", "path" -> "/a,b={c}"))
  }

  test("a line with no labels at all has an empty label set") {
    assertEquals(PrometheusExposition.parse("kafka_test_metric 1.0").map(_.labels), List(Map.empty))
    assertEquals(labelsRead(""), Map.empty[String, String])
  }

  // -----------------------------------------------------------------------------------------------
  // Properties: the scanner answers what the regex answered
  // -----------------------------------------------------------------------------------------------

  private val nameStart: Gen[Char] = Gen.oneOf(('a' to 'z') ++ ('A' to 'Z') :+ '_')
  private val namePart: Gen[Char] = Gen.oneOf(('a' to 'z') ++ ('A' to 'Z') ++ ('0' to '9') :+ '_')

  private val labelName: Gen[String] =
    for {
      first <- nameStart
      rest <- Gen.choose(0, 11).flatMap(Gen.listOfN(_, namePart))
    } yield (first :: rest).mkString

  /** One unit of a well-formed, still-escaped value: a plain character, or one of the format's escapes. */
  private val valuePiece: Gen[String] =
    Gen.frequency(
      8 -> Gen.oneOf(('a' to 'z') ++ ('0' to '9') ++ " ,={}.-:/_".toSeq).map(_.toString),
      1 -> Gen.const("\\\\"),
      1 -> Gen.const("\\\""),
      1 -> Gen.const("\\n")
    )

  private val rawValue: Gen[String] = Gen.choose(0, 20).flatMap(Gen.listOfN(_, valuePiece)).map(_.mkString)

  private val separator: Gen[String] = Gen.oneOf(",", ", ", " ,", ",\t")

  /** A well-formed label set as its pairs, still escaped, and as the text between the braces. */
  private val labelSet: Gen[(List[(String, String)], String)] =
    for {
      count <- Gen.choose(0, 6)
      pairs <- Gen.listOfN(count, Gen.zip(labelName, rawValue))
      separators <- Gen.listOfN(math.max(0, count - 1), separator)
      trailing <- Gen.oneOf("", ",")
    } yield {
      val rendered = pairs.map((name, value) => s"""$name="$value"""")
      val joined = rendered.zip("" :: separators).map((label, before) => before + label).mkString
      (pairs, if pairs.isEmpty then "" else joined + trailing)
    }

  private def unescaped(pairs: List[(String, String)]): Map[String, String] =
    pairs.map((name, value) => name -> legacyUnescape(value)).toMap

  // Without shrinking: the generator's two halves describe one label set, and shrinking them apart would
  // report a counterexample the generator never produced.

  property("a well-formed label set reads exactly as the regex read it") {
    forAllNoShrink(labelSet) { (_, text) =>
      assertEquals(labelsRead(text), legacyLabelsOf(text), text)
    }
  }

  property("a well-formed label set reads as its pairs, unescaped, with a repeated name's last value") {
    forAllNoShrink(labelSet) { (pairs, text) =>
      assertEquals(labelsRead(text), unescaped(pairs), text)
    }
  }

  property("garbage after a well-formed label set costs nothing that came before it") {
    forAllNoShrink(labelSet, Gen.asciiPrintableStr.map(";" + _)) { (generated, tail) =>
      assertEquals(labelsRead(generated._2 + tail), unescaped(generated._1), generated._2 + tail)
    }
  }
}
