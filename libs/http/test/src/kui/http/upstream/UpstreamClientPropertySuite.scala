package kui.http.upstream

import java.nio.charset.StandardCharsets

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Property-based equivalence checks for [[UpstreamClient.exceedsUtf8ByteLimit]]. */
final class UpstreamClientPropertySuite extends ScalaCheckSuite {

  private val genUnicodeToken: Gen[String] =
    Gen.oneOf(
      Gen.asciiPrintableChar.map(_.toString),
      Gen.oneOf("é", "ü", "ñ", "Ω"), // 2 UTF-8 bytes
      Gen.oneOf("\u20ac", "日", "本", "語"), // 3 UTF-8 bytes
      Gen.oneOf("\uD83D\uDE00", "\uD83D\uDE80", "\uD83C\uDF89"), // 4 UTF-8 bytes (2 UTF-16 units)
      Gen.oneOf("\uD800", "\uDC00") // unpaired surrogate (encodes to 1 replacement byte)
    )

  private val genUnicodeString: Gen[String] =
    Gen.chooseNum(0, 64).flatMap(n => Gen.listOfN(n, genUnicodeToken).map(_.mkString))

  property("exceedsUtf8ByteLimit matches actual UTF-8 byte length across boundary offsets") {
    forAll(genUnicodeString) { body =>
      val actual = body.getBytes(StandardCharsets.UTF_8).length.toLong
      val limits = List(
        -1L,
        0L,
        math.max(0L, actual - 2L),
        math.max(0L, actual - 1L),
        actual,
        actual + 1L,
        actual + 2L,
        body.length.toLong,
        body.length.toLong * 3L,
        Long.MaxValue
      )

      limits.foreach { limit =>
        assertEquals(
          UpstreamClient.exceedsUtf8ByteLimit(body, limit),
          actual > limit,
          clue = s"length=${body.length}, utf8Bytes=$actual, limit=$limit"
        )
      }
    }
  }

  property("exceedsUtf8ByteLimit matches actual UTF-8 byte length for arbitrary limits") {
    forAll(genUnicodeString, Gen.chooseNum(-5L, 256L)) { (body, limit) =>
      val actual = body.getBytes(StandardCharsets.UTF_8).length.toLong
      assertEquals(UpstreamClient.exceedsUtf8ByteLimit(body, limit), actual > limit)
    }
  }
}
