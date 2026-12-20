package kui.http

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Property-based invariants for [[BasePath.normalize]] and [[BasePath.segments]]. */
final class BasePathPropertySuite extends ScalaCheckSuite {

  private val genSegmentChar: Gen[Char] =
    Gen.oneOf(
      Gen.alphaNumChar,
      Gen.oneOf('-', '_', '.', '~', 'é', 'ü', '日')
    )

  private val genBasePathInput: Gen[String] =
    Gen.frequency(
      1 -> Gen.const(""),
      1 -> Gen.const("/"),
      1 -> Gen.const("///"),
      4 -> Gen
        .chooseNum(0, 12)
        .flatMap(n =>
          Gen
            .listOfN(
              n,
              Gen.frequency(
                2 -> Gen.const("/"),
                1 -> Gen.const("//"),
                3 -> Gen.chooseNum(1, 8).flatMap(k => Gen.listOfN(k, genSegmentChar).map(_.mkString))
              )
            )
            .map(_.mkString)
        ),
      2 -> Gen.stringOf(Gen.frequency(1 -> Gen.const('/'), 3 -> genSegmentChar))
    )

  property("normalize is idempotent across arbitrary path inputs") {
    forAll(genBasePathInput) { raw =>
      val once = BasePath.normalize(raw)
      assertEquals(BasePath.normalize(once), once)
    }
  }

  property(
    "normalize produces either empty string or a canonical leading-slash path with no trailing or doubled slashes"
  ) {
    forAll(genBasePathInput) { raw =>
      val normalized = BasePath.normalize(raw)
      if normalized.isEmpty then assertEquals(BasePath.segments(raw), Nil)
      else {
        assert(normalized.startsWith("/"), s"missing leading slash: '$normalized'")
        assert(!normalized.endsWith("/"), s"unexpected trailing slash: '$normalized'")
        assert(!normalized.contains("//"), s"doubled slash in normalized path: '$normalized'")
      }
    }
  }

  property("segments(normalize(s)) equals segments(s) and every segment is non-empty without slashes") {
    forAll(genBasePathInput) { raw =>
      val segs = BasePath.segments(raw)
      assertEquals(BasePath.segments(BasePath.normalize(raw)), segs)
      assert(segs.forall(seg => seg.nonEmpty && !seg.contains('/')), segs.toString)
    }
  }
}
