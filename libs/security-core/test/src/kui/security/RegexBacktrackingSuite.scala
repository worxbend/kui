package kui.security

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Direct unit and totality coverage for [[RegexBacktracking]], the ReDoS static analyzer shared by RBAC and
  * masking configuration validation.
  */
final class RegexBacktrackingSuite extends ScalaCheckSuite {

  test("skipGroupHeader handles lookaheads, lookbehinds, atomic, named, inline flag, and malformed headers") {
    List(
      "(?=a+)+",
      "(?!a+)+",
      "(?>a+)+",
      "(?<=a+)+",
      "(?<!a+)+",
      "(?<grp>a+)+",
      "(?i:a+)+",
      "(?idmsuxU-i:a+)+",
      "(?i)(a+)+",
      "(?<g>a|a)*",
      "(?<=a|aa)+",
      "(?z:a+)+",
      "(?<unclosed"
    ).foreach { pattern =>
      val expectedRisky = pattern != "(?<unclosed"
      assertEquals(
        RegexBacktracking.hasCatastrophicBacktracking(pattern),
        expectedRisky,
        clue = pattern
      )
    }

    // Malformed / truncated headers never throw and stay safe when no nested repetition completes.
    List(
      "(?",
      "(?<",
      "(?<abc)",
      "(?<abc)+",
      "(?i)",
      "(?i)+",
      "(?i:abc)+",
      "(?=abc)+",
      "(?!abc)+",
      "(?>abc)+",
      "(?<=abc)+",
      "(?<!abc)+",
      "(?<grp>abc)+"
    ).foreach { safe =>
      assertEquals(RegexBacktracking.hasCatastrophicBacktracking(safe), false, clue = safe)
      assertEquals(RegexBacktracking.warnings(safe), Nil, clue = safe)
    }
  }

  test("scanCharClass handles negated leading ']', escapes, and unclosed character classes") {
    List(
      "[^]a+]+",
      "[^]]+",
      "([a\\]+])+",
      "([\\Q+\\E])+",
      "([a-z+]+",
      "[^]",
      "["
    ).foreach { safe =>
      assertEquals(RegexBacktracking.hasCatastrophicBacktracking(safe), false, clue = safe)
    }

    // A real quantifier after a negated leading-']' character class inside a repeated group IS risky.
    assertEquals(RegexBacktracking.hasCatastrophicBacktracking("([^]a]+)+"), true)
    assertEquals(RegexBacktracking.hasCatastrophicBacktracking("([a\\]]+)+"), true)
  }

  test("top-level alternation, stray closing parens, and unclosed escapes/quotes never throw") {
    List(
      "a|b",
      "a+|b+",
      "a)+",
      "))(a+)",
      "a\\",
      "(a\\Q+)+",
      "(a+\\Qunclosed"
    ).foreach { safe =>
      assertEquals(RegexBacktracking.hasCatastrophicBacktracking(safe), false, clue = safe)
    }

    // Stray ')' before a real catastrophic group still detects the catastrophic group.
    assertEquals(RegexBacktracking.hasCatastrophicBacktracking(")(a+)+"), true)
    assertEquals(RegexBacktracking.hasCatastrophicBacktracking("a|(b+)+"), true)
  }

  test("brace quantifiers handle overflow saturation, exact counts, modifiers, and malformed braces") {
    // Overflowing bounds saturate to Int.MaxValue (> 1) and are flagged when applied to a risky group.
    List(
      "(a+){99999999999999999999}",
      "(a+){1,99999999999999999999}",
      "(a+){2,2}",
      "(a+){2,}+",
      "(a+){2,}?",
      "(a+){2,3}+",
      "(a+){2}+",
      "(a++)+",
      "(a{0,99999999999999999999})+"
    ).foreach { risky =>
      assertEquals(RegexBacktracking.hasCatastrophicBacktracking(risky), true, clue = risky)
    }

    // Non-quantifier / malformed / reversed / exact-count braces do not false-positive.
    List(
      "(a+){5,2}",
      "(a+){1,x}",
      "(a+){x}",
      "(a+){not-a-quantifier}",
      "(a+){",
      "(a+){1",
      "(a+){1,",
      "(a+){1,2",
      "(a+){0,0}",
      "(a+){1,1}",
      "(a{99999999999999999999})+",
      "(a{2,2})+",
      "(a+)??",
      "(a+)?+",
      "a{5,2}",
      "a{1,x}",
      "a{}"
    ).foreach { safe =>
      assertEquals(RegexBacktracking.hasCatastrophicBacktracking(safe), false, clue = safe)
    }
  }

  property("hasCatastrophicBacktracking is total and never throws on arbitrary metacharacter strings") {
    val metaChars: Gen[Char] = Gen.oneOf(
      '(', ')', '[', ']', '{', '}', '*', '+', '?', '|', '\\', '^', '.', '-', ',', ':', '<', '>', '=', '!',
      'Q', 'E', 'i', 'm', 'a', 'b', '0', '1', '9'
    )
    val regexLike: Gen[String] =
      Gen.chooseNum(0, 64).flatMap(n => Gen.stringOfN(n, metaChars))

    forAll(regexLike) { candidate =>
      val result = RegexBacktracking.hasCatastrophicBacktracking(candidate)
      val warnings = RegexBacktracking.warnings(candidate)
      assertEquals(warnings.nonEmpty, result)
    }
  }
}
