package kui.filter

import java.util.Locale

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalacheck.Prop.forAll
import org.scalacheck.{Arbitrary, Gen}

import kui.testkit.KuiSuite

/** MS-006: the plain text search, and the three things a user assumes about it without being told. */
final class StringContainsFilterSuite extends KuiSuite {

  private def record(
      key: String = "",
      value: String = "",
      headers: Map[String, String] = Map.empty
  ): FilterableRecord = FilterableRecord(0, 0L, 0L, key, value, headers)

  private def matches(needle: String, r: FilterableRecord): Boolean =
    StringContainsFilter[IO](needle).test(r).unsafeRunSync() match {
      case Right(result) => result
      case Left(error) => fail(s"the string filter cannot fail, and did: $error")
    }

  test("it matches the key, the value and a header value, each on its own") {
    assert(matches("order", record(key = "order-1")))
    assert(matches("FAILED", record(value = """{"status":"FAILED"}""")))
    assert(matches("abc", record(headers = Map("trace-id" -> "abc"))))
  }

  test("it does not match a header name") {
    // Searching names would make a search for `trace` match every record in a topic whose producer sets a
    // `trace-id` header, which is a search that returns everything and therefore means nothing.
    assert(!matches("trace-id", record(headers = Map("trace-id" -> "abc"))))
  }

  test("it does not match a record that contains none of it") {
    assert(!matches("missing", record(key = "order-1", value = "ok", headers = Map("h" -> "v"))))
  }

  private val Turkish: Locale = Locale.forLanguageTag("tr-TR")

  /** Both directions of the case-insensitivity property, with the case folded the way production folds it.
    *
    * `Locale.ROOT`, never the default locale. Folding with the default made this property fail almost surely
    * on a Turkish or Azerbaijani host: there `"i".toUpperCase` is `"İ"` and `"I".toLowerCase` is `"ı"`, and
    * `Gen.alphaStr` produces both letters within a hundred samples. That was a statement about the host the
    * suite ran on, not about the filter.
    */
  private def foldsBothWays(text: String): Boolean =
    matches(text.toUpperCase(Locale.ROOT), record(value = text.toLowerCase(Locale.ROOT))) &&
      matches(text.toLowerCase(Locale.ROOT), record(value = text.toUpperCase(Locale.ROOT)))

  property("it is case-insensitive in both directions") {
    forAll(Gen.alphaStr.suchThat(_.nonEmpty))(foldsBothWays)
  }

  property("case-insensitivity does not depend on the JVM's default locale") {
    // Pins production's `Locale.ROOT` contract rather than the suite's: under `tr-TR`, a filter that
    // lower-cased with the default locale would turn the needle `I` into a dotless `ı` that no ROOT-folded
    // haystack contains. Inside the guard per sample, because a `Prop` is evaluated after the body returns.
    forAll(Gen.alphaStr.suchThat(_.nonEmpty)) { text =>
      StringContainsFilterSuite.withDefaultLocale(Turkish)(foldsBothWays(text))
    }
  }

  test("the dotted and dotless i fold the same way under a Turkish default locale") {
    StringContainsFilterSuite.withDefaultLocale(Turkish) {
      assert(matches("TITLE", record(value = "title")), "an upper-case I did not find a lower-case i")
      assert(matches("title", record(value = "TITLE")), "a lower-case i did not find an upper-case I")
      assert(matches("FILTER", record(key = "filter-1")))
    }
  }

  property("any substring of the value matches it") {
    forAll(Gen.alphaStr.suchThat(_.length > 3)) { text =>
      matches(text.substring(1, text.length - 1), record(value = text))
    }
  }

  property("any substring of any header value matches it") {
    forAll(Gen.alphaStr.suchThat(_.nonEmpty), Gen.alphaStr.suchThat(_.nonEmpty)) { (name, value) =>
      matches(value, record(headers = Map(name -> value)))
    }
  }

  property("the empty filter matches everything") {
    // Through the same code path as a real filter rather than by being special-cased away at the call
    // site, which is what stops the filtered and unfiltered behaviours drifting apart.
    forAll(Arbitrary.arbitrary[String], Arbitrary.arbitrary[String]) { (key, value) =>
      matches("", record(key = key, value = value))
    }
  }

  property("it never fails, for any needle and any record") {
    forAll(Arbitrary.arbitrary[String], Arbitrary.arbitrary[String], Arbitrary.arbitrary[String]) {
      (needle, key, value) =>
        StringContainsFilter[IO](needle).test(record(key = key, value = value)).unsafeRunSync().isRight
    }
  }

  test("the always predicate is the no-filter case, and it is a predicate like any other") {
    assertEquals(MessagePredicate.always[IO].test(record()).unsafeRunSync(), Right(true))
  }
}

object StringContainsFilterSuite {

  /** Runs `body` with the JVM default locale set to `locale`, then restores it.
    *
    * Serialised on one monitor, the way `kui.security.LocaleGuard` is: suites run concurrently in one forked
    * JVM, and two overlapping overrides can each capture the other's locale as the one to restore, leaving
    * the JVM mutated for every suite after them.
    */
  def withDefaultLocale[A](locale: Locale)(body: => A): A =
    synchronized {
      val previous = Locale.getDefault
      try {
        Locale.setDefault(locale)
        body
      } finally Locale.setDefault(previous)
    }
}
