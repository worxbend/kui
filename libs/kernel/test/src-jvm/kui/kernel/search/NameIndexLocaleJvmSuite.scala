package kui.kernel.search

import java.util.Locale

import munit.FunSuite

/** JVM-only Turkish locale regression suite for [[NameIndex]].
  *
  * `Locale.setDefault` is JVM-global state and does not exist on Scala.js, so this suite lives under
  * `src-jvm` and serializes locale mutation with a lock while restoring the previous default in `finally`.
  */
final class NameIndexLocaleJvmSuite extends FunSuite {

  private def withDefaultLocale[A](locale: Locale)(body: => A): A =
    NameIndexLocaleJvmSuite.synchronized {
      val previous = Locale.getDefault
      try {
        Locale.setDefault(locale)
        body
      } finally Locale.setDefault(previous)
    }

  test("fold, Plain search, Fts search, and takePlain are immune to Turkish dotless-i locale") {
    withDefaultLocale(Locale.forLanguageTag("tr-TR")) {
      assertEquals(NameIndex.fold("I"), "i")
      assertEquals(NameIndex.fold("INVENTORY"), "inventory")
      assertEquals(NameIndex.of(List("INVENTORY")).search("inv", SearchMode.Plain), List("INVENTORY"))
      assertEquals(NameIndex.of(List("INVENTORY")).search("inv", SearchMode.Fts), List("INVENTORY"))
      assertEquals(NameIndex.takePlain(List("INVENTORY"), "inv", 5)(identity), List("INVENTORY"))
    }
  }
}

private object NameIndexLocaleJvmSuite
