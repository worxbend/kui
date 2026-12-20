package kui.security

import java.util.Locale

import munit.ScalaCheckSuite
import org.scalacheck.Prop.forAll

/** Canonical account naming rules, including Turkish dotless-i locale immunity. */
final class AccountNameSuite extends ScalaCheckSuite {

  test("canonical trims whitespace and lowercases ASCII") {
    assertEquals(AccountName.canonical("  Alice  "), "alice")
    assertEquals(AccountName.canonical("\tADMIN\n"), "admin")
    assertEquals(AccountName.canonical("   "), "")
    assertEquals(AccountName.canonical(""), "")
  }

  test("canonical does not depend on the JVM default locale (Turkish dotless-i)") {
    LocaleGuard.withDefault(Locale.forLanguageTag("tr-TR")) {
      assertEquals(AccountName.canonical("ADMIN"), "admin")
      assertEquals(AccountName.canonical("  Identity  "), "identity")
      assertEquals(AccountName.canonical("I"), "i")
    }
  }

  property("canonical is idempotent") {
    forAll { (raw: String) =>
      val once = AccountName.canonical(raw)
      assertEquals(AccountName.canonical(once), once)
    }
  }

  test("canonical never folds non-ASCII homoglyphs into ASCII while preserving non-ASCII case folding") {
    // Kelvin sign (U+212A), Turkish dotted I (U+0130), dotless i (U+0131), long s (U+017F)
    // must remain distinct from ASCII 'k', 'i', 's'.
    assertEquals(AccountName.canonical("\u212aafka"), "\u212aafka")
    assertNotEquals(AccountName.canonical("\u212aafka"), AccountName.canonical("kafka"))

    assertEquals(AccountName.canonical("adm\u0130n"), "adm\u0130n")
    assertNotEquals(AccountName.canonical("adm\u0130n"), AccountName.canonical("admin"))

    assertEquals(AccountName.canonical("adm\u0131n"), "adm\u0131n")
    assertNotEquals(AccountName.canonical("adm\u0131n"), AccountName.canonical("admin"))

    assertEquals(AccountName.canonical("op\u017f"), "op\u017f")
    assertNotEquals(AccountName.canonical("op\u017f"), AccountName.canonical("ops"))

    // Ordinary non-ASCII case pairs stay case-folded.
    assertEquals(AccountName.canonical("  Äpfel  "), "äpfel")
    assertEquals(AccountName.canonical("ÜBER"), "über")
  }
}
