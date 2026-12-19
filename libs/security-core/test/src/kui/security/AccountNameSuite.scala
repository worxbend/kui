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
}
