package kui.cluster.domain

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

import kui.kernel.UserName
import kui.kernel.error.{DomainError, ErrorCode}
import kui.testkit.KuiSuite

/** Closed wire vocabularies, defaults, and page-size boundaries for UI settings. */
final class UiSettingsSuite extends KuiSuite {

  test("appearanceThemeFromWireRoundTripsAllVariantsAndRejectsInvalidValues") {
    assertEquals(AppearanceTheme.values.map(_.wire).toList, List("auto", "light", "dark"))
    AppearanceTheme.values.foreach { theme =>
      assertEquals(AppearanceTheme.fromWire(theme.wire), Some(theme))
    }

    List("", "system", "AUTO", "Light", " dark", "dark ", "dark\n").foreach { invalid =>
      assertEquals(AppearanceTheme.fromWire(invalid), None, s"expected None for '$invalid'")
    }
  }

  test("appearanceAccentFromWireRoundTripsAllVariantsAndRejectsInvalidValues") {
    assertEquals(AppearanceAccent.values.map(_.wire).toList, List("blue", "teal", "green", "amber"))
    AppearanceAccent.values.foreach { accent =>
      assertEquals(AppearanceAccent.fromWire(accent.wire), Some(accent))
    }

    List("", "red", "BLUE", "Teal", " green", "amber ", "blue\t").foreach { invalid =>
      assertEquals(AppearanceAccent.fromWire(invalid), None, s"expected None for '$invalid'")
    }
  }

  test("appearanceDensityFromWireRoundTripsAllVariantsAndRejectsInvalidValues") {
    assertEquals(AppearanceDensity.values.map(_.wire).toList, List("comfortable", "compact"))
    AppearanceDensity.values.foreach { density =>
      assertEquals(AppearanceDensity.fromWire(density.wire), Some(density))
    }

    List("", "dense", "COMFORTABLE", "Compact", " compact", "compact ").foreach { invalid =>
      assertEquals(AppearanceDensity.fromWire(invalid), None, s"expected None for '$invalid'")
    }
  }

  test("messageViewModeFromWireRoundTripsAllVariantsAndRejectsInvalidValues") {
    assertEquals(MessageViewMode.values.map(_.wire).toList, List("pages", "infinite"))
    MessageViewMode.values.foreach { mode =>
      assertEquals(MessageViewMode.fromWire(mode.wire), Some(mode))
    }

    List("", "live", "PAGES", "Infinite", " pages", "infinite ").foreach { invalid =>
      assertEquals(MessageViewMode.fromWire(invalid), None, s"expected None for '$invalid'")
    }
  }

  test("uiAppearanceDefaultMatchesProductDefaults") {
    assertEquals(
      UiAppearance.Default,
      UiAppearance(AppearanceTheme.Auto, AppearanceAccent.Blue, AppearanceDensity.Comfortable)
    )
  }

  test("messageBrowserSettingsBoundariesAndDefault") {
    assertEquals(MessageBrowserSettings.MinPageSize, 1)
    assertEquals(MessageBrowserSettings.MaxPageSize, 500)
    assertEquals(MessageBrowserSettings.Default, MessageBrowserSettings(100, MessageViewMode.Pages))

    assert(!MessageBrowserSettings.validPageSize(Int.MinValue))
    assert(!MessageBrowserSettings.validPageSize(-1))
    assert(!MessageBrowserSettings.validPageSize(0))
    assert(MessageBrowserSettings.validPageSize(1))
    assert(MessageBrowserSettings.validPageSize(100))
    assert(MessageBrowserSettings.validPageSize(500))
    assert(!MessageBrowserSettings.validPageSize(501))
    assert(!MessageBrowserSettings.validPageSize(Int.MaxValue))
  }

  property("validPageSizeMatchesClosedMinMaxRange") {
    val genSize = Gen.oneOf(
      Gen.choose(Int.MinValue, 0),
      Gen.choose(1, 500),
      Gen.choose(501, Int.MaxValue),
      Gen.oneOf(Int.MinValue, -1, 0, 1, 2, 499, 500, 501, Int.MaxValue)
    )
    forAll(genSize) { value =>
      assertEquals(
        MessageBrowserSettings.validPageSize(value),
        value >= MessageBrowserSettings.MinPageSize && value <= MessageBrowserSettings.MaxPageSize
      )
    }
  }

  test("messageBrowserSettingsFromEnforcesClosedMinMaxRange") {
    assertEquals(
      MessageBrowserSettings.from(MessageBrowserSettings.MinPageSize, MessageViewMode.Pages),
      Right(MessageBrowserSettings(MessageBrowserSettings.MinPageSize, MessageViewMode.Pages))
    )
    assertEquals(
      MessageBrowserSettings.from(MessageBrowserSettings.MaxPageSize, MessageViewMode.Infinite),
      Right(MessageBrowserSettings(MessageBrowserSettings.MaxPageSize, MessageViewMode.Infinite))
    )

    List(Int.MinValue, -1, 0, MessageBrowserSettings.MaxPageSize + 1, Int.MaxValue).foreach { bad =>
      MessageBrowserSettings.from(bad, MessageViewMode.Pages) match {
        case Left(err: DomainError.InvariantViolation) =>
          assertEquals(err.code, ErrorCode.Validation)
          assertEquals(err.details.flatMap(_.field), List("pageSize"))
        case other => fail(s"expected DomainError.InvariantViolation for $bad, got $other")
      }
    }
  }

  test("uiPrincipalKindFromWireRoundTripsAllVariantsAndRejectsInvalidValues") {
    assertEquals(UiPrincipalKind.values.map(_.wire).toList, List("session", "bearer", "system", "anonymous"))
    UiPrincipalKind.values.foreach { kind =>
      assertEquals(UiPrincipalKind.fromWire(kind.wire), Some(kind))
      val principal = UiSettingsPrincipal.of(kind, UserName.unsafe("alice"))
      assertEquals(principal.kind, kind.wire)
      assertEquals(principal.principalKind, Some(kind))
    }

    List("", "token", "SESSION", " session", "session\n").foreach { invalid =>
      assertEquals(UiPrincipalKind.fromWire(invalid), None, s"expected None for '$invalid'")
      assertEquals(UiSettingsPrincipal(invalid, UserName.unsafe("alice")).principalKind, None)
    }
  }

  test("uiSettingsPrincipalEqualityDependsOnBothKindAndName") {
    val a = UiSettingsPrincipal("session", UserName.unsafe("alice"))
    val same = UiSettingsPrincipal.of(UiPrincipalKind.Session, UserName.unsafe("alice"))
    val otherKind = UiSettingsPrincipal("token", UserName.unsafe("alice"))
    val otherName = UiSettingsPrincipal("session", UserName.unsafe("bob"))

    assertEquals(a, same)
    assertNotEquals(a, otherKind)
    assertNotEquals(a, otherName)
  }
}
